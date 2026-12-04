"""Shallow-clone acceptance root: incremental runs on the clone never touch the accepted root."""

from __future__ import annotations

import copy
import hashlib
import importlib.metadata
import os
import shutil
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DATASET = "local-lakehouse-fixture-v1"


@unittest.skipUnless(os.environ.get("EWALLET_RUN_SPARK_INTEGRATION") == "1",
                     "set EWALLET_RUN_SPARK_INTEGRATION=1 to run the local Spark/Delta lakehouse test")
class LakehouseCloneTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from data_platform.config import load_runtime_config
        from data_platform.generation.src.offline.offline_generator import (
            generate_offline_datasets, write_offline_datasets)
        from data_platform.processing.spark.common.spark_session import create_spark_session
        from data_platform.processing.spark.lakehouse.clone import clone
        from data_platform.processing.spark.lakehouse.landing import LandingSpec, write_batch
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, RunContext
        from data_platform.processing.spark.lakehouse.stages import run_stage

        cls.directory = Path(tempfile.mkdtemp(prefix="lakehouse-clone-"))
        settings = copy.deepcopy(yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml")
                                                .read_text(encoding="utf-8")))
        settings.update({"n_users": 50, "n_merchants": 8, "n_transactions": 700, "random_seed": 31})
        settings["fraud"]["random_seed"] = 31
        datasets, _ = generate_offline_datasets(settings)
        write_offline_datasets(datasets, cls.directory / "source")
        accepted = LakehouseLayout((cls.directory / "lakehouse-v2").as_uri())
        base = load_runtime_config("local", environ={"MINIO_ACCESS_KEY": "unused", "MINIO_SECRET_KEY": "unused"})
        spark_config = replace(
            base.spark, master="local[2]", shuffle_partitions=4, event_log_uri=(cls.directory / "events").as_uri(),
            packages=(f"io.delta:delta-storage:{importlib.metadata.version('delta-spark')}",),
            configurations={"spark.sql.session.timeZone": "UTC", "spark.ui.enabled": "false",
                            "spark.eventLog.enabled": "false", "spark.driver.memory": "2g"})
        cls.spark = create_spark_session("lakehouse-clone-test", stage="dp2-gold",
                                         runtime_config=accepted.runtime_config(replace(base, spark=spark_config)))
        clock = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)

        def run(layout, stage, mode, run_id, **kwargs):
            nonlocal clock
            clock += timedelta(minutes=10)
            return run_stage(cls.spark, layout, RunContext(stage=stage, mode=mode, run_id=run_id, dataset_version=DATASET,
                                                           started_at=clock), pit_sample_modulus=1, **kwargs)

        for stage in ("dp1", "dp2", "dp3"):
            run(accepted, stage, "full", f"acc-{stage}", local_source_dir=cls.directory / "source")
        cls.before = cls._snapshot(cls.directory / "lakehouse-v2")
        cls.clone_layout = LakehouseLayout((cls.directory / "a3-acceptance").as_uri())
        cls.result = clone(cls.spark, accepted.root, cls.clone_layout.root)
        write_batch(cls.spark, cls.clone_layout, LandingSpec(batch_id="clone-batch-01", dataset_version=DATASET,
                                                             new=30, duplicate=2, moved=1, late=2, late_days=5))
        cls.incremental = [run(cls.clone_layout, s, "incremental", f"inc-{s}") for s in ("dp1", "dp2", "dp3")]
        from data_platform.processing.spark.lakehouse import delta_io as dio

        def versions():
            return {name: dio.current_version(cls.spark, cls.clone_layout.table_uri(*name.split(".", 1)))
                    for name in cls.result["tables"]}

        cls.versions_before_noop = versions()
        cls.noop = [run(cls.clone_layout, s, "incremental", f"noop-{s}") for s in ("dp1", "dp2", "dp3")]
        cls.versions_after_noop = versions()
        cls.after = cls._snapshot(cls.directory / "lakehouse-v2")
        # A4: independent reference = full DP2/DP3 from the incremental root's final Bronze.
        from data_platform.processing.spark.lakehouse import compare

        cls.reference = LakehouseLayout((cls.directory / "a4-reference-acceptance").as_uri())
        clone(cls.spark, cls.clone_layout.root, cls.reference.root, zones=("bronze",), copy_progress=False)
        for stage in ("dp2", "dp3"):
            run(cls.reference, stage, "full", f"ref-{stage}")
        cls.parity = compare.run(cls.spark, cls.clone_layout.root, cls.reference.root, pit_modulus=1)
        cls.tampered_root = LakehouseLayout((cls.directory / "a4-tampered-acceptance").as_uri()).root

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.stop()
        finally:
            shutil.rmtree(cls.directory, ignore_errors=True)

    @staticmethod
    def _snapshot(path: Path) -> dict[str, str]:
        return {str(p.relative_to(path)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(path.rglob("*")) if p.is_file()}

    def test_every_recorded_table_is_cloned_at_its_version(self):
        tables = self.result["tables"]
        self.assertEqual({"bronze", "silver", "gold", "features"}, {name.split(".")[0] for name in tables})
        self.assertTrue(all(t["source_version"] == 0 and t["files"] > 0 for t in tables.values()))
        self.assertEqual(3, self.result["progress_rows"])

    def test_incremental_runs_advance_the_clone_and_leave_the_accepted_root_untouched(self):
        self.assertEqual(self.before, self.after)
        self.assertFalse(any(r.skipped for r in self.incremental))
        self.assertGreater(self.incremental[0].output_versions["bronze.transactions"], 0)

    def test_a4_independent_compare_finds_semantic_parity(self):
        failing = {k: v for k, v in self.parity["tables"].items() if not v["pass"]}
        self.assertEqual({}, failing)
        self.assertEqual(25, len(self.parity["tables"]))  # 9 Silver + 12 Gold + 4 features
        self.assertTrue(self.parity["scd2"]["left"]["pass"] and self.parity["pit"]["left"]["pass"], self.parity)
        self.assertTrue(self.parity["pass"])

    def test_a4_compare_detects_a_changed_row(self):
        from pyspark.sql import functions as F

        from data_platform.processing.spark.lakehouse import compare

        uri = f"{self.reference.root}/silver/transactions"
        copy_uri = f"{self.tampered_root}/silver/transactions"
        frame = self.spark.read.format("delta").load(uri)
        victim = frame.select("transaction_id").orderBy("transaction_id").first()[0]
        frame.withColumn("amount", F.when(F.col("transaction_id") == victim, F.col("amount") + 1)
                         .otherwise(F.col("amount"))).write.format("delta").save(copy_uri)
        result = compare.compare_table(self.spark, self.reference.root, self.tampered_root, "silver.transactions", 6)
        self.assertEqual((1, 1, 1, False), (result["left_only"], result["right_only"],
                                            result["tolerant_differences"], result["pass"]))

    def test_a4_compare_tolerates_summation_order_in_large_doubles(self):
        # The A4 GCP run: VND totals near 1e9 differ in the last bits between a full and an
        # incremental root, and round(6) splits them at a rounding edge (exact diff, same value).
        from pyspark.sql import functions as F

        from data_platform.processing.spark.lakehouse import compare
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout

        frame = self.spark.read.format("delta").load(f"{self.reference.root}/gold/opt_merchant_performance")
        victim = frame.select("merchant_id").orderBy("merchant_id").first()[0]
        roots = []
        for name, value in (("a4-sum-left", 1_000_000_000.0000004), ("a4-sum-right", 1_000_000_000.0000006)):
            root = LakehouseLayout((self.directory / name).as_uri()).root
            frame.withColumn("total_amount", F.when(F.col("merchant_id") == victim, F.lit(value))
                             .otherwise(F.col("total_amount"))) \
                .write.format("delta").save(f"{root}/gold/opt_merchant_performance")
            roots.append(root)
        result = compare.compare_table(self.spark, *roots, "gold.opt_merchant_performance", 6)
        self.assertEqual((1, 1, 0, True), (result["left_only"], result["right_only"],
                                           result["tolerant_differences"], result["pass"]))

    def test_a4_compare_tolerance_never_hides_a_business_difference(self):
        # The tolerance applies only to doubles, relative 1e-12: counts, strings, keys and any
        # larger double change still fail the table.
        from pyspark.sql import functions as F

        from data_platform.processing.spark.lakehouse import compare
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout

        uri = f"{self.reference.root}/gold/opt_merchant_performance"
        frame = self.spark.read.format("delta").load(uri)
        victim = frame.select("merchant_id").orderBy("merchant_id").first()[0]
        hit = F.col("merchant_id") == victim
        cases = {
            "count": frame.withColumn("transaction_count", F.when(hit, F.col("transaction_count") + 1)
                                      .otherwise(F.col("transaction_count"))),
            "string": frame.withColumn("merchant_name", F.when(hit, F.lit("changed")).otherwise(F.col("merchant_name"))),
            "double-1e-9": frame.withColumn("total_amount", F.when(hit, F.col("total_amount") * (1 + 1e-9) + 1e-9)
                                            .otherwise(F.col("total_amount"))),
            "key": frame.withColumn("merchant_id", F.when(hit, F.lit("not-a-merchant")).otherwise(F.col("merchant_id"))),
        }
        for name, changed in cases.items():
            root = LakehouseLayout((self.directory / f"a4-guard-{name}").as_uri()).root
            changed.write.format("delta").save(f"{root}/gold/opt_merchant_performance")
            result = compare.compare_table(self.spark, self.reference.root, root, "gold.opt_merchant_performance", 6)
            self.assertFalse(result["pass"], name)
            self.assertGreater(result["tolerant_differences"], 0, name)

    def test_second_incremental_run_is_a_no_op(self):
        # No table gets a new Delta version (stages still report the current versions).
        self.assertEqual(self.versions_before_noop, self.versions_after_noop)
        self.assertEqual({}, self.noop[0].output_versions)
        self.assertTrue(self.noop[1].details.get("skipped") and self.noop[2].skipped, [r.details for r in self.noop])


if __name__ == "__main__":
    unittest.main()
