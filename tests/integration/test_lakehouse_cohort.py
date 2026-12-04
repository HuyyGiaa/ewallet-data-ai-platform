"""M2 acceptance cohort: entity closure, T* split, source linkage, accepted root untouched.

Builds a small stable root with the real DP1-DP3 full stages on generator data, then
runs ``lakehouse.cohort.extract`` into a separate acceptance root. Only the GCS-only
shard URI helper is redirected to the local source files.
"""

from __future__ import annotations

import copy
import hashlib
import importlib.metadata
import json
import os
import shutil
import tempfile
import unittest
from argparse import Namespace
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import yaml

ROOT = Path(__file__).resolve().parents[2]
DATASET = "local-lakehouse-fixture-v1"


@unittest.skipUnless(os.environ.get("EWALLET_RUN_SPARK_INTEGRATION") == "1",
                     "set EWALLET_RUN_SPARK_INTEGRATION=1 to run the local Spark/Delta lakehouse test")
class LakehouseCohortTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from data_platform.config import load_runtime_config
        from data_platform.generation.src.offline.offline_generator import (
            generate_offline_datasets, write_offline_datasets)
        from data_platform.processing.spark.common.spark_session import create_spark_session
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, RunContext
        from data_platform.processing.spark.lakehouse.stages import run_stage

        cls.directory = Path(tempfile.mkdtemp(prefix="lakehouse-cohort-"))
        settings = copy.deepcopy(yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml")
                                                .read_text(encoding="utf-8")))
        settings.update({"n_users": 60, "n_merchants": 10, "n_transactions": 900, "random_seed": 29})
        settings["fraud"]["random_seed"] = 29
        datasets, _ = generate_offline_datasets(settings)
        cls.source = cls.directory / "source"
        write_offline_datasets(datasets, cls.source)
        cls.accepted = LakehouseLayout((cls.directory / "lakehouse-v2").as_uri())
        base = load_runtime_config("local", environ={"MINIO_ACCESS_KEY": "unused", "MINIO_SECRET_KEY": "unused"})
        spark_config = replace(
            base.spark, master="local[2]", shuffle_partitions=4, event_log_uri=(cls.directory / "events").as_uri(),
            packages=(f"io.delta:delta-storage:{importlib.metadata.version('delta-spark')}",),
            configurations={"spark.sql.session.timeZone": "UTC", "spark.ui.enabled": "false",
                            "spark.eventLog.enabled": "false", "spark.driver.memory": "2g"})
        cls.spark = create_spark_session("lakehouse-cohort-test", stage="dp2-gold",
                                         runtime_config=cls.accepted.runtime_config(replace(base, spark=spark_config)))
        for index, stage in enumerate(("dp1", "dp2", "dp3")):
            run = RunContext(stage=stage, mode="full", run_id=f"cohort-{stage}", dataset_version=DATASET,
                             started_at=datetime(2026, 12, 4, 8, index, tzinfo=timezone.utc))
            run_stage(cls.spark, cls.accepted, run, pit_sample_modulus=1, local_source_dir=cls.source)
        cls.before = cls._snapshot(cls.directory / "lakehouse-v2")

        manifest = cls.directory / "manifest.json"
        manifest.write_text(json.dumps({"status": "COMPLETE", "dataset_version": DATASET}))
        cls.out_root = (cls.directory / "m2-acceptance-test").as_uri()
        args = Namespace(source_root=cls.accepted.root, output_root=cls.out_root,
                         source_manifest_uri=manifest.as_uri(), dataset_version=DATASET, run_id="m2-cohort-test",
                         git_sha="test", silver_version_transactions=0, silver_version_devices=0,
                         feature_version=None, user_modulus=4, merchant_modulus=3, live_hours=72.0)
        shards = {t: (str(cls.source / f"{t}.parquet"),) for t in ("transactions_v1", "transactions_v2")}
        from data_platform.processing.spark.lakehouse import cohort

        with mock.patch("data_platform.ingestion.spark.source_to_bronze.validate_source_manifest",
                        side_effect=lambda value, **_: value), \
                mock.patch("data_platform.ingestion.spark.source_to_bronze.source_file_uris",
                           side_effect=lambda _uri, _m, table: shards[table]):
            cls.provenance = cohort.extract(cls.spark, args)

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

    def read(self, relative):
        return self.spark.read.format("delta").load(f"{self.out_root}/{relative}")

    def test_accepted_root_is_not_modified(self):
        self.assertEqual(self.before, self._snapshot(self.directory / "lakehouse-v2"))

    def test_snapshot_and_live_split_at_t_star_and_cover_the_cohort(self):
        from pyspark.sql import functions as F

        t_star = datetime.fromisoformat(self.provenance["t_star"])
        snapshot, live = self.read("silver/transactions"), self.read("live/transactions")
        self.assertEqual(0, snapshot.where(F.col("timestamp") >= F.lit(t_star)).count())
        self.assertEqual(0, live.where(F.col("timestamp") < F.lit(t_star)).count())
        counts = self.provenance["counts"]
        self.assertGreater(counts["live_transactions"], 0)
        self.assertEqual(counts["cohort_transactions"], snapshot.count() + live.count())

    def test_closed_entities_have_every_transaction_in_the_cohort(self):
        from pyspark.sql import functions as F

        tx = self.spark.read.format("delta").load(self.accepted.table_uri("silver", "transactions"))
        cohort = self.read("silver/transactions").unionByName(self.read("live/transactions"))
        closed = self.read("closure/entities").where("closed")
        self.assertGreater(closed.count(), 0)
        for key in ("user_id", "account_id", "device_id", "merchant_id"):
            ids = closed.where(F.col("entity_type") == key).select(F.col("entity_id").alias(key))
            self.assertEqual(tx.join(ids, key, "left_semi").count(), cohort.join(ids, key, "left_semi").count(), key)

    def test_expected_features_are_closed_entities_after_t_star(self):
        self.assertGreater(self.read("expected/feat_user_behavior").count(), 0)
        self.assertGreater(self.read("closure/entities").where("entity_type = 'merchant_id' AND closed").count(), 0)
        for table, key in (("feat_user_behavior", "user_id"), ("feat_merchant_behavior", "merchant_id")):
            expected = self.read(f"expected/{table}")
            open_ids = self.read("closure/entities").where(f"entity_type = '{key}' AND NOT closed")
            self.assertEqual(0, expected.join(open_ids.selectExpr(f"entity_id AS {key}"), key, "left_semi").count())

    def test_live_transactions_link_to_their_physical_source_rows(self):
        linked = self.read("source/transactions_linked")
        live_ids = {r[0] for r in self.read("live/transactions").select("transaction_id").collect()}
        self.assertEqual(live_ids, {r[0] for r in linked.select("transaction_id").distinct().collect()})
        self.assertTrue(all(r["source_file"] and r["source_row_index"] is not None
                            for r in linked.select("source_file", "source_row_index").collect()))

    def test_bootstrap_manifest_and_copied_progress_satisfy_the_stable_bootstrap(self):
        from data_platform.streaming.bootstrap.silver import BootstrapProvenance, CanonicalSilverBootstrapSource

        manifest = json.loads(Path(self.out_root[len("file://"):], "_control/bootstrap_manifest.json").read_text())
        source = CanonicalSilverBootstrapSource(manifest["silver_root"], "m2-cohort-test", DATASET,
                                                manifest_uri="file:///unused", silver_versions={"transactions": 0,
                                                                                                "devices": 0},
                                                allow_local=True)
        BootstrapProvenance.validate(manifest, source)
        self.assertEqual(3, self.read("_control/progress").count())


if __name__ == "__main__":
    unittest.main()
