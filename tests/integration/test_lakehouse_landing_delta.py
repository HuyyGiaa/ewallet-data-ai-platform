"""DATA-R1 M1 pre-GCP: the deterministic landing runner on local Spark + Delta.

Full DP1-DP3 on a generated dataset, then ``landing.write_batch`` derives a batch
from the stable tables (real entities), DP1-DP3 run incrementally, and the result
is compared with a clean full recomputation. A rerun of the same batch id must
write nothing, and the batch must be reproducible from the recorded input versions.

Run with: EWALLET_RUN_SPARK_INTEGRATION=1
"""

from __future__ import annotations

import copy
import importlib.metadata
import os
import shutil
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from data_platform.config import load_runtime_config

ROOT = Path(__file__).resolve().parents[2]
DATASET = "local-landing-fixture-v1"


@unittest.skipUnless(os.environ.get("EWALLET_RUN_SPARK_INTEGRATION") == "1",
                     "set EWALLET_RUN_SPARK_INTEGRATION=1 to run the local Spark/Delta landing test")
class LandingRunnerDeltaTest(unittest.TestCase):
    clock = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)

    @classmethod
    def setUpClass(cls):
        from data_platform.generation.src.offline.offline_generator import (
            generate_offline_datasets, write_offline_datasets)
        from data_platform.processing.spark.common.spark_session import create_spark_session
        from data_platform.processing.spark.lakehouse import landing
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout

        cls.directory = Path(tempfile.mkdtemp(prefix="lakehouse-landing-"))
        settings = copy.deepcopy(yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml")
                                                .read_text(encoding="utf-8")))
        settings.update({"n_users": 60, "n_merchants": 10, "n_transactions": 900, "random_seed": 31})
        settings["fraud"]["random_seed"] = 31
        datasets, _ = generate_offline_datasets(settings)
        write_offline_datasets(datasets, cls.directory / "source")
        cls.layout = LakehouseLayout((cls.directory / "lake-a").as_uri())
        cls.reference = LakehouseLayout((cls.directory / "lake-b").as_uri())
        base = load_runtime_config("local", environ={"MINIO_ACCESS_KEY": "unused", "MINIO_SECRET_KEY": "unused"})
        delta_storage = f"io.delta:delta-storage:{importlib.metadata.version('delta-spark')}"
        spark_config = replace(
            base.spark, master="local[2]", shuffle_partitions=4, event_log_uri=(cls.directory / "events").as_uri(),
            packages=(delta_storage,),
            configurations={"spark.sql.session.timeZone": "UTC", "spark.ui.enabled": "false",
                            "spark.eventLog.enabled": "false", "spark.driver.memory": "2g"})
        cls.spark = create_spark_session("lakehouse-landing-test", stage="dp2-gold",
                                         runtime_config=cls.layout.runtime_config(replace(base, spark=spark_config)))
        for stage in ("dp1", "dp2", "dp3"):
            cls.run_lake(cls.layout, stage, "full", f"ld-{stage}-full", local_source_dir=cls.directory / "source")
        cls.spec = landing.LandingSpec(batch_id="accept-batch-01", dataset_version=DATASET, new=12, duplicate=3,
                                       moved=2, late=2, late_days=5)
        cls.record = landing.write_batch(cls.spark, cls.layout, cls.spec)
        cls.rerun = landing.write_batch(cls.spark, cls.layout, cls.spec)
        cls.rebuilt = landing.build_batch(cls.spark, cls.layout, cls.spec,
                                          silver_version=cls.record["inputs"]["silver.transactions"],
                                          bronze_version=cls.record["inputs"]["bronze.transactions"])["record"]
        cls.inc = {s: cls.run_lake(cls.layout, s, "incremental", f"ld-{s}-inc") for s in ("dp1", "dp2", "dp3")}
        for name in [p.name for p in (cls.directory / "lake-a" / "bronze").iterdir() if not p.name.endswith("_cdc")]:
            cls.table(cls.layout, "bronze", name).write.format("delta").save(cls.reference.table_uri("bronze", name))
        cls.run_lake(cls.reference, "dp2", "full", "ld-ref-dp2")
        cls.run_lake(cls.reference, "dp3", "full", "ld-ref-dp3")

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.stop()
        finally:
            shutil.rmtree(cls.directory, ignore_errors=True)

    @classmethod
    def run_lake(cls, layout, stage, mode, run_id, **kwargs):
        from data_platform.processing.spark.lakehouse.layout import RunContext
        from data_platform.processing.spark.lakehouse.stages import run_stage

        cls.clock += timedelta(minutes=10)
        return run_stage(cls.spark, layout, RunContext(stage=stage, mode=mode, run_id=run_id,
                                                       dataset_version=DATASET, started_at=cls.clock),
                         pit_sample_modulus=1, **kwargs)

    @classmethod
    def table(cls, layout, zone, name):
        return cls.spark.read.format("delta").load(layout.table_uri(zone, name))

    def test_record_lists_inputs_ids_and_outputs(self):
        record = self.record
        self.assertEqual({"new": 12, "late": 2, "duplicate": 3, "moved": 2, "labels": 14}, record["counts"])
        self.assertTrue(all(isinstance(v, int) for v in record["inputs"].values()))
        out = record["outputs"]["bronze.transactions_cdc"]
        self.assertTrue(out["written"])
        self.assertIsNone(out["version_before"])
        self.assertEqual(self.spec.transaction_id("new", 0), record["ids"]["new"][0])

    def test_batch_is_deterministic_and_rerun_writes_nothing(self):
        self.assertEqual(self.record["ids"], self.rebuilt["ids"])
        for table, out in self.rerun["outputs"].items():
            self.assertFalse(out["written"], table)
            self.assertEqual(self.record["outputs"][table]["version_after"], out["version_after"])
        landed = self.spark.read.format("delta").load(self.layout.landing_uri("transactions"))
        self.assertEqual(12 + 2 + 3 + 2, landed.count())

    def test_landing_tables_have_change_data_feed_and_metadata(self):
        uri = self.layout.landing_uri("transactions")
        props = {r["key"]: r["value"] for r in self.spark.sql(f"SHOW TBLPROPERTIES delta.`{uri}`").collect()}
        self.assertEqual("true", props.get("delta.enableChangeDataFeed"))
        meta = self.spark.sql(f"DESCRIBE HISTORY delta.`{uri}`").select("userMetadata").first()[0]
        self.assertIn('"batch_id":"accept-batch-01"', meta)
        self.assertIn('"stage":"landing"', meta)

    def test_generated_transactions_use_real_canonical_entities(self):
        from pyspark.sql import functions as F

        silver = self.table(self.layout, "silver", "transactions")
        accounts = self.table(self.layout, "silver", "accounts").select("account_id")
        generated = silver.filter(F.col("transaction_id").isin(self.record["ids"]["new"] + self.record["ids"]["late"]))
        self.assertEqual(14, generated.count())
        self.assertEqual(0, generated.select("account_id").subtract(accounts).count())

    def test_incremental_run_applies_the_batch_and_equals_full_recomputation(self):
        from pyspark.sql import functions as F

        silver = self.table(self.layout, "silver", "transactions")
        self.assertEqual(silver.count(), silver.select("transaction_id").distinct().count())
        self.assertFalse(self.inc["dp3"].skipped)
        for zone, names in (("silver", ("transactions", "fraud_labels")),
                            ("gold", ("fact_transactions", "obt_transaction_enriched")),
                            ("features", ("feat_user_behavior", "feat_account_behavior",
                                          "feat_device_behavior", "feat_merchant_behavior"))):
            for name in names:
                with self.subTest(f"{zone}.{name}"):
                    def norm(layout):
                        frame = self.table(layout, zone, name).drop("created", "created_timestamp")
                        for field in frame.schema.fields:
                            if field.dataType.simpleString() in ("double", "float"):
                                frame = frame.withColumn(field.name, F.round(field.name, 6))
                        return frame
                    a, b = norm(self.layout), norm(self.reference)
                    b = b.select(*a.columns)
                    self.assertEqual((0, 0), (b.exceptAll(a).count(), a.exceptAll(b).count()))

    def test_unsafe_roots_and_invalid_specs_are_refused(self):
        from data_platform.processing.spark.lakehouse import landing
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, LayoutError

        for root in ("gs://b/lakehouse", "gs://b/lakehouse/runs/x"):
            with self.assertRaises(LayoutError):
                LakehouseLayout(root)
        for kwargs in ({"batch_id": "Bad_ID"}, {"late_days": 60}, {"new": -1},
                       {"new": 0, "duplicate": 0, "moved": 0, "late": 0}):
            with self.assertRaises(landing.LandingError):
                landing.LandingSpec(**{"batch_id": "ok-batch", "dataset_version": "v", **kwargs})
