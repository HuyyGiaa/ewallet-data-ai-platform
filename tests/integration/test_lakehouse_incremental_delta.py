"""DATA-R1 M1: stable lakehouse, full vs incremental DP1-DP3 on local Spark + Delta.

A small dataset from the real generator is loaded with mode=full into root A.
Landing tables (``bronze/<table>_cdc``, the M2 ingestion contract) then deliver:
new transactions, a duplicate with a newer ingestion that changes its status,
a duplicate that moves its timestamp, a late transaction ten days back, a merchant
attribute change with its history snapshot, a late SCD2 snapshot in the middle of
another merchant's history, a device first_seen_at change and labels for the new
transactions. Incremental DP1-DP3 run, then an identical rerun, then a second batch
whose DP2 run fails after its writes and is retried.

The expected state is a clean full recomputation (mode=full DP2/DP3) of the final
Bronze in root B. Every Silver, Gold and feature table must match exactly, apart
from the processing-time audit columns ``created``/``created_timestamp``.

Run with: EWALLET_RUN_SPARK_INTEGRATION=1
"""

from __future__ import annotations

import copy
import importlib.metadata
import os
import shutil
import tempfile
import unittest
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from data_platform.config import load_runtime_config

ROOT = Path(__file__).resolve().parents[2]
DATASET = "local-lakehouse-fixture-v1"
FEATURE_TABLES = ("feat_user_behavior", "feat_account_behavior", "feat_device_behavior", "feat_merchant_behavior")


@unittest.skipUnless(os.environ.get("EWALLET_RUN_SPARK_INTEGRATION") == "1",
                     "set EWALLET_RUN_SPARK_INTEGRATION=1 to run the local Spark/Delta lakehouse test")
class LakehouseIncrementalDeltaTest(unittest.TestCase):
    clock = datetime(2026, 12, 3, 8, 0, tzinfo=timezone.utc)

    @classmethod
    def setUpClass(cls):
        from data_platform.generation.src.offline.offline_generator import (
            generate_offline_datasets, write_offline_datasets)
        from data_platform.processing.spark.common.spark_session import create_spark_session
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout

        cls.directory = Path(tempfile.mkdtemp(prefix="lakehouse-m1-"))
        settings = yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml")
                                  .read_text(encoding="utf-8"))
        settings = copy.deepcopy(settings)
        settings.update({"n_users": 80, "n_merchants": 12, "n_transactions": 1500, "random_seed": 23})
        settings["fraud"]["random_seed"] = 23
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
        cls.config = cls.layout.runtime_config(replace(base, spark=spark_config))
        cls.spark = create_spark_session("lakehouse-m1-test", stage="dp2-gold", runtime_config=cls.config)
        cls._run_scenario()

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.stop()
        finally:
            shutil.rmtree(cls.directory, ignore_errors=True)

    # ---------------------------------------------------------------- helpers
    @classmethod
    def run_lake(cls, layout, stage, mode, run_id, **kwargs):
        from data_platform.processing.spark.lakehouse.layout import RunContext
        from data_platform.processing.spark.lakehouse.stages import run_stage

        cls.clock += timedelta(minutes=10)
        run = RunContext(stage=stage, mode=mode, run_id=run_id, dataset_version=DATASET, started_at=cls.clock)
        return run_stage(cls.spark, layout, run, pit_sample_modulus=1, **kwargs)

    @classmethod
    def table(cls, layout, zone, name):
        return cls.spark.read.format("delta").load(layout.table_uri(zone, name))

    @classmethod
    def land(cls, table, frame):
        """Append one landing commit (the M2 history-archiver / backfill contract)."""
        target = cls.table(cls.layout, "bronze", table)
        columns = [c for c in target.columns if c not in ("_ingested_at", "_cdc_op", "_cdc_version")]
        cdc = [c for c in ("_cdc_op", "_cdc_version") if c in frame.columns]
        frame.select(*columns, *cdc).write.format("delta").mode("append").option("mergeSchema", "true") \
            .save(cls.layout.landing_uri(table))

    @classmethod
    def _run_scenario(cls):
        from pyspark.sql import functions as F

        source = cls.directory / "source"
        for stage in ("dp1", "dp2", "dp3"):
            cls.run_lake(cls.layout, stage, "full", f"m1-{stage}-full", local_source_dir=source)
        cls.full_rows = {t: cls.table(cls.layout, "features", t).count() for t in FEATURE_TABLES}

        tx = cls.table(cls.layout, "bronze", "transactions").drop("_ingested_at")
        silver_tx = cls.table(cls.layout, "silver", "transactions")
        latest = silver_tx.agg(F.max("timestamp")).first()[0]
        cls.base_latest = latest
        ordered = silver_tx.orderBy("timestamp", "transaction_id").collect()
        pick = lambda tid: tx.filter(F.col("transaction_id") == tid).limit(1)  # noqa: E731

        def shifted(row_id, new_id, ts, ingested):
            return pick(row_id).withColumn("transaction_id", F.lit(new_id)) \
                .withColumn("timestamp", F.lit(ts).cast(tx.schema["timestamp"].dataType)) \
                .withColumn("ingested_at", F.lit(ingested).cast(tx.schema["ingested_at"].dataType))

        base_row = ordered[len(ordered) // 2]
        cls.new_ids = [str(uuid.uuid5(uuid.NAMESPACE_URL, f"m1-new-{i}")) for i in range(3)]
        cls.late_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "m1-late"))
        updated = ordered[-40]
        moved = ordered[-60]
        batch = (
            shifted(base_row["transaction_id"], cls.new_ids[0], latest + timedelta(minutes=3), latest + timedelta(minutes=4))
            .unionByName(shifted(base_row["transaction_id"], cls.new_ids[1], latest + timedelta(hours=2), latest + timedelta(hours=2, minutes=1)))
            .unionByName(shifted(ordered[-5]["transaction_id"], cls.new_ids[2], latest + timedelta(days=1), latest + timedelta(days=1, minutes=1)))
            .unionByName(shifted(ordered[len(ordered) // 3]["transaction_id"], cls.late_id, latest - timedelta(days=10), latest + timedelta(days=1)))
            .unionByName(pick(updated["transaction_id"])
                         .withColumn("status", F.when(F.col("status") == "success", "failed").otherwise("success"))
                         .withColumn("ingested_at", (F.col("ingested_at").cast("timestamp") + F.expr("INTERVAL 1 DAY"))
                                     .cast(tx.schema["ingested_at"].dataType)))
            .unionByName(pick(moved["transaction_id"])
                         .withColumn("timestamp", (F.col("timestamp").cast("timestamp") + F.expr("INTERVAL 2 HOURS"))
                                     .cast(tx.schema["timestamp"].dataType))
                         .withColumn("ingested_at", (F.col("ingested_at").cast("timestamp") + F.expr("INTERVAL 1 DAY"))
                                     .cast(tx.schema["ingested_at"].dataType)))
        )
        cls.land("transactions", batch)
        # CDC changes (Debezium semantics, contracts/cdc.py): a status update that keeps
        # ingested_at (ordered by LSN only) and a delete; both must reach every layer.
        cls.cdc_updated, cls.cdc_deleted = ordered[-80]["transaction_id"], ordered[-100]["transaction_id"]
        cls.cdc_new_status = "failed" if ordered[-80]["status"] != "failed" else "success"
        cls.land("transactions", pick(cls.cdc_updated).withColumn("status", F.lit(cls.cdc_new_status))
                 .withColumn("_cdc_op", F.lit("u")).withColumn("_cdc_version", F.lit(9001).cast("long"))
                 .unionByName(pick(cls.cdc_deleted).withColumn("_cdc_op", F.lit("d"))
                              .withColumn("_cdc_version", F.lit(9002).cast("long"))))
        labels = cls.table(cls.layout, "bronze", "fraud_labels").drop("_ingested_at").limit(1)
        cls.land("fraud_labels", cls.spark.createDataFrame(
            [(i,) for i in cls.new_ids + [cls.late_id]], "transaction_id STRING")
            .crossJoin(labels.drop("transaction_id"))
            .withColumn("label", F.lit(0).cast(labels.schema["label"].dataType))
            .withColumn("fraud_type", F.lit(None).cast(labels.schema["fraud_type"].dataType)))

        merchants = cls.table(cls.layout, "bronze", "merchants").drop("_ingested_at").orderBy("merchant_id").collect()
        history = cls.table(cls.layout, "bronze", "merchant_history").drop("_ingested_at")
        changed, late = merchants[0]["merchant_id"], merchants[1]["merchant_id"]
        cls.changed_merchant, cls.late_merchant = changed, late
        cls.land("merchants", cls.table(cls.layout, "bronze", "merchants").drop("_ingested_at")
                 .filter(F.col("merchant_id") == changed).withColumn("category", F.lit("m1_new_category")))
        last_snapshot = history.filter(F.col("merchant_id") == changed).orderBy(F.col("snapshot_ts").desc()).limit(1)
        snaps = history.filter(F.col("merchant_id") == late).orderBy("snapshot_ts").collect()
        mid = snaps[0]["snapshot_ts"] if len(snaps) == 1 else snaps[len(snaps) // 2]["snapshot_ts"]
        late_snapshot = history.filter(F.col("merchant_id") == late).orderBy("snapshot_ts").limit(1)
        snap_type = history.schema["snapshot_ts"].dataType
        cls.land("merchant_history", last_snapshot
                 .withColumn("snapshot_id", F.lit("m1-snap-changed"))
                 .withColumn("category", F.lit("m1_new_category"))
                 .withColumn("snapshot_ts", (F.col("snapshot_ts").cast("timestamp") + F.expr("INTERVAL 1 DAY")).cast(snap_type))
                 .unionByName(late_snapshot.withColumn("snapshot_id", F.lit("m1-snap-late"))
                              .withColumn("category", F.lit("m1_late_category"))
                              .withColumn("snapshot_ts", (F.lit(mid).cast("timestamp") - F.expr("INTERVAL 1 HOUR")).cast(snap_type))))
        devices = cls.table(cls.layout, "bronze", "devices").drop("_ingested_at")
        cls.changed_device = devices.orderBy("device_id").first()["device_id"]
        cls.land("devices", devices.filter(F.col("device_id") == cls.changed_device).withColumn(
            "first_seen_at", (F.col("first_seen_at").cast("timestamp") - F.expr("INTERVAL 1 DAY"))
            .cast(devices.schema["first_seen_at"].dataType)))

        # The streaming feature writer shares the canonical tables: one row for a key
        # the batch does not know (must survive DP3) and two provisional rows at one key
        # DP3 recomputes, with wrong values (a raced duplicate: DP3 must leave one
        # corrected row).
        user = cls.table(cls.layout, "features", "feat_user_behavior")
        template = user.filter(F.col("user_id") == base_row["user_id"]).limit(1)
        cls.stream_only = (base_row["user_id"], latest + timedelta(days=5))
        stamp = F.lit(cls.clock).cast("timestamp")
        template.withColumn("event_timestamp", F.lit(cls.stream_only[1]).cast("timestamp")).withColumn(
            "created", stamp).unionByName(
            template.withColumn("event_timestamp", F.lit(latest + timedelta(minutes=3)).cast("timestamp"))
            .withColumn("user_tx_count_5m", F.lit(999).cast("long")).withColumn("created", stamp)
        ).unionByName(
            template.withColumn("event_timestamp", F.lit(latest + timedelta(minutes=3)).cast("timestamp"))
            .withColumn("user_tx_count_5m", F.lit(998).cast("long")).withColumn("created", stamp)
        ).write.format("delta").mode("append").save(cls.layout.table_uri("features", "feat_user_behavior"))

        cls.inc1 = {s: cls.run_lake(cls.layout, s, "incremental", f"m1-{s}-inc1") for s in ("dp1", "dp2", "dp3")}
        cls.versions_after_inc1 = cls.versions(cls.layout)
        cls.rerun = {s: cls.run_lake(cls.layout, s, "incremental", f"m1-{s}-rerun") for s in ("dp1", "dp2", "dp3")}
        cls.versions_after_rerun = cls.versions(cls.layout)

        cls.retry_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "m1-retry"))
        cls.land("transactions", shifted(base_row["transaction_id"], cls.retry_id, latest + timedelta(days=2),
                                         latest + timedelta(days=2, minutes=1)))
        cls.land("fraud_labels", cls.spark.createDataFrame([(cls.retry_id,)], "transaction_id STRING")
                 .crossJoin(labels.drop("transaction_id"))
                 .withColumn("label", F.lit(0).cast(labels.schema["label"].dataType))
                 .withColumn("fraud_type", F.lit(None).cast(labels.schema["fraud_type"].dataType)))
        cls.run_lake(cls.layout, "dp1", "incremental", "m1-dp1-inc2")
        cls.injected = None
        try:
            cls.run_lake(cls.layout, "dp2", "incremental", "m1-dp2-inc2-fail", fail_after_write=True)
        except Exception as error:  # the injected failure
            cls.injected = error
        cls.run_lake(cls.layout, "dp2", "incremental", "m1-dp2-inc2-retry")
        cls.run_lake(cls.layout, "dp3", "incremental", "m1-dp3-inc2")

        # Clean full recomputation from the same final Bronze.
        for name in [p.name for p in (cls.directory / "lake-a" / "bronze").iterdir() if not p.name.endswith("_cdc")]:
            cls.table(cls.layout, "bronze", name).write.format("delta").save(cls.reference.table_uri("bronze", name))
        cls.run_lake(cls.reference, "dp2", "full", "m1-ref-dp2")
        cls.run_lake(cls.reference, "dp3", "full", "m1-ref-dp3")

    @classmethod
    def versions(cls, layout):
        from data_platform.processing.spark.lakehouse import delta_io as dio

        out = {}
        for zone in ("bronze", "silver", "gold", "features"):
            for path in (cls.directory / Path(layout.root.split("://", 1)[1]).name / zone).iterdir():
                out[f"{zone}.{path.name}"] = dio.current_version(cls.spark, layout.table_uri(zone, path.name))
        return out

    def normalised(self, layout, zone, name, decimals):
        from pyspark.sql import functions as F

        frame = self.table(layout, zone, name)
        if layout is self.layout and name == "feat_user_behavior":  # the streaming-only row, checked separately
            frame = frame.filter(~((F.col("user_id") == self.stream_only[0])
                                   & (F.col("event_timestamp") == F.lit(self.stream_only[1]))))
        frame = frame.drop("created", "created_timestamp")  # processing-time audit columns
        for field in frame.schema.fields:
            if field.dataType.simpleString() in ("double", "float"):
                frame = frame.withColumn(field.name, F.round(F.col(field.name), decimals))
        return frame

    def diff(self, zone, name, decimals):
        incremental = self.normalised(self.layout, zone, name, decimals)
        full = self.normalised(self.reference, zone, name, decimals)
        self.assertEqual(sorted(incremental.columns), sorted(full.columns), f"{zone}.{name} schema")
        full = full.select(*incremental.columns)
        return full.exceptAll(incremental), incremental.exceptAll(full)

    def assert_same_table(self, zone, name):
        """Exact equality, except doubles to 6 decimals.

        Aggregations over differently laid-out files may sum doubles in another order;
        the last bits then differ. Any difference beyond 9 decimals is written to
        EWALLET_LAKEHOUSE_DIFF_DIR for inspection, so a tolerance can never hide it.
        """
        import json

        missing9, extra9 = self.diff(zone, name, 9)
        if os.environ.get("EWALLET_LAKEHOUSE_DIFF_DIR") and (missing9.count() or extra9.count()):
            target = Path(os.environ["EWALLET_LAKEHOUSE_DIFF_DIR"]) / f"{zone}.{name}.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            rows = lambda df: [r.asDict() for r in df.limit(20).collect()]  # noqa: E731
            target.write_text(json.dumps({"full_only": rows(missing9), "incremental_only": rows(extra9)},
                                         default=str, indent=1), encoding="utf-8")
        missing, extra = (df.count() for df in self.diff(zone, name, 6))
        self.assertEqual((0, 0), (missing, extra), f"{zone}.{name}: missing={missing} extra={extra}")

    # ------------------------------------------------------------------ tests
    def test_incremental_silver_equals_full_recomputation(self):
        from data_platform.processing.spark.lakehouse.stages import silver_tables

        for name in silver_tables(True):
            with self.subTest(name):
                self.assert_same_table("silver", name)

    def test_incremental_gold_equals_full_recomputation(self):
        from data_platform.storage.scripts.config import core_gold_tables

        for name in core_gold_tables(True):
            with self.subTest(name):
                self.assert_same_table("gold", name)

    def test_incremental_features_equal_full_recomputation(self):
        for name in FEATURE_TABLES:
            with self.subTest(name):
                self.assert_same_table("features", name)

    def test_business_keys_are_not_duplicated(self):
        from pyspark.sql import functions as F

        tx = self.table(self.layout, "silver", "transactions")
        self.assertEqual(tx.count(), tx.select("transaction_id").distinct().count())
        for new_id in self.new_ids + [self.late_id, self.retry_id]:
            self.assertEqual(1, tx.filter(F.col("transaction_id") == new_id).count(), new_id)
        for name, key in (("feat_user_behavior", "user_id"), ("feat_merchant_behavior", "merchant_id")):
            frame = self.table(self.layout, "features", name)
            self.assertEqual(frame.count(), frame.select(key, "event_timestamp").distinct().count(), name)

    def test_dp3_reconciliation_keeps_streaming_rows_and_corrects_known_keys(self):
        from pyspark.sql import functions as F

        user = self.table(self.layout, "features", "feat_user_behavior")
        kept = user.filter((F.col("user_id") == self.stream_only[0])
                           & (F.col("event_timestamp") == F.lit(self.stream_only[1])))
        self.assertEqual(1, kept.count())  # outside DP3's recomputed keys: untouched
        self.assertEqual(0, user.filter(F.col("user_tx_count_5m").isin(998, 999)).count())  # corrected by DP3
        raced = user.filter((F.col("user_id") == self.stream_only[0])
                            & (F.col("event_timestamp") == F.lit(self.base_latest + timedelta(minutes=3))))
        self.assertEqual(1, raced.count())  # the duplicate collapsed to one row

    def test_cdc_update_and_delete_reach_silver_gold_and_features(self):
        from pyspark.sql import functions as F

        tx = self.table(self.layout, "silver", "transactions")
        self.assertEqual(self.cdc_new_status,
                         tx.filter(F.col("transaction_id") == self.cdc_updated).first()["status"])
        self.assertEqual(0, tx.filter(F.col("transaction_id") == self.cdc_deleted).count())
        fact = self.table(self.layout, "gold", "fact_transactions")
        self.assertEqual(0, fact.filter(F.col("transaction_id") == self.cdc_deleted).count())
        self.assertEqual(self.inc1["dp2"].details["silver.transactions.cdc_deletes"], 1)

    def test_scd2_late_snapshot_keeps_contiguous_non_overlapping_versions(self):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        scd2 = self.table(self.layout, "gold", "dim_merchant_scd2")
        ordered = Window.partitionBy("merchant_id").orderBy("valid_from_ts")
        gaps = scd2.withColumn("next_from", F.lead("valid_from_ts").over(ordered)).filter(
            F.col("next_from").isNotNull() & ~F.col("valid_to_ts").eqNullSafe(F.col("next_from"))).count()
        self.assertEqual(0, gaps)
        self.assertEqual(scd2.select("merchant_id").distinct().count(), scd2.filter("is_current").count())
        self.assertEqual(1, scd2.filter((F.col("merchant_id") == self.late_merchant)
                                        & (F.col("category") == "m1_late_category")).count())
        current = scd2.filter((F.col("merchant_id") == self.changed_merchant) & F.col("is_current")).first()
        self.assertEqual("m1_new_category", current["category"])

    def test_identical_rerun_changes_nothing(self):
        self.assertTrue(self.rerun["dp1"].skipped)
        self.assertTrue(self.rerun["dp3"].skipped)
        self.assertEqual(self.versions_after_inc1, self.versions_after_rerun)

    def test_failed_run_is_retried_without_duplicates(self):
        from pyspark.sql import functions as F

        self.assertIsNotNone(self.injected)
        tx = self.table(self.layout, "silver", "transactions")
        self.assertEqual(1, tx.filter(F.col("transaction_id") == self.retry_id).count())
        fact = self.table(self.layout, "gold", "fact_transactions")
        self.assertEqual(1, fact.filter(F.col("transaction_id") == self.retry_id).count())

    def test_stable_paths_and_delta_history(self):
        zones = {p.name for p in (self.directory / "lake-a").iterdir()}
        self.assertEqual({"bronze", "silver", "gold", "features", "_control"}, zones)
        self.assertFalse(any("runs" in p.parts for p in (self.directory / "lake-a").rglob("*")))
        uri = self.layout.table_uri("silver", "transactions")
        history = self.spark.sql(f"DESCRIBE HISTORY delta.`{uri}`").collect()
        self.assertGreater(len(history), 1)
        self.assertTrue(all('"pipeline":"ewallet-lakehouse"' in (row["userMetadata"] or "") for row in history))
        v0 = self.spark.read.format("delta").option("versionAsOf", 0).load(uri).count()
        self.assertLess(v0, self.table(self.layout, "silver", "transactions").count())

    def test_incremental_feature_runs_rewrite_only_a_bounded_tail(self):
        tail = self.inc1["dp3"].details["tail_start"]
        self.assertIsNotNone(tail)
        self.assertTrue(self.inc1["dp3"].details["device_table_rebuilt"])
        from pyspark.sql import functions as F

        user = self.table(self.layout, "features", "feat_user_behavior")
        self.assertLess(user.filter(F.col("event_timestamp") >= F.lit(tail)).count(), user.count())
        self.assertEqual({"insert"}, {r[0] for r in self.spark.read.format("delta").option("readChangeFeed", "true")
                         .option("startingVersion", 0).load(self.layout.landing_uri("transactions"))
                         .select("_change_type").distinct().collect()})
