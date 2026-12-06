"""B2: CDC landing Delta (1,2) -> DP1 CDC apply -> canonical Bronze -> DP2/DP3.

The landing table is created like the Flink delta connector creates it: protocol
(1,2), no Change Data Feed, timestamps as ISO-8601 UTC strings, Debezium op and LSN
plus Kafka audit columns. The scenario: insert, update, delete and an in-batch
redelivery in landing commit 1; DP1 crashes after its Bronze commit and before the
progress record; landing commit 2 adds a newer update and a redelivery of an old
change; the rerun appends only the new change; a replay is a no-op; DP2/DP3 resolve
by LSN. The new live transaction has no fraud label (owner decision 1): the first DP2
run fails after its Silver MERGE (as on GKE 2026-12-05) and its retry merges the same
changes once and records progress. Run with: EWALLET_RUN_SPARK_INTEGRATION=1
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

ROOT = Path(__file__).resolve().parents[2]
DATASET = "local-lakehouse-fixture-v1"
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"


@unittest.skipUnless(os.environ.get("EWALLET_RUN_SPARK_INTEGRATION") == "1",
                     "set EWALLET_RUN_SPARK_INTEGRATION=1 to run the local Spark/Delta lakehouse test")
class CdcLandingApplyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import functions as F

        from data_platform.config import load_runtime_config
        from data_platform.generation.src.offline.offline_generator import (
            generate_offline_datasets, write_offline_datasets)
        from data_platform.processing.spark.common.spark_session import create_spark_session
        from data_platform.processing.spark.lakehouse import delta_io as dio
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, RunContext
        from data_platform.processing.spark.lakehouse.stages import StageError, run_stage

        cls.directory = Path(tempfile.mkdtemp(prefix="lakehouse-cdc-landing-"))
        settings = copy.deepcopy(yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml")
                                                .read_text(encoding="utf-8")))
        settings.update({"n_users": 50, "n_merchants": 8, "n_transactions": 700, "random_seed": 41})
        settings["fraud"]["random_seed"] = 41
        datasets, _ = generate_offline_datasets(settings)
        write_offline_datasets(datasets, cls.directory / "source")
        cls.layout = LakehouseLayout((cls.directory / "lakehouse-b2-acceptance").as_uri())
        base = load_runtime_config("local", environ={"MINIO_ACCESS_KEY": "unused", "MINIO_SECRET_KEY": "unused"})
        spark_config = replace(
            base.spark, master="local[2]", shuffle_partitions=4, event_log_uri=(cls.directory / "events").as_uri(),
            packages=(f"io.delta:delta-storage:{importlib.metadata.version('delta-spark')}",),
            configurations={"spark.sql.session.timeZone": "UTC", "spark.ui.enabled": "false",
                            "spark.eventLog.enabled": "false", "spark.driver.memory": "2g"})
        spark = cls.spark = create_spark_session("lakehouse-cdc-landing-test", stage="dp2-gold",
                                                 runtime_config=cls.layout.runtime_config(replace(base, spark=spark_config)))
        clock = [datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc)]

        def run(stage, mode, run_id, **kwargs):
            clock[0] += timedelta(minutes=10)
            return run_stage(spark, cls.layout, RunContext(stage=stage, mode=mode, run_id=run_id, dataset_version=DATASET,
                                                           started_at=clock[0]), pit_sample_modulus=1, **kwargs)

        for stage in ("dp1", "dp2", "dp3"):
            run(stage, "full", f"full-{stage}", local_source_dir=cls.directory / "source")
        cls.silver_before = cls._table("silver", "transactions").count()
        bronze = cls._table("bronze", "transactions").drop("_ingested_at")
        silver = cls._table("silver", "transactions")
        labelled = cls._table("silver", "fraud_labels").select("transaction_id")
        latest = silver.agg(F.max("timestamp")).first()[0]
        ordered = [r["transaction_id"] for r in silver.join(labelled, "transaction_id")
                   .orderBy("timestamp", "transaction_id").collect()]
        cls.updated, cls.deleted, template = ordered[-3], ordered[-7], ordered[-11]
        cls.new_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "b2-cdc-new"))
        row = lambda tid: bronze.filter(F.col("transaction_id") == tid).orderBy(F.col("ingested_at").desc()).limit(1)  # noqa: E731

        def change(frame, op, lsn, offset):
            frame = frame.withColumn("timestamp", F.date_format(F.col("timestamp").cast("timestamp"), ISO)) \
                .withColumn("ingested_at", F.date_format(F.col("ingested_at").cast("timestamp"), ISO))
            return frame.withColumn("_cdc_op", F.lit(op)).withColumn("_cdc_version", F.lit(lsn).cast("long")) \
                .withColumn("_cdc_source_ts_ms", F.lit(lsn).cast("long")) \
                .withColumn("_kafka_partition", F.lit(0)).withColumn("_kafka_offset", F.lit(offset).cast("long"))

        new = row(template).withColumn("transaction_id", F.lit(cls.new_id)) \
            .withColumn("timestamp", F.lit(latest + timedelta(minutes=5)).cast(bronze.schema["timestamp"].dataType))
        flip = F.when(F.col("status") == "success", "failed").otherwise("success")
        commit1 = (change(new, "c", 1000, 1).unionByName(change(row(cls.updated).withColumn("status", flip), "u", 1001, 2))
                   .unionByName(change(row(cls.deleted), "d", 1002, 3)).unionByName(change(new, "c", 1000, 4)))
        commit2 = (change(new.withColumn("amount", F.col("amount") + 7), "u", 1003, 5)
                   .unionByName(change(row(cls.updated).withColumn("status", flip), "u", 1001, 6)))
        landing = cls.layout.landing_uri("transactions")
        cdf_default = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"
        spark.conf.set(cdf_default, "false")  # like the Flink connector: protocol (1,2), no CDF
        try:
            commit1.write.format("delta").mode("append").save(landing)
        finally:
            dio.configure_session(spark)
        cls.landing_protocol = spark.sql(f"DESCRIBE DETAIL delta.`{landing}`").first()
        # No label lands for the new live transaction: its ground truth is not known yet.
        cls.bronze_v0 = dio.current_version(spark, cls.layout.table_uri("bronze", "transactions"))
        try:
            run("dp1", "incremental", "inc-dp1-crash", fail_after_write=True)
            cls.crash = None
        except StageError as error:
            cls.crash = str(error)
        cls.bronze_after_crash = cls._cdc_rows()
        spark.conf.set(cdf_default, "false")
        try:
            commit2.write.format("delta").mode("append").save(landing)
        finally:
            dio.configure_session(spark)
        cls.rerun = run("dp1", "incremental", "inc-dp1-rerun")
        cls.bronze_after_rerun = cls._cdc_rows()
        cls.replay_version = dio.current_version(spark, cls.layout.table_uri("bronze", "transactions"))
        cls.replay = run("dp1", "incremental", "inc-dp1-replay")
        cls.version_after_replay = dio.current_version(spark, cls.layout.table_uri("bronze", "transactions"))
        try:
            run("dp2", "incremental", "inc-dp2-crash", fail_after_write=True)
        except StageError:
            pass
        cls.silver_after_dp2_crash = cls._table("silver", "transactions").count()
        cls.dp2 = run("dp2", "incremental", "inc-dp2")
        cls.dp3 = run("dp3", "incremental", "inc-dp3")

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.stop()
        finally:
            shutil.rmtree(cls.directory, ignore_errors=True)

    @classmethod
    def _table(cls, zone, name):
        return cls.spark.read.format("delta").load(cls.layout.table_uri(zone, name))

    @classmethod
    def _cdc_rows(cls):
        frame = cls._table("bronze", "transactions")
        if "_cdc_version" not in frame.columns:
            return []
        return sorted((r["transaction_id"], r["_cdc_version"], r["_cdc_op"])
                      for r in frame.where("_cdc_version IS NOT NULL").collect())

    def test_landing_is_a_plain_append_only_table(self):
        self.assertEqual((1, 2), (self.landing_protocol["minReaderVersion"], self.landing_protocol["minWriterVersion"]))
        self.assertNotEqual("true", (self.landing_protocol["properties"] or {}).get("delta.enableChangeDataFeed"))

    def test_crash_after_bronze_commit_keeps_each_change_once(self):
        self.assertIn("injected failure", self.crash or "")
        self.assertEqual(3, len(self.bronze_after_crash))  # the in-batch redelivery was dropped
        expected = sorted([(self.new_id, 1000, "c"), (self.updated, 1001, "u"), (self.deleted, 1002, "d"),
                           (self.new_id, 1003, "u")])
        self.assertEqual(expected, self.bronze_after_rerun)
        self.assertEqual(1, self.rerun.details["bronze.transactions.appended_rows"])
        # rerun reads both landing commits (6 rows): 4 already in Bronze or repeated, 1 redelivered again
        self.assertEqual(5, self.rerun.details["bronze.transactions.cdc_duplicates_skipped"])

    def test_bronze_keeps_the_provenance_of_the_first_delivery(self):
        from pyspark.sql import functions as F

        bronze = self._table("bronze", "transactions").where("_cdc_version IS NOT NULL")
        provenance = {(r["transaction_id"], r["_cdc_version"]): (r["_cdc_source_ts_ms"], r["_kafka_partition"],
                                                                 r["_kafka_offset"]) for r in bronze.collect()}
        self.assertEqual((1000, 0, 1), provenance[(self.new_id, 1000)])  # offset 4 was the redelivery
        self.assertEqual((1001, 0, 2), provenance[(self.updated, 1001)])
        self.assertEqual((1002, 0, 3), provenance[(self.deleted, 1002)])
        batch_rows = self._table("bronze", "transactions").where("_cdc_version IS NULL")
        self.assertEqual(0, batch_rows.where(F.col("_kafka_offset").isNotNull()).count())

    def test_replay_is_a_no_op(self):
        self.assertTrue(self.replay.skipped)
        self.assertEqual(self.replay_version, self.version_after_replay)

    def test_dp2_resolves_changes_by_lsn_from_canonical_bronze(self):
        from pyspark.sql import functions as F

        silver = self._table("silver", "transactions")
        self.assertEqual(self.silver_before, silver.count())  # one insert, one delete
        self.assertEqual(0, silver.filter(F.col("transaction_id") == self.deleted).count())
        self.assertEqual(0, self._table("silver", "fraud_labels").filter(F.col("transaction_id") == self.deleted).count())
        bronze = self._table("bronze", "transactions").filter(F.col("transaction_id") == self.new_id)
        expected_amount = bronze.filter("_cdc_version = 1003").first()["amount"]
        self.assertEqual(expected_amount, silver.filter(F.col("transaction_id") == self.new_id).first()["amount"])
        original = self._table("bronze", "transactions").filter(
            (F.col("transaction_id") == self.updated) & F.col("_cdc_version").isNull()).first()["status"]
        self.assertNotEqual(original, silver.filter(F.col("transaction_id") == self.updated).first()["status"])
        self.assertFalse(self.dp3.skipped)

    def test_live_transaction_without_label_passes_dp2_and_its_retry(self):
        from pyspark.sql import functions as F

        silver = self._table("silver", "transactions")
        self.assertEqual(self.silver_after_dp2_crash, silver.count())  # the retry merged nothing twice
        self.assertEqual(silver.count(), silver.select("transaction_id").distinct().count())
        self.assertEqual(0, self._table("silver", "fraud_labels").filter(F.col("transaction_id") == self.new_id).count())
        self.assertIn("silver.transactions", self.dp2.output_versions)

    def test_label_coverage_stays_strict_except_for_live_transactions(self):
        from data_platform.quality import validate_silver as vs

        tx = self.spark.createDataFrame([("h1",), ("h2",), ("live",)], "transaction_id STRING")
        labels = self.spark.createDataFrame([("h1", 0)], "transaction_id STRING, label INT")
        live = self.spark.createDataFrame([("live",)], "transaction_id STRING")
        strict = {r.rule_name: r for r in vs.validate_exact_transaction_coverage(labels, tx, "fraud_labels")}
        self.assertFalse(strict["fraud_labels.complete_transaction_coverage"].passed)
        self.assertFalse(strict["fraud_labels.population_matches_transactions"].passed)
        relaxed = {r.rule_name: r for r in vs.validate_live_transaction_coverage(labels, tx, live, "fraud_labels")}
        self.assertFalse(relaxed["fraud_labels.non_live_transaction_coverage"].passed)  # h2 is historical
        self.assertEqual(1, relaxed["fraud_labels.non_live_transaction_coverage"].actual_value)
        self.assertEqual(1, relaxed["fraud_labels.unlabelled_live_transactions"].actual_value)
        orphan = self.spark.createDataFrame([("h1", 0), ("h2", 1), ("gone", 0)], "transaction_id STRING, label INT")
        relaxed = {r.rule_name: r for r in vs.validate_live_transaction_coverage(orphan, tx, live, "fraud_labels")}
        self.assertTrue(relaxed["fraud_labels.non_live_transaction_coverage"].passed)
        self.assertFalse(relaxed["fraud_labels.transaction_fk"].passed)

    def test_removed_files_are_refused(self):
        from data_platform.processing.spark.lakehouse import delta_io as dio

        uri = (self.directory / "not-append-only").as_uri()
        self.spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "false")
        try:
            self.spark.range(3).write.format("delta").save(uri)
            self.spark.range(2).write.format("delta").mode("overwrite").save(uri)
        finally:
            dio.configure_session(self.spark)
        with self.assertRaisesRegex(ValueError, "not append-only"):
            dio.changes_since(self.spark, uri, 0, allow_append_only=True)


if __name__ == "__main__":
    unittest.main()
