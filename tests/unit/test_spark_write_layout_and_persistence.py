from __future__ import annotations

import unittest
from unittest.mock import Mock

from data_platform.processing.spark.common.persistence import persisted
from data_platform.processing.spark.common.write_layout import (
    GOLD_WRITE_LAYOUTS,
    SILVER_WRITE_LAYOUTS,
    apply_write_layout,
)


class SparkWriteLayoutAndPersistenceTest(unittest.TestCase):
    def test_write_layout_is_independent_of_shuffle_partitions(self) -> None:
        layout = GOLD_WRITE_LAYOUTS["obt_transaction_enriched"]
        self.assertEqual(160, layout.target_tasks)
        self.assertNotEqual(400, layout.target_tasks)
        self.assertEqual(
            ["event_date"], layout.evidence(("event_date",))["partition_columns"]
        )

    def test_obt_plan_cannot_create_dates_times_shuffle_tasks(self) -> None:
        dataframe = Mock()
        planned = Mock()
        dataframe.repartition.return_value = planned
        result = apply_write_layout(
            dataframe,
            layout=GOLD_WRITE_LAYOUTS["obt_transaction_enriched"],
            partition_columns=("event_date",),
        )
        dataframe.repartition.assert_called_once_with(160, "event_date")
        self.assertIs(result, planned)

    def test_silver_canonical_partition_columns_are_preserved(self) -> None:
        self.assertIn("transactions", SILVER_WRITE_LAYOUTS)
        self.assertEqual(
            ["event_date"],
            SILVER_WRITE_LAYOUTS["transactions"].evidence(("event_date",))[
                "partition_columns"
            ],
        )

    def test_unpartitioned_layout_uses_fixed_tasks_not_input_partition_count(self) -> None:
        dataframe = Mock()
        planned = Mock()
        dataframe.repartition.return_value = planned
        result = apply_write_layout(
            dataframe,
            layout=SILVER_WRITE_LAYOUTS["transactions"],
        )
        dataframe.repartition.assert_called_once_with(128)
        self.assertIs(result, planned)

    def test_persistence_owner_unpersists_on_success_and_failure(self) -> None:
        for should_fail in (False, True):
            source = Mock()
            cached = Mock()
            source.persist.return_value = cached
            try:
                with persisted(source, "DISK_ONLY") as reusable:
                    self.assertIs(reusable, cached)
                    if should_fail:
                        raise RuntimeError("synthetic write failure")
            except RuntimeError:
                pass
            cached.unpersist.assert_called_once_with(blocking=False)


if __name__ == "__main__":
    unittest.main()


class OptimizedSaltedWriteLayoutTest(unittest.TestCase):
    """Revision 2026-12-13: the optimized profile splits each date of the
    transaction-grain tables over eight writer slices; baselines are unchanged."""

    SALTED = (("dp2-silver", "transactions"), ("dp2-gold", "fact_transactions"),
              ("dp2-gold", "obt_transaction_enriched"))

    def test_only_optimized_transaction_tables_are_salted(self) -> None:
        from data_platform.processing.spark.common.write_layout import resolve_write_layout

        for stage, table in self.SALTED:
            baseline = resolve_write_layout(stage=stage, table_name=table)
            optimized = resolve_write_layout(stage=stage, table_name=table, optimized=True)
            self.assertEqual((1, None), (baseline.salt_buckets, baseline.salt_column))
            self.assertEqual((512, 8, "transaction_id"),
                             (optimized.target_tasks, optimized.salt_buckets, optimized.salt_column))
            self.assertEqual(baseline.max_records_per_file, optimized.max_records_per_file)
            self.assertEqual("fixed_hash_tasks_by_partition_columns_and_salt",
                             optimized.evidence(["event_date"])["strategy"])
        for stage, table in (("dp2-silver", "login_events"), ("dp2-gold", "fact_login_events"),
                             ("dp3-features", "feat_user_behavior")):
            self.assertEqual(resolve_write_layout(stage=stage, table_name=table),
                             resolve_write_layout(stage=stage, table_name=table, optimized=True))

    def test_salt_needs_a_column(self) -> None:
        from data_platform.processing.spark.common.write_layout import WriteLayout

        with self.assertRaises(ValueError):
            WriteLayout(target_tasks=8, max_records_per_file=10, salt_buckets=4)
        with self.assertRaises(ValueError):
            WriteLayout(target_tasks=8, max_records_per_file=10, salt_column="transaction_id")

    def test_salted_layout_spreads_one_date_and_keeps_every_row(self) -> None:
        try:
            from pyspark.sql import SparkSession, functions as F
            spark = (SparkSession.builder.master("local[2]").appName("salt-test")
                     .config("spark.ui.enabled", "false").getOrCreate())
        except Exception as error:  # no local Spark/Java
            self.skipTest(f"local Spark unavailable: {error}")
        from data_platform.processing.spark.common.write_layout import WriteLayout, apply_write_layout

        try:
            rows = [(f"tx-{i}", "2026-03-01" if i % 2 else "2026-03-02") for i in range(2000)]
            frame = spark.createDataFrame(rows, ["transaction_id", "event_date"])
            plain = apply_write_layout(frame, layout=WriteLayout(16, 1000), partition_columns=["event_date"])
            salted = apply_write_layout(frame, layout=WriteLayout(16, 1000, 8, "transaction_id"),
                                        partition_columns=["event_date"])

            def tasks_per_date(df):
                tagged = df.withColumn("task", F.spark_partition_id())
                return {r["event_date"]: r["n"] for r in
                        tagged.groupBy("event_date").agg(F.countDistinct("task").alias("n")).collect()}

            self.assertEqual({"2026-03-01": 1, "2026-03-02": 1}, tasks_per_date(plain))
            self.assertTrue(all(n > 1 for n in tasks_per_date(salted).values()))
            self.assertEqual(sorted(frame.collect()), sorted(salted.collect()))
            self.assertEqual(frame.columns, salted.columns)
        finally:
            spark.stop()
