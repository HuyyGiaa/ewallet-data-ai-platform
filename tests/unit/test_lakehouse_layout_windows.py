"""DATA-R1 M1: stable layout, run identity and the feature recompute rule (no Spark)."""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timedelta, timezone

from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, LayoutError, RunContext
from data_platform.processing.spark.lakehouse.windows import (
    MAX_FEATURE_WINDOW,
    LatenessError,
    plan_feature_recompute,
)

UTC = timezone.utc
T = datetime(2026, 5, 20, 12, 0, tzinfo=UTC)


class LayoutTest(unittest.TestCase):
    def test_paths_are_deterministic_per_zone_and_table(self):
        layout = LakehouseLayout("gs://bucket/lakehouse-v2/")
        self.assertEqual("gs://bucket/lakehouse-v2/silver/transactions", layout.table_uri("silver", "transactions"))
        self.assertEqual("gs://bucket/lakehouse-v2/features/feat_user_behavior",
                         layout.table_uri("features", "feat_user_behavior"))
        self.assertEqual("gs://bucket/lakehouse-v2/bronze/transactions_cdc", layout.landing_uri("transactions"))
        self.assertEqual("gs://bucket/lakehouse-v2/_control/progress", layout.progress_uri)

    def test_refuses_run_scoped_and_legacy_roots(self):
        with self.assertRaises(LayoutError):
            LakehouseLayout("gs://bucket/lakehouse/runs/ab-1/bronze")
        with self.assertRaises(LayoutError):
            LakehouseLayout("gs://bucket/lakehouse")
        self.assertEqual("gs://bucket/lakehouse", LakehouseLayout("gs://bucket/lakehouse", allow_legacy_root=True).root)
        for bad in ("", "relative/path", "/abs/without/scheme"):
            with self.assertRaises(LayoutError):
                LakehouseLayout(bad)
        with self.assertRaises(LayoutError):
            LakehouseLayout("file:///tmp/lh").table_uri("silver", "../escape")
        with self.assertRaises(LayoutError):
            LakehouseLayout("file:///tmp/lh").table_uri("platinum", "t")

    def test_run_context_validates_and_serialises_commit_metadata(self):
        run = RunContext(stage="dp2", mode="incremental", run_id="dp2-2026-12-03", dataset_version="rehearsal-5gb-v1",
                         git_sha="abc", started_at=T)
        meta = json.loads(run.commit_metadata(table="silver.transactions"))
        self.assertEqual({"pipeline": "ewallet-lakehouse", "stage": "dp2", "mode": "incremental",
                          "table": "silver.transactions"}, {k: meta[k] for k in ("pipeline", "stage", "mode", "table")})
        for kwargs in ({"stage": "dp9"}, {"mode": "partial"}, {"run_id": "Bad_ID"},
                       {"started_at": datetime(2026, 1, 1)}):
            with self.assertRaises(LayoutError):
                RunContext(**{"stage": "dp1", "mode": "full", "run_id": "ok-run", "dataset_version": "v",
                              "started_at": T, **kwargs})


class FeatureRecomputeTest(unittest.TestCase):
    def test_longest_bounded_window_is_thirty_days(self):
        self.assertEqual(timedelta(days=30), MAX_FEATURE_WINDOW)

    def test_tail_starts_at_earliest_change_and_reads_one_window_back(self):
        plan = plan_feature_recompute([T, T - timedelta(hours=5), None], latest_event_time=T + timedelta(days=1))
        self.assertEqual(T - timedelta(hours=5), plan.tail_start)
        self.assertEqual(T - timedelta(hours=5) - timedelta(days=30), plan.input_start)
        self.assertEqual("event_timestamp >= TIMESTAMP '2026-05-20 07:00:00.000000'", plan.predicate())
        self.assertFalse(plan.rebuild_device_table)

    def test_no_change_means_no_work_and_device_change_rebuilds_device_table(self):
        self.assertIsNone(plan_feature_recompute([], latest_event_time=T))
        device_only = plan_feature_recompute([], latest_event_time=T, device_changed=True)
        self.assertIsNone(device_only.tail_start)
        self.assertTrue(device_only.rebuild_device_table)
        with self.assertRaises(ValueError):
            device_only.predicate()

    def test_lateness_bound_requires_explicit_backfill(self):
        old = T - timedelta(days=60)
        with self.assertRaises(LatenessError):
            plan_feature_recompute([old], latest_event_time=T)
        self.assertEqual(old, plan_feature_recompute([old], latest_event_time=T, allow_backfill=True).tail_start)
        self.assertEqual(old, plan_feature_recompute([old], latest_event_time=T,
                                                     max_lateness=timedelta(days=90)).tail_start)


if __name__ == "__main__":
    unittest.main()


class CollectedTimestampTest(unittest.TestCase):
    def test_naive_local_and_aware_values_become_the_same_utc_instant(self):
        from data_platform.processing.spark.lakehouse.stages import as_utc

        aware = datetime(2026, 5, 22, 5, 40, tzinfo=UTC)
        naive_local = aware.astimezone().replace(tzinfo=None)  # what PySpark collect() returns
        self.assertEqual(aware, as_utc(naive_local))
        self.assertEqual(aware, as_utc(aware))
        self.assertEqual(UTC, as_utc(naive_local).tzinfo)
        self.assertIsNone(as_utc(None))


class LandingSpecTest(unittest.TestCase):
    def test_ids_are_deterministic_and_disjoint_per_kind_batch_and_dataset(self):
        from data_platform.processing.spark.lakehouse.landing import LandingSpec

        spec = LandingSpec(batch_id="accept-20261204-01", dataset_version="rehearsal-5gb-v1")
        self.assertEqual(spec.transaction_id("new", 0),
                         LandingSpec(batch_id="accept-20261204-01", dataset_version="rehearsal-5gb-v1").transaction_id("new", 0))
        ids = {spec.transaction_id(kind, seq) for kind in ("new", "late") for seq in range(50)}
        self.assertEqual(100, len(ids))
        other = LandingSpec(batch_id="accept-20261204-02", dataset_version="rehearsal-5gb-v1")
        self.assertNotEqual(spec.transaction_id("new", 0), other.transaction_id("new", 0))

    def test_invalid_specs_are_refused(self):
        from data_platform.processing.spark.lakehouse.landing import LandingError, LandingSpec

        base = {"batch_id": "ok-batch", "dataset_version": "v"}
        for bad in ({"batch_id": "Bad_ID"}, {"dataset_version": ""}, {"new": -1}, {"new": 200_001},
                    {"late_days": 0}, {"late_days": 45}, {"new": 0, "duplicate": 0, "moved": 0, "late": 0}):
            with self.assertRaises(LandingError, msg=str(bad)):
                LandingSpec(**{**base, **bad})
