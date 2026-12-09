"""metrics_reconcile: exact counter reconciliation and histogram/raw latency agreement."""

from __future__ import annotations

import math
import unittest
from datetime import datetime, timezone

from ops.experiments.metrics_reconcile import quantile, raw_p95, reconcile

START = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)  # noqa: UP017 (Python 3.10)
END = datetime(2026, 12, 9, 0, 10, tzinfo=timezone.utc)  # noqa: UP017 (Python 3.10)
BOUNDS = (0.05, 0.1, 0.25, math.inf)


def records(control: int, candidate: int) -> list[dict]:
    rows = [{"assigned_arm": "rf-control", "served_arm": "rf-control", "model_version": "4", "fallback": False,
             "status": 200, "latency_seconds": 0.07} for _ in range(control)]
    rows += [{"assigned_arm": "hgb-candidate", "served_arm": "hgb-candidate", "model_version": "5", "fallback": False,
              "status": 200, "latency_seconds": 0.06} for _ in range(candidate)]
    return rows


def fake_prometheus(counts: dict[str, int], *, latency: float = 0.04, reset: int = 0, before: int = 0):
    """Counters start at ``before`` and grow by ``counts``; every request takes ``latency``."""

    def query(promql: str, at: datetime) -> list[dict]:
        after = at > START
        if promql.startswith("resets("):
            return [{"metric": {}, "value": [0, str(reset)]}]
        if "fraud_ab_requests_total" in promql:
            return [{"metric": {"assigned_arm": arm, "served_arm": arm, "model_version": version,
                                "fallback": "false", "outcome": "success"},
                     "value": [0, str(before + (n if after else 0))]}
                    for (arm, version), n in ((("rf-control", "4"), counts["rf-control"]),
                                              (("hgb-candidate", "5"), counts["hgb-candidate"]))]
        if "served_arm=" in promql:
            n = counts["rf-control" if 'served_arm="rf-control"' in promql else "hgb-candidate"]
        else:
            n = sum(counts.values())
        return [{"metric": {"le": "+Inf" if math.isinf(b) else str(b)},
                 "value": [0, str(before + ((n if latency <= b else 0) if after else 0))]} for b in BOUNDS]

    return query


class ReconcileTests(unittest.TestCase):
    def test_matching_counts_and_latency_pass(self):
        result = reconcile(records(90, 10), "exp", "fraud-api-exp-pods", START, END,
                           fake_prometheus({"rf-control": 90, "hgb-candidate": 10}, before=7))
        self.assertTrue(result["counts_equal"])
        self.assertEqual("PASS", result["verdict"])
        self.assertLessEqual(result["request_latency"]["histogram_p95_seconds"], 0.1)

    def test_a_missing_request_fails(self):
        result = reconcile(records(90, 10), "exp", "fraud-api-exp-pods", START, END,
                           fake_prometheus({"rf-control": 89, "hgb-candidate": 10}))
        self.assertFalse(result["counts_equal"])
        self.assertEqual("FAIL", result["verdict"])

    def test_a_counter_reset_fails(self):
        result = reconcile(records(90, 10), "exp", "fraud-api-exp-pods", START, END,
                           fake_prometheus({"rf-control": 90, "hgb-candidate": 10}, reset=1))
        self.assertTrue(result["counter_reset_in_window"])
        self.assertEqual("FAIL", result["verdict"])

    def test_server_latency_above_the_client_bucket_fails(self):
        # the OD-1 symptom: every sample in a top bucket although clients saw ~70 ms
        result = reconcile(records(90, 10), "exp", "fraud-api-exp-pods", START, END,
                           fake_prometheus({"rf-control": 90, "hgb-candidate": 10}, latency=0.2))
        self.assertFalse(result["request_latency"]["consistent"])
        self.assertEqual("FAIL", result["verdict"])

    def test_quantile_matches_histogram_quantile_interpolation(self):
        self.assertAlmostEqual(0.095, quantile(0.95, {0.05: 50, 0.1: 100, math.inf: 100}))
        self.assertIsNone(quantile(0.95, {math.inf: 0}))
        self.assertEqual(0.95, raw_p95([i / 100 for i in range(1, 101)]))


if __name__ == "__main__":
    unittest.main()
