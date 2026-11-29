"""AB-3: ``ML_QUERIES`` semantics on a real Prometheus (opt-in, EWALLET_TEST_PROMQL_DOCKER=1).

A deterministic OpenMetrics fixture is backfilled with ``promtool tsdb create-blocks-from openmetrics`` and served
by the pinned Prometheus image on a loopback port; the queries run through ``PrometheusEvidenceReader``. The
fixture has two replicas, a counter reset (replica restart), a series that appears late without a zero sample,
a stale ``cohort="unknown"`` series from before the window, and per-arm latency histograms. The ground truth is
computed from the same fixture, so every assertion compares Prometheus with what really happened.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from urllib.request import urlopen

from ops.abtest.controller import EvidenceUnavailable, PrometheusEvidenceReader, TrafficQueries, http_json
from ops.abtest.ml import ML_QUERIES

IMAGE = "prom/prometheus@sha256:6573196e5dbe834779ac4d34cb053113cc502a69e9e20ba3be96d37f33e81545"
STEP, SPAN, WINDOW_START = 5, 300, 60
EXP, BAD = "test-promql.r1", "test-promql-unknown.r1"


def _series(family: str, labels: dict, values: list[tuple[int, float]]) -> list[str]:
    text = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
    return [f"{family}{{{text}}} {value} {t}" for t, value in values]


def fixture(t0: int) -> tuple[str, dict]:
    times = list(range(t0, t0 + SPAN + 1, STEP))
    truth: dict = {}
    lines: list[str] = []

    def counter(values):           # cumulative values per timestamp
        return list(zip(times, values))

    # new units: replica a restarts at t0+155 (reset to 0, zero-initialized); replica b is steady
    a_control, value = [], 0
    for t in times:
        value = 0 if t == t0 + 155 else value + (2 if t > t0 else 0)
        a_control.append(value)
    b_control = [k for k, _ in enumerate(times)]
    a_candidate = [max(0, (t - t0 - WINDOW_START) // 10) for t in times]
    # replica b's candidate series appears late, first sample already 5 (no zero sample): Prometheus loses the 5
    late = [(t, 5 + (t - t0 - 200) // STEP) for t in times if t >= t0 + 200]
    def delta(vals):
        total, prev = 0, None
        for t, v in zip(times, vals):
            if prev is not None and t > t0 + WINDOW_START:
                total += v - prev if v >= prev else v     # a reset: the new value is the increase
            prev = v
        return total
    truth["new_units"] = {"control": delta(a_control) + delta(b_control),
                          "candidate_true": delta(a_candidate) + (late[-1][1] - 0),
                          "candidate_lost": 5}
    lines.append("# TYPE fraud_ab_new_units counter")
    for inst, arm, vals in (("a", "control", counter(a_control)), ("b", "control", counter(b_control)),
                            ("a", "candidate", counter(a_candidate)), ("b", "candidate", late)):
        lines += _series("fraud_ab_new_units_total", {"experiment": EXP, "arm": arm, "instance": inst}, vals)
    lines += _series("fraud_ab_new_units_total", {"experiment": BAD, "arm": "control", "instance": "a"},
                     counter(b_control))
    # served requests (success) per cohort; one stale unknown series (outage before the window)
    lines.append("# TYPE fraud_ab_requests counter")
    base = {"experiment": EXP, "fallback": "false", "outcome": "success", "model_version": "1"}
    lines += _series("fraud_ab_requests_total", {**base, "cohort": "new", "assigned_arm": "control",
                                                 "served_arm": "control", "instance": "a"}, counter(a_control))
    lines += _series("fraud_ab_requests_total", {**base, "cohort": "new", "assigned_arm": "candidate",
                                                 "served_arm": "candidate", "model_version": "2", "instance": "a"},
                     counter(a_candidate))
    lines += _series("fraud_ab_requests_total", {**base, "cohort": "unknown", "assigned_arm": "control",
                                                 "served_arm": "control", "instance": "a"},
                     [(t, 3) for t in times])
    lines += _series("fraud_ab_requests_total", {**base, "experiment": BAD, "cohort": "unknown",
                                                 "assigned_arm": "control", "served_arm": "control",
                                                 "instance": "a"}, counter([k for k, _ in enumerate(times)]))
    lines.append("# TYPE fraud_ab_version_mismatches counter")
    for exp in (EXP, BAD):
        lines += _series("fraud_ab_version_mismatches_total", {"experiment": exp, "arm": "control", "instance": "a"},
                         [(t, 0) for t in times])
    # latency histograms: control ~12 ms (bucket 0.025), candidate ~40 ms (bucket 0.05)
    lines.append("# TYPE fraud_ab_model_latency_seconds histogram")
    for arm, bucket in (("control", 0.025), ("candidate", 0.05)):
        for le in (0.01, 0.025, 0.05, 0.1, "+Inf"):
            filled = le == "+Inf" or float(le) >= bucket
            lines += _series("fraud_ab_model_latency_seconds_bucket",
                             {"experiment": EXP, "served_arm": arm, "model_version": "1", "le": le},
                             counter([10 * k if filled else 0 for k, _ in enumerate(times)]))
        lines += _series("fraud_ab_model_latency_seconds_count", {"experiment": EXP, "served_arm": arm,
                                                                  "model_version": "1"},
                         counter([10 * k for k, _ in enumerate(times)]))
        lines += _series("fraud_ab_model_latency_seconds_sum", {"experiment": EXP, "served_arm": arm,
                                                                "model_version": "1"},
                         counter([10 * k * bucket * 0.8 for k, _ in enumerate(times)]))
    return "\n".join(lines) + "\n# EOF\n", truth


@dataclass
class Exp:
    key: str
    policy_approved_at: float | None = None


@unittest.skipUnless(os.environ.get("EWALLET_TEST_PROMQL_DOCKER") == "1", "opt-in: needs Docker and the Prometheus image")
class PromqlSemanticsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.t0 = int(time.time()) // 60 * 60 - 1200
        cls.dir = tempfile.TemporaryDirectory()
        root = Path(cls.dir.name)
        text, cls.truth = fixture(cls.t0)
        (root / "data.om").write_text(text, encoding="utf-8")
        (root / "tsdb").mkdir()
        os.chmod(root, 0o777), os.chmod(root / "tsdb", 0o777)
        subprocess.run(["docker", "run", "--rm", "--user", f"{os.getuid()}", "-v", f"{root}:/w", "--entrypoint",
                        "promtool", IMAGE, "tsdb", "create-blocks-from", "openmetrics", "/w/data.om", "/w/tsdb"],
                       check=True, capture_output=True)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            cls.port = probe.getsockname()[1]
        (root / "prometheus.yml").write_text("global: {scrape_interval: 5s}\n", encoding="utf-8")
        cls.name = f"ewallet-ab3-promql-test-{cls.port}"
        subprocess.run(["docker", "run", "-d", "--rm", "--name", cls.name, "--label", "ewallet.io/ab3=disposable",
                        "--user", f"{os.getuid()}", "--network", "host", "-v", f"{root}:/w", IMAGE,
                        "--config.file=/w/prometheus.yml", "--storage.tsdb.path=/w/tsdb",
                        "--storage.tsdb.retention.time=30d", f"--web.listen-address=127.0.0.1:{cls.port}"],
                       check=True, capture_output=True)
        cls.base = f"http://127.0.0.1:{cls.port}"
        for _ in range(60):
            try:
                if urlopen(cls.base + "/-/ready", timeout=1).status == 200:
                    break
            except OSError:
                time.sleep(0.5)

    @classmethod
    def tearDownClass(cls) -> None:
        subprocess.run(["docker", "rm", "-f", cls.name], capture_output=True)
        cls.dir.cleanup()

    def traffic(self, key: str):
        queries = TrafficQueries(ML_QUERIES.new_units, ML_QUERIES.served, ML_QUERIES.version_mismatches,
                                 metrics={"latency_p95_s": ML_QUERIES.metrics["latency_p95_s"]})
        reader = PrometheusEvidenceReader(self.base, queries, http_json)
        window = {"verified_at": datetime.fromtimestamp(self.t0 + WINDOW_START, timezone.utc)}
        return reader.traffic(Exp(key), window, now=self.t0 + SPAN)

    def test_window_counts_sum_replicas_and_survive_a_counter_reset(self):
        evidence = self.traffic(EXP)
        control = evidence.new_units["control"]
        truth = self.truth["new_units"]["control"]
        self.assertLessEqual(abs(control - truth), 0.05 * truth + 2, (control, truth))   # extrapolation only

    def test_a_series_without_a_zero_sample_loses_its_first_value(self):
        evidence = self.traffic(EXP)
        candidate = evidence.new_units["candidate"]
        true, lost = self.truth["new_units"]["candidate_true"], self.truth["new_units"]["candidate_lost"]
        self.assertLess(candidate, true - lost + 2, (candidate, true))   # the first 5 never count: an undercount
        self.assertGreater(candidate, 0)

    def test_a_stale_unknown_cohort_from_before_the_window_is_ignored_but_one_inside_holds(self):
        evidence = self.traffic(EXP)
        self.assertEqual({c.cohort for c in evidence.served}, {"new"})
        with self.assertRaises(EvidenceUnavailable) as caught:
            self.traffic(BAD)
        self.assertEqual(caught.exception.code, "MALFORMED_LABELS")

    def test_latency_p95_uses_real_sub_second_buckets(self):
        p95 = self.traffic(EXP).metrics["latency_p95_s"]
        self.assertTrue(0.01 < p95["control"].value <= 0.025, p95["control"].value)
        self.assertTrue(0.025 < p95["candidate"].value <= 0.05, p95["candidate"].value)


if __name__ == "__main__":
    unittest.main()
