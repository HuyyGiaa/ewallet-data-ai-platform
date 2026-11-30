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
from ops.abtest.ml import ML_QUERIES, ml_queries

IMAGE = "prom/prometheus@sha256:6573196e5dbe834779ac4d34cb053113cc502a69e9e20ba3be96d37f33e81545"
STEP, SPAN, WINDOW_START = 5, 300, 60
EXP, BAD, LATE = "test-promql.r1", "test-promql-unknown.r1", "test-promql-late.r1"


def _series(family: str, labels: dict, values: list[tuple[int, float]]) -> list[str]:
    labels = {"job": "pods", **labels}   # the per-pod scrape job; a duplicate uses job="service"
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
    lines += _series("fraud_ab_new_units_total", {"experiment": LATE, "arm": "control", "instance": "a"},
                     counter(b_control))
    # the same pod b scraped a second time through the Service job: a double count unless filtered by job
    lines += _series("fraud_ab_new_units_total", {"experiment": EXP, "arm": "control", "instance": "b",
                                                  "job": "service"}, counter(b_control))
    truth["duplicate"] = delta(b_control)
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
    # LATE: the histogram series appears after the whole burst (first sample already full, no increase after)
    lines += _series("fraud_ab_requests_total", {**base, "experiment": LATE, "cohort": "new",
                                                 "assigned_arm": "control", "served_arm": "control",
                                                 "instance": "a"}, counter([k for k, _ in enumerate(times)]))
    lines.append("# TYPE fraud_ab_version_mismatches counter")
    for exp in (EXP, BAD, LATE):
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
    late = [(t, 40) for t in times if t >= t0 + 200]
    for le in (0.01, 0.025, 0.05, 0.1, "+Inf"):
        lines += _series("fraud_ab_model_latency_seconds_bucket", {"experiment": LATE, "served_arm": "control",
                                                                   "model_version": "1", "le": le},
                         late if le != 0.01 else [(t, 0) for t, _ in late])
    lines += _series("fraud_ab_model_latency_seconds_count", {"experiment": LATE, "served_arm": "control",
                                                              "model_version": "1"}, late)
    return "\n".join(lines) + "\n# EOF\n", truth


def start_prometheus(cls, text: str) -> None:
    """Backfill ``text`` (OpenMetrics) with promtool and serve it from the pinned Prometheus on a loopback port."""
    cls.dir = tempfile.TemporaryDirectory()
    root = Path(cls.dir.name)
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


def stop_prometheus(cls) -> None:
    subprocess.run(["docker", "rm", "-f", cls.name], capture_output=True)
    cls.dir.cleanup()


@dataclass
class Exp:
    key: str
    policy_approved_at: float | None = None


@unittest.skipUnless(os.environ.get("EWALLET_TEST_PROMQL_DOCKER") == "1", "opt-in: needs Docker and the Prometheus image")
class PromqlSemanticsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.t0 = int(time.time()) // 60 * 60 - 1200
        text, cls.truth = fixture(cls.t0)
        start_prometheus(cls, text)

    @classmethod
    def tearDownClass(cls) -> None:
        stop_prometheus(cls)

    def traffic(self, key: str, job: str | None = "pods"):
        q = ml_queries(fraud_api_job=job)
        queries = TrafficQueries(q.new_units, q.served, q.version_mismatches,
                                 metrics={"latency_p95_s": q.metrics["latency_p95_s"]})
        reader = PrometheusEvidenceReader(self.base, queries, http_json)
        window = {"verified_at": datetime.fromtimestamp(self.t0 + WINDOW_START, timezone.utc)}
        return reader.traffic(Exp(key), window, now=self.t0 + SPAN)

    def test_window_counts_sum_replicas_and_survive_a_counter_reset(self):
        evidence = self.traffic(EXP)
        control = evidence.new_units["control"]
        truth = self.truth["new_units"]["control"]
        self.assertLessEqual(abs(control - truth), 0.05 * truth + 2, (control, truth))   # extrapolation only

    def test_without_a_job_selector_a_twice_scraped_pod_is_double_counted(self):
        unfiltered = self.traffic(EXP, job=None).new_units["control"]
        filtered = self.traffic(EXP).new_units["control"]
        self.assertGreater(unfiltered - filtered, 0.9 * self.truth["duplicate"])
        self.assertLessEqual(abs(filtered - self.truth["new_units"]["control"]), 0.05 * filtered + 2)

    def test_every_gke_profile_query_is_valid_promql(self):
        q = ml_queries(fraud_api_job="pods", cpu="cadvisor")
        specs = [q.new_units, q.served, q.version_mismatches, *q.metrics.values(), *ML_QUERIES.metrics.values()]
        for spec in specs:
            for text in (spec.value, spec.observed):
                query = text.replace("$experiment", EXP).replace("$range", "240s")
                body = http_json(f"{self.base}/api/v1/query?" + __import__("urllib.parse").parse.urlencode(
                    {"query": query, "time": self.t0 + SPAN}))
                self.assertEqual(body.get("status"), "success", query)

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

    def test_a_histogram_that_appeared_after_the_burst_never_yields_nan(self):
        # regression (clean-start rehearsal r2): NaN made the whole window MALFORMED_VALUE; now the arm is absent,
        # so a stage that needs latency HOLDs (EMPTY) and one that does not is unaffected (MlEvidenceReader)
        with self.assertRaises(EvidenceUnavailable) as caught:
            self.traffic(LATE)
        self.assertEqual(caught.exception.code, "EMPTY")
        from ops.abtest.ml import MlEvidenceReader
        from ops.abtest.state import State
        from tests.abtest.test_state_policy import definition
        exp = Exp(LATE)
        exp.state, exp.definition = State.PREPARED, definition("ml")       # PREPARED rules: no latency
        reader = MlEvidenceReader(None, PrometheusEvidenceReader(self.base, ml_queries(fraud_api_job="pods"),
                                                                 http_json))
        window = {"verified_at": datetime.fromtimestamp(self.t0 + WINDOW_START, timezone.utc)}
        try:
            evidence = reader.traffic(exp, window, now=self.t0 + SPAN)
        except EvidenceUnavailable as error:     # only the fixture's missing readiness/CPU series may be absent
            self.assertNotEqual(error.code, "MALFORMED_VALUE")
            self.assertNotIn("latency", error.detail)
        else:
            self.assertNotIn("latency_p95_s", evidence.metrics)

    def test_latency_p95_uses_real_sub_second_buckets(self):
        p95 = self.traffic(EXP).metrics["latency_p95_s"]
        self.assertTrue(0.01 < p95["control"].value <= 0.025, p95["control"].value)
        self.assertTrue(0.025 < p95["candidate"].value <= 0.05, p95["candidate"].value)


FULL, NOLAT = "test-lat-full.r1", "test-lat-nolat.r1"


def gate_fixture(t0: int) -> str:
    """Everything a CANARY_10 stage reads, for two experiments; only NOLAT lacks the candidate latency."""
    times = list(range(t0, t0 + SPAN + 1, STEP))
    cumulative = lambda per_step: [(t, per_step * k) for k, t in enumerate(times)]          # noqa: E731
    flat = [(t, 0) for t in times]
    lines: list[str] = []
    families = {"fraud_ab_new_units": [], "fraud_ab_requests": [], "fraud_ab_version_mismatches": [],
                "fraud_ab_readiness_checks": [], "process_cpu_seconds": [], "fraud_ab_model_latency_seconds": []}
    for exp in (FULL, NOLAT):
        for arm, units in (("control", 4), ("candidate", 0.5)):
            families["fraud_ab_new_units"] += _series("fraud_ab_new_units_total",
                                                      {"experiment": exp, "arm": arm}, cumulative(units))
            for outcome, per_step in (("success", 8 if arm == "control" else 1), ("error", 0)):
                families["fraud_ab_requests"] += _series("fraud_ab_requests_total", {
                    "experiment": exp, "cohort": "new", "assigned_arm": arm, "served_arm": arm, "fallback": "false",
                    "outcome": outcome, "model_version": "1" if arm == "control" else "2"}, cumulative(per_step))
            families["fraud_ab_version_mismatches"] += _series("fraud_ab_version_mismatches_total",
                                                               {"experiment": exp, "arm": arm}, flat)
            if exp == NOLAT and arm == "candidate":
                continue   # traffic, units and readiness, but no latency observation at all
            bucket = 0.025 if arm == "control" else 0.05
            for le in (0.01, 0.025, 0.05, 0.1, "+Inf"):
                families["fraud_ab_model_latency_seconds"] += _series(
                    "fraud_ab_model_latency_seconds_bucket", {"experiment": exp, "served_arm": arm, "le": le},
                    cumulative(5 if le == "+Inf" or float(le) >= bucket else 0))
            families["fraud_ab_model_latency_seconds"] += _series(
                "fraud_ab_model_latency_seconds_count", {"experiment": exp, "served_arm": arm}, cumulative(5))
    for arm in ("control", "candidate"):
        families["fraud_ab_readiness_checks"] += _series("fraud_ab_readiness_checks_total",
                                                         {"arm": arm, "available": "true"}, cumulative(1))
        families["process_cpu_seconds"] += [line.replace('job="pods"', 'job="ab-predictor"') for line in _series(
            "process_cpu_seconds_total", {"arm": arm}, [(t, round(0.25 * k, 3)) for k, t in enumerate(times)])]
    kinds = {"process_cpu_seconds": "counter", "fraud_ab_model_latency_seconds": "histogram"}
    for family, series in families.items():
        lines.append(f"# TYPE {family} {kinds.get(family, 'counter')}")
        lines += series
    return "\n".join(lines) + "\n# EOF\n"


def gate_definition(experiment_id: str, *, latency: dict, floor: int = 20):
    from tests.abtest.test_state_policy import policy_doc, rule
    from ops.abtest.policy import ExperimentDefinition
    doc = policy_doc("ml")
    doc["experiment_id"] = experiment_id
    doc["stages"]["CANARY_10"] = {
        "min_duration_s": 60, "deadline_s": 3600, "freshness_max_s": 30, "min_independent_samples": floor,
        "rules": [rule("attribution", "arm_ready", "min", 1, scope="all_arms"),
                  rule("fallback", "derived:fallback_rate", "max", 0.05),
                  rule("operational", "error_rate", "delta_to_control_max", 0.02),
                  rule("operational", "error_rate", "max", 0.02, scope="active_arms"),
                  rule("operational", "latency_p95_s", "max", 1.0, "HOLD", scope="active_arms"),
                  rule("operational", "latency_p95_s", latency["comparator"], latency["bound"],
                       latency.get("on_violation", "FAIL")),
                  rule("resource_cost", "cpu_cores", "max", 2.0)]}
    return ExperimentDefinition.from_mapping(doc)


@unittest.skipUnless(os.environ.get("EWALLET_TEST_PROMQL_DOCKER") == "1", "opt-in: needs Docker and the Prometheus image")
class CandidateLatencyGateTest(unittest.TestCase):
    """A stage that requires latency must never PASS on control-only latency (real Prometheus + real evaluator)."""

    RATIO = {"comparator": "ratio_to_control_max", "bound": 3.0}

    @classmethod
    def setUpClass(cls) -> None:
        cls.t0 = int(time.time()) // 60 * 60 - 1200
        start_prometheus(cls, gate_fixture(cls.t0))

    @classmethod
    def tearDownClass(cls) -> None:
        stop_prometheus(cls)

    def gate(self, key: str, definition, *, at: float | None = None):
        from ops.abtest.evaluate import evaluate_traffic
        from ops.abtest.ml import MlEvidenceReader
        from ops.abtest.state import State
        exp = Exp(key, policy_approved_at=float(self.t0))
        exp.state, exp.definition = State.CANARY_10, definition
        reader = MlEvidenceReader(None, PrometheusEvidenceReader(self.base, ml_queries(fraud_api_job="pods"),
                                                                 http_json))
        now = at or float(self.t0 + SPAN)
        verified = float(self.t0 + WINDOW_START)
        window = {"verified_at": datetime.fromtimestamp(verified, timezone.utc)}
        evidence = reader.traffic(exp, window, now=now)
        result = evaluate_traffic(definition, State.CANARY_10, evidence, verified_at=verified, now=now)
        return result, evidence, {(r.category, r.code, r.decision.value) for r in result.reasons}

    def test_1_candidate_with_traffic_but_no_latency_holds_never_passes(self):
        result, evidence, reasons = self.gate(NOLAT, gate_definition("test-lat-nolat", latency=self.RATIO))
        self.assertGreater(evidence.new_units["candidate"], 0)                       # independent units
        self.assertTrue(any(c.served_arm == "candidate" and c.requests > 0 for c in evidence.served))
        self.assertEqual(set(evidence.metrics["latency_p95_s"]), {"control"})        # control-only latency
        self.assertEqual(result.decision.value, "HOLD")
        self.assertIn(("operational", "MISSING_OR_NON_FINITE", "HOLD"), reasons)
        absolute = gate_definition("test-lat-nolat", latency={"comparator": "max", "bound": 1.0})
        self.assertEqual(self.gate(NOLAT, absolute)[0].decision.value, "HOLD")       # an absolute bound too

    def test_2_both_arms_with_valid_latency_are_judged_by_the_preset_rules(self):
        result, evidence, reasons = self.gate(FULL, gate_definition("test-lat-full", latency=self.RATIO))
        self.assertEqual(set(evidence.metrics["latency_p95_s"]), {"control", "candidate"})
        self.assertEqual(result.decision.value, "PASS", reasons)
        self.assertIn(("operational", "RULE_PASS", "PASS"), reasons)

    def test_3_too_few_independent_candidate_units_holds(self):
        result, _, reasons = self.gate(FULL, gate_definition("test-lat-full", latency=self.RATIO, floor=500))
        self.assertEqual(result.decision.value, "HOLD")
        self.assertIn(("evidence", "INSUFFICIENT_SAMPLES", "HOLD"), reasons)

    def test_4_candidate_latency_above_a_hard_bound_fails(self):
        hard = gate_definition("test-lat-full", latency={"comparator": "max", "bound": 0.03})   # candidate p95 ~0.049
        result, _, reasons = self.gate(FULL, hard)
        self.assertEqual(result.decision.value, "FAIL")
        self.assertIn(("operational", "RULE_VIOLATED", "FAIL"), reasons)

    def test_5_a_stale_observation_holds(self):
        late = float(self.t0 + SPAN + 120)              # 120 s after the last sample, freshness 30 s
        result, _, reasons = self.gate(FULL, gate_definition("test-lat-full", latency=self.RATIO), at=late)
        self.assertEqual(result.decision.value, "HOLD")
        self.assertTrue({("evidence", "STALE_COUNTS", "HOLD"), ("operational", "STALE_METRIC", "HOLD")} & reasons,
                        reasons)


if __name__ == "__main__":
    unittest.main()
