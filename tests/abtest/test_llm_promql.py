"""AB-4: ``llm_queries`` + ``LlmEvidenceReader`` + ``evaluate_traffic`` on a real Prometheus (opt-in,
EWALLET_TEST_PROMQL_DOCKER=1; the promtool backfill harness of ``test_ml_promql``).

Each experiment key is one scenario of Coordinator series (job ``otel-collector``); each backend job one
scenario of backend health (job ``llm-*``). The window opens at ``t0 + WINDOW_START``.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import time
import unittest
from urllib.parse import urlencode
from urllib.request import urlopen

from ops.abtest.controller import EvidenceUnavailable, PrometheusEvidenceReader, http_json
from ops.abtest.evaluate import evaluate_traffic
from ops.abtest.llm import LlmEvidenceReader, llm_queries
from ops.abtest.state import State
from tests.abtest.test_control_health import llm_definition
from tests.abtest.test_ml_promql import SPAN, STEP, WINDOW_START, Exp, _series, start_prometheus, stop_prometheus

OK, BURST, NO_CAND_LAT, NO_CTRL_LAT, CTRL_429 = "t-ok.r1", "t-burst.r1", "t-nocandlat.r1", "t-noctrllat.r1", "t-429.r1"
UNITS = {"control": 4.0, "candidate": 0.5}          # per 5 s step: ~90/10
BURST_TOTALS = {"control": 40.0, "candidate": 5.0}  # all sent before the new instance's first scrape
BUCKET = {"control": 60, "candidate": 0.5}          # latency le each arm's observations fall into


def coordinator(exp: str, t0: int, *, born: int | None = None, burst: bool = False,
                outcome: dict | None = None, latency_arms=("control", "candidate")) -> list[str]:
    born = t0 if born is None else born
    times = list(range(born, t0 + SPAN + 1, STEP))
    lines: list[str] = []
    for arm in ("control", "candidate"):
        value = (lambda k, arm=arm: BURST_TOTALS[arm]) if burst else (lambda k, arm=arm: UNITS[arm] * k)
        series = lambda scale=1.0, value=value: [(t, value(k) * scale) for k, t in enumerate(times)]  # noqa: E731
        base = {"job": "otel-collector", "experiment": exp}
        lines += _series("ewallet_llm_ab_new_units_total", {**base, "arm": arm}, series())
        lines += _series("ewallet_llm_ab_requests_total", {
            **base, "cohort": "new", "assigned_arm": arm, "served_arm": arm, "fallback": "false",
            "outcome": (outcome or {}).get(arm, "success")}, series())
        for zero in {"unavailable", "invalid_tool", "rate_limited"} - {(outcome or {}).get(arm)}:   # zero-initialised, as the Coordinator does
            lines += _series("ewallet_llm_ab_requests_total", {
                **base, "cohort": "new", "assigned_arm": arm, "served_arm": arm, "fallback": "false",
                "outcome": zero}, series(0.0))
        lines += _series("ewallet_llm_ab_version_mismatches_total", {**base, "arm": arm}, series(0.0))
        lines += _series("ewallet_llm_ab_tokens_total", {**base, "served_arm": arm, "kind": "completion"}, series(10.0))
        if arm in latency_arms:
            for le in (0.5, 1, 30, 60, "+Inf"):
                full = le == "+Inf" or float(le) >= BUCKET[arm]
                lines += _series("ewallet_llm_ab_latency_seconds_bucket", {**base, "served_arm": arm, "le": le},
                                 series(1.0 if full else 0.0))
            lines += _series("ewallet_llm_ab_latency_seconds_count", {**base, "served_arm": arm}, series())
    return lines


def backends(job: str, t0: int, *, candidate_up: float = 1.0, oom: bool = True) -> list[str]:
    times = list(range(t0, t0 + SPAN + 1, STEP))
    lines: list[str] = []
    for arm in ("control", "candidate"):
        up = candidate_up if arm == "candidate" else 1.0
        lines += _series("up", {"job": job, "arm": arm},
                         [(t, up if t >= t0 + SPAN - 60 else 1.0) for t in times])     # goes down in the last minute
        if oom and arm == "candidate":
            lines += _series("ewallet_llm_backend_oom_total", {"job": job, "arm": arm}, [(t, 0) for t in times])
    return lines


def fixture(t0: int) -> str:
    lines = coordinator(OK, t0) + coordinator(BURST, t0, born=t0 + 100, burst=True) \
        + coordinator(NO_CAND_LAT, t0, latency_arms=("control",)) \
        + coordinator(NO_CTRL_LAT, t0, latency_arms=("candidate",)) \
        + coordinator(CTRL_429, t0, outcome={"control": "rate_limited"}) \
        + backends("llm-ok", t0) + backends("llm-cand-down", t0, candidate_up=0.0) + backends("llm-no-oom", t0, oom=False)
    families: dict[str, list[str]] = {}
    for line in lines:
        families.setdefault(line.split("{", 1)[0], []).append(line)
    out: list[str] = []
    for family, series in families.items():
        kind = "gauge" if family == "up" else "counter"
        name = family
        if family.startswith("ewallet_llm_ab_latency_seconds"):
            name, kind = "ewallet_llm_ab_latency_seconds", "histogram"
        elif kind == "counter":
            name = family.removesuffix("_total")
        out.append(f"# TYPE {name} {kind}")
        out += series
    # promtool needs one TYPE line per family: merge the two histogram sub-families under one header
    merged, seen = [], set()
    for line in out:
        if line.startswith("# TYPE"):
            if line in seen:
                continue
            seen.add(line)
        merged.append(line)
    return "\n".join(merged) + "\n# EOF\n"


DEFINITION = llm_definition(accelerator="cpu")


@unittest.skipUnless(os.environ.get("EWALLET_TEST_PROMQL_DOCKER") == "1", "opt-in: needs Docker and the Prometheus image")
class LlmPromqlGateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.t0 = int(time.time()) // 60 * 60 - 1200
        start_prometheus(cls, fixture(cls.t0))

    @classmethod
    def tearDownClass(cls) -> None:
        stop_prometheus(cls)

    def gate(self, key: str, backend_job: str = "llm-ok", *, at: float | None = None):
        exp = Exp(key, policy_approved_at=float(self.t0))
        exp.state, exp.definition = State.CANARY_10, DEFINITION
        reader = LlmEvidenceReader(None, PrometheusEvidenceReader(self.base, llm_queries(backend_job=backend_job),
                                                                  http_json))
        now = at or float(self.t0 + SPAN)
        verified = float(self.t0 + WINDOW_START)
        evidence = reader.traffic(exp, {"verified_at": datetime.fromtimestamp(verified, timezone.utc)}, now=now)
        result = evaluate_traffic(DEFINITION, State.CANARY_10, evidence, verified_at=verified, now=now)
        return result.decision.value, evidence, {(r.category, r.code, r.decision.value) for r in result.reasons}

    def instant(self, query: str) -> list:
        url = f"{self.base}/api/v1/query?" + urlencode({"query": query, "time": self.t0 + SPAN})
        return json.load(urlopen(url))["data"]["result"]

    def test_1_healthy_observations_evaluate_normally(self):
        decision, evidence, reasons = self.gate(OK)
        self.assertEqual(set(evidence.metrics["latency_p95_s"]), {"control", "candidate"})
        self.assertEqual(decision, "PASS", reasons)

    def test_2_a_burst_before_the_first_scrape_is_counted(self):
        decision, evidence, reasons = self.gate(BURST)
        self.assertEqual(dict(evidence.new_units), {"control": 40, "candidate": 5})
        self.assertEqual(set(evidence.metrics["latency_p95_s"]), {"control", "candidate"})
        self.assertEqual(decision, "PASS", reasons)
        plain = self.instant(f'sum(increase(ewallet_llm_ab_new_units_total{{experiment="{BURST}"}}[{SPAN - WINDOW_START}s]))')
        self.assertEqual(float(plain[0]["value"][1]), 0.0)          # what increase() alone reported: nothing

    def test_3_candidate_traffic_without_candidate_latency_holds(self):
        decision, evidence, reasons = self.gate(NO_CAND_LAT)
        self.assertTrue(any(c.served_arm == "candidate" and c.requests > 0 for c in evidence.served))
        self.assertEqual(decision, "HOLD")
        self.assertIn(("operational", "MISSING_OR_NON_FINITE", "HOLD"), reasons)

    def test_4_control_traffic_without_control_latency_holds(self):
        decision, evidence, reasons = self.gate(NO_CTRL_LAT)
        self.assertEqual(set(evidence.metrics["latency_p95_s"]), {"candidate"})   # the evidence really lacks it
        self.assertEqual(decision, "HOLD")
        self.assertIn(("operational", "MISSING_OR_NON_FINITE", "HOLD"), reasons)

    def test_5_control_rate_limited_on_every_request_holds_as_rate_limiting_not_errors(self):
        decision, evidence, reasons = self.gate(CTRL_429)
        self.assertEqual(evidence.metrics["rate_limited_rate"]["control"].value, 1.0)   # the 429s stay visible
        self.assertEqual(evidence.metrics["error_rate"]["control"].value, 0.0)          # not counted as errors
        self.assertEqual(decision, "HOLD")
        self.assertIn(("operational", "CONTROL_UNHEALTHY", "HOLD"), reasons)

    def test_6_a_fresh_backend_up_0_fails(self):
        decision, evidence, reasons = self.gate(OK, "llm-cand-down")
        self.assertEqual(evidence.metrics["backend_up"]["candidate"].value, 0.0)
        self.assertEqual(decision, "FAIL")
        self.assertIn(("attribution", "RULE_VIOLATED", "FAIL"), reasons)

    def test_7_stale_observations_hold(self):
        decision, _, reasons = self.gate(OK, "llm-cand-down", at=float(self.t0 + SPAN + 200))
        self.assertEqual(decision, "HOLD")
        self.assertTrue({("evidence", "STALE_COUNTS", "HOLD"), ("attribution", "STALE_METRIC", "HOLD")} & reasons)

    def test_9_a_window_shorter_than_a_scrape_never_counts_an_older_series_whole(self):
        query = llm_queries().new_units.value.replace("$experiment", OK).replace("$range", "2s")
        url = f"{self.base}/api/v1/query?" + urlencode({"query": query, "time": self.t0 + SPAN})
        counted = sum(float(r["value"][1]) for r in json.load(urlopen(url))["data"]["result"])
        self.assertEqual(counted, 0.0)      # nothing new in 2 s (the sample floor HOLDs), not the lifetime total

    def test_8_a_missing_metric_holds(self):
        with self.assertRaises(EvidenceUnavailable) as raised:      # the controller records it as HOLD:evidence
            self.gate(OK, "llm-no-oom")
        self.assertEqual(raised.exception.code, "EMPTY")


if __name__ == "__main__":
    unittest.main()
