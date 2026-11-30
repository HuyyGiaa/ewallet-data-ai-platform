"""Control and candidate health in the shared AB-2 traffic evaluator (D1/D1b/D3 of AB4_CONTROL_HEALTH_DECISION).

Invariant: a stage cannot PASS when a required control or candidate arm has missing, stale, unreliable or
unacceptable operational health evidence. Per-arm safety is the rule ``scope`` (``active_arms`` /
``all_arms``); a control violation HOLDs (``CONTROL_UNHEALTHY``), a candidate violation applies the rule's
``on_violation``; a relative rule needs a valid control reference. These cases were ``expectedFailure``
reproductions of the confirmed false PASS before the fix.
"""

from __future__ import annotations

import unittest

from ops.abtest import state as st
from ops.abtest.evaluate import CANDIDATE, CONTROL, Sample, ServedCount, TrafficEvidence, evaluate_traffic
from ops.abtest.policy import ExperimentDefinition, PolicyError
from ops.abtest.state import ActionKind, State
from tests.abtest.test_state_policy import definition, policy_doc, rule, stage

NOW, VERIFIED, SEEN = 120.0, 0.0, 110.0
HEALTHY = {"error_rate": 0.0, "rate_limited_rate": 0.0, "latency_p95_s": 30.0, "backend_up": 1.0,
           "invalid_tool_rate": 0.0, "gpu_oom_events": 0.0}


def stage_rules(*extra: dict) -> list[dict]:
    """The AB-4 shape: per-arm operational safety, candidate-scoped quality and GPU resources."""
    return [rule("attribution", "backend_up", "min", 1, scope="all_arms"),
            rule("fallback", "derived:fallback_rate", "max", 0.2),
            rule("operational", "error_rate", "max", 0.3, scope="active_arms"),
            rule("operational", "rate_limited_rate", "max", 0, "HOLD", scope="active_arms"),
            rule("operational", "latency_p95_s", "max", 200, "HOLD", scope="active_arms"),
            rule("safety", "invalid_tool_rate", "max", 0.5),
            rule("resource_cost", "gpu_oom_events", "max", 0), *extra]


def llm_definition(*extra: dict, accelerator: str = "nvidia-l4") -> ExperimentDefinition:
    doc = policy_doc("llm")
    rules = stage_rules(*extra)
    doc["stages"] = {**doc["stages"], **{s: stage(rules, floor=5) for s in ("CANARY_10", "AB_50", "VERIFY_100")}}
    if accelerator == "cpu":
        doc["arms"]["candidate"]["accelerator"] = "cpu"
        doc["budget"]["limits"] = {}
    return definition("llm", stages=doc["stages"], arms=doc["arms"], budget=doc["budget"])


ABSOLUTE = llm_definition()
RELATIVE = llm_definition(rule("operational", "error_rate", "delta_to_control_max", 0.02))
RATIO = llm_definition(rule("operational", "latency_p95_s", "ratio_to_control_max", 1.5, "HOLD"))


def gate(defn, control: dict | None, candidate: dict | None = None, *, state: State = State.CANARY_10,
         control_requests: int = 45, seen: dict | None = None, now: float = NOW):
    """``control=None``: no control telemetry at all. ``seen``: per-arm observation time override."""
    arms = {CONTROL: control, CANDIDATE: HEALTHY if candidate is None else candidate}
    metrics: dict = {}
    for arm, values in arms.items():
        for name, value in (values or {}).items():
            metrics.setdefault(name, {})[arm] = Sample(value, (seen or {}).get(arm, SEEN), f"prom:{arm}:{name}")
    verify = state is State.VERIFY_100
    new_units = {CONTROL: 0 if verify else 45, CANDIDATE: 50 if verify else 5}
    served = [ServedCount("new", CANDIDATE, CANDIDATE, False, new_units[CANDIDATE])]
    if control_requests:
        served.append(ServedCount("sticky" if verify else "new", CONTROL, CONTROL, False, control_requests))
    counts_seen = max((seen or {}).values(), default=SEEN)
    evidence = TrafficEvidence(experiment_started_at=VERIFIED, counts_observed_at=counts_seen,
                               counts_ref="prom:counts", new_units=new_units, served=tuple(served),
                               version_mismatches=0, metrics=metrics,
                               usage={"gpu_hours": Sample(0.1, counts_seen, "prom:usage")})
    result = evaluate_traffic(defn, state, evidence, verified_at=VERIFIED, now=now)
    return result, result.decision.value, {(r.code, r.decision.value) for r in result.reasons}


class ControlHealthTests(unittest.TestCase):
    def test_01_control_answering_429_to_every_request_holds(self):
        _, decision, reasons = gate(ABSOLUTE, {**HEALTHY, "rate_limited_rate": 1.0})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)

    def test_02_missing_control_telemetry_holds(self):
        _, decision, reasons = gate(ABSOLUTE, None)
        self.assertEqual(decision, "HOLD")
        self.assertIn(("MISSING_OR_NON_FINITE", "HOLD"), reasons)

    def test_03_stale_control_telemetry_holds(self):
        _, decision, reasons = gate(ABSOLUTE, HEALTHY, seen={CONTROL: -50.0, CANDIDATE: SEEN})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("STALE_METRIC", "HOLD"), reasons)

    def test_04_control_above_the_hard_bound_holds_without_blaming_the_candidate(self):
        _, decision, reasons = gate(ABSOLUTE, {**HEALTHY, "error_rate": 0.9})
        self.assertEqual(decision, "HOLD")                  # D1b: HOLD, never a rollback onto the broken arm
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)
        self.assertNotIn(("RULE_VIOLATED", "FAIL"), reasons)
        self.assertEqual(gate(ABSOLUTE, {**HEALTHY, "backend_up": 0.0})[1], "HOLD")

    def test_05_a_candidate_hard_fail_with_a_healthy_control_fails(self):
        _, decision, reasons = gate(ABSOLUTE, HEALTHY, {**HEALTHY, "error_rate": 0.9})
        self.assertEqual(decision, "FAIL")
        self.assertIn(("RULE_VIOLATED", "FAIL"), reasons)

    def test_06_a_candidate_hard_fail_is_not_suppressed_by_an_unhealthy_control(self):
        _, decision, reasons = gate(ABSOLUTE, {**HEALTHY, "rate_limited_rate": 1.0}, {**HEALTHY, "error_rate": 0.9})
        self.assertEqual(decision, "FAIL")
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)     # the degraded baseline is reported explicitly

    def test_07_both_arms_healthy_pass(self):
        for defn in (ABSOLUTE, RELATIVE, RATIO):
            _, decision, reasons = gate(defn, HEALTHY)
            self.assertEqual(decision, "PASS", reasons)

    def test_08_a_relative_improvement_over_a_degraded_control_does_not_pass(self):
        _, decision, reasons = gate(RELATIVE, {**HEALTHY, "error_rate": 1.0}, {**HEALTHY, "error_rate": 0.25})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("CONTROL_REFERENCE_INVALID", "HOLD"), reasons)
        _, decision, reasons = gate(RATIO, {**HEALTHY, "latency_p95_s": 0.0})    # an invalid denominator
        self.assertEqual(decision, "HOLD")
        self.assertIn(("CONTROL_REFERENCE_INVALID", "HOLD"), reasons)

    def test_09_a_candidate_scoped_quality_rule_keeps_its_scope(self):
        self.assertEqual(gate(ABSOLUTE, {**HEALTHY, "invalid_tool_rate": 0.9})[1], "PASS")
        self.assertEqual(gate(ABSOLUTE, HEALTHY, {**HEALTHY, "invalid_tool_rate": 0.9})[1], "FAIL")

    def test_10_verify_100_checks_the_sticky_control_conversations(self):
        self.assertEqual(gate(ABSOLUTE, HEALTHY, state=State.VERIFY_100)[1], "PASS")
        _, decision, reasons = gate(ABSOLUTE, {**HEALTHY, "error_rate": 0.9}, state=State.VERIFY_100)
        self.assertEqual(decision, "HOLD")
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)

    def test_11_verify_100_without_control_requests_checks_rollback_readiness_only(self):
        ready = {"backend_up": 1.0}                       # no per-request control figures are invented
        self.assertEqual(gate(ABSOLUTE, ready, state=State.VERIFY_100, control_requests=0)[1], "PASS")
        _, decision, reasons = gate(ABSOLUTE, {}, state=State.VERIFY_100, control_requests=0)
        self.assertEqual(decision, "HOLD")                # the control must stay servable for a rollback
        self.assertIn(("MISSING_OR_NON_FINITE", "HOLD"), reasons)

    def test_14_missing_or_stale_candidate_metrics_hold(self):
        no_latency = {k: v for k, v in HEALTHY.items() if k != "latency_p95_s"}
        self.assertEqual(gate(ABSOLUTE, HEALTHY, no_latency)[1], "HOLD")
        self.assertEqual(gate(ABSOLUTE, HEALTHY, seen={CONTROL: SEEN, CANDIDATE: -50.0})[1], "HOLD")

    def test_15_a_hard_candidate_regression_proposes_the_baseline_rollback(self):
        result, _, _ = gate(ABSOLUTE, HEALTHY, {**HEALTHY, "backend_up": 0.0})
        effect = st.apply_decision(State.CANARY_10, result.decision, deadline_expired=result.deadline_expired,
                                   reason=result.rollback_reason)
        self.assertEqual((effect.state, effect.propose), (State.ROLLBACK_PENDING, ActionKind.ROLLBACK))

    def test_16_a_control_hold_past_the_deadline_ends_in_the_existing_fail_safe(self):
        late = {CONTROL: 690.0, CANDIDATE: 690.0}
        result, decision, _ = gate(ABSOLUTE, {**HEALTHY, "error_rate": 0.9}, now=700.0, seen=late)
        self.assertEqual((decision, result.deadline_expired), ("HOLD", True))
        effect = st.apply_decision(State.CANARY_10, result.decision, deadline_expired=True,
                                   reason=result.rollback_reason)
        self.assertEqual(effect.state, State.ROLLBACK_PENDING)


class ScopeContractTests(unittest.TestCase):
    def test_a_relative_rule_needs_a_per_arm_rule_on_its_metric(self):
        doc = policy_doc("llm")
        doc["stages"]["CANARY_10"] = stage([r for r in stage_rules() if r["metric"] != "latency_p95_s"]
                                           + [rule("operational", "latency_p95_s", "ratio_to_control_max", 1.5)])
        with self.assertRaisesRegex(PolicyError, "valid control reference"):
            ExperimentDefinition.from_mapping(doc)

    def test_relative_derived_and_offline_rules_stay_candidate_scoped(self):
        for bad in (rule("operational", "error_rate", "delta_to_control_max", 0.02, scope="active_arms"),
                    rule("fallback", "derived:fallback_rate", "max", 0.2, scope="all_arms")):
            doc = policy_doc("llm")
            doc["stages"]["CANARY_10"] = stage(stage_rules(bad))
            with self.assertRaises(PolicyError):
                ExperimentDefinition.from_mapping(doc)
        doc = policy_doc("llm")
        doc["stages"]["OFFLINE_EVAL"]["rules"][0]["scope"] = "active_arms"
        with self.assertRaisesRegex(PolicyError, "OFFLINE_EVAL"):
            ExperimentDefinition.from_mapping(doc)

    def test_an_omitted_scope_keeps_the_policy_hash(self):
        doc = policy_doc("ml")
        explicit = policy_doc("ml")
        for body in explicit["stages"].values():
            for r in body["rules"]:
                r.setdefault("scope", "candidate")
        self.assertEqual(ExperimentDefinition.from_mapping(doc).policy_sha256,
                         ExperimentDefinition.from_mapping(explicit).policy_sha256)


if __name__ == "__main__":
    unittest.main()
