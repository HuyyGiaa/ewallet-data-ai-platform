"""AB-2.1: gate evaluator (offline artifacts and traffic windows), deterministic and offline.

Fixture thresholds come from tests/abtest/test_state_policy.py and are TEST-ONLY values.
"""

from __future__ import annotations

import math
import unittest

from ops.abtest import state as st
from ops.abtest.evaluate import (DERIVED_FALLBACK_RATE, OfflineArtifact, Sample, ServedCount, TrafficEvidence,
                                 candidate_successes, evaluate)
from ops.abtest.state import Decision, State, TerminalReason
from tests.abtest.test_state_policy import definition, policy_doc

NOW = 100_000.0
VERIFIED = NOW - 300   # min_duration 60 s and deadline 600 s in the fixture policy
SHA = "9" * 64


def codes(result, decision: Decision | None = None) -> set[str]:
    return {r.code for r in result.reasons if decision is None or r.decision is decision}


def metrics(kind: str = "ml", **overrides) -> dict:
    values = {"served_version_match": (1, 1), "error_rate": (0.01, 0.015), "latency_p95_s": (0.2, 0.25),
              "cpu_cores": (1.0, 1.2), "pii_leaks": (0, 0)}
    values.update(overrides)
    if kind == "ml":
        values.pop("pii_leaks", None)
    return {name: {"control": Sample(control, NOW - 10, f"prom://{name}/control"),
                   "candidate": Sample(candidate, NOW - 10, f"prom://{name}/candidate")}
            for name, (control, candidate) in values.items()}


def evidence(state: State = State.AB_50, *, new_units=None, served=None, kind: str = "ml", mismatches: int = 0,
             metric_values=None, usage=None, counts_at: float = NOW - 5, started: float = NOW - 3600) -> TrafficEvidence:
    weights = dict(zip(("control", "candidate"), st.STAGE_WEIGHTS[state]))
    if new_units is None:
        new_units = {arm: 10 * weight for arm, weight in weights.items()}   # exactly on split, ≥ 100 per positive arm
    if served is None:
        served = tuple(ServedCount("new", arm, arm, False, units * 3) for arm, units in new_units.items() if units)
        if weights["control"] == 0:   # VERIFY_100: the control still serves its sticky conversations (a reference)
            served += (ServedCount("sticky", "control", "control", False, 300),)
    if usage is None:
        usage = {"ml": {}, "llm": {"gpu_hours": Sample(1.0, NOW - 10, "billing://gpu")},
                 "agent": {"llm_tokens": Sample(1000, NOW - 10, "prom://tokens")}}[kind]
    return TrafficEvidence(started, counts_at, "prom://assignments", new_units, tuple(served), mismatches,
                           metric_values if metric_values is not None else metrics(kind), usage)


APPROVED_DATASET = "training-20261031-151638-ml2"
DEFAULT = object()


def artifact(name: str = "labelled_eval", *, labelled: bool = True, rows: int = 5565, arms=None, values=None,
             verified=DEFAULT, dataset=DEFAULT) -> OfflineArtifact:
    defn = definition("ml")
    arms = {"control": defn.control.sha256, "candidate": defn.candidate.sha256} if arms is None else arms
    return OfflineArtifact(name, f"gs://evidence/ab/{name}.json", SHA, SHA if verified is DEFAULT else verified,
                           labelled, rows, arms, APPROVED_DATASET if dataset is DEFAULT else dataset,
                           {"pr_auc": values or {"control": 0.8640, "candidate": 0.8698}})


class OfflineGateTests(unittest.TestCase):
    def run_offline(self, artifacts, kind: str = "ml"):
        return evaluate(definition(kind), State.OFFLINE_EVAL, verified_at=VERIFIED, now=NOW, artifacts=artifacts)

    def test_labelled_artifact_bound_to_both_arms_passes(self):
        result = self.run_offline({"labelled_eval": artifact()})
        self.assertIs(result.decision, Decision.PASS)
        self.assertEqual(result.policy_sha256, definition("ml").policy_sha256)
        self.assertIn(f"gs://evidence/ab/labelled_eval.json@sha256:{SHA}", result.reasons[0].refs)

    def test_missing_evidence_holds(self):
        cases = {"missing": ({}, "MISSING_ARTIFACT"),
                 "unlabelled": ({"labelled_eval": artifact(labelled=False)}, "UNLABELLED_ARTIFACT"),
                 "too few rows": ({"labelled_eval": artifact(rows=10)}, "INSUFFICIENT_SAMPLES"),
                 "not re-hashed": ({"labelled_eval": artifact(verified=None)}, "INTEGRITY_UNVERIFIED"),
                 "no arm identities": ({"labelled_eval": artifact(arms={})}, "MISSING_IDENTITY"),
                 "one arm identity": ({"labelled_eval": artifact(arms={"control": definition("ml").control.sha256})},
                                      "MISSING_IDENTITY"),
                 "no dataset": ({"labelled_eval": artifact(dataset=None)}, "MISSING_IDENTITY")}
        for label, (artifacts, code) in cases.items():
            with self.subTest(label):
                result = self.run_offline(artifacts)
                self.assertIs(result.decision, Decision.HOLD)
                self.assertIn(code, codes(result, Decision.HOLD))
                self.assertIsNone(result.rollback_reason)

    def test_evidence_about_something_else_fails_and_rejects_before_any_traffic(self):
        defn = definition("ml")
        swapped = {"control": defn.candidate.sha256, "candidate": defn.control.sha256}
        cases = {"other arm identities": (artifact(arms={"control": "x" * 64, "candidate": "y" * 64}),
                                          "ARM_IDENTITY_MISMATCH"),
                 "arms swapped": (artifact(arms=swapped), "ARM_IDENTITY_MISMATCH"),
                 "other dataset": (artifact(dataset="training-20260101"), "DATASET_MISMATCH"),
                 "bytes changed": (artifact(verified="8" * 64), "ARTIFACT_INTEGRITY_MISMATCH")}
        for label, (item, code) in cases.items():
            with self.subTest(label):
                result = self.run_offline({"labelled_eval": item})
                self.assertEqual((result.decision, result.rollback_reason), (Decision.FAIL, TerminalReason.HARD_FAIL))
                self.assertIn(code, codes(result, Decision.FAIL))
                effect = st.apply_decision(State.OFFLINE_EVAL, result.decision, reason=result.rollback_reason)
                self.assertEqual((effect.state, effect.propose), (State.REJECTED, None))   # nothing deployed

    def test_quality_regression_fails(self):
        result = self.run_offline({"labelled_eval": artifact(values={"control": 0.864, "candidate": 0.80})})
        self.assertEqual((result.decision, result.rollback_reason), (Decision.FAIL, TerminalReason.HARD_FAIL))
        self.assertIs(st.apply_decision(State.OFFLINE_EVAL, result.decision).state, State.REJECTED)

    def test_offline_hold_past_the_deadline_rejects_with_evidence_timeout(self):
        result = evaluate(definition("ml"), State.OFFLINE_EVAL, verified_at=NOW - 601, now=NOW, artifacts={})
        self.assertEqual((result.decision, result.deadline_expired, result.rollback_reason),
                         (Decision.HOLD, True, TerminalReason.EVIDENCE_TIMEOUT))
        effect = st.apply_decision(State.OFFLINE_EVAL, result.decision, deadline_expired=result.deadline_expired)
        self.assertEqual((effect.state, effect.reason), (State.REJECTED, TerminalReason.EVIDENCE_TIMEOUT))


class TrafficGateTests(unittest.TestCase):
    def gate(self, state: State, ev: TrafficEvidence, kind: str = "ml", verified_at: float = VERIFIED):
        return evaluate(definition(kind), state, verified_at=verified_at, now=NOW, traffic=ev)

    def test_healthy_windows_pass_in_every_traffic_stage(self):
        for kind in ("ml", "llm", "agent"):
            for state in (State.CANARY_10, State.AB_50, State.VERIFY_100):
                with self.subTest(kind=kind, stage=state.value):
                    result = self.gate(state, evidence(state, kind=kind), kind)
                    self.assertIs(result.decision, Decision.PASS, [r for r in result.reasons if r.decision != Decision.PASS])

    def test_a_degraded_control_never_lets_a_relative_rule_pass(self):
        for kind in ("ml", "llm", "agent"):          # the AB-2 default: error delta 0.02 + per-arm error max 0.1
            with self.subTest(kind=kind):
                ev = evidence(kind=kind, metric_values=metrics(kind, error_rate=(1.0, 0.05)))
                result = self.gate(State.AB_50, ev, kind)
                self.assertIs(result.decision, Decision.HOLD)
                self.assertTrue({"CONTROL_UNHEALTHY", "CONTROL_REFERENCE_INVALID"} <= codes(result))

    def test_sample_floor_counts_independent_units_not_requests(self):
        few_units = {"control": 90, "candidate": 10}   # floor is 50 per positive arm
        heavy = (ServedCount("new", "control", "control", False, 90_000),
                 ServedCount("new", "candidate", "candidate", False, 10_000))
        result = self.gate(State.CANARY_10, evidence(State.CANARY_10, new_units=few_units, served=heavy))
        self.assertIs(result.decision, Decision.HOLD)
        self.assertIn("INSUFFICIENT_SAMPLES", codes(result, Decision.HOLD))
        self.assertFalse({"SPLIT_OK", "SPLIT_OUT_OF_TOLERANCE"} & codes(result))   # no split test below the floor

    def test_stale_pre_window_or_missing_telemetry_holds(self):
        cases = {
            "stale counts": evidence(counts_at=NOW - 500),
            "stale metric": evidence(metric_values={**metrics(), "error_rate": {
                "control": Sample(0.01, NOW - 500, "prom"), "candidate": Sample(0.01, NOW - 500, "prom")}}),
            "pre-switch sample": evidence(metric_values={**metrics(), "error_rate": {
                "control": Sample(0.01, VERIFIED - 1, "prom"), "candidate": Sample(0.01, VERIFIED - 1, "prom")}}),
            "missing metric": evidence(metric_values={k: v for k, v in metrics().items() if k != "error_rate"}),
            "non-finite": evidence(metric_values={**metrics(), "error_rate": {
                "control": Sample(0.01, NOW - 10, "prom"), "candidate": Sample(math.nan, NOW - 10, "prom")}}),
        }
        for label, ev in cases.items():
            with self.subTest(label):
                self.assertIs(self.gate(State.AB_50, ev).decision, Decision.HOLD)
        early = self.gate(State.AB_50, evidence(), verified_at=NOW - 30)
        self.assertIn("WINDOW_TOO_SHORT", codes(early, Decision.HOLD))

    def test_hold_past_the_deadline_requests_a_rollback_for_evidence_timeout(self):
        ev = evidence(new_units={"control": 60, "candidate": 0})
        result = self.gate(State.AB_50, ev, verified_at=NOW - 700)
        self.assertEqual((result.decision, result.deadline_expired, result.rollback_reason),
                         (Decision.HOLD, True, TerminalReason.EVIDENCE_TIMEOUT))
        effect = st.apply_decision(State.AB_50, result.decision, deadline_expired=True)
        self.assertEqual((effect.state, effect.reason, effect.propose),
                         (State.ROLLBACK_PENDING, TerminalReason.EVIDENCE_TIMEOUT, st.ActionKind.ROLLBACK))

    def test_verify_100_accepts_old_sticky_control_conversations(self):
        served = (ServedCount("new", "candidate", "candidate", False, 900),
                  ServedCount("sticky", "control", "control", False, 400))   # conversations from AB_50
        result = self.gate(State.VERIFY_100, evidence(State.VERIFY_100, new_units={"control": 0, "candidate": 300},
                                                      served=served))
        self.assertIs(result.decision, Decision.PASS)
        self.assertFalse({"SPLIT_OK", "SPLIT_OUT_OF_TOLERANCE"} & codes(result))   # 0 % arm: no chi-square

    def test_new_control_assignments_in_verify_100_fail_without_a_zero_expectation_statistic(self):
        result = self.gate(State.VERIFY_100, evidence(State.VERIFY_100, new_units={"control": 3, "candidate": 300}))
        self.assertIs(result.decision, Decision.FAIL)
        self.assertIn("ZERO_WEIGHT_LEAK", codes(result, Decision.FAIL))
        self.assertFalse({"SPLIT_OK", "SPLIT_OUT_OF_TOLERANCE"} & codes(result))

    def test_candidate_leak_while_prepared_fails(self):
        result = self.gate(State.PREPARED, evidence(State.PREPARED, new_units={"control": 200, "candidate": 1}))
        self.assertIn("ZERO_WEIGHT_LEAK", codes(result, Decision.FAIL))

    def test_fallback_is_attributed_separately_and_never_a_candidate_success(self):
        served = (ServedCount("new", "control", "control", False, 300),
                  ServedCount("new", "candidate", "candidate", False, 280),
                  ServedCount("new", "candidate", "control", True, 20))
        ev = evidence(served=served)
        self.assertEqual(candidate_successes(ev), 280)
        result = self.gate(State.AB_50, ev)   # 20 / 300 = 6.7 % > the 5 % fixture bound
        violated = [r for r in result.reasons if r.code == "RULE_VIOLATED"]
        self.assertTrue(any(DERIVED_FALLBACK_RATE in r.detail for r in violated))
        self.assertIs(result.decision, Decision.FAIL)
        self.assertNotIn("MISATTRIBUTED", codes(result))   # a recorded fallback is not misattribution

    def test_attribution_violations_fail(self):
        cases = {
            "served by the other arm": (ServedCount("new", "candidate", "control", False, 5), "MISATTRIBUTED"),
            "fallback to the candidate": (ServedCount("new", "control", "candidate", True, 5),
                                          "FALLBACK_NOT_TO_CONTROL"),
        }
        for label, (count, code) in cases.items():
            with self.subTest(label):
                ev = evidence(served=(ServedCount("new", "control", "control", False, 300),
                                      ServedCount("new", "candidate", "candidate", False, 300), count))
                self.assertIn(code, codes(self.gate(State.AB_50, ev), Decision.FAIL))
        self.assertIn("VERSION_MISMATCH", codes(self.gate(State.AB_50, evidence(mismatches=2)), Decision.FAIL))
        skewed = self.gate(State.AB_50, evidence(new_units={"control": 300, "candidate": 100}))
        self.assertIn("SPLIT_OUT_OF_TOLERANCE", codes(skewed, Decision.FAIL))

    def test_operational_and_safety_rules(self):
        worse = self.gate(State.AB_50, evidence(metric_values=metrics(error_rate=(0.01, 0.05))))
        self.assertEqual((worse.decision, worse.rollback_reason), (Decision.FAIL, TerminalReason.HARD_FAIL))
        slow = self.gate(State.AB_50, evidence(metric_values=metrics(latency_p95_s=(0.2, 0.5))))
        self.assertIs(slow.decision, Decision.HOLD)   # the fixture marks latency as HOLD on violation
        leak = self.gate(State.AB_50, evidence(kind="agent", metric_values=metrics("agent", pii_leaks=(0, 1))), "agent")
        self.assertIs(leak.decision, Decision.FAIL)

    def test_resource_and_cost_guardrails(self):
        cpu = self.gate(State.AB_50, evidence(metric_values=metrics(cpu_cores=(1.0, 3.0))))
        self.assertIs(cpu.decision, Decision.FAIL)
        over = evidence(kind="llm", usage={"gpu_hours": Sample(3.5, NOW - 10, "billing://gpu")})
        result = self.gate(State.AB_50, over, "llm")
        self.assertEqual((result.decision, result.rollback_reason), (Decision.FAIL, TerminalReason.BUDGET_EXHAUSTED))
        missing = self.gate(State.AB_50, evidence(kind="llm", usage={}), "llm")
        self.assertIn("MISSING_USAGE", codes(missing, Decision.HOLD))
        too_long = self.gate(State.AB_50, evidence(started=NOW - 90_000))
        self.assertEqual(too_long.rollback_reason, TerminalReason.BUDGET_EXHAUSTED)

    def test_pending_promotion_is_monitored_with_verify_rules_and_the_approval_deadline(self):
        ev = evidence(State.PROMOTION_PENDING_APPROVAL)
        within = self.gate(State.PROMOTION_PENDING_APPROVAL, ev, verified_at=NOW - 700)   # past 600 s, within 3600 s
        self.assertEqual((within.decision, within.deadline_expired), (Decision.PASS, False))
        late = self.gate(State.PROMOTION_PENDING_APPROVAL, ev, verified_at=NOW - 3601)
        self.assertEqual((late.decision, late.deadline_expired, late.rollback_reason),
                         (Decision.PASS, True, TerminalReason.APPROVAL_TIMEOUT))   # a PASS never promotes by default
        effect = st.apply_decision(State.PROMOTION_PENDING_APPROVAL, late.decision, deadline_expired=True)
        self.assertEqual(effect.reason, TerminalReason.APPROVAL_TIMEOUT)

    def test_thresholds_come_only_from_the_approved_policy(self):
        doc = policy_doc("ml")
        defn = definition("ml")
        doc["stages"]["AB_50"]["rules"][2]["bound"] = 1.0   # editing the source after parsing changes nothing
        worse = evaluate(defn, State.AB_50, verified_at=VERIFIED, now=NOW,
                         traffic=evidence(metric_values=metrics(error_rate=(0.01, 0.05))))
        self.assertIs(worse.decision, Decision.FAIL)
        self.assertEqual(worse.policy_sha256, defn.policy_sha256)


if __name__ == "__main__":
    unittest.main()
