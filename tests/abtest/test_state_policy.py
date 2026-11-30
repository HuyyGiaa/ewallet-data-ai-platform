"""AB-2.1: lifecycle state machine and typed experiment policy (pure Python, no external service).

Every number in ``policy_doc`` is a TEST-ONLY fixture value. ops/abtest has no numeric defaults; the
owner sets the real thresholds, floors, windows and budgets per experiment.
"""

from __future__ import annotations

import copy
from dataclasses import FrozenInstanceError
import unittest

from ops.abtest import state as st
from ops.abtest.policy import ExperimentDefinition, Kind, PolicyApproval, PolicyError, require_policy_approval
from ops.abtest.state import (ActionIntent, ActionKind, Approval, ApprovalMode, Decision, GuardContext, Outcome,
                              RollbackPath, RollbackPathKind, State, TerminalReason, TransitionError)

GIT_SHA = "1be81cdb3e472165b7673c9524d843d3dfbe432d"


def _digest(char: str) -> str:
    return f"asia-southeast1-docker.pkg.dev/p/r/img@sha256:{char * 64}"


ARMS = {
    "ml": {"control": {"mlflow_model": "fraud-detector", "mlflow_version": "1", "run_id": "fd639926",
                       "image_digest": _digest("a"), "dataset_ref": "training-20261031-151638-ml2"},
           "candidate": {"mlflow_model": "fraud-detector", "mlflow_version": "2", "run_id": "c7v2",
                         "image_digest": _digest("b"), "dataset_ref": "training-20261031-151638-ml2"}},
    "llm": {"control": {"model_repo": "Qwen/Qwen3-0.6B", "model_revision": "c1899de289a04d12100db370d81485cdf75e47ca",
                        "served_name": "ewallet-fraud-llm-v1", "image_digest": _digest("c"), "accelerator": "cpu"},
            "candidate": {"model_repo": "Qwen/Qwen3-8B", "model_revision": "0" * 40,
                          "served_name": "ewallet-fraud-llm-8b", "image_digest": _digest("d"),
                          "accelerator": "nvidia-l4"}},
    "agent": {"control": {"model": "ewallet-fraud-llm", "modelconfig": "ewallet-global-llm@generation-1",
                          "prompt_key": "fraud-coordinator-intake/v2", "prompt_sha256": "cbb0c51b" + "0" * 56,
                          "tool_contract_sha256": "e" * 64, "sampling": {"temperature": 0, "max_tokens": 384}},
              "candidate": {"model": "ewallet-fraud-llm", "modelconfig": "ewallet-global-llm@generation-1",
                            "prompt_key": "fraud-coordinator-intake/v2", "prompt_sha256": "cbb0c51b" + "0" * 56,
                            "tool_contract_sha256": "e" * 64, "sampling": {"temperature": 0.3, "max_tokens": 384}}},
}


def rule(category: str, metric: str, comparator: str, bound: float, on_violation: str = "FAIL",
         scope: str | None = None) -> dict:
    return {"category": category, "metric": metric, "comparator": comparator, "bound": bound,
            "on_violation": on_violation, **({"scope": scope} if scope else {})}


def stage(rules: list[dict], floor: int = 50) -> dict:
    return {"min_duration_s": 60, "deadline_s": 600, "freshness_max_s": 120, "min_independent_samples": floor,
            "rules": rules}


def traffic_rules(kind: str) -> list[dict]:
    rules = [rule("attribution", "served_version_match", "min", 1),
             rule("fallback", "derived:fallback_rate", "max", 0.05),
             rule("operational", "error_rate", "delta_to_control_max", 0.02),
             rule("operational", "error_rate", "max", 0.1, scope="active_arms"),
             rule("operational", "latency_p95_s", "ratio_to_control_max", 1.5, "HOLD"),
             rule("operational", "latency_p95_s", "max", 2.0, "HOLD", scope="active_arms"),
             rule("resource_cost", "cpu_cores", "max", 2.0)]
    if kind != "ml":
        rules.append(rule("safety", "pii_leaks", "max", 0))
    return rules


def policy_doc(kind: str = "ml") -> dict:
    offline = [rule("offline_quality", "labelled_eval.pr_auc", "delta_to_control_min", -0.01)]
    if kind != "ml":
        offline.append(rule("safety", "safety_suite.pii_leaks", "max", 0))
    limits = {"ml": {}, "llm": {"gpu_hours": 3.0}, "agent": {"llm_tokens": 400000}}[kind]
    return {
        "experiment_id": f"ab-{kind}-fraud", "revision": 1, "kind": kind,
        "unit": "user_id" if kind == "ml" else "context_id", "cohort_salt": "ab2-test-salt",
        "source_git_sha": GIT_SHA, "comparison": "deployment_configuration" if kind == "llm" else "single_change",
        "created_by": "registrar@test", "arms": copy.deepcopy(ARMS[kind]),
        "stages": {"OFFLINE_EVAL": stage(offline, floor=100),
                   "PREPARED": stage([rule("attribution", "served_version_match", "min", 1)]),
                   "CANARY_10": stage(traffic_rules(kind)), "AB_50": stage(traffic_rules(kind)),
                   "VERIFY_100": stage(traffic_rules(kind))},
        "budget": {"max_total_duration_s": 86400, "limits": limits},
        "approval_deadline_s": 3600, "envelope": [],
    }


def definition(kind: str = "ml", **changes) -> ExperimentDefinition:
    return ExperimentDefinition.from_mapping({**policy_doc(kind), **changes})


def intent(state: State, kind: ActionKind, target: State, version: int = 3, **extra) -> ActionIntent:
    return ActionIntent("ab-ml-fraud.r1", kind, state, target, version, {"configmap": "rv-41"},
                        {"weights": list(st.STAGE_WEIGHTS.get(target, (100, 0)))}, **extra)


VERIFIED_PATH = RollbackPath(RollbackPathKind.OPERATOR_HANDOFF, "gs://evidence/rollback-acceptance.json", True)


def ctx(state: State, **changes) -> GuardContext:
    base = {"state": state, "experiment_version": 3, "baseline_snapshot_sha256": "f" * 64,
            "rollback_path": VERIFIED_PATH}
    return GuardContext(**{**base, **changes})


class LifecycleTests(unittest.TestCase):
    def test_full_path_advances_only_on_verified_actions(self):
        state = st.approve_policy(State.REGISTERED).state
        self.assertIs(state, State.OFFLINE_EVAL)
        for current, target in ((State.OFFLINE_EVAL, State.PREPARED), (State.PREPARED, State.CANARY_10),
                                (State.CANARY_10, State.AB_50), (State.AB_50, State.VERIFY_100)):
            effect = st.apply_decision(current, Decision.PASS)
            self.assertIs(effect.state, current, "a PASS alone never moves the runtime stage")
            action = intent(current, effect.propose, target)
            st.check_proposal(action, ctx(current))
            self.assertIs(st.apply_outcome(current, action, Outcome.VERIFIED).state, target)
        self.assertIs(st.apply_decision(State.VERIFY_100, Decision.PASS).state, State.PROMOTION_PENDING_APPROVAL)
        pending = st.apply_decision(State.PROMOTION_PENDING_APPROVAL, Decision.PASS)
        self.assertEqual((pending.state, pending.propose), (State.PROMOTION_PENDING_APPROVAL, None))
        promote = intent(State.PROMOTION_PENDING_APPROVAL, ActionKind.PROMOTE, State.PROMOTED_AND_VERIFIED)
        st.check_proposal(promote, ctx(State.PROMOTION_PENDING_APPROVAL))
        st.check_execution(promote, Approval("owner@test", ApprovalMode.OWNER, "jenkins#42"),
                           ctx(State.PROMOTION_PENDING_APPROVAL), proposed_by="controller")
        self.assertIs(st.apply_outcome(State.PROMOTION_PENDING_APPROVAL, promote, Outcome.VERIFIED).state,
                      State.PROMOTED_AND_VERIFIED)

    def test_not_applied_keeps_the_stage(self):
        action = intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50)
        self.assertIs(st.apply_outcome(State.CANARY_10, action, Outcome.NOT_APPLIED).state, State.CANARY_10)

    def test_invalid_transitions_and_proposals_are_refused(self):
        with self.assertRaises(TransitionError):
            st.require_transition(State.CANARY_10, State.PROMOTED_AND_VERIFIED)
        for backwards in ((State.VERIFY_100, State.AB_50), (State.AB_50, State.CANARY_10),
                          (State.ROLLED_BACK, State.CANARY_10), (State.REJECTED, State.OFFLINE_EVAL)):
            self.assertNotIn(backwards, st.ALLOWED)
        cases = {
            "skips a stage": (intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.VERIFY_100), ctx(State.CANARY_10)),
            "promote early": (intent(State.AB_50, ActionKind.PROMOTE, State.PROMOTED_AND_VERIFIED), ctx(State.AB_50)),
            "wrong from state": (intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50), ctx(State.AB_50)),
            "stale version": (intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50, version=2),
                              ctx(State.CANARY_10)),
            "open action": (intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50),
                            ctx(State.CANARY_10, open_action=True)),
            "restore before promotion": (intent(State.VERIFY_100, ActionKind.RESTORE, State.RESTORED_AFTER_ACCEPTANCE),
                                         ctx(State.VERIFY_100)),
        }
        for label, (action, guard) in cases.items():
            with self.subTest(label), self.assertRaises(TransitionError):
                st.check_proposal(action, guard)

    def test_fail_in_each_traffic_stage_rolls_back_directly_to_the_baseline(self):
        for current in (State.CANARY_10, State.AB_50, State.VERIFY_100):
            with self.subTest(current.value):
                effect = st.apply_decision(current, Decision.FAIL)
                self.assertEqual((effect.state, effect.reason, effect.propose),
                                 (State.ROLLBACK_PENDING, TerminalReason.HARD_FAIL, ActionKind.ROLLBACK))
                rollback = intent(State.ROLLBACK_PENDING, ActionKind.ROLLBACK, State.ROLLED_BACK,
                                  reason=TerminalReason.HARD_FAIL)
                st.check_proposal(rollback, ctx(State.ROLLBACK_PENDING))
                done = st.apply_outcome(State.ROLLBACK_PENDING, rollback, Outcome.VERIFIED)
                self.assertEqual((done.state, done.reason), (State.ROLLED_BACK, TerminalReason.HARD_FAIL))
        self.assertIs(st.apply_decision(State.OFFLINE_EVAL, Decision.FAIL).state, State.REJECTED)

    def test_rollback_outcomes_never_claim_success_without_readback(self):
        rollback = intent(State.ROLLBACK_PENDING, ActionKind.ROLLBACK, State.ROLLED_BACK)
        self.assertIs(st.apply_outcome(State.ROLLBACK_PENDING, rollback, Outcome.FAILED_APPLIED).state,
                      State.ROLLBACK_FAILED)
        again = st.apply_outcome(State.ROLLBACK_PENDING, rollback, Outcome.NOT_APPLIED)
        self.assertEqual((again.state, again.propose), (State.ROLLBACK_PENDING, ActionKind.ROLLBACK))
        self.assertIs(st.apply_outcome(State.ROLLBACK_PENDING, rollback, Outcome.UNKNOWN).state,
                      State.RECONCILE_REQUIRED)

    def test_hold_never_moves_and_times_out_into_a_rollback(self):
        prepared = st.apply_decision(State.PREPARED, Decision.HOLD, deadline_expired=True)
        self.assertEqual((prepared.state, prepared.reason, prepared.propose),
                         (State.REJECTED, TerminalReason.EVIDENCE_TIMEOUT, ActionKind.CLEANUP))
        for current in (State.CANARY_10, State.AB_50, State.VERIFY_100):
            self.assertEqual(st.apply_decision(current, Decision.HOLD), st.Effect(current))
            timed_out = st.apply_decision(current, Decision.HOLD, deadline_expired=True)
            self.assertEqual((timed_out.state, timed_out.reason),
                             (State.ROLLBACK_PENDING, TerminalReason.EVIDENCE_TIMEOUT))
        self.assertEqual(st.apply_decision(State.OFFLINE_EVAL, Decision.HOLD, deadline_expired=True).state,
                         State.REJECTED)

    def test_pending_promotion_is_bounded_and_never_promoted_by_default(self):
        expired = st.apply_decision(State.PROMOTION_PENDING_APPROVAL, Decision.PASS, deadline_expired=True)
        self.assertEqual((expired.state, expired.reason, expired.propose),
                         (State.ROLLBACK_PENDING, TerminalReason.APPROVAL_TIMEOUT, ActionKind.ROLLBACK))
        failed = st.apply_decision(State.PROMOTION_PENDING_APPROVAL, Decision.FAIL, deadline_expired=True)
        self.assertEqual(failed.reason, TerminalReason.HARD_FAIL)
        rejected = st.owner_reject_promotion(State.PROMOTION_PENDING_APPROVAL)
        self.assertEqual((rejected.state, rejected.reason), (State.ROLLBACK_PENDING, TerminalReason.OWNER_REJECTED))

    def test_promotion_and_restore_require_an_explicit_owner_approval(self):
        promote = intent(State.PROMOTION_PENDING_APPROVAL, ActionKind.PROMOTE, State.PROMOTED_AND_VERIFIED)
        guard = ctx(State.PROMOTION_PENDING_APPROVAL, envelope=frozenset(st.AUTOMATABLE), executor_accepted=True)
        for label, approval in {"none": None,
                                "envelope": Approval("auto", ApprovalMode.ENVELOPE, "policy"),
                                "self-approved": Approval("controller", ApprovalMode.OWNER, "x")}.items():
            with self.subTest(label), self.assertRaises(TransitionError):
                st.check_execution(promote, approval, guard, proposed_by="controller")

    def test_automatic_envelope_needs_an_accepted_executor(self):
        action = intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50)
        envelope = Approval("envelope", ApprovalMode.ENVELOPE, "policy-sha")
        with self.assertRaises(TransitionError):
            st.check_execution(action, envelope, ctx(State.CANARY_10, envelope=frozenset({ActionKind.SET_WEIGHTS})),
                               proposed_by="controller")
        st.check_execution(action, envelope, ctx(State.CANARY_10, envelope=frozenset({ActionKind.SET_WEIGHTS}),
                                                 executor_accepted=True), proposed_by="controller")

    def test_intentional_restore_is_not_an_emergency_rollback(self):
        restore = intent(State.PROMOTED_AND_VERIFIED, ActionKind.RESTORE, State.RESTORED_AFTER_ACCEPTANCE)
        st.check_proposal(restore, ctx(State.PROMOTED_AND_VERIFIED))
        outcomes = {Outcome.VERIFIED: State.RESTORED_AFTER_ACCEPTANCE, Outcome.NOT_APPLIED: State.PROMOTED_AND_VERIFIED,
                    Outcome.FAILED_APPLIED: State.RESTORE_FAILED, Outcome.UNKNOWN: State.RECONCILE_REQUIRED}
        for outcome, expected in outcomes.items():
            effect = st.apply_outcome(State.PROMOTED_AND_VERIFIED, restore, outcome)
            self.assertIs(effect.state, expected, outcome.value)
            self.assertIsNone(effect.reason)   # restore is planned: no failure reason
        self.assertIsNot(st.apply_outcome(State.PROMOTED_AND_VERIFIED, restore, Outcome.FAILED_APPLIED).state,
                         State.ROLLBACK_FAILED)

    def test_unknown_outcome_is_reconciled_never_assumed_not_applied(self):
        action = intent(State.AB_50, ActionKind.SET_WEIGHTS, State.VERIFY_100)
        unknown = st.apply_outcome(State.AB_50, action, Outcome.UNKNOWN)
        self.assertIs(unknown.state, State.RECONCILE_REQUIRED)
        self.assertIsNone(unknown.propose)   # no blind retry
        self.assertIs(st.reconcile(State.RECONCILE_REQUIRED, State.AB_50, action, Outcome.UNKNOWN).state,
                      State.RECONCILE_REQUIRED)
        self.assertIs(st.reconcile(State.RECONCILE_REQUIRED, State.AB_50, action, Outcome.VERIFIED).state,
                      State.VERIFY_100)
        self.assertIs(st.reconcile(State.RECONCILE_REQUIRED, State.AB_50, action, Outcome.NOT_APPLIED).state,
                      State.AB_50)
        with self.assertRaises(TransitionError):
            st.check_proposal(intent(State.RECONCILE_REQUIRED, ActionKind.SET_WEIGHTS, State.VERIFY_100),
                              ctx(State.RECONCILE_REQUIRED))

    def test_first_mutation_needs_a_baseline_and_first_exposure_a_verified_rollback_path(self):
        prepare = intent(State.OFFLINE_EVAL, ActionKind.PREPARE, State.PREPARED)
        with self.assertRaisesRegex(TransitionError, "baseline snapshot"):
            st.check_proposal(prepare, ctx(State.OFFLINE_EVAL, baseline_snapshot_sha256=None))
        canary = intent(State.PREPARED, ActionKind.SET_WEIGHTS, State.CANARY_10)
        for path in (None, RollbackPath(RollbackPathKind.AUTOMATED_EXECUTOR, "ref", False)):
            with self.assertRaisesRegex(TransitionError, "rollback execution path"):
                st.check_proposal(canary, ctx(State.PREPARED, rollback_path=path))
        for kind in RollbackPathKind:
            st.check_proposal(canary, ctx(State.PREPARED, rollback_path=RollbackPath(kind, "evidence", True)))

    def test_unexposed_candidate_is_rejected_and_cleaned_up_not_rolled_back(self):
        failed = st.apply_decision(State.PREPARED, Decision.FAIL)
        self.assertEqual((failed.state, failed.reason, failed.propose),
                         (State.REJECTED, TerminalReason.HARD_FAIL, ActionKind.CLEANUP))
        prepare = intent(State.OFFLINE_EVAL, ActionKind.PREPARE, State.PREPARED)
        half = st.apply_outcome(State.OFFLINE_EVAL, prepare, Outcome.FAILED_APPLIED, exposure=st.Exposure.NOT_EXPOSED)
        self.assertEqual((half.state, half.propose), (State.REJECTED, ActionKind.CLEANUP))
        aborted = st.operator_abort(State.PREPARED)
        self.assertEqual((aborted.state, aborted.reason, aborted.propose),
                         (State.REJECTED, TerminalReason.OPERATOR_ABORT, ActionKind.CLEANUP))
        # Changing weights may have exposed traffic: that failure is an emergency rollback, never a cleanup.
        canary = intent(State.PREPARED, ActionKind.SET_WEIGHTS, State.CANARY_10)
        self.assertEqual(st.apply_outcome(State.PREPARED, canary, Outcome.FAILED_APPLIED).propose,
                         ActionKind.ROLLBACK)
        for exposed in (State.CANARY_10, State.AB_50, State.VERIFY_100, State.PROMOTION_PENDING_APPROVAL):
            self.assertEqual(st.apply_decision(exposed, Decision.FAIL).propose, ActionKind.ROLLBACK)

    def test_failed_prepare_follows_the_measured_exposure(self):
        prepare = intent(State.OFFLINE_EVAL, ActionKind.PREPARE, State.PREPARED)
        expected = {st.Exposure.NOT_DEPLOYED: (State.REJECTED, None),
                    st.Exposure.NOT_EXPOSED: (State.REJECTED, ActionKind.CLEANUP),
                    st.Exposure.EXPOSED: (State.ROLLBACK_PENDING, ActionKind.ROLLBACK),
                    st.Exposure.UNKNOWN: (State.RECONCILE_REQUIRED, None)}
        for exposure, (state, propose) in expected.items():
            effect = st.apply_outcome(State.OFFLINE_EVAL, prepare, Outcome.FAILED_APPLIED, exposure=exposure)
            self.assertEqual((effect.state, effect.propose, effect.reason), (state, propose, TerminalReason.HARD_FAIL),
                             exposure.value)
            st.require_transition(State.OFFLINE_EVAL, effect.state)
        with self.assertRaisesRegex(TransitionError, "measured candidate exposure"):
            st.apply_outcome(State.OFFLINE_EVAL, prepare, Outcome.FAILED_APPLIED)   # never guessed
        # The normal path and an UNKNOWN outcome do not depend on exposure.
        self.assertIs(st.apply_outcome(State.OFFLINE_EVAL, prepare, Outcome.VERIFIED).state, State.PREPARED)
        self.assertIs(st.apply_outcome(State.OFFLINE_EVAL, prepare, Outcome.UNKNOWN).state, State.RECONCILE_REQUIRED)
        reconciled = st.reconcile(State.RECONCILE_REQUIRED, State.OFFLINE_EVAL, prepare, Outcome.FAILED_APPLIED,
                                  exposure=st.Exposure.EXPOSED)
        self.assertEqual((reconciled.state, reconciled.propose), (State.ROLLBACK_PENDING, ActionKind.ROLLBACK))
        self.assertIn((State.OFFLINE_EVAL, State.ROLLBACK_PENDING), st.ALLOWED)
        self.assertNotIn((State.REJECTED, State.ROLLBACK_PENDING), st.ALLOWED)

    def test_cleanup_proposals_are_guarded(self):
        cleanup = intent(State.REJECTED, ActionKind.CLEANUP, State.REJECTED, reason=TerminalReason.HARD_FAIL)
        st.check_proposal(cleanup, ctx(State.REJECTED, candidate_deployed=True))
        cases = {
            "nothing deployed": (cleanup, ctx(State.REJECTED)),
            "candidate served traffic": (cleanup, ctx(State.REJECTED, candidate_deployed=True,
                                                      candidate_ever_exposed=True)),
            "while prepared": (intent(State.PREPARED, ActionKind.CLEANUP, State.REJECTED),
                               ctx(State.PREPARED, candidate_deployed=True)),
            "while serving": (intent(State.CANARY_10, ActionKind.CLEANUP, State.REJECTED),
                              ctx(State.CANARY_10, candidate_deployed=True)),
            "instead of rollback": (intent(State.ROLLBACK_PENDING, ActionKind.CLEANUP, State.REJECTED),
                                    ctx(State.ROLLBACK_PENDING, candidate_deployed=True)),
            "after promotion": (intent(State.PROMOTED_AND_VERIFIED, ActionKind.CLEANUP, State.REJECTED),
                                ctx(State.PROMOTED_AND_VERIFIED, candidate_deployed=True)),
            "other target": (intent(State.REJECTED, ActionKind.CLEANUP, State.ROLLED_BACK),
                             ctx(State.REJECTED, candidate_deployed=True)),
            "another open action": (cleanup, ctx(State.REJECTED, candidate_deployed=True, open_action=True)),
        }
        for label, (action, guard) in cases.items():
            with self.subTest(label), self.assertRaises(TransitionError):
                st.check_proposal(action, guard)
        with self.assertRaises(TransitionError):   # never inside the automatic envelope
            st.check_execution(cleanup, Approval("auto", ApprovalMode.ENVELOPE, "policy"),
                               ctx(State.REJECTED, envelope=frozenset(st.AUTOMATABLE), executor_accepted=True),
                               proposed_by="controller")
        st.check_execution(cleanup, Approval("owner@test", ApprovalMode.OWNER, "ticket-7"), ctx(State.REJECTED),
                           proposed_by="controller")

    def test_cleanup_outcomes_keep_the_rejection_or_stop_for_reconciliation(self):
        cleanup = intent(State.REJECTED, ActionKind.CLEANUP, State.REJECTED, reason=TerminalReason.HARD_FAIL)
        expected = {Outcome.VERIFIED: (State.REJECTED, None), Outcome.NOT_APPLIED: (State.REJECTED, ActionKind.CLEANUP),
                    Outcome.FAILED_APPLIED: (State.RECONCILE_REQUIRED, None),
                    Outcome.UNKNOWN: (State.RECONCILE_REQUIRED, None)}
        for outcome, (state, propose) in expected.items():
            effect = st.apply_outcome(State.REJECTED, cleanup, outcome)
            self.assertEqual((effect.state, effect.propose, effect.reason), (state, propose, TerminalReason.HARD_FAIL),
                             outcome.value)
        self.assertIs(st.reconcile(State.RECONCILE_REQUIRED, State.REJECTED, cleanup, Outcome.VERIFIED).state,
                      State.REJECTED)
        self.assertNotIn((State.REJECTED, State.ROLLBACK_PENDING), st.ALLOWED)

    def test_withdraw_only_before_claim_and_intents_are_immutable(self):
        self.assertTrue(st.may_withdraw(claimed=False))
        self.assertFalse(st.may_withdraw(claimed=True))
        action = intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50)
        self.assertEqual(action.idempotency_key, intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50).idempotency_key)
        self.assertNotEqual(action.idempotency_key,
                            intent(State.CANARY_10, ActionKind.SET_WEIGHTS, State.AB_50, version=4).idempotency_key)
        with self.assertRaises(FrozenInstanceError):
            action.kind = ActionKind.PROMOTE  # type: ignore[misc]
        with self.assertRaises(TypeError):
            action.target_runtime["weights"] = [0, 100]  # type: ignore[index]

    def test_stage_split_reuses_the_runtime_assignment_rules(self):
        verify = st.stage_split("ab-ml-fraud.r1", "salt", State.VERIFY_100)
        self.assertTrue(all(verify.assign(f"user-{i}").name == "candidate" for i in range(200)))
        prepared = st.stage_split("ab-ml-fraud.r1", "salt", State.PREPARED)
        self.assertTrue(all(prepared.assign(f"user-{i}").name == "control" for i in range(200)))
        canary = st.stage_split("ab-ml-fraud.r1", "salt", State.CANARY_10)
        ab = st.stage_split("ab-ml-fraud.r1", "salt", State.AB_50)
        moved = [f"u{i}" for i in range(2000) if canary.assign(f"u{i}").name == "candidate"]
        self.assertTrue(all(ab.assign(key).name == "candidate" for key in moved))   # the candidate set only grows


class PolicyTests(unittest.TestCase):
    def test_each_kind_parses_and_hashes_deterministically(self):
        for kind in ("ml", "llm", "agent"):
            with self.subTest(kind):
                first, second = definition(kind), definition(kind)
                self.assertIs(first.kind, Kind(kind))
                self.assertEqual(first.policy_sha256, second.policy_sha256)
                changed = policy_doc(kind)
                changed["stages"]["AB_50"]["rules"][2]["bound"] = 0.03
                self.assertNotEqual(ExperimentDefinition.from_mapping(changed).policy_sha256, first.policy_sha256)

    def test_missing_or_implicit_numbers_are_rejected(self):
        def without(path: list, value=KeyError):
            doc = policy_doc("ml")
            target = doc
            for key in path[:-1]:
                target = target[key]
            if value is KeyError:
                del target[path[-1]]
            else:
                target[path[-1]] = value
            return doc

        cases = {
            "rule bound": without(["stages", "CANARY_10", "rules", 0, "bound"]),
            "sample floor": without(["stages", "AB_50", "min_independent_samples"]),
            "freshness": without(["stages", "VERIFY_100", "freshness_max_s"]),
            "bool floor": without(["stages", "AB_50", "min_independent_samples"], True),
            "null bound": without(["stages", "AB_50", "rules", 0, "bound"], None),
            "nan bound": without(["stages", "AB_50", "rules", 0, "bound"], float("nan")),
            "zero deadline": without(["stages", "AB_50", "deadline_s"], 0),
            "approval deadline": without(["approval_deadline_s"]),
            "budget": without(["budget"]),
            "missing stage": without(["stages", "VERIFY_100"]),
            "unknown field": {**policy_doc("ml"), "default_threshold": 0.1},
            "deadline below duration": without(["stages", "AB_50", "deadline_s"], 30),
        }
        for label, doc in cases.items():
            with self.subTest(label), self.assertRaises(PolicyError):
                ExperimentDefinition.from_mapping(doc)

    def test_invalid_arm_identities_are_rejected(self):
        def arm(kind: str, side: str, **changes):
            doc = policy_doc(kind)
            doc["arms"][side].update(changes)
            return doc

        broken = policy_doc("ml")
        del broken["arms"]["candidate"]["run_id"]
        cases = {"unpinned image": arm("ml", "candidate", image_digest="registry/img:latest"),
                 "missing field": broken,
                 "other dataset": arm("ml", "candidate", dataset_ref="other"),
                 "identical arms": arm("ml", "candidate", **ARMS["ml"]["control"]),
                 "bad prompt sha": arm("agent", "candidate", prompt_sha256="abc"),
                 "unknown accelerator": arm("llm", "candidate", accelerator="tpu"),
                 "wrong unit": {**policy_doc("ml"), "unit": "context_id"}}
        for label, doc in cases.items():
            with self.subTest(label), self.assertRaises(PolicyError):
                ExperimentDefinition.from_mapping(doc)

    def test_agent_arms_differ_in_exactly_one_sampling_parameter(self):
        cases = {"two parameters": ({"temperature": 0.3, "max_tokens": 256}, "exactly one sampling parameter"),
                 "no parameter": ({"temperature": 0, "max_tokens": 384}, "must differ"),   # identical arms
                 "other parameter set": ({"temperature": 0.3}, "same sampling parameters")}
        for label, (sampling, message) in cases.items():
            doc = policy_doc("agent")
            doc["arms"]["candidate"]["sampling"] = sampling
            with self.subTest(label), self.assertRaisesRegex(PolicyError, message):
                ExperimentDefinition.from_mapping(doc)
        for name in ("model", "prompt_key", "tool_contract_sha256", "modelconfig"):
            doc = policy_doc("agent")
            doc["arms"]["candidate"][name] = "e" * 64 if name.endswith("sha256") else "other"
            if name == "tool_contract_sha256":
                doc["arms"]["candidate"][name] = "f" * 64
            with self.subTest(name), self.assertRaisesRegex(PolicyError, "must share"):
                ExperimentDefinition.from_mapping(doc)

    def test_llm_is_a_deployment_configuration_comparison_with_a_gpu_budget(self):
        self.assertEqual(definition("llm").comparison, "deployment_configuration")
        with self.assertRaises(PolicyError):
            ExperimentDefinition.from_mapping({**policy_doc("llm"), "comparison": "single_change"})
        doc = policy_doc("llm")
        doc["budget"]["limits"] = {}
        with self.assertRaisesRegex(PolicyError, "gpu_hours"):
            ExperimentDefinition.from_mapping(doc)

    def test_category_coverage_is_enforced(self):
        quality_in_traffic = policy_doc("ml")
        quality_in_traffic["stages"]["AB_50"]["rules"].append(rule("offline_quality", "pr_auc", "min", 0.8))
        no_safety = policy_doc("agent")
        no_safety["stages"]["CANARY_10"]["rules"] = traffic_rules("ml")
        no_fallback = policy_doc("ml")
        no_fallback["stages"]["VERIFY_100"]["rules"] = [r for r in traffic_rules("ml") if r["category"] != "fallback"]
        no_labelled = policy_doc("ml")
        no_labelled["stages"]["OFFLINE_EVAL"]["rules"] = [rule("operational", "latency", "max", 1)]
        for label, doc in {"offline_quality in traffic": quality_in_traffic, "agent without safety": no_safety,
                           "no fallback rule": no_fallback, "no offline quality": no_labelled}.items():
            with self.subTest(label), self.assertRaises(PolicyError):
                ExperimentDefinition.from_mapping(doc)

    def test_envelope_never_covers_promotion_or_restore(self):
        for kind in ("PROMOTE", "RESTORE", "PREPARE", "CLEANUP"):
            with self.subTest(kind), self.assertRaises(PolicyError):
                ExperimentDefinition.from_mapping({**policy_doc("ml"), "envelope": [kind]})
        self.assertEqual(definition("ml", envelope=["SET_WEIGHTS", "ROLLBACK"]).envelope, st.AUTOMATABLE)

    def test_a_new_candidate_is_a_new_revision(self):
        first = definition("ml")
        candidate = {**ARMS["ml"]["candidate"], "mlflow_version": "3", "image_digest": _digest("9")}
        second = first.revise(candidate=candidate, created_by="registrar@test", source_git_sha="2" * 40)
        self.assertEqual((second.revision, second.parent_sha256, second.key), (2, first.policy_sha256, "ab-ml-fraud.r2"))
        self.assertEqual(first.candidate.fields["mlflow_version"], "2")   # the registered revision is unchanged
        with self.assertRaises(TypeError):
            first.candidate.fields["mlflow_version"] = "9"  # type: ignore[index]
        with self.assertRaises(PolicyError):
            ExperimentDefinition.from_mapping({**policy_doc("ml"), "revision": 2})   # a revision needs its parent

    def test_policy_approval_binds_the_hash_and_separates_duties(self):
        defn = definition("ml")
        good = PolicyApproval(defn.policy_sha256, "owner@test", "2026-11-29T12:00:00Z", "review-1", ApprovalMode.OWNER)
        require_policy_approval(defn, good)
        for label, approval in {"none": None,
                                "other hash": PolicyApproval("0" * 64, "owner@test", "t", "r", ApprovalMode.OWNER),
                                "self-approved": PolicyApproval(defn.policy_sha256, "registrar@test", "t", "r",
                                                                ApprovalMode.OWNER),
                                "no reference": PolicyApproval(defn.policy_sha256, "owner@test", "t", "",
                                                               ApprovalMode.OWNER)}.items():
            with self.subTest(label), self.assertRaises(PolicyError):
                require_policy_approval(defn, approval)


if __name__ == "__main__":
    unittest.main()
