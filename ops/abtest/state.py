"""Experiment lifecycle: states, terminal reasons, actions and the only legal transitions.

Two kinds of input move an experiment, and they are kept apart:

* a **gate decision** (``apply_decision``) never changes the runtime. A PASS only *proposes* the next
  action; the stage changes later, when that action's outcome is ``VERIFIED`` (``apply_outcome``).
  The one decision-only move is VERIFY_100 → PROMOTION_PENDING_APPROVAL, where the runtime stays at
  100 % candidate for new assignments and nothing is mutated;
* an **action outcome** (``apply_outcome``), reported by an executor and confirmed by runtime readback.
  ``UNKNOWN`` always leads to ``RECONCILE_REQUIRED``: it is never read as "not applied" and never retried.

Rollback goes straight to the baseline snapshot once traffic may have been exposed; it never walks back
through the traffic stages. A candidate that was deployed but never served traffic (PREPARED, or a PREPARE
that went wrong) is instead REJECTED and removed by ``CLEANUP``: no user was affected, so it is not an
emergency rollback, and cleanup is refused for any candidate that was ever exposed. A PREPARE that changed
the runtime to something unexpected is judged by its measured ``Exposure``: not deployed → REJECTED,
deployed but never exposed → REJECTED + CLEANUP, exposed → ROLLBACK_PENDING, unknown → RECONCILE_REQUIRED. Restore is a different, owner-approved action from
PROMOTED_AND_VERIFIED, and its failure is ``RESTORE_FAILED``, not ``ROLLBACK_FAILED``.

``check_proposal`` is the guard every action must pass (AB-2.2 enforces the same rules in PostgreSQL):
the action must start from the current state, at the current experiment version, with no other open
action, towards the one allowed target; the first runtime mutation needs a confirmed baseline snapshot;
the first exposed traffic needs a verified rollback execution path; promotion and restore need an
explicit owner approval and are never inside an automatic envelope.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
from types import MappingProxyType
from typing import Any, Mapping

from ai_platform.inference.ab_assignment import TrafficSplit, WeightedArm

CONTROL, CANDIDATE = "control", "candidate"


class State(str, Enum):
    REGISTERED = "REGISTERED"
    OFFLINE_EVAL = "OFFLINE_EVAL"
    PREPARED = "PREPARED"
    CANARY_10 = "CANARY_10"
    AB_50 = "AB_50"
    VERIFY_100 = "VERIFY_100"
    PROMOTION_PENDING_APPROVAL = "PROMOTION_PENDING_APPROVAL"
    PROMOTED_AND_VERIFIED = "PROMOTED_AND_VERIFIED"
    REJECTED = "REJECTED"
    ROLLBACK_PENDING = "ROLLBACK_PENDING"
    ROLLED_BACK = "ROLLED_BACK"
    ROLLBACK_FAILED = "ROLLBACK_FAILED"
    RESTORED_AFTER_ACCEPTANCE = "RESTORED_AFTER_ACCEPTANCE"
    RESTORE_FAILED = "RESTORE_FAILED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"


class TerminalReason(str, Enum):
    """Why an experiment left the main path. A reason, never a state."""

    HARD_FAIL = "HARD_FAIL"                  # a FAIL rule or a failed mutation
    EVIDENCE_TIMEOUT = "EVIDENCE_TIMEOUT"    # HOLD past the stage deadline: not proof of harm
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"    # time or resource budget spent
    APPROVAL_TIMEOUT = "APPROVAL_TIMEOUT"    # no promotion decision before the approval deadline
    OWNER_REJECTED = "OWNER_REJECTED"
    OPERATOR_ABORT = "OPERATOR_ABORT"


class Decision(str, Enum):
    PASS = "PASS"
    HOLD = "HOLD"
    FAIL = "FAIL"


class ActionKind(str, Enum):
    PREPARE = "PREPARE"            # deploy the candidate at 0 %; the first runtime mutation
    SET_WEIGHTS = "SET_WEIGHTS"    # move new assignments to the next traffic stage
    PROMOTE = "PROMOTE"            # make the candidate the champion; owner approval only
    ROLLBACK = "ROLLBACK"          # emergency: straight back to the baseline snapshot
    RESTORE = "RESTORE"            # intentional, after acceptance: back to the baseline snapshot
    CLEANUP = "CLEANUP"            # remove a candidate that never served traffic, after REJECTED


class Outcome(str, Enum):
    VERIFIED = "VERIFIED"                # readback equals the action's target
    NOT_APPLIED = "NOT_APPLIED"          # readback proves the runtime still equals the expected revision
    FAILED_APPLIED = "FAILED_APPLIED"    # the runtime changed, but not to the target
    UNKNOWN = "UNKNOWN"                  # cannot be proven either way


class Exposure(str, Enum):
    """What the evidence proves about the candidate's traffic, never inferred from missing data."""

    NOT_DEPLOYED = "NOT_DEPLOYED"    # the candidate is not in the runtime
    NOT_EXPOSED = "NOT_EXPOSED"      # deployed, and proven never to have received traffic
    EXPOSED = "EXPOSED"              # evidence that it received traffic (or was given weight)
    UNKNOWN = "UNKNOWN"              # an unresolved mutation or missing evidence


class ApprovalMode(str, Enum):
    OWNER = "owner"
    ENVELOPE = "envelope"                    # owner-approved automatic envelope, accepted executor only
    LOCAL_SIMULATION = "local_simulation"    # tests and local runs; never production proof


class RollbackPathKind(str, Enum):
    AUTOMATED_EXECUTOR = "automated_executor"   # scoped executor whose rollback was accepted live
    OPERATOR_HANDOFF = "operator_handoff"       # verified operator handoff (release_handoff.py)


class TransitionError(ValueError):
    """The requested transition or action is not allowed from the current state."""


TRAFFIC_STAGES = (State.CANARY_10, State.AB_50, State.VERIFY_100)
EXPOSED = frozenset({*TRAFFIC_STAGES, State.PROMOTION_PENDING_APPROVAL})
# States whose runtime differs from the baseline: a FAIL there needs a rollback.
RUNTIME_MUTATED = frozenset({State.PREPARED, *EXPOSED})
TERMINAL = frozenset({State.REJECTED, State.ROLLED_BACK, State.RESTORED_AFTER_ACCEPTANCE})
CRITICAL = frozenset({State.ROLLBACK_FAILED, State.RESTORE_FAILED, State.RECONCILE_REQUIRED})

# New-assignment weights (control, candidate) the runtime holds in each state.
STAGE_WEIGHTS: Mapping[State, tuple[int, int]] = MappingProxyType({
    State.PREPARED: (100, 0),
    State.CANARY_10: (90, 10),
    State.AB_50: (50, 50),
    State.VERIFY_100: (0, 100),
    State.PROMOTION_PENDING_APPROVAL: (0, 100),
})

# Gate PASS → the one action it may propose, and the stage that action must reach.
FORWARD: Mapping[State, tuple[ActionKind, State]] = MappingProxyType({
    State.OFFLINE_EVAL: (ActionKind.PREPARE, State.PREPARED),
    State.PREPARED: (ActionKind.SET_WEIGHTS, State.CANARY_10),
    State.CANARY_10: (ActionKind.SET_WEIGHTS, State.AB_50),
    State.AB_50: (ActionKind.SET_WEIGHTS, State.VERIFY_100),
})
AUTOMATABLE = frozenset({ActionKind.SET_WEIGHTS, ActionKind.ROLLBACK})
OWNER_ONLY = frozenset({ActionKind.PROMOTE, ActionKind.RESTORE})

# Every legal (from, to) pair. AB-2.2 installs the same set as a PostgreSQL transition guard.
ALLOWED: frozenset[tuple[State, State]] = frozenset({
    (State.REGISTERED, State.OFFLINE_EVAL),
    (State.REGISTERED, State.REJECTED),
    (State.OFFLINE_EVAL, State.PREPARED),
    (State.OFFLINE_EVAL, State.REJECTED),
    (State.OFFLINE_EVAL, State.RECONCILE_REQUIRED),
    (State.OFFLINE_EVAL, State.ROLLBACK_PENDING),     # a failed PREPARE that exposed the candidate (D1)
    (State.PREPARED, State.REJECTED),                 # deployed at 0 %, never exposed: reject, then CLEANUP
    (State.REJECTED, State.RECONCILE_REQUIRED),       # a cleanup whose outcome is wrong or unknown
    (State.PREPARED, State.CANARY_10),
    (State.CANARY_10, State.AB_50),
    (State.AB_50, State.VERIFY_100),
    (State.VERIFY_100, State.PROMOTION_PENDING_APPROVAL),
    (State.PROMOTION_PENDING_APPROVAL, State.PROMOTED_AND_VERIFIED),
    *((state, State.ROLLBACK_PENDING) for state in RUNTIME_MUTATED),
    *((state, State.RECONCILE_REQUIRED) for state in RUNTIME_MUTATED),
    (State.ROLLBACK_PENDING, State.ROLLED_BACK),
    (State.ROLLBACK_PENDING, State.ROLLBACK_FAILED),
    (State.ROLLBACK_PENDING, State.RECONCILE_REQUIRED),
    (State.PROMOTED_AND_VERIFIED, State.RESTORED_AFTER_ACCEPTANCE),
    (State.PROMOTED_AND_VERIFIED, State.RESTORE_FAILED),
    (State.PROMOTED_AND_VERIFIED, State.RECONCILE_REQUIRED),
    # Reconciliation resolves to whatever the observed outcome means for the pre-reconcile state.
    *((State.RECONCILE_REQUIRED, state) for state in State
      if state not in {State.REGISTERED, State.OFFLINE_EVAL, State.RECONCILE_REQUIRED}),
    (State.RECONCILE_REQUIRED, State.OFFLINE_EVAL),
})


def require_transition(current: State, target: State) -> None:
    if current != target and (current, target) not in ALLOWED:
        raise TransitionError(f"{current.value} → {target.value} is not an allowed transition")


def stage_split(experiment_id: str, salt: str, state: State) -> TrafficSplit:
    """The validated split of a state, reusing ab_assignment's rules (control first, total 100)."""

    if state not in STAGE_WEIGHTS:
        raise TransitionError(f"{state.value} has no traffic split")
    control, candidate = STAGE_WEIGHTS[state]
    return TrafficSplit(experiment_id, salt, (WeightedArm(CONTROL, control), WeightedArm(CANDIDATE, candidate)))


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({str(key): _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _plain(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_plain(item) for item in value]
    if isinstance(value, Enum):
        return value.value
    return value


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(json.dumps(_plain(value), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class ActionIntent:
    """An immutable action proposal. Its key is derived from the intent, so a retry of the same decision
    maps to the same row (AB-2.2 UNIQUE); it says nothing about how often the runtime was mutated."""

    experiment_id: str
    kind: ActionKind
    from_state: State
    target_state: State
    expected_experiment_version: int
    expected_runtime_revision: Mapping[str, Any]
    target_runtime: Mapping[str, Any]
    reason: TerminalReason | None = None

    def __post_init__(self) -> None:
        if not self.experiment_id or self.expected_experiment_version < 0:
            raise TransitionError("an action needs an experiment and a non-negative expected version")
        if not self.expected_runtime_revision or not self.target_runtime:
            raise TransitionError("an action needs the expected runtime revision and the target runtime")
        object.__setattr__(self, "expected_runtime_revision", _freeze(self.expected_runtime_revision))
        object.__setattr__(self, "target_runtime", _freeze(self.target_runtime))

    @property
    def idempotency_key(self) -> str:
        return (f"{self.experiment_id}:{self.expected_experiment_version}:{self.kind.value}:"
                f"{self.from_state.value}>{self.target_state.value}:{canonical_sha256(self.target_runtime)[:16]}")


@dataclass(frozen=True)
class Approval:
    approved_by: str
    mode: ApprovalMode
    reference: str


@dataclass(frozen=True)
class RollbackPath:
    """Evidence that a rollback of this experiment kind can actually be executed."""

    kind: RollbackPathKind
    evidence_ref: str
    verified: bool


@dataclass(frozen=True)
class GuardContext:
    """Facts the guards need; AB-2.2 reads them from PostgreSQL, tests build them directly."""

    state: State
    experiment_version: int
    open_action: bool = False
    baseline_snapshot_sha256: str | None = None
    rollback_path: RollbackPath | None = None
    envelope: frozenset[ActionKind] = field(default_factory=frozenset)
    executor_accepted: bool = False
    candidate_deployed: bool = False       # a PREPARE reached the runtime (verified or failed-applied)
    candidate_ever_exposed: bool = False   # any traffic stage was ever verified for this experiment


def allowed_action(state: State) -> frozenset[ActionKind]:
    kinds: set[ActionKind] = set()
    if state in FORWARD:
        kinds.add(FORWARD[state][0])
    if state is State.PROMOTION_PENDING_APPROVAL:
        kinds.add(ActionKind.PROMOTE)
    if state is State.ROLLBACK_PENDING:
        kinds.add(ActionKind.ROLLBACK)
    if state is State.PROMOTED_AND_VERIFIED:
        kinds.add(ActionKind.RESTORE)
    if state is State.REJECTED:
        kinds.add(ActionKind.CLEANUP)
    return frozenset(kinds)


def expected_target(state: State, kind: ActionKind) -> State:
    if kind is ActionKind.PROMOTE:
        return State.PROMOTED_AND_VERIFIED
    if kind is ActionKind.ROLLBACK:
        return State.ROLLED_BACK
    if kind is ActionKind.RESTORE:
        return State.RESTORED_AFTER_ACCEPTANCE
    if kind is ActionKind.CLEANUP:
        return State.REJECTED          # housekeeping: the lifecycle state does not change
    return FORWARD[state][1]


def check_proposal(intent: ActionIntent, ctx: GuardContext) -> None:
    """Raise unless ``intent`` may be recorded as a proposal now."""

    if intent.from_state is not ctx.state:
        raise TransitionError(f"action starts from {intent.from_state.value}, experiment is {ctx.state.value}")
    if intent.expected_experiment_version != ctx.experiment_version:
        raise TransitionError("action was planned against another experiment version")
    if ctx.open_action:
        raise TransitionError("another action is still open (withdraw, finish or reconcile it first)")
    if intent.kind not in allowed_action(ctx.state):
        raise TransitionError(f"{intent.kind.value} is not allowed in {ctx.state.value}")
    if intent.target_state is not expected_target(ctx.state, intent.kind):
        raise TransitionError(f"{intent.kind.value} from {ctx.state.value} must target "
                              f"{expected_target(ctx.state, intent.kind).value}")
    if intent.kind is ActionKind.CLEANUP:
        if not ctx.candidate_deployed:
            raise TransitionError("there is no deployed candidate to clean up")
        if ctx.candidate_ever_exposed:
            raise TransitionError("a candidate that served traffic is removed by ROLLBACK, never by CLEANUP")
    if intent.kind is ActionKind.PREPARE and not ctx.baseline_snapshot_sha256:
        raise TransitionError("the baseline snapshot must be confirmed before the first runtime mutation")
    if intent.target_state is State.CANARY_10:
        path = ctx.rollback_path
        if path is None or not path.verified or not path.evidence_ref:
            raise TransitionError("no traffic is exposed without a verified rollback execution path")


def check_execution(intent: ActionIntent, approval: Approval | None, ctx: GuardContext, *, proposed_by: str) -> None:
    """Raise unless an approved (or envelope-covered) intent may be claimed by an executor."""

    if approval is None:
        raise TransitionError(f"{intent.kind.value} has no approval")
    if approval.approved_by == proposed_by:
        raise TransitionError("the approver must differ from the proposer")
    if approval.mode is ApprovalMode.ENVELOPE:
        if intent.kind in OWNER_ONLY or intent.kind not in AUTOMATABLE:
            raise TransitionError(f"{intent.kind.value} is never inside an automatic envelope")
        if intent.kind not in ctx.envelope or not ctx.executor_accepted:
            raise TransitionError("the envelope does not cover this action or the executor is not accepted")
    # LOCAL_SIMULATION stands in for the owner only in local runs; it is recorded as such and never
    # counts as production identity proof.
    if intent.kind in OWNER_ONLY and approval.mode not in (ApprovalMode.OWNER, ApprovalMode.LOCAL_SIMULATION):
        raise TransitionError(f"{intent.kind.value} needs an explicit owner approval")


def may_withdraw(claimed: bool) -> bool:
    """A pending action can be cancelled safely only before an executor claimed it."""

    return not claimed


@dataclass(frozen=True)
class Effect:
    """What a decision or outcome means: the next state, why, and the action to propose (if any)."""

    state: State
    reason: TerminalReason | None = None
    propose: ActionKind | None = None


def apply_decision(state: State, decision: Decision, *, deadline_expired: bool = False,
                   reason: TerminalReason | None = None) -> Effect:
    """Map a gate decision to an effect. Never moves a traffic stage by itself."""

    if state in TERMINAL or state in CRITICAL or state in {State.REGISTERED, State.ROLLBACK_PENDING,
                                                           State.PROMOTED_AND_VERIFIED}:
        return Effect(state)   # decisions do not drive these states
    failed = decision is Decision.FAIL
    # A HOLD past the window deadline is a timeout. A pending promotion is bounded by the approval
    # deadline whatever the gate says: it is never promoted by default and never waits forever.
    timed_out = deadline_expired and (decision is Decision.HOLD or state is State.PROMOTION_PENDING_APPROVAL)
    if failed or timed_out:
        if failed:
            why = reason or TerminalReason.HARD_FAIL     # a FAIL outranks any timeout
        elif state is State.PROMOTION_PENDING_APPROVAL:
            why = TerminalReason.APPROVAL_TIMEOUT
        else:
            why = TerminalReason.EVIDENCE_TIMEOUT
        if state is State.OFFLINE_EVAL:
            return Effect(State.REJECTED, why)   # nothing was mutated: nothing to roll back
        if state is State.PREPARED:
            return Effect(State.REJECTED, why, ActionKind.CLEANUP)   # deployed at 0 %, never exposed
        return Effect(State.ROLLBACK_PENDING, why, ActionKind.ROLLBACK)
    if decision is Decision.HOLD:
        return Effect(state)
    if state is State.VERIFY_100:
        return Effect(State.PROMOTION_PENDING_APPROVAL)   # no runtime change; promotion waits for the owner
    if state in FORWARD:
        return Effect(state, propose=FORWARD[state][0])   # the stage changes only when the action is verified
    return Effect(state)   # PROMOTION_PENDING_APPROVAL: a PASS keeps waiting for the owner


def approve_policy(state: State) -> Effect:
    if state is not State.REGISTERED:
        raise TransitionError("only a registered experiment can have its policy approved")
    return Effect(State.OFFLINE_EVAL)


def owner_reject_promotion(state: State) -> Effect:
    if state is not State.PROMOTION_PENDING_APPROVAL:
        raise TransitionError("only a pending promotion can be rejected")
    return Effect(State.ROLLBACK_PENDING, TerminalReason.OWNER_REJECTED, ActionKind.ROLLBACK)


def operator_abort(state: State) -> Effect:
    if state in {State.REGISTERED, State.OFFLINE_EVAL}:
        return Effect(State.REJECTED, TerminalReason.OPERATOR_ABORT)
    if state is State.PREPARED:
        return Effect(State.REJECTED, TerminalReason.OPERATOR_ABORT, ActionKind.CLEANUP)
    if state in RUNTIME_MUTATED:
        return Effect(State.ROLLBACK_PENDING, TerminalReason.OPERATOR_ABORT, ActionKind.ROLLBACK)
    raise TransitionError(f"{state.value} cannot be aborted")


def apply_outcome(state: State, intent: ActionIntent, outcome: Outcome, *, exposure: Exposure | None = None) -> Effect:
    """The state an executor outcome leads to (AB-2.2 FINALIZE commits it atomically).

    ``exposure`` is required, and only used, for a PREPARE that was FAILED_APPLIED: the measured exposure
    decides between rejection, cleanup, rollback and reconciliation.
    """

    if intent.from_state is not state:
        raise TransitionError("the outcome belongs to an action planned from another state")
    if outcome is Outcome.UNKNOWN:
        return Effect(State.RECONCILE_REQUIRED, intent.reason)
    kind = intent.kind
    if kind is ActionKind.ROLLBACK:
        return {Outcome.VERIFIED: Effect(State.ROLLED_BACK, intent.reason),
                Outcome.NOT_APPLIED: Effect(State.ROLLBACK_PENDING, intent.reason, ActionKind.ROLLBACK),
                Outcome.FAILED_APPLIED: Effect(State.ROLLBACK_FAILED, intent.reason)}[outcome]
    if kind is ActionKind.CLEANUP:
        return {Outcome.VERIFIED: Effect(State.REJECTED, intent.reason),
                Outcome.NOT_APPLIED: Effect(State.REJECTED, intent.reason, ActionKind.CLEANUP),
                # The candidate is left in a state nobody expected: stop and reconcile by hand.
                Outcome.FAILED_APPLIED: Effect(State.RECONCILE_REQUIRED, intent.reason)}[outcome]
    if kind is ActionKind.RESTORE:
        return {Outcome.VERIFIED: Effect(State.RESTORED_AFTER_ACCEPTANCE),
                Outcome.NOT_APPLIED: Effect(State.PROMOTED_AND_VERIFIED),   # still the verified champion
                Outcome.FAILED_APPLIED: Effect(State.RESTORE_FAILED)}[outcome]
    if outcome is Outcome.VERIFIED:
        require_transition(state, intent.target_state)
        return Effect(intent.target_state)
    if outcome is Outcome.NOT_APPLIED:
        return Effect(state)
    # A forward action changed the runtime to something else.
    if kind is ActionKind.PREPARE:
        if exposure is None:
            raise TransitionError("a failed PREPARE needs the measured candidate exposure")
        return {Exposure.NOT_DEPLOYED: Effect(State.REJECTED, TerminalReason.HARD_FAIL),
                Exposure.NOT_EXPOSED: Effect(State.REJECTED, TerminalReason.HARD_FAIL, ActionKind.CLEANUP),
                Exposure.EXPOSED: Effect(State.ROLLBACK_PENDING, TerminalReason.HARD_FAIL, ActionKind.ROLLBACK),
                Exposure.UNKNOWN: Effect(State.RECONCILE_REQUIRED, TerminalReason.HARD_FAIL)}[exposure]
    # SET_WEIGHTS or PROMOTE may have exposed traffic: straight back to the baseline snapshot.
    return Effect(State.ROLLBACK_PENDING, TerminalReason.HARD_FAIL, ActionKind.ROLLBACK)


def reconcile(state: State, before: State, intent: ActionIntent, observed: Outcome, *,
              exposure: Exposure | None = None) -> Effect:
    """Resolve RECONCILE_REQUIRED from a read-only readback of what the action really did."""

    if state is not State.RECONCILE_REQUIRED:
        raise TransitionError("only RECONCILE_REQUIRED is reconciled")
    if observed is Outcome.UNKNOWN:
        return Effect(State.RECONCILE_REQUIRED, intent.reason)   # still unproven: stay, no retry
    effect = apply_outcome(before, intent, observed, exposure=exposure)
    require_transition(State.RECONCILE_REQUIRED, effect.state)
    return effect
