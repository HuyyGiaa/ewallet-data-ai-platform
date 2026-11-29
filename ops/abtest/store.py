"""Durable experiment state in PostgreSQL (AB-2.2): REGISTER, APPROVE, DECIDE, CLAIM, REPORT, FINALIZE, RECONCILE.

The lifecycle rules are not re-implemented here: every operation asks ``ops.abtest.state`` (and
``ops.abtest.policy``) what may happen, then writes it in **one transaction** (``with conn:``) that starts
by locking the experiment row (``SELECT … FOR UPDATE``), so operations on one experiment are serialized.
PostgreSQL re-checks the same rules independently (``migrations/001_init.sql``): CAS versions, the
transition list, role-specific columns and status moves, append-only audit and CLEANUP exposure.

Each connection logs in as one role, and each function is meant for that role:

=============  ==============  =============================================================
role           operation       functions
=============  ==============  =============================================================
registrar      REGISTER        ``register``
approver       APPROVE         ``approve_policy``, ``approve_action``
controller     DECIDE          ``record_baseline``, ``propose``, ``decide``, ``withdraw``, ``expire_claims``
executor       CLAIM, REPORT   ``claim``, ``report``
controller     FINALIZE        ``finalize``
controller     RECONCILE       ``reconcile``
=============  ==============  =============================================================

Readback contract (what an executor reports; real readers come in AB-3/4/5, AB-2.2 tests use fakes)::

    {"conclusive": true, "execution_id": "<the action's execution_id>", "runtime": {...observed identity...},
     "exposure": {"candidate_deployed": <bool>, "candidate_weight": <number>, "candidate_requests": <number>}}

``classify_readback`` maps it to an outcome: runtime equal to the target *and* stamped with this action's
execution id is VERIFIED; runtime still equal to the expected revision is NOT_APPLIED; any other conclusive
runtime is FAILED_APPLIED; anything inconclusive, unstamped or without complete exposure evidence is UNKNOWN.
``candidate_requests`` counts every request the candidate served since it was deployed, so a candidate that
was ever exposed stays EXPOSED (``ab.exposure``).
An executor's return code is never an outcome. UNKNOWN is never retried: the experiment goes to
RECONCILE_REQUIRED and only ``reconcile`` (a fresh read-only readback) resolves it.

UNIQUE idempotency keys make a proposal at-most-once *as a database intent*; they say nothing about how often
a runtime was mutated. That is the executor's job (AB-2.4: release Lease, runtime precondition, execution id).
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import math
from pathlib import Path
from typing import Any, Callable, Mapping

import psycopg2
from psycopg2.extras import Json, RealDictCursor

from ops.abtest import state as st
from ops.abtest.evaluate import GateResult
from ops.abtest.policy import ArmIdentity, ExperimentDefinition, PolicyApproval, require_policy_approval
from ops.abtest.state import (ActionIntent, ActionKind, Approval, ApprovalMode, Effect, Exposure, GuardContext,
                              Outcome, RollbackPath, RollbackPathKind, State, TerminalReason)

MIGRATION = Path(__file__).resolve().parent / "migrations" / "001_init.sql"
OPEN = ("PROPOSED", "APPROVED", "CLAIMED", "REPORTED", "UNKNOWN")
WINDOW_STAGES = frozenset(st.STAGE_WEIGHTS)


class StoreError(RuntimeError):
    """A store operation was refused; nothing was written."""


class StaleVersion(StoreError):
    """Compare-and-set failed: the experiment changed since it was read."""


class Conflict(StoreError):
    """The action is not in the status this operation needs (e.g. already claimed, reported or finalized)."""


class IntegrityError(StoreError):
    """Stored policy or identity no longer hashes to its recorded sha256."""


class ExposureBlocked(StoreError):
    """CLEANUP needs exposure proven NOT_EXPOSED."""

    def __init__(self, exposure: str) -> None:
        super().__init__(f"CLEANUP refused: candidate exposure is {exposure}"
                         + (" (reconcile first)" if exposure == "UNKNOWN" else ""))
        self.exposure = exposure


@dataclass(frozen=True)
class Experiment:
    key: str
    state: State
    version: int
    verified_stage: str | None
    terminal_reason: TerminalReason | None
    baseline_snapshot: Mapping[str, Any] | None
    baseline_snapshot_sha256: str | None
    definition: ExperimentDefinition
    policy_approved_at: float | None = None   # epoch seconds; OFFLINE_EVAL and the budget start here


@dataclass(frozen=True)
class Decided:
    decision_id: int
    effect: Effect
    action_id: str | None = None
    withdrawn: str | None = None
    deferred: bool = False          # a claimed action is in flight: no state change until it is resolved
    cleanup_blocked: str | None = None
    duplicate: bool = False         # same outcome as the latest decision of this window and version: not re-recorded


# --------------------------------------------------------------------------------------------- helpers

def migrate(admin_conn: Any) -> None:
    """Apply the schema, roles and grants (superuser connection, empty database)."""

    with admin_conn, admin_conn.cursor() as cur:
        cur.execute(MIGRATION.read_text(encoding="utf-8"))


def _plain(value: Any) -> Any:
    return st._plain(value)


def _cursor(conn: Any):  # type: ignore[no-untyped-def]
    return conn.cursor(cursor_factory=RealDictCursor)


@contextmanager
def _tx(conn: Any):  # type: ignore[no-untyped-def]
    """One transaction. A refusal by a PostgreSQL guard rolls everything back and surfaces as a store error."""

    try:
        with conn, _cursor(conn) as cur:
            yield cur
    except psycopg2.Error as error:
        if error.pgcode == "40001":
            raise StaleVersion(error.pgerror or str(error)) from error
        if error.pgcode in ("42501", "23514", "23505"):
            raise Conflict(error.pgerror or str(error)) from error
        raise


def _load(cur: Any, key: str, *, lock: bool = True) -> Experiment:
    cur.execute("SELECT * FROM ab.experiments WHERE id = %s" + (" FOR UPDATE" if lock else ""), (key,))
    row = cur.fetchone()
    if row is None:
        raise StoreError(f"experiment {key} is not registered")
    definition = ExperimentDefinition.from_mapping(row["policy_source"])
    if definition.policy_sha256 != row["policy_sha256"] or definition.key != key:
        raise IntegrityError(f"{key}: the stored policy no longer hashes to its approved sha256")
    cur.execute("SELECT arm, identity, identity_sha256 FROM ab.arm_versions WHERE experiment_id = %s", (key,))
    arms = {r["arm"]: r for r in cur.fetchall()}
    for arm, approved in ((st.CONTROL, definition.control), (st.CANDIDATE, definition.candidate)):
        stored = arms.get(arm)
        if stored is None or ArmIdentity(arm, stored["identity"]).sha256 != stored["identity_sha256"] \
                or stored["identity_sha256"] != approved.sha256:
            raise IntegrityError(f"{key}: the {arm} identity does not match the approved policy")
    snapshot_sha = row["baseline_snapshot_sha256"]
    if snapshot_sha and st.canonical_sha256(row["baseline_snapshot"]) != snapshot_sha:
        raise IntegrityError(f"{key}: the baseline snapshot no longer hashes to its sha256")
    return Experiment(key, State(row["state"]), row["version"], row["verified_stage"],
                      TerminalReason(row["terminal_reason"]) if row["terminal_reason"] else None,
                      row["baseline_snapshot"], snapshot_sha, definition,
                      row["policy_approved_at"].timestamp() if row["policy_approved_at"] else None)


def load(conn: Any, key: str) -> Experiment:
    with _tx(conn) as cur:
        return _load(cur, key, lock=False)


def _intent(row: Mapping[str, Any]) -> ActionIntent:
    return ActionIntent(row["experiment_id"], ActionKind(row["kind"]), State(row["from_state"]),
                        State(row["target_state"]), row["expected_experiment_version"],
                        row["expected_runtime_revision"], row["target_runtime"],
                        TerminalReason(row["reason"]) if row["reason"] else None)


def _action(cur: Any, action_id: str, *, lock: bool = True) -> dict:
    cur.execute("SELECT * FROM ab.release_actions WHERE id = %s" + (" FOR UPDATE" if lock else ""), (action_id,))
    row = cur.fetchone()
    if row is None:
        raise StoreError(f"action {action_id} does not exist")
    return row


def _open_action(cur: Any, key: str) -> dict | None:
    cur.execute("SELECT * FROM ab.release_actions WHERE experiment_id = %s AND status = ANY(%s) FOR UPDATE",
                (key, list(OPEN)))
    return cur.fetchone()


def _exposure(cur: Any, key: str) -> Exposure:
    cur.execute("SELECT ab.exposure(%s) AS exposure", (key,))
    return Exposure(cur.fetchone()["exposure"])


def _guard_context(cur: Any, exp: Experiment) -> GuardContext:
    cur.execute("SELECT detail, uri FROM ab.artifact_refs WHERE experiment_id = %s AND kind = 'executor_acceptance' "
                "ORDER BY id DESC LIMIT 1", (exp.key,))
    accepted = cur.fetchone()
    path = None
    if accepted is not None:
        detail = accepted["detail"] or {}
        path = RollbackPath(RollbackPathKind(detail.get("rollback_path_kind", RollbackPathKind.OPERATOR_HANDOFF.value)),
                            accepted["uri"], detail.get("verified") is True)
    exposure = _exposure(cur, exp.key)
    return GuardContext(state=exp.state, experiment_version=exp.version,
                        open_action=_open_action(cur, exp.key) is not None,
                        baseline_snapshot_sha256=exp.baseline_snapshot_sha256, rollback_path=path,
                        envelope=exp.definition.envelope,
                        executor_accepted=path is not None and path.verified
                        and path.kind is RollbackPathKind.AUTOMATED_EXECUTOR,
                        candidate_deployed=exposure in (Exposure.NOT_EXPOSED, Exposure.EXPOSED),
                        # Only a proven NOT_EXPOSED counts as "never exposed"; UNKNOWN is refused before the guard.
                        candidate_ever_exposed=exposure is not Exposure.NOT_EXPOSED)


def _cas_update(cur: Any, exp: Experiment, **columns: Any) -> None:
    sets = ", ".join(f"{name} = %s" for name in columns)
    cur.execute(f"UPDATE ab.experiments SET {sets}, version = version + 1 WHERE id = %s AND version = %s",
                (*columns.values(), exp.key, exp.version))
    if cur.rowcount != 1:
        raise StaleVersion(f"{exp.key} changed since version {exp.version}")


def _close_window(cur: Any, key: str, reason: str) -> None:
    cur.execute("UPDATE ab.stage_windows SET closed_at = now(), close_reason = %s "
                "WHERE experiment_id = %s AND closed_at IS NULL", (reason, key))


def _open_window(cur: Any, exp: Experiment, stage: State, *, action_id: str | None = None,
                 decision_id: int | None = None) -> int:
    policy_stage = State.VERIFY_100 if stage is State.PROMOTION_PENDING_APPROVAL else stage
    policy = exp.definition.stages[policy_stage]
    deadline = exp.definition.approval_deadline_s if stage is State.PROMOTION_PENDING_APPROVAL else policy.deadline_s
    params = {"min_duration_s": policy.min_duration_s, "deadline_s": deadline,
              "freshness_max_s": policy.freshness_max_s, "min_independent_samples": policy.min_independent_samples,
              "policy_sha256": exp.definition.policy_sha256}
    control, candidate = st.STAGE_WEIGHTS[stage]
    cur.execute("SELECT count(*) AS n FROM ab.stage_windows WHERE experiment_id = %s AND stage = %s", (exp.key, stage.value))
    attempt = cur.fetchone()["n"] + 1
    cur.execute("INSERT INTO ab.stage_windows (experiment_id, stage, attempt, weights, params, not_before, deadline_at, "
                "opened_by_action, opened_by_decision) VALUES (%s, %s, %s, %s, %s, now() + make_interval(secs => %s), "
                "now() + make_interval(secs => %s), %s, %s) RETURNING id",
                (exp.key, stage.value, attempt, Json({st.CONTROL: control, st.CANDIDATE: candidate}), Json(params),
                 policy.min_duration_s, deadline, action_id, decision_id))
    return cur.fetchone()["id"]


# --------------------------------------------------------------------------------------------- REGISTER

def register(conn: Any, source: Mapping[str, Any]) -> str:
    """Validate the source document with the AB-2.1 policy parser, then store it with both arm identities."""

    definition = ExperimentDefinition.from_mapping(source)
    with _tx(conn) as cur:
        cur.execute("INSERT INTO ab.experiments (id, kind, unit, revision, parent_sha256, cohort_salt, source_git_sha, "
                    "created_by, policy_source, policy_sha256, state) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, "
                    "'REGISTERED')",
                    (definition.key, definition.kind.value, definition.unit.value, definition.revision,
                     definition.parent_sha256, definition.cohort_salt, definition.source_git_sha, definition.created_by,
                     Json(_plain(source)), definition.policy_sha256))
        for identity in (definition.control, definition.candidate):
            cur.execute("INSERT INTO ab.arm_versions (experiment_id, arm, identity, identity_sha256) VALUES (%s, %s, %s, %s)",
                        (definition.key, identity.arm, Json(_plain(identity.fields)), identity.sha256))
    return definition.key


# --------------------------------------------------------------------------------------------- APPROVE

def approve_policy(conn: Any, key: str, *, approved_by: str, reference: str,
                   mode: ApprovalMode = ApprovalMode.LOCAL_SIMULATION) -> Experiment:
    if mode not in (ApprovalMode.OWNER, ApprovalMode.LOCAL_SIMULATION):
        raise StoreError("a policy is approved by the owner (or local_simulation)")
    with _tx(conn) as cur:
        exp = _load(cur, key)
        require_policy_approval(exp.definition, PolicyApproval(exp.definition.policy_sha256, approved_by, "now",
                                                               reference, mode))
        effect = st.approve_policy(exp.state)
        # policy_approved_at is set to the transaction time by the database guard.
        _cas_update(cur, exp, policy_approved_by=approved_by, policy_approved_at=None, policy_approval_ref=reference,
                    policy_approval_mode=mode.value, state=effect.state.value)
        return _load(cur, key, lock=False)


def approve_action(conn: Any, action_id: str, *, approved_by: str, reference: str,
                   mode: ApprovalMode = ApprovalMode.LOCAL_SIMULATION) -> None:
    with _tx(conn) as cur:
        exp = _load(cur, _action(cur, action_id, lock=False)["experiment_id"])   # lock order: experiment, then action
        row = _action(cur, action_id)
        if row["status"] != "PROPOSED":
            raise Conflict(f"action {action_id} is {row['status']}, not PROPOSED")
        st.check_execution(_intent(row), Approval(approved_by, mode, reference), _guard_context(cur, exp),
                           proposed_by=row["proposed_by"])
        cur.execute("UPDATE ab.release_actions SET status = 'APPROVED', approved_by = %s, approved_at = now(), "
                    "approval_ref = %s, approval_mode = %s WHERE id = %s AND status = 'PROPOSED'",
                    (approved_by, reference, mode.value, action_id))


# --------------------------------------------------------------------------------------------- DECIDE

def record_baseline(conn: Any, key: str, snapshot: Mapping[str, Any]) -> Experiment:
    """Record the runtime baseline (the rollback/restore target) before the first runtime mutation."""

    with _tx(conn) as cur:
        exp = _load(cur, key)
        if exp.state is not State.OFFLINE_EVAL or exp.baseline_snapshot_sha256:
            raise StoreError("the baseline is recorded once, in OFFLINE_EVAL")
        _cas_update(cur, exp, baseline_snapshot=Json(_plain(snapshot)), baseline_snapshot_sha256=st.canonical_sha256(snapshot))
        return _load(cur, key, lock=False)


def record_artifact(conn: Any, key: str, *, kind: str, uri: str, sha256: str, produced_by: str,
                    detail: Mapping[str, Any] | None = None, action_id: str | None = None) -> int:
    with _tx(conn) as cur:
        cur.execute("INSERT INTO ab.artifact_refs (experiment_id, action_id, kind, uri, sha256, detail, produced_by) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
                    (key, action_id, kind, uri, sha256, Json(dict(detail or {})), produced_by))
        return cur.fetchone()["id"]


def _propose(cur: Any, exp: Experiment, kind: ActionKind, *, target_runtime: Mapping[str, Any],
             expected_runtime_revision: Mapping[str, Any], proposed_by: str,
             reason: TerminalReason | None = None) -> str:
    if kind is ActionKind.CLEANUP:
        exposure = _exposure(cur, exp.key)
        if exposure is not Exposure.NOT_EXPOSED:   # NOT_DEPLOYED: nothing to clean; EXPOSED/UNKNOWN: unsafe
            raise ExposureBlocked(exposure.value)
    if kind is ActionKind.PROMOTE and target_runtime.get("candidate_identity_sha256") != exp.definition.candidate.sha256:
        raise StoreError("PROMOTE must target the approved candidate identity (candidate_identity_sha256)")
    if kind in (ActionKind.ROLLBACK, ActionKind.RESTORE, ActionKind.CLEANUP):
        if exp.baseline_snapshot is None:
            raise StoreError("rollback, restore and cleanup target the baseline snapshot, which is missing")
        target_runtime = exp.baseline_snapshot
    target = st.expected_target(exp.state, kind) if kind in st.allowed_action(exp.state) else exp.state
    intent = ActionIntent(exp.key, kind, exp.state, target, exp.version, expected_runtime_revision, target_runtime,
                          reason or exp.terminal_reason)
    cur.execute("SELECT id FROM ab.release_actions WHERE idempotency_key = %s", (intent.idempotency_key,))
    existing = cur.fetchone()
    if existing is not None:
        return str(existing["id"])   # the same intent was already proposed: idempotent
    st.check_proposal(intent, _guard_context(cur, exp))
    cur.execute("INSERT INTO ab.release_actions (experiment_id, idempotency_key, kind, from_state, target_state, reason, "
                "expected_experiment_version, expected_runtime_revision, target_runtime, proposed_by) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                (exp.key, intent.idempotency_key, kind.value, exp.state.value, target.value,
                 intent.reason.value if intent.reason else None, exp.version,
                 Json(_plain(expected_runtime_revision)), Json(_plain(target_runtime)), proposed_by))
    return str(cur.fetchone()["id"])


def propose(conn: Any, key: str, kind: ActionKind, *, target_runtime: Mapping[str, Any],
            expected_runtime_revision: Mapping[str, Any], proposed_by: str) -> str:
    with _tx(conn) as cur:
        return _propose(cur, _load(cur, key), kind, target_runtime=target_runtime,
                        expected_runtime_revision=expected_runtime_revision, proposed_by=proposed_by)


def _insert_decision(cur: Any, exp: Experiment, result: GateResult, controller_id: str, resulting: State) -> int:
    cur.execute("SELECT id FROM ab.stage_windows WHERE experiment_id = %s AND closed_at IS NULL", (exp.key,))
    window = cur.fetchone()
    reasons = [{"category": r.category, "code": r.code, "decision": r.decision.value, "detail": r.detail,
                "refs": list(r.refs)} for r in result.reasons]
    cur.execute("INSERT INTO ab.gate_decisions (experiment_id, window_id, stage, decision, deadline_expired, "
                "rollback_reason, reasons, policy_sha256, experiment_version_seen, resulting_state, controller_id) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                (exp.key, window["id"] if window else None, result.stage.value, result.decision.value,
                 result.deadline_expired, result.rollback_reason.value if result.rollback_reason else None,
                 Json(reasons), result.policy_sha256, exp.version, resulting.value, controller_id))
    return cur.fetchone()["id"]


def _same_as_latest(cur: Any, exp: Experiment, result: GateResult) -> int | None:
    """The latest decision of this window and version, if it says the same thing (codes, not values)."""

    cur.execute("SELECT id, decision, deadline_expired, rollback_reason, reasons FROM ab.gate_decisions "
                "WHERE experiment_id = %s AND experiment_version_seen = %s AND window_id IS NOT DISTINCT FROM "
                "(SELECT id FROM ab.stage_windows WHERE experiment_id = %s AND closed_at IS NULL) "
                "ORDER BY id DESC LIMIT 1", (exp.key, exp.version, exp.key))
    latest = cur.fetchone()
    if latest is None:
        return None
    codes = sorted((r.decision.value, r.code) for r in result.reasons)
    seen = sorted((r["decision"], r["code"]) for r in latest["reasons"])
    same = (latest["decision"], latest["deadline_expired"], latest["rollback_reason"], seen) == (
        result.decision.value, result.deadline_expired,
        result.rollback_reason.value if result.rollback_reason else None, codes)
    return latest["id"] if same else None


def decide(conn: Any, key: str, result: GateResult, *, controller_id: str,
           current_runtime_revision: Mapping[str, Any] | None = None, expected_version: int | None = None,
           dedupe: bool = False) -> Decided:
    """Record a gate decision and apply what it means.

    HOLD and PASS-without-transition only append the decision (no version change, so an open action stays
    valid). A decision that moves the experiment withdraws an unclaimed open action first; a claimed,
    reported or UNKNOWN action is never overridden: the decision is recorded and the move is deferred until
    that action is finalized or reconciled. A resulting ROLLBACK or CLEANUP is proposed in the same
    transaction when ``current_runtime_revision`` is given.

    ``expected_version`` makes the decision a CAS on the snapshot it was evaluated from (AB-2.3 controller);
    ``dedupe`` does not re-record a decision that does not move the experiment and says the same as the
    latest one of this window and version.
    """

    with _tx(conn) as cur:
        exp = _load(cur, key)
        if result.policy_sha256 != exp.definition.policy_sha256:
            raise StoreError("the decision was evaluated against another policy")
        if expected_version is not None and exp.version != expected_version:
            raise StaleVersion(f"{key} moved from version {expected_version} to {exp.version}; re-evaluate")
        if result.stage is not exp.state:
            raise StoreError(f"the decision was evaluated for {result.stage.value}, the experiment is {exp.state.value}")
        effect = st.apply_decision(exp.state, result.decision, deadline_expired=result.deadline_expired,
                                   reason=result.rollback_reason)
        if effect.state is exp.state:
            existing = _same_as_latest(cur, exp, result) if dedupe else None
            if existing is not None:
                return Decided(existing, effect, duplicate=True)
            return Decided(_insert_decision(cur, exp, result, controller_id, exp.state), effect)
        open_row = _open_action(cur, key)
        withdrawn = None
        if open_row is not None:
            if open_row["status"] not in ("PROPOSED", "APPROVED") or not st.may_withdraw(open_row["claimed_by"] is not None):
                return Decided(_insert_decision(cur, exp, result, controller_id, exp.state), effect, deferred=True)
            cur.execute("UPDATE ab.release_actions SET status = 'WITHDRAWN' WHERE id = %s", (open_row["id"],))
            withdrawn = str(open_row["id"])
        decision_id = _insert_decision(cur, exp, result, controller_id, effect.state)
        _close_window(cur, key, f"decision {result.decision.value} -> {effect.state.value}")
        _cas_update(cur, exp, state=effect.state.value, last_decision_id=decision_id,
                    terminal_reason=(effect.reason.value if effect.reason else
                                     exp.terminal_reason.value if exp.terminal_reason else None))
        moved = _load(cur, key)
        if effect.state is State.PROMOTION_PENDING_APPROVAL:
            _open_window(cur, moved, effect.state, decision_id=decision_id)
        action_id, blocked = None, None
        if effect.propose in (ActionKind.ROLLBACK, ActionKind.CLEANUP) and current_runtime_revision is not None:
            try:
                action_id = _propose(cur, moved, effect.propose, target_runtime={"baseline": True},
                                     expected_runtime_revision=current_runtime_revision, proposed_by=controller_id,
                                     reason=effect.reason)
            except ExposureBlocked as error:
                blocked = error.exposure
        return Decided(decision_id, effect, action_id, withdrawn, cleanup_blocked=blocked)


def withdraw(conn: Any, action_id: str) -> None:
    with _tx(conn) as cur:
        row = _action(cur, action_id)
        if row["status"] not in ("PROPOSED", "APPROVED") or not st.may_withdraw(row["claimed_by"] is not None):
            raise Conflict(f"action {action_id} is {row['status']}: only an unclaimed action is withdrawn")
        cur.execute("UPDATE ab.release_actions SET status = 'WITHDRAWN' WHERE id = %s", (action_id,))


# --------------------------------------------------------------------------------------------- CLAIM, REPORT

def claim(conn: Any, action_id: str, *, executor_id: str, lease_seconds: float) -> None:
    if lease_seconds <= 0:
        raise StoreError("a claim needs a positive lease")
    with _tx(conn) as cur:
        cur.execute("UPDATE ab.release_actions SET status = 'CLAIMED', claimed_by = %s, "
                    "claim_expires_at = now() + make_interval(secs => %s) WHERE id = %s AND status = 'APPROVED'",
                    (executor_id, lease_seconds, action_id))
        if cur.rowcount != 1:
            raise Conflict(f"action {action_id} is not APPROVED (already claimed, withdrawn or unapproved)")


def report(conn: Any, action_id: str, *, executor_id: str, readback: Mapping[str, Any],
           executor_ref: str | None = None) -> None:
    """Record the executor's readback once. It is evidence for FINALIZE, not an outcome."""

    with _tx(conn) as cur:
        cur.execute("UPDATE ab.release_actions SET status = 'REPORTED', readback = %s, observed_runtime_revision = %s, "
                    "executor_ref = %s WHERE id = %s AND status = 'CLAIMED' AND claimed_by = %s",
                    (Json(_plain(readback)), Json(_plain(readback.get("runtime"))), executor_ref, action_id, executor_id))
        if cur.rowcount != 1:
            raise Conflict(f"action {action_id} is not CLAIMED by {executor_id} (duplicate or late report)")


# --------------------------------------------------------------------------------------------- FINALIZE, RECONCILE

def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def classify_readback(row: Mapping[str, Any], readback: Mapping[str, Any] | None) -> Outcome:
    """The readback contract. Real runtime readers (AB-3/4/5) produce the readback; this only judges it."""

    if not isinstance(readback, Mapping) or readback.get("conclusive") is not True:
        return Outcome.UNKNOWN
    exposure = readback.get("exposure")
    if not isinstance(exposure, Mapping) or not (_number(exposure.get("candidate_weight"))
                                                 and _number(exposure.get("candidate_requests"))
                                                 and isinstance(exposure.get("candidate_deployed"), bool)):
        return Outcome.UNKNOWN
    runtime = readback.get("runtime")
    if runtime == row["target_runtime"]:
        return Outcome.VERIFIED if readback.get("execution_id") == str(row["execution_id"]) else Outcome.UNKNOWN
    if runtime == row["expected_runtime_revision"]:
        return Outcome.NOT_APPLIED
    return Outcome.FAILED_APPLIED


def _resolve(cur: Any, exp: Experiment, row: dict, outcome: Outcome, *, controller_id: str,
             reconcile_readback: Mapping[str, Any] | None = None) -> Effect:
    """Write one resolved outcome atomically: action, experiment (CAS), windows, and the follow-up intent."""

    intent = _intent(row)
    verified = row["target_state"] if outcome is Outcome.VERIFIED else row["from_verified_stage"]

    def write_action(resulting: State) -> None:
        if reconcile_readback is None:
            cur.execute("UPDATE ab.release_actions SET status = %s, resulting_state = %s, resulting_verified_stage = %s, "
                        "finalized_at = now() WHERE id = %s", (outcome.value, resulting.value, verified, row["id"]))
        else:
            cur.execute("UPDATE ab.release_actions SET status = %s, resulting_state = %s, resulting_verified_stage = %s, "
                        "reconcile_readback = %s, reconciled_at = now() WHERE id = %s",
                        (outcome.value, resulting.value, verified, Json(_plain(reconcile_readback)), row["id"]))

    measured = None
    if intent.kind is ActionKind.PREPARE and outcome is Outcome.FAILED_APPLIED:
        # D1: measure the candidate's exposure with this outcome recorded, then undo the probe.
        cur.execute("SAVEPOINT exposure_probe")
        write_action(State.RECONCILE_REQUIRED)
        measured = _exposure(cur, exp.key)
        cur.execute("ROLLBACK TO SAVEPOINT exposure_probe")
    if reconcile_readback is None:
        effect = st.apply_outcome(exp.state, intent, outcome, exposure=measured)
    else:
        effect = st.reconcile(exp.state, intent.from_state, intent, outcome, exposure=measured)
    write_action(effect.state)
    # The open window ends when the runtime moved (VERIFIED into a stage) or the experiment left the window's
    # stage. It survives RECONCILE_REQUIRED (nothing proven yet) and a NOT_APPLIED return to the same stage.
    leaves = effect.state is not exp.state and effect.state is not State.RECONCILE_REQUIRED \
        and outcome is not Outcome.NOT_APPLIED
    if leaves or (outcome is Outcome.VERIFIED and effect.state in WINDOW_STAGES):
        _close_window(cur, exp.key, f"{row['kind']} {outcome.value} -> {effect.state.value}")
    _cas_update(cur, exp, state=effect.state.value, verified_stage=verified, last_action_id=row["id"],
                terminal_reason=(effect.reason.value if effect.reason else
                                 exp.terminal_reason.value if exp.terminal_reason else None))
    moved = _load(cur, exp.key)
    if outcome is Outcome.VERIFIED and effect.state in WINDOW_STAGES:
        _open_window(cur, moved, effect.state, action_id=row["id"])
    observed = (reconcile_readback or row["readback"] or {}).get("runtime")
    if effect.propose in (ActionKind.ROLLBACK, ActionKind.CLEANUP) and isinstance(observed, Mapping) and observed:
        # The follow-up intent targets the immutable baseline snapshot and still needs its own approval.
        _propose(cur, moved, effect.propose, target_runtime={"baseline": True}, expected_runtime_revision=observed,
                 proposed_by=controller_id, reason=effect.reason)
    return effect


def finalize(conn: Any, action_id: str, *, controller_id: str = "ab-controller",
             classify: Callable[[Mapping[str, Any], Any], Outcome] = classify_readback) -> Effect:
    """FINALIZE: judge the reported readback and commit the outcome, all or nothing."""

    with _tx(conn) as cur:
        row = _action(cur, action_id, lock=False)
        exp = _load(cur, row["experiment_id"])
        row = _action(cur, action_id)
        if row["status"] != "REPORTED":
            raise Conflict(f"action {action_id} is {row['status']}, not REPORTED")
        return _resolve(cur, exp, row, classify(row, row["readback"]), controller_id=controller_id)


def expire_claims(conn: Any, key: str) -> list[str]:
    """A claim whose lease ran out without a report is UNKNOWN: the runtime may have been mutated."""

    with _tx(conn) as cur:
        exp = _load(cur, key)
        cur.execute("SELECT * FROM ab.release_actions WHERE experiment_id = %s AND status = 'CLAIMED' "
                    "AND claim_expires_at < now() FOR UPDATE", (key,))
        expired = cur.fetchall()
        for row in expired:
            cur.execute("UPDATE ab.release_actions SET status = 'UNKNOWN', resulting_state = 'RECONCILE_REQUIRED', "
                        "resulting_verified_stage = from_verified_stage, finalized_at = now() WHERE id = %s", (row["id"],))
            effect = st.apply_outcome(exp.state, _intent(row), Outcome.UNKNOWN)
            _cas_update(cur, exp, state=effect.state.value, last_action_id=row["id"],
                        terminal_reason=exp.terminal_reason.value if exp.terminal_reason else None)
        return [str(row["id"]) for row in expired]


def reconcile(conn: Any, action_id: str, *, readback: Mapping[str, Any], controller_id: str = "ab-controller",
              classify: Callable[[Mapping[str, Any], Any], Outcome] = classify_readback) -> Effect:
    """RECONCILE: a fresh read-only readback resolves an UNKNOWN action. Still inconclusive → nothing changes."""

    with _tx(conn) as cur:
        row = _action(cur, action_id, lock=False)
        exp = _load(cur, row["experiment_id"])
        row = _action(cur, action_id)
        if exp.state is not State.RECONCILE_REQUIRED or row["status"] != "UNKNOWN":
            raise Conflict("only an UNKNOWN action of an experiment in RECONCILE_REQUIRED is reconciled")
        outcome = classify(row, readback)
        if outcome is Outcome.UNKNOWN:
            return Effect(State.RECONCILE_REQUIRED, exp.terminal_reason)   # still unproven: no write, no retry
        return _resolve(cur, exp, row, outcome, controller_id=controller_id, reconcile_readback=readback)


def action_row(conn: Any, action_id: str) -> dict:
    """One action, read-only (any role may read)."""

    with _tx(conn) as cur:
        return _action(cur, action_id, lock=False)


def open_action(conn: Any, key: str) -> dict | None:
    """The one open action (PROPOSED, APPROVED, CLAIMED, REPORTED or UNKNOWN), read-only."""

    with _tx(conn) as cur:
        cur.execute("SELECT * FROM ab.release_actions WHERE experiment_id = %s AND status = ANY(%s)", (key, list(OPEN)))
        return cur.fetchone()


def open_window(conn: Any, key: str) -> dict | None:
    """The open observation window of the stage the runtime was verified in, read-only."""

    with _tx(conn) as cur:
        cur.execute("SELECT * FROM ab.stage_windows WHERE experiment_id = %s AND closed_at IS NULL", (key,))
        return cur.fetchone()


def exposure(conn: Any, key: str) -> Exposure:
    with _tx(conn) as cur:
        return _exposure(cur, key)


def actions(conn: Any, key: str) -> list[dict]:
    with _tx(conn) as cur:
        cur.execute("SELECT * FROM ab.release_actions WHERE experiment_id = %s ORDER BY proposed_at, id", (key,))
        return list(cur.fetchall())


def connect(dsn: str) -> Any:
    return psycopg2.connect(dsn)


__all__ = ["Conflict", "Decided", "Experiment", "Exposure", "ExposureBlocked", "IntegrityError", "StaleVersion",
           "StoreError", "action_row", "actions", "approve_action", "approve_policy", "claim", "classify_readback", "connect",
           "decide", "expire_claims", "exposure", "finalize", "load", "migrate", "open_action", "open_window",
           "propose", "reconcile",
           "record_artifact", "record_baseline", "register", "report", "withdraw"]
