"""Release-executor contract (AB-2.4) and a fake runtime for local tests. No production adapter lives here.

Responsibilities stay separate: the controller proposes, the approver approves, an executor *claims* an approved
action, mutates the runtime once, reads the runtime back and *reports* that readback. The store (controller
role) FINALIZEs: it judges the readback against the action's immutable target and execution id. An executor
never finalizes, never moves an experiment (it has no write grant on ``ab.experiments``), never approves, and
never retries: a mutation whose outcome it cannot report is left to expire into UNKNOWN, and only a read-only
reconciliation (``reconcile_readback`` → ``store.reconcile``) resolves it.

Ownership is bounded: the claim carries a fixed lease (``claim_expires_at``, recorded once — AB-2.2 has no
heartbeat). An executor that cannot finish and report inside its lease does not report at all; the controller's
next tick turns the expired claim into UNKNOWN → RECONCILE_REQUIRED.

A production executor (AB-3/4/5, AB-6) implements ``RuntimeExecutor`` with scoped credentials, the release Lease
(``scripts/ci/release_lock.py``), a runtime precondition on ``expected_runtime_revision``, the ``execution_id``
stamped on every mutated object, a journal (``scripts/ci/production_release.py``) and a real readback. None of
that is implemented here; ``FakeRuntime``/``FakeExecutor`` only simulate outcomes in memory for tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import time
from typing import Any, Callable, Mapping, Protocol

from ops.abtest import store
from ops.abtest.state import ActionKind, ApprovalMode, OWNER_ONLY, State


class ExecutorRefused(store.StoreError):
    """The action is not in a state an executor may act on; nothing was claimed or changed."""


class ExecutionInterrupted(RuntimeError):
    """The mutation may or may not have happened (timeout, lost connection): never reported, never retried."""


@dataclass(frozen=True)
class ClaimedAction:
    """Everything an executor needs, copied from the immutable action row."""

    action_id: str
    execution_id: str
    experiment_id: str
    kind: ActionKind
    from_state: State
    target_state: State
    target_runtime: Mapping[str, Any]
    expected_runtime_revision: Mapping[str, Any]
    approved_by: str
    approval_mode: ApprovalMode
    approval_ref: str
    claimed_by: str
    claim_expires_at: float

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ClaimedAction":
        return cls(str(row["id"]), str(row["execution_id"]), row["experiment_id"], ActionKind(row["kind"]),
                   State(row["from_state"]), State(row["target_state"]), row["target_runtime"],
                   row["expected_runtime_revision"], row["approved_by"], ApprovalMode(row["approval_mode"]),
                   row["approval_ref"], row["claimed_by"], row["claim_expires_at"].timestamp())


class RuntimeExecutor(Protocol):
    executor_id: str

    def apply(self, action: ClaimedAction) -> None:
        """Mutate the runtime once towards ``action.target_runtime``, stamping ``action.execution_id``.

        Raise ``ExecutionInterrupted`` when the outcome is unknown. Must refuse to act when the runtime no longer
        equals ``action.expected_runtime_revision`` (precondition) — that is a NOT_APPLIED readback, not an error.
        """
        ...

    def readback(self, action: ClaimedAction) -> Mapping[str, Any]:
        """Read the runtime (read-only) in the store's readback contract."""
        ...


class ExecutionStatus(str, Enum):
    REPORTED = "REPORTED"          # readback reported; the controller finalizes it
    INTERRUPTED = "INTERRUPTED"    # outcome unknown; not reported; the claim will expire into UNKNOWN


@dataclass(frozen=True)
class ExecutionReport:
    action_id: str
    execution_id: str
    status: ExecutionStatus
    readback: Mapping[str, Any] | None = None
    detail: str = ""


def _approved(row: Mapping[str, Any]) -> None:
    status = row["status"]
    if status == "VERIFIED":
        raise ExecutorRefused(f"action {row['id']} is already VERIFIED: never executed twice")
    if status in ("UNKNOWN", "REPORTED", "CLAIMED"):
        raise ExecutorRefused(f"action {row['id']} is {status}: reconcile or finalize it, never re-run it")
    if status != "APPROVED" or not row["approved_by"]:
        raise ExecutorRefused(f"action {row['id']} is {status}: only an APPROVED action is executed")
    if ActionKind(row["kind"]) in OWNER_ONLY and row["approval_mode"] not in ("owner", "local_simulation"):
        raise ExecutorRefused(f"{row['kind']} needs an owner approval")


def execute(conn: Any, action_id: str, runtime: RuntimeExecutor, *, lease_seconds: float,
            clock: Callable[[], float] = time.time) -> ExecutionReport:
    """Claim → apply once → readback → report. Never finalizes, never retries. ``conn`` logs in as ab_executor."""

    _approved(store.action_row(conn, action_id))
    store.claim(conn, action_id, executor_id=runtime.executor_id, lease_seconds=lease_seconds)
    action = ClaimedAction.from_row(store.action_row(conn, action_id))
    try:
        runtime.apply(action)
    except ExecutionInterrupted as error:
        return ExecutionReport(action.action_id, action.execution_id, ExecutionStatus.INTERRUPTED,
                               detail=f"not reported, claim left to expire: {error}")
    if clock() > action.claim_expires_at:
        return ExecutionReport(action.action_id, action.execution_id, ExecutionStatus.INTERRUPTED,
                               detail="the lease expired during the mutation: not reported, reconcile")
    readback = runtime.readback(action)
    store.report(conn, action_id, executor_id=runtime.executor_id, readback=readback,
                 executor_ref=f"{runtime.executor_id}:{action.execution_id}")
    return ExecutionReport(action.action_id, action.execution_id, ExecutionStatus.REPORTED, readback)


def reconcile_readback(conn: Any, action_id: str, runtime: RuntimeExecutor) -> Mapping[str, Any]:
    """A read-only readback for an UNKNOWN action; the controller passes it to ``store.reconcile``."""

    row = store.action_row(conn, action_id)
    if row["status"] != "UNKNOWN":
        raise ExecutorRefused(f"action {action_id} is {row['status']}: only an UNKNOWN action is reconciled")
    return runtime.readback(ClaimedAction.from_row(row))


# --------------------------------------------------------------------------------------------- fakes (tests only)

class Behavior(str, Enum):
    APPLY = "apply"                                  # reach the target, stamped → VERIFIED after finalize
    NOT_APPLIED = "not_applied"                      # leave the runtime unchanged → NOT_APPLIED
    PARTIAL = "partial"                              # change to something else → FAILED_APPLIED
    INCONCLUSIVE = "inconclusive"                    # readback cannot conclude → UNKNOWN
    WRONG_EXECUTION_ID = "wrong_execution_id"        # target reached, stamped by someone else → UNKNOWN
    LOST_AFTER_MUTATION = "lost_after_mutation"      # mutate, then lose the connection before the report
    TIMEOUT = "timeout"                              # mutate, but take longer than the lease


@dataclass
class FakeRuntime:
    """In-memory runtime, independent of PostgreSQL. ``candidate_requests`` is cumulative, like a real counter."""

    current: dict[str, Any]
    stamp: str | None = None
    candidate_requests: int = 0
    traffic_per_apply: int = 10
    history: list[str] = field(default_factory=list)

    def exposure(self) -> dict[str, Any]:
        weights = self.current.get("weights", [100, 0])
        return {"candidate_deployed": "candidate" in self.current or weights[1] > 0,
                "candidate_weight": weights[1], "candidate_requests": self.candidate_requests}

    def mutate(self, runtime: Mapping[str, Any], stamp: str) -> None:
        self.current, self.stamp = dict(runtime), stamp
        if self.current.get("weights", [100, 0])[1] > 0:
            self.candidate_requests += self.traffic_per_apply
        self.history.append(stamp)


@dataclass
class FakeExecutor:
    """Configurable fake (tests and local simulation only). Exit status means nothing: only readback counts."""

    runtime: FakeRuntime
    behavior: Behavior = Behavior.APPLY
    executor_id: str = "fake-executor"
    partial_runtime: Mapping[str, Any] = field(default_factory=lambda: {"weights": [70, 30], "candidate": "partial"})
    sleep: Callable[[float], None] = time.sleep
    applied: list[str] = field(default_factory=list)

    def apply(self, action: ClaimedAction) -> None:
        if action.execution_id in self.applied:
            raise AssertionError("a fake execution was attempted twice")   # the protocol forbids it
        self.applied.append(action.execution_id)
        if self.runtime.current != dict(action.expected_runtime_revision) and self.behavior is not Behavior.NOT_APPLIED:
            return   # precondition failed: nothing is mutated, the readback shows the unchanged runtime
        if self.behavior is Behavior.NOT_APPLIED:
            return
        if self.behavior is Behavior.PARTIAL:
            self.runtime.mutate(self.partial_runtime, action.execution_id)
            return
        stamp = "someone-else" if self.behavior is Behavior.WRONG_EXECUTION_ID else action.execution_id
        self.runtime.mutate(action.target_runtime, stamp)
        if self.behavior is Behavior.LOST_AFTER_MUTATION:
            raise ExecutionInterrupted("connection lost after the mutation")
        if self.behavior is Behavior.TIMEOUT:
            self.sleep(max(0.0, action.claim_expires_at - time.time()) + 0.2)

    def readback(self, action: ClaimedAction) -> Mapping[str, Any]:
        return {"conclusive": self.behavior is not Behavior.INCONCLUSIVE, "execution_id": self.runtime.stamp,
                "runtime": dict(self.runtime.current), "exposure": self.runtime.exposure()}


__all__ = ["Behavior", "ClaimedAction", "ExecutionInterrupted", "ExecutionReport", "ExecutionStatus", "ExecutorRefused",
           "FakeExecutor", "FakeRuntime", "RuntimeExecutor", "execute", "reconcile_readback"]
