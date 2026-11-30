"""Shared pieces of the local real-process executors (AB-3 ``ml_local``, AB-4 ``llm_local``).

* ``LocalRuntimeBase`` — the release lock (a file lock standing in for the release Lease) and the mutation
  journal (``<run>/runtime/journal/<execution_id>.jsonl``) every local executor writes before it mutates.
* ``rollback_drill`` — the verified rollback path AB-2 requires before traffic: baseline → an exposed drill
  runtime → baseline on the real runtime, each step verified by readback and stamp, the candidate removed
  afterwards, and the hashed evidence recorded as ``executor_acceptance``.
* ``verify_serving`` — D2 (AB4_CONTROL_HEALTH_DECISION): routing back to the control is not, by itself, proof
  that the service recovered. A baseline-restoring readback (ROLLBACK, RESTORE, CLEANUP) whose routing reached
  the target is conclusive only when a serving probe of the control also passes; otherwise it is reported
  inconclusive — the store records UNKNOWN → RECONCILE_REQUIRED, the verified routing stays in the readback,
  and nothing is mutated again (a reconcile re-reads and re-probes).

Runtime specifics (what to read back, how to mutate) stay in the two harnesses.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import fcntl
import hashlib
import json
from pathlib import Path
import time
from typing import Any, Callable, Iterator, Mapping, Protocol

from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.state import ActionKind, ApprovalMode


class LocalRuntimeBase:
    """Lock and journal of a local ``RuntimeExecutor``; subclasses set ``run_dir`` and implement apply/readback."""

    run_dir: Path

    @contextmanager
    def _lease(self) -> Iterator[None]:
        lock = self.run_dir / "runtime/executor.lock"
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open("w") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ex.ExecutionInterrupted("another executor holds the local release lock") from error
            yield

    def _journal(self, action: ex.ClaimedAction, step: str, **detail: Any) -> None:
        path = self.run_dir / "runtime/journal" / f"{action.execution_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"at": time.time(), "action": action.action_id, "kind": action.kind.value,
                                     "step": step, **detail}, sort_keys=True, default=str) + "\n")


RESTORES_BASELINE = frozenset({ActionKind.ROLLBACK, ActionKind.RESTORE, ActionKind.CLEANUP})


@dataclass(frozen=True)
class ServingHealth:
    """The control's serving health, from an end-to-end probe (never a bare readiness 200)."""

    healthy: bool
    problem: str = ""                       # e.g. rate_limited, unavailable, timeout, identity_mismatch
    checks: Mapping[str, Any] = field(default_factory=dict)


def verify_serving(readback: Mapping[str, Any], action: ex.ClaimedAction | None,
                   probe: Callable[[], ServingHealth]) -> dict[str, Any]:
    """Add the control's serving health to a baseline-restoring readback; unhealthy → inconclusive."""
    out = dict(readback)
    routed = (action is not None and action.kind in RESTORES_BASELINE and readback.get("conclusive") is True
              and readback.get("runtime") == dict(action.target_runtime)
              and readback.get("execution_id") == action.execution_id)
    if not routed:
        return out          # routing itself decides (NOT_APPLIED / FAILED_APPLIED / UNKNOWN), as before
    health = probe()
    out.update(routing_verified=True,
               control_serving={"healthy": health.healthy, "problem": health.problem, "checks": dict(health.checks)})
    if not health.healthy:
        out["conclusive"] = False
        out["detail"] = f"routing restored to the control; serving not verified: {health.problem}"
    return out


class DrillRuntime(Protocol):
    executor_id: str

    def apply(self, action: ex.ClaimedAction) -> None: ...

    def readback(self, action: ex.ClaimedAction | None = None) -> Mapping[str, Any]: ...


def rollback_drill(conn: Any, exp: store.Experiment, runtime: DrillRuntime, *, drill: str,
                   exposed: Mapping[str, Any], remove_candidate: Callable[[], bool],
                   candidate_gone: Callable[[], bool], evidence: Path, mode: str, produced_by: str) -> dict:
    baseline = runtime.readback()["runtime"]
    if baseline != exp.baseline_snapshot:
        raise ValueError("the live runtime is not the recorded baseline: no drill")
    steps = []
    for name, target in (("expose", dict(exposed)), ("rollback", baseline)):
        stamp = f"drill-{name}-{int(time.time())}"
        action = ex.ClaimedAction("drill", stamp, drill, ActionKind.ROLLBACK, exp.state, exp.state, target,
                                  runtime.readback()["runtime"], "drill", ApprovalMode.LOCAL_SIMULATION, "drill",
                                  runtime.executor_id, time.time() + 600)
        runtime.apply(action)
        readback = runtime.readback(action)
        steps.append({"step": name, "target": target, "readback": readback,
                      "verified": readback["runtime"] == target and readback["execution_id"] == stamp})
    removed = remove_candidate()   # the drill leaves nothing deployed behind
    passed = all(step["verified"] for step in steps) and candidate_gone()
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text(json.dumps({"experiment": exp.key, "drill_experiment": drill, "mode": mode, "passed": passed,
                                    "steps": steps, "candidate_removed": removed}, indent=1, sort_keys=True,
                                   default=str) + "\n")
    if not passed:
        return {"rollback_drill": "FAILED", "evidence": str(evidence)}
    digest = hashlib.sha256(evidence.read_bytes()).hexdigest()
    store.record_artifact(conn, exp.key, kind="executor_acceptance", uri=f"file://{evidence}", sha256=digest,
                          produced_by=produced_by,
                          detail={"rollback_path_kind": "automated_executor", "verified": True, "mode": mode,
                                  "scope": "local real processes, not GKE"})
    return {"rollback_drill": "PASSED", "evidence": f"file://{evidence}", "sha256": digest}
