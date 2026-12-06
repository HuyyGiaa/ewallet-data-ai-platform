"""One production release transaction across the production release-unit kinds.

A verified production plan lists its units in dependency order. Each kind has one executor:

* ``sandbox-candidate``     scripts/ci/sandbox_candidate.py (creates, verifies and always deletes the
                            candidate SandboxAgents; it changes nothing that needs a rollback)
* ``helm-image-promotion``  scripts/ci/promote.py (image-only ``helm upgrade --atomic``)
* ``fleet-image-promotion`` scripts/ci/fleet_promote.py (JSON patch of the SandboxAgent image)
* ``streaming-stateful``    scripts/ci/streaming_release.py (Feature Writer and Flink images, stop with
                            savepoint, restore, verify; it reads the runtime back and decides its own
                            rollback, because a Flink restore after external output is not a rollback).
                            Its group holds no other unit (release_units), so the Helm baseline, the
                            Agent Registry follow-up and the Agent runtime verifier do not apply to it.

Fail-closed rules:

* ``execute`` needs a runtime verifier; without one the transaction refuses before any mutation.
* Every mutation is preceded by a lock checkpoint (``ReleaseLocks.renew``) and a durable journal entry
  (``transaction-journal.json``, written atomically) naming the unit, the previous revision or image and
  the target, so an interrupted process leaves a deterministic recovery plan
  (``python -m scripts.ci.production_release recovery-plan --journal <file>``).
* The first failure stops the release, including an exception raised by the verifier. Every unit this
  run may have changed (attempted, not only confirmed) is rolled back in reverse order; the original
  failure stays the reported cause and each rollback error is listed.
* Ownership is re-proven before and after every mutation and before any rollback. When it cannot be
  proven - confirmed loss (``LockLost``), an unverifiable Lease (``LockOwnershipUnknown``: API error,
  timeout, lost renewal response) or a changed deployment identity (``deploy_identity.IdentityError``)
  - no further mutation runs, NOT EVEN an automatic rollback: another release may hold the lock, or the
  credentials are not the approved ones. Recovery is by the journal, by hand (``RECOVERY_REQUIRED``).
* A Helm release left in an ambiguous state (pending, unreadable, unchanged revision but not deployed or
  with another manifest) is ``STATE_UNKNOWN``: no automated action, ``RECOVERY_REQUIRED``.

Lifecycle states (``verdict``):

    CHECKED_NOT_EXECUTED       no approval or no --execute; nothing changed
    FAILED_NOTHING_CHANGED     failed before any production mutation (candidate cleaned up)
    FAILED_ROLLED_BACK         failed after mutations; every one was rolled back and verified
    ROLLBACK_FAILED            a rollback failed or could not be proven safe (critical)
    RECOVERY_REQUIRED          lock lost, candidate cleanup incomplete, or state unknown (critical)
    DEPLOYED_PENDING_REGISTRY  runtime verified; Agent Registry publication pending its own approval
    RELEASE_COMPLETE           runtime verified and nothing registered changed (or reconciled later by
                               scripts/ci/registry_release.py)

Nothing changes without ``execute`` and ``PROMOTION_APPROVED=yes``; production credentials are never
implied (an explicit kube context is required and must not be the in-cluster Jenkins identity).
"""

from __future__ import annotations

import argparse
import contextlib
from dataclasses import asdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Callable, Mapping, Sequence

from scripts.ci import fleet_promote, promote, registry_release, sandbox_candidate, streaming_release
from scripts.ci import release_state as rs
from scripts.ci.release_lock import OwnershipUncertain

SUCCESS = frozenset({"RELEASE_COMPLETE", "DEPLOYED_PENDING_REGISTRY"})
# A JobManager rollout that did not recover: the StatefulSet controller does not always replace a failed
# Pod -0 when the template is reverted (OrderedReady; a Pod stuck terminating). The release identity may
# not delete Pods, so this is an owner procedure under the owner's own identity, never Jenkins.
JOBMANAGER_RECOVERY = [
    "only if ml-platform/pod/streaming-flink-jobmanager-0 is not Ready on previous_image (image_patches); the release "
    "lock is held by nobody else",
    "read: statefulset/streaming-flink-jobmanager template image, status.currentRevision/updateRevision/readyReplicas; "
    "pod -0 uid, controller-revision-hash, imageID, deletionTimestamp, nodeName",
    "if the template image is not previous_image: image-only JSON patch (test uid, test image) to previous_image",
    "if -0 is not at status.updateRevision and not Ready: kubectl -n ml-platform delete pod streaming-flink-jobmanager-0 "
    "(graceful); wait until -0 is recreated at updateRevision and Ready on previous_image",
    "if -0 stays Terminating: force-delete (--grace-period=0 --force) only after proving its container no longer runs "
    "(node gone or kubelet reports it exited); never two JobManagers",
    "never delete the HA ConfigMaps (cluster-id ewallet-streaming), checkpoints or savepoints; no offset reset",
    "exec into -0: REST /overview shows the TaskManager registered, free slots and no job",
    "resume features then cdc-landing from exactly the savepoints above (flink run -s, never --allowNonRestoredState)",
    "verify RUNNING, the restored path, a completed checkpoint after the restore, committed source offsets at or "
    "beyond the boundary, one feature-writer member",
]
SELF_VERIFYING = frozenset({"streaming-stateful"})
AGENT_KINDS = frozenset({"sandbox-candidate", "helm-image-promotion", "fleet-image-promotion"})
CRITICAL = frozenset({"ROLLBACK_FAILED", "RECOVERY_REQUIRED"})


class ProductionReleaseError(RuntimeError):
    """The transaction cannot start, or a unit failed."""


@contextlib.contextmanager
def kubectl_proxy(context: str):  # type: ignore[no-untyped-def]
    """``kubectl --context <production> proxy`` on a free loopback port; yields its URL.

    The CD API client (scripts/ci/k8s_api.py) then keeps its create-only, uid-precondition and
    JSON-patch semantics under the explicit production identity, never the in-cluster Jenkins token.
    """

    import re
    import subprocess

    if not context or context == "in-cluster":
        raise ProductionReleaseError("an explicit production kube context is required")
    process = subprocess.Popen(["kubectl", "--context", context, "proxy", "--port", "0", "--address", "127.0.0.1"],
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        line = process.stdout.readline() if process.stdout else ""
        match = re.search(r"127\.0\.0\.1:([0-9]+)", line)
        if not match:
            raise ProductionReleaseError("kubectl proxy did not start for the production context")
        yield f"http://127.0.0.1:{match.group(1)}"
    finally:
        process.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=10)


Verify = Callable[[Mapping[str, Any]], bool]


class Journal:
    """Durable, append-only record of a production transaction (atomic rewrite with fsync per event).

    It is the recovery contract after a crash: which units were attempted, what may have changed,
    the previous revisions and images, and the verification state. ``None`` path = in memory (tests).
    """

    def __init__(self, path: Path | None, header: Mapping[str, Any]) -> None:
        self.path = path
        self.data: dict[str, Any] = {"schema": 1, **header, "events": [], "state": "STARTED"}
        self._flush()

    def event(self, name: str, /, **fields: Any) -> None:
        self.data["events"].append({"event": name, "at": datetime.now(timezone.utc).isoformat(), **fields})
        self._flush()

    def finish(self, state: str) -> None:
        self.data["state"] = state
        self._flush()

    def _flush(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(self.data, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(self.path)


PREREQUISITES = (
    "re-establish the approved deployment identity: kubectl --context <ctx> auth whoami must return the handoff's "
    "production_identity",
    "re-establish lock ownership: no other holder in ewallet-cicd release-lock-* Leases (take the lock first)",
)
CANDIDATE_RULE = ("read the object; act only if it still has this uid and the ewallet.io/cicd-execution label of this "
                  "execution, and its current state is understood; then delete with a uid precondition (never by name "
                  "alone) and confirm its ActorTemplate is gone. Another uid or label: not ours, leave it and escalate")


def _helm_action(item: Mapping[str, Any], observed: Mapping[str, Any] | None) -> dict[str, Any]:
    """The recovery step for one unverified Helm attempt, from the same policy as the automated rollback."""

    previous = {"revision": item.get("previous_revision"), "manifest_sha256": item.get("previous_manifest_sha256"),
                "images": item.get("previous_images")}
    base = {"release": item["release"], "namespace": item["namespace"], "previous": previous,
            "target_images": item.get("target_images"), "prerequisites": list(PREREQUISITES)}
    if not previous["manifest_sha256"] or not previous["images"] or item.get("previous_status") not in (None, "deployed"):
        # An older journal (before the fingerprint was recorded) never gets a rollback recommendation.
        return {**base, "action": "helm-manual-inspection", "decision": "STATE_UNKNOWN",
                "reason": "the journal lacks the pre-mutation fingerprint; inspect by hand, no rollback recommended"}
    if observed is None:
        return {**base, "action": "helm-observe-then-decide", "decision": None,
                "observe": [f"helm history {item['release']} -n {item['namespace']} --kube-context <ctx> --max 1 -o json",
                            f"python -m scripts.ci.production_release observe-helm --release {item['release']} "
                            f"--namespace {item['namespace']} --context <ctx>"],
                "rules": list(promote.RECOVERY_RULES)}
    decision, reason = promote.rollback_decision(previous, observed.get("latest"), observed.get("current"),
                                                 after_rollback=bool(observed.get("after_rollback")))
    action = {"NOT_CHANGED": "none-helm-unchanged", "RESTORED": "none-helm-restored",
              "ROLLBACK": "helm-guarded-rollback", "STATE_UNKNOWN": "helm-manual-inspection"}[decision]
    step = {**base, "action": action, "decision": decision, "reason": reason}
    if decision == "ROLLBACK":
        step["command"] = (f"helm rollback {item['release']} {previous['revision']} -n {item['namespace']} "
                           "--kube-context <ctx> --wait --timeout 15m")
        step["then"] = ("re-observe and re-run recovery-plan with after_rollback=true: only RESTORED (deployed, the "
                        "recorded manifest SHA-256 and images) completes recovery; Helm's exit code alone does not")
    return step


def recovery_plan(journal: Mapping[str, Any], observed: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Deterministic recovery actions from a journal (read-only planning; it never contacts a cluster).

    A mutation counts as possibly applied from the moment it was journaled as attempted until a
    later event proves it rolled back, unchanged or verified. ``observed`` optionally maps a Helm release
    to read-only observations (``latest``: history entry, ``current``: manifest fingerprint,
    ``after_rollback``) collected with ``observe-helm``; the decision is promote.rollback_decision, the
    same policy as the automated rollback.
    """

    actions: list[dict[str, Any]] = []
    events = list(journal.get("events") or [])
    state = journal.get("state")
    closed = {(e.get("unit"), e.get("target")) for e in events
              if e.get("event") in {"rolled-back", "not-changed"}}
    verified = state in SUCCESS  # the verified runtime confirms every attempted mutation
    candidates: dict[str, dict[str, Any]] = {}
    skipped: dict[str, dict[str, Any]] = {}
    for item in events:
        kind = item.get("event")
        if kind == "helm-upgrade-attempted" and not verified and (item["unit"], item["release"]) not in closed:
            actions.append(_helm_action(item, (observed or {}).get(item["release"]) if observed is not None else None))
        elif kind == "fleet-patch-attempted" and not verified and (item["unit"], item["agent"]) not in closed:
            actions.append({"action": "sandboxagent-restore-image", "namespace": "ewallet-sandbox", "name": item["agent"],
                            "uid": item["uid"], "previous_image": item["previous_image"],
                            "target_image": item["target_image"], "prerequisites": list(PREREQUISITES),
                            "rule": "only if uid and spec.byo.deployment.image still equal uid/target_image: JSON patch "
                                    "(test uid, test target_image, replace previous_image); otherwise a concurrent "
                                    "change - do not overwrite, escalate"})
        elif kind == "candidate-created":
            candidates[item["name"]] = item
        elif kind == "candidates-deleted":
            for name in item.get("names", []):
                candidates.pop(name, None)
        elif kind == "candidate-cleanup-skipped":
            for candidate in item.get("candidates", []):
                skipped[candidate["name"]] = {**candidate, "reason": item.get("reason")}
        elif kind == "candidate-snapshot-prefix":
            actions.append({"action": "gcs-remove-exact-prefix", "prefix": item["prefix"],
                            "rule": "remove objects under exactly this prefix only (owner cleanup, never a parent "
                                    "prefix and never a fleet campaign prefix)"})
    for name in sorted(set(candidates) | set(skipped)):
        record = {**candidates.get(name, {}), **skipped.get(name, {})}
        actions.append({"action": "candidate-recovery", "namespace": record.get("namespace", "ewallet-sandbox"),
                        "name": name, "uid": record.get("uid"), "execution_id": journal.get("execution_id"),
                        "release_sha": journal.get("git_sha"), "label": "ewallet.io/cicd-execution",
                        "last_known_state": record.get("last_known_state"),
                        "cleanup_status": record.get("cleanup_status", "NOT_PROVEN_DELETED"),
                        "skipped_reason": record.get("reason"), "prerequisites": list(PREREQUISITES),
                        "rule": CANDIDATE_RULE})
    streaming = [e for e in events if str(e.get("event", "")).startswith("streaming-")]
    if streaming and state not in SUCCESS | {"FAILED_NOTHING_CHANGED", "CHECKED_NOT_EXECUTED", "FAILED_ROLLED_BACK"}:
        actions.append({
            "action": "streaming-recovery", "prerequisites": list(PREREQUISITES),
            "savepoints": [{k: e.get(k) for k in ("job", "job_id", "path", "image")} for e in streaming
                           if e["event"] == "streaming-savepoint"],
            "image_patches": [{k: e.get(k) for k in ("workload", "uid", "previous_image", "target_image")}
                              for e in streaming if e["event"] == "streaming-patch-attempted"],
            "submitted": [{k: e.get(k) for k in ("job", "job_id", "savepoint", "image")} for e in streaming
                          if e["event"] == "streaming-submitted"],
            "output_boundary": next((e.get("end") for e in streaming if e["event"] == "streaming-output-boundary"),
                                    None),
            "jobmanager": JOBMANAGER_RECOVERY,
            "rule": "read the JobManager (flink list, savepoints) and the output topics first. Never restore a "
                    "pre-release savepoint over output the new image already wrote, never --allowNonRestoredState, "
                    "never reset Kafka offsets or bootstrap. Either continue with the new image from its latest "
                    "savepoint, or roll back after reconciling Delta/Redis rows past the output boundary (DP3), "
                    "with the owner's decision"})
    for item in events:
        if item.get("event") == "ownership-unproven":
            actions.insert(0, {"action": "lock-and-identity-check", "state": item.get("state"),
                               "rule": "before anything else: read the release Leases in ewallet-cicd and the "
                                       "authenticated principal; act only after proving no other release holds "
                                       "the lock and the credentials are the approved identity"})
    if state not in {"RELEASE_COMPLETE", "DEPLOYED_PENDING_REGISTRY", "FAILED_ROLLED_BACK", "FAILED_NOTHING_CHANGED",
                     "CHECKED_NOT_EXECUTED"}:
        actions.append({"action": "verify-runtime", "rule": "streaming: both Flink jobs RUNNING with a checkpoint after "
                        "their restore and one writer in its group" if streaming else "run agent_replay.sh status and "
                        "the E2E cases against the recovered state before any new release"})
    if state == "DEPLOYED_PENDING_REGISTRY":
        actions.append({"action": "registry-publication", "rule": "follow registry.procedure of the release verdict "
                        "under its own approval"})
    # Owner cleanup and no-op decisions are not recovery.
    benign = {"gcs-remove-exact-prefix", "registry-publication", "none-helm-unchanged", "none-helm-restored"}
    critical = [a for a in actions if a["action"] not in benign]
    if not critical and state not in SUCCESS | {"FAILED_ROLLED_BACK", "FAILED_NOTHING_CHANGED", "CHECKED_NOT_EXECUTED"}:
        critical = ["state"]
    return {"state": state, "git_sha": journal.get("git_sha"), "recovery_required": bool(critical),
            "actions": actions}


def expectations(plan: Mapping[str, Any], helm: list[promote.UnitPromotion], revisions: Mapping[str, int],
                 fleet: list[fleet_promote.AgentPromotion]) -> dict[str, Any]:
    """What the runtime must show after this transaction (input to runtime_verify reconciliation)."""

    images: dict[str, str] = {}
    for unit in plan["units"]:
        if unit["kind"] == "helm-image-promotion" and unit["helm"]["release"] == "llm-agent":
            images["ewallet-agents/Deployment/fraud-coordinator"] = unit["images"]["g3-byo-coordinator"]
        elif unit["kind"] == "helm-image-promotion" and unit["helm"]["release"] == "llm-agent-mcp":
            for server in sandbox_candidate.MCP_SERVERS:
                images[f"ewallet-mcp/Deployment/{server}"] = unit["images"]["mcp-tools"]
        elif unit["kind"] == "fleet-image-promotion":
            for agent in ("feature-rag-specialist", "drift-specialist"):
                images[f"ewallet-sandbox/SandboxAgent/{agent}"] = unit["images"]["g3-byo-coordinator"]
        elif unit["kind"] == "streaming-stateful":
            for workload in ("StatefulSet/streaming-flink-jobmanager", "Deployment/streaming-flink-taskmanager"):
                images[f"ml-platform/{workload}"] = unit["images"]["flink-block-a"]
            images["ml-platform/Deployment/feature-writer"] = unit["images"]["streaming-sinks"]
    return {"git_sha": plan["git_sha"], "helm_revisions": dict(revisions), "images": images,
            "upgraded": [item.release for item in helm if item.status == "UPGRADED"],
            "patched": [item.agent for item in fleet if item.status == "PROMOTED"]}


def run(plan: Mapping[str, Any], context: str, manifest: Mapping[str, Any], *, execute: bool, kube: Any,
        helm_runner: promote.Runner = rs.run_command, verify: Verify | None = None,
        forward: Callable[[], contextlib.AbstractContextManager[str]] | None = None,
        evidence: Path | None = None, checkpoint: Callable[[], None] | None = None,
        journal_path: Path | None = None, execution_id: str | None = None,
        handoff: Mapping[str, Any] | None = None, streaming_runtime: Any = None,
        release_root: Path | None = None) -> dict[str, Any]:
    if plan.get("stage") != "production":
        raise ProductionReleaseError("only a production plan runs the production transaction")
    if not context or context == "in-cluster":
        raise ProductionReleaseError("an explicit production kube context is required")
    kinds = {unit["kind"] for unit in plan["units"]}
    if execute and verify is None and kinds - SELF_VERIFYING:
        raise ProductionReleaseError("a production release with --execute needs its runtime verifier; refused before "
                                     "any mutation")
    if "streaming-stateful" in kinds and (len(plan["units"]) != 1 or streaming_runtime is None):
        raise ProductionReleaseError("a streaming release is the plan's only unit and needs its runtime; refused before "
                                     "any mutation")
    # One approval for every production mutation: the candidate SandboxAgents, the fleet patch and Helm
    # (promote.py reads the same variable). Without it every unit is checked, nothing is changed.
    approved = execute and os.environ.get("PROMOTION_APPROVED") == "yes"
    execution_id = execution_id or sandbox_candidate.sa.new_execution_id()
    journal = Journal(journal_path, {"git_sha": plan["git_sha"], "release_branch": plan.get("release_branch"),
                                     "context": context, "execution_id": execution_id, "approved": approved,
                                     "handoff_sha256": (handoff or {}).get("sha256"),
                                     "intent": plan.get("intent"), "rollback_baseline": plan.get("rollback_baseline"),
                                     "approval_mode": plan.get("approval_mode"),
                                     "units": [u["name"] for u in plan["units"]]})
    helm: list[promote.UnitPromotion] = []
    fleet: list[fleet_promote.AgentPromotion] = []
    candidates: list[dict[str, Any]] = []
    revisions: dict[str, int] = {}
    streaming: list[streaming_release.Outcome] = []
    failure, failed_unit, lock_lost, lock_state = "", None, False, None
    forward = forward or (lambda: sandbox_candidate.kubectl_forward(context, sandbox_candidate.sa.load_contract()))
    check = checkpoint or (lambda: None)
    # Baseline of both Helm releases (read-only): a release this run does not upgrade must stay at it.
    # Agent Platform releases only; a streaming release touches no Helm release.
    if kinds & AGENT_KINDS:
        try:
            revisions.update({release: promote.current_revision(helm_runner, release, namespace, context)
                              for release, namespace in sorted(rs.RELEASE_NAMESPACE.items())})
        except (promote.PromotionError, rs.ReleaseStateError, ValueError) as error:
            journal.finish("FAILED_NOTHING_CHANGED")
            raise ProductionReleaseError(f"cannot read the Helm baseline: {error}") from error
        journal.event("baseline", helm_revisions=dict(revisions))

    def target_images(unit_name: str) -> list[str]:
        return sorted(next(u["images"] for u in plan["units"] if u["name"] == unit_name).values())

    def helm_attempt(unit_name: str) -> Callable[[promote.UnitPromotion], None]:
        def record(item: promote.UnitPromotion) -> None:
            try:
                check()
            except BaseException:
                item.status = "NOT_STARTED"  # helm never ran
                raise
            # Durable before helm upgrade runs: everything the recovery decision needs, nothing sensitive
            # (revision, status, manifest SHA-256, image references).
            journal.event("helm-upgrade-attempted", unit=unit_name, release=item.release, namespace=item.namespace,
                          previous_revision=item.previous_revision, previous_status="deployed",
                          previous_manifest_sha256=item.previous_manifest_sha256,
                          previous_images=list(item.previous_images), target_images=target_images(unit_name))
        return record

    def fleet_attempt(unit_name: str) -> Callable[[fleet_promote.AgentPromotion], None]:
        def record(item: fleet_promote.AgentPromotion) -> None:
            journal.event("fleet-patch-attempted", unit=unit_name, agent=item.agent, uid=item.uid,
                          previous_image=item.previous_image, target_image=item.target_image)
        return record

    with tempfile.TemporaryDirectory(prefix="production-release.") as directory:
        for unit in plan["units"]:
            try:
                check()
                journal.event("unit-started", unit=unit["name"], kind=unit["kind"])
                if unit["kind"] == "sandbox-candidate":
                    contract = sandbox_candidate.sa.load_contract()
                    journal.event("candidate-snapshot-prefix", unit=unit["name"],
                                  prefix=sandbox_candidate.sa.snapshot_prefix(contract, plan["git_sha"], execution_id))
                    report = sandbox_candidate.run(
                        kube, unit, plan, manifest, execute=approved, forward=forward, execution_id=execution_id,
                        checkpoint=check,
                        emit=lambda event, unit_name=unit["name"]: journal.event(event.pop("event"), unit=unit_name,
                                                                                **event),
                        evidence=(evidence / unit["name"]) if evidence else None)
                    candidates.append({k: v for k, v in report.__dict__.items() if k != "ownership_error"})
                    if report.ownership_error is not None:
                        raise report.ownership_error  # cleaned up already; stop as an ownership failure
                    if report.status not in {"PASS", "CHECKED_NOT_EXECUTED"}:
                        raise ProductionReleaseError(f"{unit['name']}: {report.failure_code}: "
                                                     f"{'; '.join(report.problems[:3])}")
                elif unit["kind"] == "helm-image-promotion":
                    item = promote.promote_unit(helm_runner, unit, plan["git_sha"], context, Path(directory), approved,
                                                helm, before_mutation=helm_attempt(unit["name"]))
                    if item.status == "UPGRADED":
                        revisions[item.release] = promote.current_revision(helm_runner, item.release, item.namespace,
                                                                           context)
                        journal.event("helm-upgraded", unit=unit["name"], release=item.release,
                                      revision=revisions[item.release])
                        check()  # the upgrade may have run up to 25 minutes: prove ownership again
                elif unit["kind"] == "fleet-image-promotion":
                    fleet_promote.promote(kube, unit, execute=approved, record=fleet,
                                          before_mutation=fleet_attempt(unit["name"]), checkpoint=check)
                    check()  # after the last SandboxAgent readiness wait
                elif unit["kind"] == "streaming-stateful":
                    root = release_root or streaming_release.ROOT
                    executor = streaming_release.Release(
                        unit, runtime=streaming_runtime, approved=approved, checkpoint=check, release_root=root,
                        contract=streaming_release.load_contract(root / unit["contract"]),
                        rollback_baseline=str(plan.get("rollback_baseline") or ""), release_sha=plan["git_sha"],
                        emit=lambda event, unit_name=unit["name"], **fields: journal.event(event, unit=unit_name,
                                                                                         **fields))
                    streaming.append(executor.out)  # kept even if an ownership failure interrupts it
                    outcome = executor.run()
                    if outcome.status not in {"RELEASED", "NOT_CHANGED", "CHECKED_NOT_EXECUTED"}:
                        raise ProductionReleaseError(f"{unit['name']}: {outcome.status}: {outcome.failure}")
                    check()
                else:
                    raise ProductionReleaseError(f"{unit['name']}: kind {unit['kind']} is not a production executor")
                journal.event("unit-finished", unit=unit["name"])
            except OwnershipUncertain as error:
                failure, failed_unit, lock_lost, lock_state = str(error), unit["name"], True, error.state
                break
            except Exception as error:  # every failure, typed or not, enters the same recovery path
                failure, failed_unit = (str(error) if isinstance(error, (ProductionReleaseError, promote.PromotionError,
                                                                         rs.ReleaseStateError,
                                                                         fleet_promote.FleetPromotionError))
                                        else f"{unit['name']}: {type(error).__name__}: {str(error)[:300]}"), unit["name"]
                break
        expected = expectations(plan, helm, revisions, fleet)
        verification: dict[str, Any] = {"status": "NOT_RUN"}
        if not failure and approved and not kinds - SELF_VERIFYING:
            # The streaming executor read the runtime back itself (jobs restored, checkpoint, offsets,
            # digests, writer group); a verified outcome is the runtime verification.
            verification = {"status": "PASS", "source": "streaming_release readback",
                            "streaming": [o.verification for o in streaming]}
            journal.event("verification-finished", **verification)
        elif not failure and approved:
            try:
                check()
                journal.event("verification-started", expected=expected)
                passed = verify(expected) if verify is not None else False
                verification = {"status": "PASS" if passed is True else "FAIL"}
                if passed is not True:
                    failure = "runtime verification failed after promotion"
            except OwnershipUncertain as error:
                failure, lock_lost, lock_state = str(error), True, error.state
                verification = {"status": "NOT_RUN", "reason": error.state}
            except Exception as error:  # a verifier crash is a failed verification, never a pass
                failure = f"runtime verification raised {type(error).__name__}: {str(error)[:300]}"
                verification = {"status": "ERROR", "error": failure}
            journal.event("verification-finished", **verification)
    rollback_errors: list[str] = []
    if failure and not lock_lost:
        # A rollback is a production mutation too: it runs only while ownership and identity still hold.
        try:
            check()
        except OwnershipUncertain as error:
            lock_lost, lock_state = True, error.state
            journal.event("rollback-skipped", reason=str(error), state=error.state)
        except Exception as error:  # an unexpected checkpoint failure: ownership unproven, fail closed
            lock_lost, lock_state = True, "LOCK_OWNERSHIP_UNKNOWN"
            journal.event("rollback-skipped", reason=f"{type(error).__name__}: {error}", state=lock_state)
    if failure and not lock_lost and kinds & AGENT_KINDS:
        journal.event("rollback-started", failure=failure)
        contract = sandbox_candidate.sa.load_contract()
        # Reverse plan order: the Coordinator, then the fleet, then MCP. Rollbacks never raise; any
        # unexpected exception is still recorded as a rollback error.
        for unit in reversed(plan["units"]):
            try:
                if unit["kind"] == "helm-image-promotion":
                    mine = [i for i in helm if i.name == unit["name"]]
                    rollback_errors += promote.rollback(helm_runner, mine, context)
                    for i in mine:
                        if i.status in {"ROLLED_BACK", "NOT_CHANGED"}:
                            journal.event("rolled-back" if i.status == "ROLLED_BACK" else "not-changed",
                                          unit=unit["name"], target=i.release)
                elif unit["kind"] == "fleet-image-promotion":
                    rollback_errors += fleet_promote.rollback(kube, contract, fleet)
                    for i in fleet:
                        if i.status in {"ROLLED_BACK", "NOT_CHANGED"}:
                            journal.event("rolled-back" if i.status == "ROLLED_BACK" else "not-changed",
                                          unit=unit["name"], target=i.agent)
            except Exception as error:
                rollback_errors.append(f"{unit['name']}: rollback raised {type(error).__name__}: {str(error)[:200]}")
    changed = (any(i.status in {"UPGRADED", "ROLLED_BACK", "ROLLBACK_FAILED"} for i in helm)
               or any(i.status in {"PATCHED", "PROMOTED", "ROLLED_BACK", "ROLLBACK_FAILED", "ROLLBACK_NOT_READY"}
                      for i in fleet)
               or any(o.changed for o in streaming))
    # The streaming executor decided its own rollback (see the module docstring).
    rollback_errors += [error for o in streaming for error in o.rollback_errors]
    streaming_recovery = [o.status for o in streaming if o.status == "RECOVERY_REQUIRED"]
    cleanup_incomplete = [r for report in candidates for r in report.get("cleanup_incomplete") or []]
    registry: dict[str, Any] = {"status": "NOT_APPLICABLE"}
    state_unknown = [i.name for i in helm if i.status == "STATE_UNKNOWN"]
    if lock_lost or cleanup_incomplete or state_unknown or streaming_recovery:
        state = "RECOVERY_REQUIRED"
    elif rollback_errors:
        state = "ROLLBACK_FAILED"
    elif failure:
        # Attempts that provably changed nothing (NOT_CHANGED) do not count as a rolled-back change.
        state = "FAILED_ROLLED_BACK" if changed else "FAILED_NOTHING_CHANGED"
    elif not approved:
        state = "CHECKED_NOT_EXECUTED"
    elif not kinds & AGENT_KINDS:
        state = "RELEASE_COMPLETE"
    else:
        registry = registry_release.requirement(
            plan, coordinator_changed=any(i.release == "llm-agent" and i.status == "UPGRADED" for i in helm),
            fleet_changed=any(i.status == "PROMOTED" for i in fleet))
        state = "RELEASE_COMPLETE" if registry["status"] == "NOT_REQUIRED" else "DEPLOYED_PENDING_REGISTRY"
    if lock_lost:
        journal.event("ownership-unproven", state=lock_state, failure=failure)
    journal.finish(state)
    created = any(report.get("cleanup") for report in candidates)
    return {
        "verdict": state, "stage": "production", "git_sha": plan["git_sha"], "execution_id": execution_id,
        "production_changed": changed,
        # Candidates are additive objects in the production namespace, removed before the verdict.
        "candidate_objects_created": created, "candidate_cleanup_incomplete": cleanup_incomplete,
        "failure": failure or None, "failed_unit": failed_unit, "lock_lost": lock_lost, "lock_state": lock_state,
        "state_unknown": state_unknown,
        "rollback_errors": rollback_errors, "verification": verification, "expected_runtime": expected,
        "registry": registry, "recovery": recovery_plan(journal.data),
        "units": {"candidates": candidates, "helm": [i.__dict__ for i in helm], "fleet": [asdict(i) for i in fleet],
                  "streaming": [asdict(o) for o in streaming]},
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    plan = sub.add_parser("recovery-plan", help="read-only: the recovery actions a journal requires")
    plan.add_argument("--journal", type=Path, required=True)
    plan.add_argument("--observed", type=Path, help="observe-helm output per release (JSON object)")
    look = sub.add_parser("observe-helm", help="read-only Helm observation for recovery-plan (history, fingerprint)")
    look.add_argument("--release", required=True, choices=sorted(rs.RELEASE_NAMESPACE))
    look.add_argument("--namespace", required=True)
    look.add_argument("--context", required=True)
    look.add_argument("--after-rollback", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "observe-helm":
        if not args.context or args.context == "in-cluster":
            parser.error("an explicit production context is required")
        latest, current = promote.observe(rs.run_command, args.release, args.namespace, args.context)
        print(json.dumps({args.release: {"latest": latest, "current": current, "after_rollback": args.after_rollback}},
                         indent=2, sort_keys=True))
        return 0
    try:
        journal = json.loads(args.journal.read_text(encoding="utf-8"))
        observed = json.loads(args.observed.read_text(encoding="utf-8")) if args.observed else None
    except (OSError, ValueError) as error:
        parser.error(f"cannot read the journal or observations: {error}")
    result = recovery_plan(journal, observed)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if result["recovery_required"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
