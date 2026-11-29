"""Local CLI for AB-2 experiment state (AB-2.4). Local development and simulation only — never GKE or production.

Each command logs in as the one PostgreSQL role its operation needs, from an environment variable:

  AB_DSN_REGISTRAR   register
  AB_DSN_APPROVER    approve-policy, approve-action        (approvals are recorded as local_simulation)
  AB_DSN_CONTROLLER  baseline, accept-rollback-path, tick, propose, finalize, reconcile
  AB_DSN_EXECUTOR    execute                               (fake executor only)
  any of them        show, actions                         (read-only)

A DSN must point at a loopback host, log in as exactly that role, and not be a superuser; anything else is
refused before a query runs. Credentials are read from the environment only and never printed.

``--simulate`` enables the local-simulation planner and fake runtime (a JSON state file). Without an evidence
file a tick has no telemetry and HOLDs (TELEMETRY_NOT_INSTRUMENTED); without ``--simulate`` it has no runtime
planner and proposals are BLOCKED. A tick never approves, executes or finalizes a fake success; ``execute`` only
reports a readback; ``finalize`` judges it. No command accepts a shell command.

  python -m ops.abtest.cli register policy.json
  python -m ops.abtest.cli approve-policy ab-ml-fraud.r1 --by owner@example --ref review-1
  python -m ops.abtest.cli baseline ab-ml-fraud.r1 baseline.json
  python -m ops.abtest.cli tick ab-ml-fraud.r1 --evidence evidence.json --simulate --runtime-state runtime.json
  python -m ops.abtest.cli approve-action <action-id> --by owner@example --ref ticket-1
  python -m ops.abtest.cli execute <action-id> --simulate --runtime-state runtime.json --fake apply
  python -m ops.abtest.cli finalize <action-id>
  python -m ops.abtest.cli show ab-ml-fraud.r1
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlsplit

from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.evaluate import OfflineArtifact, Sample, ServedCount, TrafficEvidence
from ops.abtest.state import STAGE_WEIGHTS, ActionKind, ApprovalMode, State

SIMULATION = "LOCAL_SIMULATION"
ROLES = {"registrar": "AB_DSN_REGISTRAR", "approver": "AB_DSN_APPROVER", "controller": "AB_DSN_CONTROLLER",
         "executor": "AB_DSN_EXECUTOR"}
_KEY = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_LOOPBACK = {"127.0.0.1", "localhost", "::1"}


class CliError(RuntimeError):
    pass


def _key(value: str) -> str:
    if not _KEY.fullmatch(value):
        raise argparse.ArgumentTypeError("experiment key must look like <slug>.r<revision>")
    return value


def _action_id(value: str) -> str:
    if not _UUID.fullmatch(value):
        raise argparse.ArgumentTypeError("action id must be a UUID")
    return value


def _json_file(path: str) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise CliError(f"{path} is not a readable JSON file") from error


def connect(role: str, environ: Mapping[str, str], connector: Callable[[str], Any] = store.connect) -> Any:
    """Log in as exactly ``ab_<role>`` on a loopback host; refuse superusers and other roles."""

    dsn = environ.get(ROLES[role], "")
    if not dsn:
        raise CliError(f"{ROLES[role]} is not set")
    if urlsplit(dsn).hostname not in _LOOPBACK:
        raise CliError(f"{ROLES[role]} must point at a loopback host (local simulation only)")
    conn = connector(dsn)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user")
        user, superuser = cur.fetchone()
    if user != f"ab_{role}" or superuser:
        conn.close()
        raise CliError(f"{ROLES[role]} must log in as ab_{role} without superuser rights (got {user})")
    return conn


# --------------------------------------------------------------------------------------------- simulation fixtures

def _load_runtime(path: str) -> ex.FakeRuntime:
    data = _json_file(path)
    return ex.FakeRuntime(data["current"], data.get("stamp"), int(data.get("candidate_requests", 0)))


def _save_runtime(path: str, runtime: ex.FakeRuntime) -> None:
    Path(path).write_text(json.dumps({"current": runtime.current, "stamp": runtime.stamp,
                                      "candidate_requests": runtime.candidate_requests}, indent=1, sort_keys=True) + "\n",
                          encoding="utf-8")


class SimulationPlanner:
    """Local-simulation planner: targets follow the stage weights; the current revision is the fake runtime."""

    def __init__(self, runtime: ex.FakeRuntime) -> None:
        self.runtime = runtime

    def target_runtime(self, exp: store.Experiment, target: State) -> Mapping[str, Any]:
        if target is State.PREPARED:
            return {"candidate": "deployed", "weights": [100, 0]}
        if target is State.PROMOTED_AND_VERIFIED:
            return {"champion": "candidate", "candidate_identity_sha256": exp.definition.candidate.sha256}
        return {"candidate": "deployed", "weights": list(STAGE_WEIGHTS[target])}

    def current_revision(self, exp: store.Experiment) -> Mapping[str, Any]:
        return dict(self.runtime.current)


class FixtureReader:
    """Evidence from a JSON fixture; timestamps are relative to the tick ("age_seconds")."""

    def __init__(self, data: Mapping[str, Any] | None) -> None:
        self.data = data or {}

    def offline_artifacts(self, exp: store.Experiment) -> Mapping[str, OfflineArtifact]:
        items = self.data.get("offline_artifacts")
        if not items:
            raise ctl.EvidenceUnavailable("NO_EVIDENCE_FILE", "no offline artifact fixture was given")
        return {name: OfflineArtifact(name, a["uri"], a["sha256"], a.get("verified_sha256"), a["labelled"], a["rows"],
                                      a["arm_identity_sha256"], a.get("dataset_ref"), a["metrics"])
                for name, a in items.items()}

    def traffic(self, exp: store.Experiment, window: Mapping[str, Any], *, now: float) -> TrafficEvidence:
        t = self.data.get("traffic")
        if not t:
            raise ctl.EvidenceUnavailable("TELEMETRY_NOT_INSTRUMENTED", "no traffic evidence (fixture) was given")
        seen = now - float(t["age_seconds"])
        return TrafficEvidence(now - float(t["started_ago_seconds"]), seen, "fixture://assignments", t["new_units"],
                               tuple(ServedCount(s["cohort"], s["assigned_arm"], s["served_arm"], s["fallback"],
                                                 s["requests"]) for s in t["served"]),
                               t["version_mismatches"],
                               {n: {arm: Sample(v, seen, f"fixture://{n}") for arm, v in arms.items()}
                                for n, arms in t.get("metrics", {}).items()},
                               {n: Sample(v, seen, f"fixture://{n}") for n, v in t.get("usage", {}).items()})


# --------------------------------------------------------------------------------------------- output

def _row(row: Mapping[str, Any] | None) -> dict | None:
    if row is None:
        return None
    return {"id": str(row["id"]), "kind": row["kind"], "status": row["status"], "from_state": row["from_state"],
            "target_state": row["target_state"], "approval_mode": row["approval_mode"],
            "approved_by": row["approved_by"], "execution_id": str(row["execution_id"]),
            "resulting_state": row["resulting_state"]}


def show(conn: Any, key: str) -> dict:
    exp = store.load(conn, key)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT decision, reasons, resulting_state FROM ab.gate_decisions WHERE experiment_id = %s "
                    "ORDER BY id DESC LIMIT 1", (key,))
        last = cur.fetchone()
    open_row = store.open_action(conn, key)
    return {"simulation": SIMULATION, "experiment": key, "state": exp.state.value, "verified_stage": exp.verified_stage,
            "terminal_reason": exp.terminal_reason.value if exp.terminal_reason else None, "version": exp.version,
            "pending_target": open_row["target_state"] if open_row else None, "open_action": _row(open_row),
            "last_decision": {"decision": last[0], "codes": sorted({r["code"] for r in last[1]}), "resulting_state": last[2]}
            if last else None,
            "exposure": store.exposure(conn, key).value,
            "reconciliation_required": exp.state is State.RECONCILE_REQUIRED
            or bool(open_row and open_row["status"] == "UNKNOWN")}


# --------------------------------------------------------------------------------------------- commands

def main(argv: Sequence[str] | None = None, *, environ: Mapping[str, str] = os.environ,
         connector: Callable[[str], Any] = store.connect, clock: Callable[[], float] = time.time) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("register").add_argument("policy")
    for name in ("approve-policy",):
        p = sub.add_parser(name)
        p.add_argument("key", type=_key)
        p.add_argument("--by", required=True)
        p.add_argument("--ref", required=True)
    p = sub.add_parser("baseline")
    p.add_argument("key", type=_key)
    p.add_argument("snapshot")
    p = sub.add_parser("accept-rollback-path")
    p.add_argument("key", type=_key)
    p.add_argument("--uri", required=True)
    p.add_argument("--sha256", required=True)
    p.add_argument("--path-kind", choices=["operator_handoff", "automated_executor"], required=True)
    for name in ("show", "actions"):
        sub.add_parser(name).add_argument("key", type=_key)
    p = sub.add_parser("tick")
    p.add_argument("key", type=_key)
    p.add_argument("--evidence")
    p.add_argument("--simulate", action="store_true")
    p.add_argument("--runtime-state")
    p = sub.add_parser("propose", help="owner-requested PROMOTE or RESTORE (the controller never proposes these alone)")
    p.add_argument("key", type=_key)
    p.add_argument("--kind", choices=["PROMOTE", "RESTORE"], required=True)
    p.add_argument("--simulate", action="store_true", required=True)
    p.add_argument("--runtime-state", required=True)
    p = sub.add_parser("approve-action")
    p.add_argument("action", type=_action_id)
    p.add_argument("--by", required=True)
    p.add_argument("--ref", required=True)
    p = sub.add_parser("execute")
    p.add_argument("action", type=_action_id)
    p.add_argument("--simulate", action="store_true", required=True)
    p.add_argument("--runtime-state", required=True)
    p.add_argument("--fake", choices=[b.value for b in ex.Behavior], required=True)
    p.add_argument("--lease", type=float, default=60.0)
    sub.add_parser("finalize").add_argument("action", type=_action_id)
    p = sub.add_parser("reconcile")
    p.add_argument("action", type=_action_id)
    p.add_argument("--simulate", action="store_true", required=True)
    p.add_argument("--runtime-state", required=True)
    p.add_argument("--inconclusive", action="store_true")
    args = parser.parse_args(argv)

    try:
        result = _run(args, environ, connector, clock)
    except (CliError, store.StoreError, ex.ExecutorRefused, ValueError, store.psycopg2.Error) as error:
        print(json.dumps({"simulation": SIMULATION, "error": f"{type(error).__name__}: {error}"}), file=sys.stderr)
        return 1
    print(json.dumps({"simulation": SIMULATION, **result}, indent=1, sort_keys=True, default=str))
    return 0


def _run(args: argparse.Namespace, environ: Mapping[str, str], connector: Callable[[str], Any],
         clock: Callable[[], float]) -> dict:
    command = args.command
    if command == "register":
        return {"registered": store.register(connect("registrar", environ, connector), _json_file(args.policy))}
    if command == "approve-policy":
        exp = store.approve_policy(connect("approver", environ, connector), args.key, approved_by=args.by,
                                   reference=args.ref, mode=ApprovalMode.LOCAL_SIMULATION)
        return {"experiment": args.key, "state": exp.state.value, "approval_mode": "local_simulation"}
    if command == "approve-action":
        store.approve_action(connect("approver", environ, connector), args.action, approved_by=args.by,
                             reference=args.ref, mode=ApprovalMode.LOCAL_SIMULATION)
        return {"action": args.action, "status": "APPROVED", "approval_mode": "local_simulation"}
    if command in ("show", "actions"):
        role = next((r for r in ROLES if environ.get(ROLES[r])), None)
        if role is None:
            raise CliError("set one AB_DSN_* variable to read")
        conn = connect(role, environ, connector)
        if command == "show":
            return show(conn, args.key)
        return {"experiment": args.key, "actions": [_row(a) for a in store.actions(conn, args.key)]}
    if command == "execute":
        runtime = _load_runtime(args.runtime_state)
        fake = ex.FakeExecutor(runtime, ex.Behavior(args.fake), executor_id="cli-fake-executor")
        report = ex.execute(connect("executor", environ, connector), args.action, fake, lease_seconds=args.lease,
                            clock=clock)
        _save_runtime(args.runtime_state, runtime)
        return {"action": report.action_id, "execution_id": report.execution_id, "execution": report.status.value,
                "detail": report.detail, "note": "a reported readback is evidence; only finalize decides"}
    conn = connect("controller", environ, connector)
    if command == "baseline":
        exp = store.record_baseline(conn, args.key, _json_file(args.snapshot))
        return {"experiment": args.key, "baseline_snapshot_sha256": exp.baseline_snapshot_sha256}
    if command == "accept-rollback-path":
        store.record_artifact(conn, args.key, kind="executor_acceptance", uri=args.uri, sha256=args.sha256,
                              produced_by="local-simulation",
                              detail={"rollback_path_kind": args.path_kind, "verified": True, "simulation": True})
        return {"experiment": args.key, "rollback_path": args.path_kind, "evidence": "local simulation, not a live test"}
    if command == "tick":
        planner = SimulationPlanner(_load_runtime(args.runtime_state)) if args.simulate and args.runtime_state else None
        reader = FixtureReader(_json_file(args.evidence) if args.evidence else None)
        tick = ctl.tick(conn, args.key, reader=reader, controller_id="cli-controller", planner=planner, clock=clock)
        warnings = [w for w, missing in (("no runtime planner: proposals are BLOCKED", planner is None),
                                         ("no evidence file: telemetry HOLDs", not args.evidence)) if missing]
        return {"experiment": args.key, "tick": tick.status.value, "state_before": tick.state_before.value,
                "state_after": tick.state_after.value, "decision": tick.decision.value if tick.decision else None,
                "duplicate_decision": tick.duplicate_decision, "action": tick.action_id, "reasons": list(tick.reasons),
                "warnings": warnings}
    if command == "propose":
        runtime = _load_runtime(args.runtime_state)
        exp = store.load(conn, args.key)
        planner = SimulationPlanner(runtime)
        kind = ActionKind(args.kind)
        target = planner.target_runtime(exp, State.PROMOTED_AND_VERIFIED) if kind is ActionKind.PROMOTE else {"baseline": True}
        action = store.propose(conn, args.key, kind, target_runtime=target,
                               expected_runtime_revision=planner.current_revision(exp), proposed_by="cli-owner-request")
        return {"experiment": args.key, "proposed": action, "kind": kind.value, "note": "needs an owner approval"}
    if command == "finalize":
        effect = store.finalize(conn, args.action, controller_id="cli-controller")
        return {"action": args.action, "state": effect.state.value, "outcome": store.action_row(conn, args.action)["status"]}
    if command == "reconcile":
        runtime = _load_runtime(args.runtime_state)
        fake = ex.FakeExecutor(runtime, ex.Behavior.INCONCLUSIVE if args.inconclusive else ex.Behavior.APPLY)
        readback = ex.reconcile_readback(conn, args.action, fake)
        effect = store.reconcile(conn, args.action, readback=readback, controller_id="cli-controller")
        return {"action": args.action, "state": effect.state.value, "outcome": store.action_row(conn, args.action)["status"]}
    raise CliError(f"unknown command {command}")   # pragma: no cover


if __name__ == "__main__":
    raise SystemExit(main())
