"""Dispatch a verified release plan: one typed executor per release-unit kind.

``scripts/ci/deploy_release.sh`` is a thin wrapper around this module. Before anything runs the
plan is re-verified against the catalog, the release units, the checked-out SHA and the image
manifest bytes (``release_policy.verify_release_plan``). The executor comes from the unit's kind,
never from a path in the plan, so a stale or edited plan cannot reach an arbitrary script.

Rehearsal units run in order under their resource locks; the first failure stops the release
(each rehearsal executor restores or parks its own workload). Production plans go to
``scripts/ci/production_release.py`` (candidate SandboxAgents, Helm image promotions, the
SandboxAgent fleet patch, the streaming stateful release), which rolls every changed unit back in
reverse order on failure and reconciles the runtime verification with the transaction. A production
plan runs only from a verified Jenkins handoff (``scripts/ci/release_handoff.py``): on the operator side
(owner decision D1), or, for a group whose executor is ``jenkins`` (``release/streaming`` only), on the
Jenkins controller with ``--jenkins``, which mints the restricted streaming release identity and refuses
every other group. The release verdict states the stage, the lifecycle state and whether production
changed.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from typing import Callable, Mapping, Sequence

from scripts.ci.catalog import CatalogError, load_catalog
from scripts.ci.release_policy import ReleasePolicyError, verify_release_plan
from scripts.ci.release_units import load_release_units

ROOT = Path(__file__).resolve().parents[2]
TOOLING = ["uv", "run", "--locked", "--project", "infra/docker/llm-agent-tooling", "python", "-m"]
Runner = Callable[[Sequence[str], Mapping[str, str]], int]


class DispatchError(RuntimeError):
    """The plan cannot be dispatched."""


@dataclass
class UnitOutcome:
    name: str
    kind: str
    commands: list[list[str]]
    exit_codes: list[int]
    status: str


def _image_args(unit: Mapping) -> list[str]:
    args: list[str] = []
    for name, reference in sorted(unit["images"].items()):
        args += ["--image", f"{name}={reference}"]
    return args


def commands_for(unit: Mapping, plan: Mapping, evidence: Path, *, prompt_registry: str = "") -> list[list[str]]:
    """The commands a rehearsal unit runs, by kind (a closed set)."""

    common = ["--unit", unit["name"], "--git-sha", plan["git_sha"], "--evidence-dir", str(evidence)]
    kind = unit["kind"]
    if kind == "rag-rehearsal":
        return [["scripts/ci/deploy/rag_pipeline.sh", *common, *_image_args(unit)]]
    if kind == "bounded-rehearsal":
        return [[*TOOLING, "scripts.ci.bounded_cd", "--contract", unit["contract"], *common, *_image_args(unit)]]
    if kind == "agent-staging":
        return [[*TOOLING, "scripts.ci.agent_staging", *common, *_image_args(unit), "--contract", unit["contract"],
                 "--target-namespace", unit["target_namespace"], "--image-manifest", plan["image_manifest_path"],
                 "--environment", plan["environment"], "--kube-context", plan["kube_context"]]]
    if kind == "registry-gate":
        return [[*TOOLING, "scripts.ci.registry_gate", *common, "--registry", prompt_registry]]
    raise DispatchError(f"release unit {unit['name']} of kind {kind} is not a rehearsal executor")


def _run(argv: Sequence[str], env: Mapping[str, str]) -> int:
    return subprocess.run(list(argv), cwd=ROOT, env={**os.environ, **env}, check=False).returncode


def dispatch_rehearsal(plan: Mapping, evidence_root: Path, *, run: Runner = _run, locks=None,
                       prompt_registry: str = "") -> dict:
    outcomes: list[UnitOutcome] = []
    failure = ""
    lock_names = sorted({unit["lock"] for unit in plan["units"]})

    def body() -> None:
        nonlocal failure
        for unit in plan["units"]:
            evidence = evidence_root / unit["name"]
            evidence.mkdir(parents=True, exist_ok=True)
            env = {"RELEASE_UNIT": unit["name"]}
            commands = commands_for(unit, plan, evidence, prompt_registry=prompt_registry)
            codes = []
            for command in commands:
                codes.append(run(command, env))
                if codes[-1] != 0:
                    break
            status = "PASS" if len(codes) == len(commands) and all(code == 0 for code in codes) else "FAIL"
            outcomes.append(UnitOutcome(unit["name"], unit["kind"], commands, codes, status))
            if status != "PASS":
                failure = f"release unit {unit['name']} failed; later units were not deployed"
                return

    if locks is None:
        body()
    else:
        with locks.hold(lock_names):
            body()
    not_run = [unit["name"] for unit in plan["units"][len(outcomes):]]
    return {
        "verdict": "PASS" if not failure and not not_run else "FAIL",
        "stage": "rehearsal", "production_changed": False, "git_sha": plan["git_sha"],
        "release_branch": plan["release_branch"], "locks": lock_names, "failure": failure or None,
        "units": [outcome.__dict__ for outcome in outcomes], "not_run": not_run,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


def _git_head() -> str:
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                          check=True).stdout.strip()


def _locks(namespace: str, holder: str, api: str | None):
    from scripts.ci.k8s_api import Client
    from scripts.ci.release_lock import KubeLeaseApi, ReleaseLocks

    return ReleaseLocks(KubeLeaseApi(Client.from_environment(api), namespace), namespace, holder)


# Production exit codes: a verified release still pending the Agent Registry publication is not a plain
# success, and a critical state (rollback failed, recovery required) is distinguishable from a failure.
PRODUCTION_EXIT = {"RELEASE_COMPLETE": 0, "DEPLOYED_PENDING_REGISTRY": 3, "ROLLBACK_FAILED": 4,
                   "RECOVERY_REQUIRED": 4}


def _jenkins_identity(args: argparse.Namespace, plan: Mapping, private: Path) -> str | None:
    """``--jenkins``: refuse every group but a Jenkins-executed one, then mint its restricted identity.

    Returns the refusal, or None after pointing KUBECONFIG and the production context at the minted
    identity (the token lives in ``private``, outside the archived evidence, removed afterwards).
    """

    from scripts.ci import streaming_identity

    if plan.get("executor") != "jenkins":
        return (f"Jenkins does not execute {plan.get('release_branch')} production (owner decision D1): archive the "
                "handoff for the operator")
    if args.production_context and args.production_context != streaming_identity.CONTEXT:
        return f"--jenkins runs only in context {streaming_identity.CONTEXT}"
    if args.production_identity != streaming_identity.PRINCIPAL:
        return f"--jenkins runs only as {streaming_identity.PRINCIPAL}"
    try:
        identity = streaming_identity.resolve(private)
    except streaming_identity.StreamingIdentityError as error:
        return str(error)
    os.environ.update(identity.environment())
    args.production_context = identity.context
    return None


def _production(args: argparse.Namespace, units, holder: str) -> int:  # type: ignore[no-untyped-def]
    """Verify the handoff, then run the production transaction (operator side, or Jenkins with --jenkins)."""

    if not args.jenkins:
        return _production_transaction(args, units, holder)
    private = Path(tempfile.mkdtemp(prefix="streaming-release-identity."))
    try:
        plan = json.loads(args.plan.read_text(encoding="utf-8"))
        refusal = _jenkins_identity(args, plan, private)
        if refusal:
            print(f"release_dispatch: refused before any deployment: {refusal}", flush=True)
            return 2
        return _production_transaction(args, units, holder)
    finally:
        shutil.rmtree(private, ignore_errors=True)


def _production_transaction(args: argparse.Namespace, units, holder: str) -> int:  # type: ignore[no-untyped-def]
    from scripts.ci import deploy_identity, production_release, release_handoff, runtime_verify
    from scripts.ci.k8s_api import Client, KubeError
    from scripts.ci.release_lock import LockError
    from scripts.ci.sandbox_agents import new_execution_id
    from scripts.ci.sandbox_candidate import ClientKube

    context = args.production_context
    if not args.production_identity:
        print("release_dispatch: refused before any deployment: --production-identity (the approved principal) is "
              "required", flush=True)
        return 2
    if not args.handoff or not args.handoff_sha256:
        print("release_dispatch: refused before any deployment: a production plan runs only from a verified Jenkins "
              "handoff (--handoff <dir> --handoff-sha256 <digest from the Jenkins console>)", flush=True)
        return 2
    if args.plan.resolve() != (args.handoff / "release-plan.json").resolve():
        print("release_dispatch: refused before any deployment: --plan must be the handoff's release-plan.json", flush=True)
        return 2
    handoff, problems = release_handoff.verify(args.handoff, args.handoff_sha256, head_sha=_git_head(),
                                               production_context=context,
                                               production_identity=args.production_identity)
    if problems:
        print(f"release_dispatch: refused before any deployment: handoff verification failed: {problems}", flush=True)
        return 2
    plan = json.loads(args.plan.read_text(encoding="utf-8"))
    streaming = any(unit["kind"] == "streaming-stateful" for unit in plan["units"])
    try:
        # Refuse before any mutation when the post-promotion verification could not reach the same
        # cluster: discovering that after a promotion would force a rollback. The streaming executor
        # reads its runtime back through the same context, so it has no separate campaign target.
        if not streaming:
            runtime_verify.guard_target(os.environ, context)
        if not context or context == "in-cluster":
            raise production_release.ProductionReleaseError("an explicit production kube context is required")
    except (runtime_verify.VerificationError, production_release.ProductionReleaseError) as error:
        print(f"release_dispatch: refused before any deployment: {error}", flush=True)
        return 2
    if not args.execute:
        print("DRY RUN: handoff verified; the production transaction runs with --execute only")
        return 0
    execution_id = new_execution_id()
    evidence_root = (args.evidence_dir or args.handoff / "operator") / execution_id
    evidence_root.mkdir(parents=True, exist_ok=True)
    manifest_data = json.loads((args.handoff / "image-manifest.json").read_text(encoding="utf-8"))

    checkpoints: list = []  # filled once the locks and the proxy client exist

    def agent_verify(expected) -> bool:  # type: ignore[no-untyped-def]
        result = runtime_verify.run_checks(runtime_verify.checks_for(plan["units"]), evidence_root / "runtime",
                                           expected=expected, production_context=context,
                                           checkpoint=checkpoints[0] if checkpoints else None)
        (evidence_root / "runtime-verdict.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n",
                                                             encoding="utf-8")
        return result["verdict"] == "PASS"

    try:
        # One identity for the whole transaction: the locks, the SandboxAgent units and Helm all go
        # through the explicit production context (an operator workstation has no in-cluster token).
        with production_release.kubectl_proxy(context) as api:
            client = Client(api)
            # B: the explicit context authenticates as the approved principal (proxy and kubeconfig views),
            # before any lock or mutation; the locks then go through this same proxy client.
            principal = deploy_identity.verify(args.production_identity, context, client)
            print(f"release_dispatch: production identity verified: {principal}", flush=True)
            if args.api:
                raise production_release.ProductionReleaseError("--api is not accepted for production: the locks must "
                                                                "use the verified production context")
            locks = _locks(units.lock_namespace, holder, api)

            def checkpoint() -> None:
                locks.renew()
                deploy_identity.verify(args.production_identity, context, client)

            checkpoints.append(checkpoint)
            streaming_runtime = None
            if streaming:
                from scripts.ci import streaming_release

                streaming_runtime = streaming_release.KubeRuntime(
                    client, context, streaming_release.load_contract(ROOT / streaming_release.CONTRACT))
            with locks.hold(sorted({unit["lock"] for unit in plan["units"]})):
                report = production_release.run(
                    plan, context, manifest_data, execute=True, kube=ClientKube(client),
                    verify=None if streaming else agent_verify, streaming_runtime=streaming_runtime,
                    evidence=evidence_root / "units", checkpoint=checkpoint,
                    journal_path=evidence_root / "transaction-journal.json", execution_id=execution_id,
                    handoff={"sha256": args.handoff_sha256, "jenkins": (handoff or {}).get("jenkins")})
    except (KubeError, LockError, production_release.ProductionReleaseError) as error:
        # LockError includes deploy_identity.IdentityError and the ownership errors.
        journal = evidence_root / "transaction-journal.json"
        print(f"release_dispatch: production transaction stopped: {error}"
              + (f"; recovery: python -m scripts.ci.production_release recovery-plan --journal {journal}"
                 if journal.is_file() else "; nothing was deployed"), flush=True)
        return 2
    (evidence_root / "release-verdict.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n",
                                                        encoding="utf-8")
    print(json.dumps({key: report.get(key) for key in ("verdict", "execution_id", "production_changed", "failure")},
                     sort_keys=True))
    print(f"RELEASE_STATUS {report['verdict']} evidence={evidence_root}")
    return PRODUCTION_EXIT.get(report["verdict"], 1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--execute", action="store_true", help="without it, only verify and print the commands")
    parser.add_argument("--catalog", type=Path, default=ROOT / "jenkins/catalog/components.json")
    parser.add_argument("--units", type=Path, default=ROOT / "jenkins/catalog/release-units.json")
    parser.add_argument("--api", default=os.environ.get("K8S_API"), help="local API proxy for locks (dry runs)")
    parser.add_argument("--production-context", default="", help="production promotion only")
    parser.add_argument("--handoff", type=Path, help="production only: the archived Jenkins handoff directory")
    parser.add_argument("--handoff-sha256", default="", help="production only: digest from the Jenkins console")
    parser.add_argument("--production-identity", help="production only: must equal the approved identity")
    parser.add_argument("--evidence-dir", type=Path, help="production only: operator evidence root")
    parser.add_argument("--jenkins", action="store_true",
                        help="production only, on the Jenkins controller: execute a Jenkins-executed group "
                             "(release/streaming) as the minted streaming release identity; refuses every other group")
    args = parser.parse_args(argv)
    try:
        catalog = load_catalog(args.catalog)
        catalog.validate(ROOT)
        units = load_release_units(args.units)
        units.validate(ROOT, catalog)
        plan = json.loads(args.plan.read_text(encoding="utf-8"))
        if plan.get("stage") != "production":
            manifest = Path(plan.get("image_manifest_path", ""))
            verify_release_plan(catalog, units, plan, head_sha=_git_head(),
                                manifest_path=manifest if manifest.is_absolute() else ROOT / manifest)
    except (CatalogError, ReleasePolicyError, OSError, ValueError) as error:
        print(f"release_dispatch: refused: {error}", flush=True)
        return 2
    holder = os.environ.get("BUILD_TAG") or f"local-{os.getpid()}"
    if plan["stage"] == "production":
        # The plan, its manifest and every identity are verified against the handoff (release_handoff).
        return _production(args, units, holder)
    evidence_root = Path(plan["evidence_dir"])
    evidence_root.mkdir(parents=True, exist_ok=True)
    if not args.execute:
        for unit in plan["units"]:
            for command in commands_for(unit, plan, evidence_root / unit["name"]):
                print("DRY RUN:", unit["name"], " ".join(command))
        return 0
    from scripts.ci.k8s_api import KubeError
    from scripts.ci.release_lock import LockError

    try:
        report = dispatch_rehearsal(plan, evidence_root, locks=_locks(units.lock_namespace, holder, args.api),
                                    prompt_registry=os.environ.get("PROMPT_REGISTRY_URL", ""))
    except (KubeError, LockError) as error:
        # No cluster access or a held lock: nothing was deployed; say so plainly.
        print(f"release_dispatch: refused before any deployment: release locks unavailable: {error}", flush=True)
        return 2
    (evidence_root / "release-verdict.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n",
                                                        encoding="utf-8")
    print(json.dumps({key: report.get(key) for key in ("verdict", "stage", "production_changed", "failure")},
                     sort_keys=True))
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
