"""Release dispatch: re-verification, typed executors, ordering, fail-first and locks (offline, fake runner)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from scripts.ci.release_dispatch import DispatchError, commands_for, dispatch_rehearsal


ROOT = Path(__file__).resolve().parents[2]
SHA = "0123456789abcdef0123456789abcdef01234567"


def ref(name: str) -> str:
    return f"registry.example/ewallet/{name}@sha256:" + "a" * 64


def unit(name: str, kind: str, images: dict[str, str], lock: str = "cicd-agent-platform", contract: str = "c.json"):
    return {"name": name, "kind": kind, "images": images, "lock": lock, "contract": contract}


PLAN = {"git_sha": SHA, "release_branch": "release/coordinator", "kube_context": "in-cluster",
        "units": [unit("mcp-servers", "bounded-rehearsal", {"mcp-tools": ref("mcp-tools")}),
                  unit("agent-fleet", "bounded-rehearsal", {"g3-byo-coordinator": ref("g3")}),
                  unit("coordinator", "bounded-rehearsal", {"g3-byo-coordinator": ref("g3")})]}


class FakeLocks:
    def __init__(self) -> None:
        self.held: list[list[str]] = []

    def hold(self, names):  # type: ignore[no-untyped-def]
        from contextlib import contextmanager

        @contextmanager
        def held():
            self.held.append(list(names))
            yield names

        return held()


class DispatchTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.evidence = Path(directory.name)

    def test_units_run_in_plan_order_under_their_locks(self) -> None:
        calls: list[list[str]] = []
        locks = FakeLocks()
        report = dispatch_rehearsal(PLAN, self.evidence, run=lambda argv, env: calls.append(list(argv)) or 0, locks=locks)
        self.assertEqual("PASS", report["verdict"])
        self.assertFalse(report["production_changed"])
        self.assertEqual([["cicd-agent-platform"]], locks.held)
        self.assertEqual(["mcp-servers", "agent-fleet", "coordinator"], [call[call.index("--unit") + 1] for call in calls])

    def test_the_first_failure_stops_the_release(self) -> None:
        calls: list[list[str]] = []

        def run(argv, env):  # type: ignore[no-untyped-def]
            calls.append(list(argv))
            return 1 if "mcp-servers" in argv else 0

        report = dispatch_rehearsal(PLAN, self.evidence, run=run, locks=FakeLocks())
        self.assertEqual("FAIL", report["verdict"])
        self.assertEqual(["agent-fleet", "coordinator"], report["not_run"])
        self.assertEqual(1, len(calls))

    def test_executors_come_from_the_kind_never_from_the_plan(self) -> None:
        rag = commands_for(unit("rag-pipeline", "rag-rehearsal", {"rag-ingestion": ref("rag")}), PLAN, self.evidence)
        self.assertEqual("scripts/ci/deploy/rag_pipeline.sh", rag[0][0])
        bounded = commands_for(PLAN["units"][0], PLAN, self.evidence)[0]
        self.assertIn("scripts.ci.bounded_cd", bounded)
        for kind in ("helm-image-promotion", "fleet-image-promotion", "kubectl-apply"):
            with self.subTest(kind), self.assertRaises(DispatchError):
                commands_for(unit("x", kind, {}), PLAN, self.evidence)

    def test_the_streaming_rehearsal_is_only_the_flink_image_smoke(self) -> None:
        smoke = unit("streaming-image-smoke", "bounded-rehearsal", {"flink-block-a": ref("flink")},
                     lock="cicd-streaming", contract="jenkins/cd/streaming.contract.json")
        (command,) = commands_for(smoke, PLAN, self.evidence)
        self.assertIn("scripts.ci.bounded_cd", command)
        self.assertIn(f"flink-block-a={ref('flink')}", command)
        for kind in ("streaming-stateful", "streaming-verification"):
            with self.subTest(kind), self.assertRaises(DispatchError):
                commands_for(unit("streaming-production", kind, {}), PLAN, self.evidence)

    def test_the_historical_block_a_campaign_is_not_a_release_path(self) -> None:
        """scripts/ci/streaming_verify.py is kept byte-exact for the protected CI/CD evidence (reproduction
        only); no release unit, dispatcher or production executor reaches it."""
        units = json.loads((ROOT / "jenkins/catalog/release-units.json").read_text())["units"]
        self.assertNotIn("streaming-verification", {u["kind"] for u in units.values()})
        for module in ("release_dispatch", "production_release", "release_policy", "release_units", "streaming_release"):
            with self.subTest(module):
                self.assertNotIn("streaming_verify", (ROOT / f"scripts/ci/{module}.py").read_text())
        self.assertNotIn("streaming_verify", (ROOT / "jenkins/pipeline/componentPipeline.groovy").read_text())

    def jenkins(self, plan: dict, **overrides):  # type: ignore[no-untyped-def]
        import argparse

        from scripts.ci import release_dispatch, streaming_identity

        args = argparse.Namespace(**{"production_context": "", "production_identity": streaming_identity.PRINCIPAL,
                                     **overrides})
        return release_dispatch._jenkins_identity(args, plan, self.evidence / "private")

    def test_jenkins_refuses_every_operator_group_before_minting_anything(self) -> None:
        """D1 regression: Agent/LLM production stays an operator handoff even with --jenkins."""
        for branch in ("release/coordinator", "release/agent-fleet", "release/rag", "release/prompt-registry"):
            with self.subTest(branch):
                refusal = self.jenkins({"release_branch": branch, "executor": "operator"})
                self.assertIn("owner decision D1", refusal)
        self.assertIn("D1", self.jenkins({"release_branch": "release/streaming"}))  # executor missing
        self.assertFalse((self.evidence / "private").exists())

    def test_jenkins_runs_only_as_the_pinned_streaming_identity(self) -> None:
        plan = {"release_branch": "release/streaming", "executor": "jenkins"}
        self.assertIn("runs only as", self.jenkins(plan, production_identity="system:serviceaccount:ewallet-ci:jenkins"))
        self.assertIn("runs only in context", self.jenkins(plan, production_context="gke-prod"))
        # Off the controller there is no in-cluster API: refused, nothing minted.
        saved = os.environ.pop("KUBERNETES_SERVICE_HOST", None)
        try:
            self.assertIn("BLOCKED", self.jenkins(plan))
        finally:
            if saved is not None:
                os.environ["KUBERNETES_SERVICE_HOST"] = saved

    def test_registry_gate_receives_the_registry_url(self) -> None:
        gate = commands_for(unit("prompt-registry-gate", "registry-gate", {}, contract=None), PLAN, self.evidence,
                            prompt_registry="http://registry.invalid")[0]
        self.assertEqual("http://registry.invalid", gate[gate.index("--registry") + 1])


class CliTests(unittest.TestCase):
    def test_a_tampered_or_stale_plan_is_refused_before_anything_runs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            plan = Path(tmp) / "plan.json"
            plan.write_text(json.dumps({"schema_version": 1, "units": [{"handler": "scripts/llm_agent/deploy_atomic.sh"}]}))
            result = subprocess.run([sys.executable, "-m", "scripts.ci.release_dispatch", "--plan", str(plan), "--execute"],
                                    cwd=ROOT, capture_output=True, text=True, env={**os.environ, "K8S_API": "http://127.0.0.1:9"})
        self.assertEqual(2, result.returncode)
        self.assertIn("refused: release plan names the removed handler", result.stdout)

    def test_no_cluster_access_refuses_before_any_deployment(self) -> None:
        """Seen on the local controller preflight: without an in-cluster token the dispatcher must fail
        with a clear message, not a traceback, and run nothing."""
        from scripts.ci import release_dispatch
        from scripts.ci.k8s_api import KubeError

        def no_cluster(*args):  # type: ignore[no-untyped-def]
            raise KubeError("no in-cluster ServiceAccount token")

        with tempfile.TemporaryDirectory() as tmp:
            plan = {"stage": "rehearsal", "evidence_dir": tmp, "git_sha": SHA, "release_branch": "release/x",
                    "kube_context": "in-cluster", "units": []}
            path = Path(tmp) / "plan.json"
            path.write_text(json.dumps(plan))
            original = (release_dispatch.verify_release_plan, release_dispatch._locks, release_dispatch._git_head)
            release_dispatch.verify_release_plan = lambda *a, **k: None
            release_dispatch._locks = no_cluster
            release_dispatch._git_head = lambda: SHA
            try:
                code = release_dispatch.main(["--plan", str(path), "--execute"])
            finally:
                release_dispatch.verify_release_plan, release_dispatch._locks, release_dispatch._git_head = original
        self.assertEqual(2, code)

    def production_main(self, context: str, env: dict[str, str]) -> tuple[int, list]:  # type: ignore[type-arg]
        """Run the production path with every mutation seam replaced by a recorder."""
        from scripts.ci import release_dispatch

        calls: list = []
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "manifest.json"
            manifest.write_text(json.dumps({"git_sha": SHA, "images": {}}))
            plan = {"stage": "production", "evidence_dir": tmp, "git_sha": SHA, "release_branch": "release/coordinator",
                    "kube_context": context, "image_manifest_path": str(manifest), "units": []}
            path = Path(tmp) / "plan.json"
            path.write_text(json.dumps(plan))
            original = (release_dispatch.verify_release_plan, release_dispatch._locks, release_dispatch._git_head)
            release_dispatch.verify_release_plan = lambda *a, **k: None
            release_dispatch._locks = lambda *a: calls.append("locks") or FakeLocks()
            release_dispatch._git_head = lambda: SHA
            saved = dict(os.environ)
            os.environ.pop("AGI_ENV", None)
            os.environ.update(env)
            try:
                code = release_dispatch.main(["--plan", str(path), "--execute", "--production-context", context])
            finally:
                os.environ.clear()
                os.environ.update(saved)
                release_dispatch.verify_release_plan, release_dispatch._locks, release_dispatch._git_head = original
        return code, calls

    def test_production_is_refused_before_any_lock_when_verification_would_read_another_cluster(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_file = Path(tmp) / "agi.env"
            env_file.write_text("CTX=kind-local\n")
            for context, env in (("gke-prod", {}), ("gke-prod", {"AGI_ENV": str(env_file)}),
                                 ("in-cluster", {"AGI_ENV": str(env_file)})):
                with self.subTest(context=context, env=bool(env)):
                    code, calls = self.production_main(context, env)
                    self.assertEqual(2, code)
                    self.assertEqual([], calls)  # no lock taken, no proxy, no transaction

    def test_the_shell_entry_point_is_a_thin_locked_wrapper(self) -> None:
        text = (ROOT / "scripts/ci/deploy_release.sh").read_text()
        self.assertIn("uv run --locked --project infra/docker/llm-agent-tooling python -m scripts.ci.release_dispatch", text)
        self.assertNotIn("deploy_atomic", text)


if __name__ == "__main__":
    unittest.main()
