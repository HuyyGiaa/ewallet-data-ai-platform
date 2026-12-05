"""scripts/mlops/serve_model.sh against a fake kubectl: deploy remembers the
previous slot image, rollback restores it, production is never addressed."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/mlops/serve_model.sh"
CONTEXT = "gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev"
OLD = "registry.example/fraud@sha256:" + "a" * 64
NEW = "registry.example/fraud@sha256:" + "b" * 64

# Keeps the slot's "<image> <version>" in $FAKE_STATE and logs every call.
FAKE_KUBECTL = r"""#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
case "$*" in
  *"get inferenceservice"*jsonpath=\{.spec*) cat "$FAKE_STATE" 2>/dev/null ;;
  *"get inferenceservice"*) echo True ;;
  *"get pod"*) echo "imageid-$(cut -d' ' -f1 "$FAKE_STATE")" ;;
  *"apply -f -"*)
    doc=$(cat)
    image=$(grep -m1 'image:' <<<"$doc" | awk '{print $2}')
    version=$(grep -m1 'model-version' <<<"$doc" | tr -d '"' | awk '{print $2}')
    echo "$image $version" > "$FAKE_STATE" ;;
  *"delete inferenceservice"*) rm -f "$FAKE_STATE" ;;
esac
"""


class ServeModelScriptTest(unittest.TestCase):
    def run_script(self, *args: str, env: dict) -> subprocess.CompletedProcess:
        return subprocess.run(["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True)

    def test_deploy_then_rollback_restores_previous_image(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "bin").mkdir()
            kubectl = root / "bin/kubectl"
            kubectl.write_text(FAKE_KUBECTL)
            kubectl.chmod(0o755)
            state, log = root / "slot", root / "calls.log"
            state.write_text(f"{OLD} 1\n")
            env = {**os.environ, "PATH": f"{root / 'bin'}:{os.environ['PATH']}",
                   "FAKE_STATE": str(state), "FAKE_LOG": str(log), "STATE_DIR": str(root / "remember"),
                   "KUBE_CONTEXT": CONTEXT, "SERVE_APPROVED": "yes"}

            deployed = self.run_script("deploy", NEW, "2", env=env)
            self.assertEqual(0, deployed.returncode, deployed.stderr)
            self.assertEqual(f"{NEW} 2", state.read_text().strip())
            rolled_back = self.run_script("rollback", env=env)
            self.assertEqual(0, rolled_back.returncode, rolled_back.stderr)
            self.assertEqual(f"{OLD} 1", state.read_text().strip())

            calls = log.read_text()
            self.assertNotIn("inferenceservice/fraud-detector ", calls + " ")
            self.assertNotIn("deployment fraud-api", calls)
            self.assertTrue(all(f"--context {CONTEXT}" in line for line in calls.splitlines()))

    def test_refuses_without_approval_or_digest(self) -> None:
        env = {**os.environ, "KUBE_CONTEXT": CONTEXT}
        self.assertNotEqual(0, self.run_script("deploy", NEW, "2", env=env).returncode)
        self.assertNotEqual(0, self.run_script("plan", "registry.example/fraud:v2", "2", env=env).returncode)
        self.assertEqual(0, self.run_script("plan", NEW, "2", env=env).returncode)


if __name__ == "__main__":
    unittest.main()
