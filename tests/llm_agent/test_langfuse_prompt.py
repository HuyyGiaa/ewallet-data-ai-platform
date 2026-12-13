"""Coordinator system prompt from Langfuse: fetch -> ConfigMap -> mounted files -> the LLM request, and the
chart wiring. Offline: a local HTTP server stands in for the Langfuse public API."""

from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import unittest

import yaml

from ai_platform.llm_agent.nl_intake import ManagedPromptError, system_prompt_from_env
from ops.llm_agent import prompt_langfuse

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "infra/helm/llm-agent-platform"
TEXT = "You are a fraud operations assistant. Use the provided tool when it matches the request."


class FakeLangfuse(BaseHTTPRequestHandler):
    prompts: dict[str, dict] = {}
    posted: list[dict] = []

    def _ok(self) -> bool:
        expected = "Basic " + base64.b64encode(b"pk-lf-test:sk-lf-test").decode()
        if self.headers.get("Authorization") != expected:
            self.send_response(401)
            self.end_headers()
            return False
        return True

    def _send(self, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):  # noqa: N802
        if self._ok():
            name = self.path.split("/api/public/v2/prompts/")[1].split("?")[0].replace("%2F", "/")
            self._send(self.prompts[name])

    def do_POST(self):  # noqa: N802
        if self._ok():
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.posted.append(body)
            self._send({**body, "version": 4})

    def log_message(self, *args):
        pass


class LangfusePromptTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        keys = self.tmp / "keys"
        keys.mkdir()
        (keys / "public-key").write_text("pk-lf-test\n")
        (keys / "secret-key").write_text("sk-lf-test\n")
        self.server = HTTPServer(("127.0.0.1", 0), FakeLangfuse)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.shutdown)
        self.base = ["--host", f"http://127.0.0.1:{self.server.server_port}", "--keys-dir", str(keys)]
        FakeLangfuse.prompts = {"fraud-coordinator-intake": {"name": "fraud-coordinator-intake", "type": "text",
                                                             "version": 3, "prompt": TEXT, "labels": ["production"]}}
        FakeLangfuse.posted = []

    def mount(self, document: dict) -> Path:
        directory = self.tmp / "prompt"
        directory.mkdir(exist_ok=True)
        for key, value in document["data"].items():
            (directory / key).write_text(value)
        return directory

    def test_fetched_production_prompt_is_what_the_coordinator_loads(self):
        out = self.tmp / "cm.json"
        self.assertEqual(prompt_langfuse.main(["fetch", *self.base, "--out", str(out)]), 0)
        document = json.loads(out.read_text())
        self.assertEqual(document["metadata"]["name"], "fraud-coordinator-intake-prompt-managed")
        sha = hashlib.sha256(TEXT.encode()).hexdigest()
        env = {"EWALLET_NL_PROMPT_SOURCE": "langfuse", "EWALLET_NL_PROMPT_VERSION": "fraud-coordinator-intake/v3",
               "EWALLET_NL_PROMPT_SHA256": sha}
        directory = self.mount(document)
        self.assertEqual(system_prompt_from_env(env, prompt_dir=directory), TEXT)
        for wrong in ({"EWALLET_NL_PROMPT_VERSION": "fraud-coordinator-intake/v2"},   # an older pod spec
                      {"EWALLET_NL_PROMPT_SHA256": "0" * 64}, {"EWALLET_NL_PROMPT_SOURCE": "registry"}):
            with self.subTest(wrong), self.assertRaises(ManagedPromptError):
                system_prompt_from_env({**env, **wrong}, prompt_dir=directory)
        (directory / "system.md").write_text(TEXT + " tampered")
        with self.assertRaises(ManagedPromptError):
            system_prompt_from_env(env, prompt_dir=directory)

    def test_fetch_refuses_an_empty_or_chat_prompt(self):
        FakeLangfuse.prompts["fraud-coordinator-intake"].update(type="chat")
        self.assertEqual(prompt_langfuse.main(["fetch", *self.base]), 1)

    def test_push_creates_a_production_text_version(self):
        source = self.tmp / "p.md"
        source.write_text(TEXT)
        self.assertEqual(prompt_langfuse.main(["push", *self.base, "--file", str(source)]), 0)
        (posted,) = FakeLangfuse.posted
        self.assertEqual((posted["name"], posted["type"], posted["prompt"], posted["labels"]),
                         ("fraud-coordinator-intake", "text", TEXT, ["production"]))


@unittest.skipUnless(shutil.which("helm"), "helm binary unavailable")
class LangfusePromptChartTests(unittest.TestCase):
    def test_coordinator_pins_the_jenkins_version_and_mounts_the_configmap(self):
        sys.path.insert(0, str(ROOT / "scripts/llm_agent"))
        import render_equivalence as equivalence

        release, args = equivalence.PRODUCTION_PROFILES["agi-agents-sandbox"]
        prefix = "agents.coordinator.byo.naturalLanguageIntake.managedPrompt"
        sha = "b" * 64
        result = equivalence.render(shutil.which("helm"), CHART, release, args + (
            "--set", f"{prefix}.enabled=true", "--set", f"{prefix}.version=fraud-coordinator-intake/v3",
            "--set", f"{prefix}.sha256={sha}"))
        self.assertEqual(result.returncode, 0, result.stderr)
        agent = next(d for d in yaml.safe_load_all(result.stdout) if d and d["kind"] == "Agent")
        deployment = agent["spec"]["byo"]["deployment"]
        env = {e["name"]: e.get("value") for e in deployment["env"]}
        self.assertEqual((env["EWALLET_NL_PROMPT_SOURCE"], env["EWALLET_NL_PROMPT_VERSION"], env["EWALLET_NL_PROMPT_SHA256"]),
                         ("langfuse", "fraud-coordinator-intake/v3", sha))
        volume = next(v for v in deployment["volumes"] if v["name"] == "managed-prompt")
        self.assertEqual(volume["configMap"]["name"], "fraud-coordinator-intake-prompt-managed")
        missing = equivalence.render(shutil.which("helm"), CHART, release, args + ("--set", f"{prefix}.enabled=true"))
        self.assertNotEqual(missing.returncode, 0)                 # no sha256: refuses to render


if __name__ == "__main__":
    unittest.main()
