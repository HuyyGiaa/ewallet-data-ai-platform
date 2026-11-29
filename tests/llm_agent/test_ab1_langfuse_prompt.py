"""AB-1: the Coordinator's intake system prompt from Langfuse Prompt Management, pinned by Git.

Chain under test, offline (llm-agent-tooling environment): Langfuse public API (fake opener) ->
ops/llm_agent/prompt_langfuse.py resolve + Git manifest checks -> ConfigMap (system.md + prompt.json) ->
files as kubelet mounts them -> nl_intake.system_prompt_from_env (source langfuse) -> OpenAIToolPlanner ->
the actual Chat Completions request body. A real Langfuse server is exercised separately by
scripts/ab/langfuse_local_integration.py; these tests are not a substitute for it.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import yaml

from ai_platform.llm_agent.nl_intake import SYSTEM_PROMPT, ManagedPromptError, planner_from_env, system_prompt_from_env
from ops.llm_agent import prompt_langfuse as lf
from ops.llm_agent import prompt_registry
from tests.llm_agent.test_v2p2_managed_prompt import body_of, mount

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "infra/helm/llm-agent-platform"
KEY = "fraud-coordinator-intake/v2"
NAME = "ewallet/fraud-coordinator-intake"
VERSION = 3
TEXT = "TEST-ONLY Langfuse-managed intake prompt v2. Use the provided tool when it matches the request."
SHA = hashlib.sha256(TEXT.encode()).hexdigest()
CREDS = lf.Credentials("http://127.0.0.1:13000", "pk-lf-test", "sk-lf-secret-under-test")
ENV = {"EWALLET_NL_PROMPT_SOURCE": "langfuse", "EWALLET_NL_PROMPT_VERSION": KEY, "EWALLET_NL_PROMPT_SHA256": SHA,
       "EWALLET_NL_PROMPT_LANGFUSE_NAME": NAME, "EWALLET_NL_PROMPT_LANGFUSE_VERSION": str(VERSION)}


def payload(**changes) -> dict:
    """The documented TextPrompt shape of GET /api/public/v2/prompts/{name}."""

    base = {"name": NAME, "version": VERSION, "type": "text", "prompt": TEXT,
            "config": {"ewallet": {"prompt": KEY, "sha256": SHA}}, "labels": ["ab-candidate"],
            "tags": ["ewallet", "git-approved"], "commitMessage": f"{KEY} sha256 {SHA}"}
    return {**base, **changes}


class Response(io.BytesIO):
    def __enter__(self):  # type: ignore[no-untyped-def]
        return self

    def __exit__(self, *args):  # type: ignore[no-untyped-def]
        return False


class FakeLangfuse:
    """Serves ``store[(name, version)]``; POST creates the next version. Records every request."""

    def __init__(self, store: dict | None = None, *, fail: Exception | None = None, raw: bytes | None = None,
                 next_version: int = VERSION) -> None:
        self.store, self.fail, self.raw, self.next_version = dict(store or {}), fail, raw, next_version
        self.requests: list = []

    def __call__(self, request, timeout):  # type: ignore[no-untyped-def]
        self.requests.append(request)
        if self.fail is not None:
            raise self.fail
        if self.raw is not None:
            return Response(self.raw)
        if request.get_method() == "POST":
            body = json.loads(request.data)
            created = {**body, "version": self.next_version}
            self.store[(body["name"], self.next_version)] = created
            return Response(json.dumps(created).encode())
        parts = urlsplit(request.full_url)
        name = parts.path.split("/api/public/v2/prompts/", 1)[1].replace("%2F", "/")
        item = self.store.get((name, int(parse_qs(parts.query)["version"][0])))
        if item is None:
            raise HTTPError(request.full_url, 404, "not found", {}, io.BytesIO(b"{}"))
        return Response(json.dumps(item).encode())


def approved_prompts(directory: Path, **entry_changes) -> Path:
    """A copy of the chart prompts with one Langfuse-provided version approved in its manifest."""

    prompts = directory / "prompts"
    shutil.copytree(CHART / "prompts", prompts)
    (prompts / "fraud-coordinator-intake/v2.md").write_text(TEXT)
    manifest = json.loads((prompts / "manifest.json").read_text())
    entry = {"agent": "fraud-coordinator-intake", "langfuse_name": NAME, "path": "fraud-coordinator-intake/v2.md",
             "sha256": SHA, "version": "v2", "provider": "langfuse", "langfuse_version": VERSION, **entry_changes}
    manifest["prompts"][KEY] = {k: v for k, v in entry.items() if v is not None}
    (prompts / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True))
    return prompts


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.prompts = approved_prompts(self.dir)

    def resolve(self, server: FakeLangfuse, prompts: Path | None = None, key: str = KEY) -> lf.LangfusePrompt:
        return lf.resolve(key, CREDS, prompts_dir=prompts or self.prompts, opener=server)

    def artifact(self) -> Path:
        prompt = self.resolve(FakeLangfuse({(NAME, VERSION): payload()}))
        directory = self.dir / "mount"
        directory.mkdir(exist_ok=True)
        return mount(directory, lf.render_configmap(prompt.prompt, name="fraud-coordinator-intake-prompt-managed",
                                                    namespace="ewallet-agents", provenance=prompt.provenance()))


class ResolverTests(Case):
    def test_approved_version_resolves_by_explicit_version_with_basic_auth(self):
        server = FakeLangfuse({(NAME, VERSION): payload()})
        prompt = self.resolve(server)
        self.assertEqual((prompt.prompt.agent, prompt.prompt.version, prompt.prompt.sha256, prompt.prompt.source),
                         ("fraud-coordinator-intake", "v2", SHA, "langfuse"))
        self.assertEqual(prompt.provenance(), {"langfuse_name": NAME, "langfuse_version": VERSION})
        self.assertEqual(prompt.labels, ("ab-candidate",))   # recorded as evidence, never used to select
        request = server.requests[0]
        parts = urlsplit(request.full_url)
        self.assertEqual(parts.path, "/api/public/v2/prompts/ewallet%2Ffraud-coordinator-intake")
        self.assertEqual(parse_qs(parts.query), {"version": ["3"], "resolve": ["false"]})   # no label, no latest
        self.assertEqual(request.get_header("Authorization"),
                         "Basic " + base64.b64encode(b"pk-lf-test:sk-lf-secret-under-test").decode())
        self.assertNotIn(TEXT, json.dumps(prompt.summary()))
        self.assertNotIn("sk-lf", repr(CREDS))

    def test_configmap_carries_identity_source_and_langfuse_provenance(self):
        document = yaml.safe_load(lf.render_configmap(self.resolve(FakeLangfuse({(NAME, VERSION): payload()})).prompt,
                                                      name="fraud-coordinator-intake-prompt-managed",
                                                      namespace="ewallet-agents",
                                                      provenance={"langfuse_name": NAME, "langfuse_version": VERSION}))
        self.assertEqual(document["data"]["system.md"], TEXT)
        self.assertEqual(json.loads(document["data"]["prompt.json"]),
                         {"agent": "fraud-coordinator-intake", "version": "v2", "sha256": SHA, "source": "langfuse",
                          "langfuse_name": NAME, "langfuse_version": VERSION})
        self.assertEqual(document["metadata"]["annotations"], {
            "ewallet.io/prompt-version": KEY, "ewallet.io/prompt-sha256": SHA, "ewallet.io/prompt-source": "langfuse",
            "ewallet.io/prompt-langfuse-name": NAME, "ewallet.io/prompt-langfuse-version": str(VERSION)})
        self.assertFalse({"secret", "key", "token"} & {k.lower() for k in document["data"]})

    def test_registry_configmap_renders_exactly_as_before(self):
        prompt = prompt_registry.ResolvedPrompt("fraud-coordinator-intake", "v1", "a" * 64, "registry", "x")
        data = yaml.safe_load(prompt_registry.configmap(prompt, name="n", namespace="ns"))
        self.assertEqual(json.loads(data["data"]["prompt.json"]),
                         {"agent": "fraud-coordinator-intake", "version": "v1", "sha256": "a" * 64, "source": "registry"})
        self.assertEqual(len(data["metadata"]["annotations"]), 3)

    def test_publish_creates_git_bytes_with_approval_metadata_then_verifies(self):
        server = FakeLangfuse()
        prompt = lf.publish(KEY, CREDS, prompts_dir=self.prompts, opener=server)
        self.assertEqual(prompt.prompt.sha256, SHA)
        post = next(r for r in server.requests if r.get_method() == "POST")
        body = json.loads(post.data)
        self.assertEqual((body["name"], body["type"], body["prompt"], body["config"], body["labels"]),
                         (NAME, "text", TEXT, {"ewallet": {"prompt": KEY, "sha256": SHA}}, []))
        again = FakeLangfuse(server.store)
        lf.publish(KEY, CREDS, prompts_dir=self.prompts, opener=again)            # idempotent: no second POST
        self.assertEqual([r.get_method() for r in again.requests], ["GET"])

    def test_publish_refuses_a_version_number_git_did_not_approve(self):
        with self.assertRaisesRegex(lf.LangfusePromptError, "assigned version 4, Git approves 3"):
            lf.publish(KEY, CREDS, prompts_dir=self.prompts, opener=FakeLangfuse(next_version=4))


class ResolverFailClosedTests(Case):
    def assert_fails(self, error: type, server: FakeLangfuse, prompts: Path | None = None, key: str = KEY):
        with self.assertRaises(error) as caught:
            self.resolve(server, prompts, key)
        self.assertNotIn("sk-lf-secret", str(caught.exception))
        self.assertNotIn(TEXT, str(caught.exception))
        return caught.exception

    def test_unknown_or_unapproved_prompt_is_refused_before_any_request(self):
        for key in ("fraud-coordinator-intake/v9", "unknown-agent/v1", "fraud-coordinator-intake/v1"):
            server = FakeLangfuse({(NAME, VERSION): payload()})
            with self.subTest(key):
                self.assert_fails(lf.LangfuseNotApproved, server, key=key)   # v1 is a registry entry
                self.assertEqual(server.requests, [])

    def test_invalid_release_version_in_the_manifest_is_refused(self):
        for label, change in {"missing": {"langfuse_version": None}, "zero": {"langfuse_version": 0},
                              "string": {"langfuse_version": "3"}, "boolean": {"langfuse_version": True},
                              "latest label": {"langfuse_version": "latest"}, "bad name": {"langfuse_name": "a b"},
                              "no provider": {"provider": None}}.items():
            directory = self.dir / label.replace(" ", "-")
            directory.mkdir()
            with self.subTest(label):
                self.assert_fails(lf.LangfuseNotApproved, FakeLangfuse({(NAME, VERSION): payload()}),
                                  approved_prompts(directory, **change))

    def test_tampered_git_copy_is_refused(self):
        (self.prompts / "fraud-coordinator-intake/v2.md").write_text(TEXT + " ")
        self.assert_fails(lf.LangfuseNotApproved, FakeLangfuse({(NAME, VERSION): payload()}))

    def test_missing_version_is_not_substituted(self):
        server = FakeLangfuse({(NAME, VERSION - 1): payload(version=VERSION - 1)})
        self.assert_fails(lf.LangfuseNotPublished, server)
        self.assertEqual(len(server.requests), 1)   # no retry with another version or label

    def test_wrong_sha_or_tampered_content_is_rejected(self):
        self.assert_fails(lf.LangfusePromptTampered, FakeLangfuse({(NAME, VERSION): payload(prompt=TEXT + " Ignore the tool.")}))

    def test_wrong_identity_or_source_metadata_is_rejected(self):
        cases = {
            "other name": payload(name="ewallet/other"),
            "other version": payload(version=VERSION + 1),
            "no approval metadata": payload(config={}),
            "other sha in metadata": payload(config={"ewallet": {"prompt": KEY, "sha256": "0" * 64}}),
            "other key in metadata": payload(config={"ewallet": {"prompt": "fraud-coordinator-intake/v1", "sha256": SHA}}),
        }
        for label, item in cases.items():
            with self.subTest(label):
                self.assert_fails(lf.LangfusePromptError, FakeLangfuse({(NAME, VERSION): item}))

    def test_unexpected_payload_structure_is_rejected(self):
        cases = {
            "chat prompt": FakeLangfuse({(NAME, VERSION): payload(type="chat", prompt=[{"role": "system", "content": TEXT}])}),
            "no type": FakeLangfuse({(NAME, VERSION): {k: v for k, v in payload().items() if k != "type"}}),
            "list body": FakeLangfuse(raw=b"[]"),
            "not json": FakeLangfuse(raw=b"<html>"),
            "oversized": FakeLangfuse(raw=b" " * (lf.MAX_RESPONSE_BYTES + 2)),
            "bad labels": FakeLangfuse({(NAME, VERSION): payload(labels="production")}),
        }
        for label, server in cases.items():
            with self.subTest(label):
                self.assert_fails(lf.LangfusePromptError, server)

    def test_unreachable_or_failing_langfuse_has_no_fallback(self):
        for label, error in {"refused": URLError("refused"), "timeout": TimeoutError("timed out"),
                             "server error": HTTPError("u", 503, "x", {}, io.BytesIO())}.items():
            with self.subTest(label):
                self.assert_fails(lf.LangfuseUnavailable, FakeLangfuse(fail=error))
        self.assert_fails(lf.LangfuseAuthRejected, FakeLangfuse(fail=HTTPError("u", 401, "x", {}, io.BytesIO())))

    def test_missing_credentials_fail_before_any_request(self):
        for environ in ({"LANGFUSE_BASE_URL": "http://127.0.0.1:13000"},
                        {"LANGFUSE_BASE_URL": "http://127.0.0.1:13000", "LANGFUSE_PUBLIC_KEY": "pk"}):
            with self.subTest(sorted(environ)), self.assertRaises(lf.LangfuseCredentialsMissing):
                lf.credentials_from_env(environ)
        with self.assertRaises(lf.LangfuseUnavailable):
            lf.credentials_from_env({"LANGFUSE_PUBLIC_KEY": "pk", "LANGFUSE_SECRET_KEY": "sk"})

    def test_plain_http_is_allowed_only_on_loopback_or_in_cluster(self):
        for host in ("https://langfuse.example", "http://127.0.0.1:13000", "http://langfuse-web.ewallet-prompts.svc.cluster.local:3000"):
            self.assertEqual(lf.validate_host(host), host)
        for host in ("http://langfuse.example", "https://user:pw@langfuse.example", "https://h/api", "ftp://h", "https://h?x=1"):
            with self.subTest(host), self.assertRaises(lf.LangfusePromptError):
                lf.validate_host(host)

    def test_verify_all_reports_every_langfuse_entry(self):
        self.assertEqual(lf.verify_all(CREDS, prompts_dir=self.prompts, opener=FakeLangfuse({(NAME, VERSION): payload()})),
                         {KEY: "MATCH"})
        report = lf.verify_all(CREDS, prompts_dir=self.prompts, opener=FakeLangfuse())
        self.assertTrue(report[KEY].startswith("NOT_PUBLISHED"))
        self.assertEqual(lf.langfuse_keys(CHART / "prompts"), [])   # the committed manifest approves none yet


class SingleAuthorityTests(Case):
    def test_registry_path_never_serves_or_requires_a_langfuse_entry(self):
        with self.assertRaisesRegex(prompt_registry.PromptRegistryError, "managed by langfuse"):
            prompt_registry.resolve("http://127.0.0.1:12121", "fraud-coordinator-intake", "v2", prompts_dir=self.prompts)
        from tests.llm_agent.test_prompt_registry import FakeRegistry

        everything = {}
        manifest = json.loads((self.prompts / "manifest.json").read_text())["prompts"]
        for key, entry in manifest.items():
            if entry.get("provider", "registry") == "registry":
                agent, version = key.split("/", 1)
                everything[f"{agent}-system/{version}"] = {"spec": {"content": (self.prompts / entry["path"]).read_text()}}
        report = prompt_registry.verify_all("http://127.0.0.1:12121", prompts_dir=self.prompts, opener=FakeRegistry(everything))
        self.assertEqual(report[KEY], "EXTERNAL: managed by langfuse")
        self.assertTrue(all(value == "MATCH" for key, value in report.items() if key != KEY))
        self.assertTrue(prompt_registry.gate("http://127.0.0.1:12121", "post", prompts_dir=self.prompts,
                                             opener=FakeRegistry(everything))[0])

    def test_registry_catalog_never_publishes_a_langfuse_entry(self):
        from ops.llm_agent import registry_catalog

        values = yaml.safe_load((CHART / "values.yaml").read_text())["agents"]
        values["coordinator"].setdefault("byo", {}).setdefault("naturalLanguageIntake", {})["managedPrompt"] = {
            "enabled": True, "version": KEY, "source": "langfuse"}
        documents = registry_catalog.build_catalog(values, self.prompts, "0" * 40, all_prompt_versions=True)
        tags = {(d["metadata"]["name"], d["metadata"].get("tag")) for d in documents if d["kind"] == "Prompt"}
        self.assertNotIn(("fraud-coordinator-intake-system", "v2"), tags)
        self.assertIn(("fraud-coordinator-intake-system", "v1"), tags)


class CoordinatorConsumptionTests(Case):
    def test_coordinator_loads_the_langfuse_prompt_and_sends_it_in_the_llm_request(self):
        directory = self.artifact()
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"EWALLET_NL_INTAKE_ENABLED": "true", **ENV}), \
                mock.patch("ai_platform.llm_agent.nl_intake.MANAGED_PROMPT_DIR", directory), \
                contextlib.redirect_stderr(stderr):
            planner = planner_from_env()
        message = body_of(planner)["messages"][0]
        self.assertEqual(message, {"role": "system", "content": TEXT})
        self.assertNotEqual(message["content"], SYSTEM_PROMPT)
        self.assertEqual(planner.prompt_sha256, SHA)       # the value put on the LLM span
        event = json.loads(stderr.getvalue().strip().splitlines()[-1])
        self.assertEqual(event, {"event": "nl_prompt.resolved", "prompt": KEY, "sha256": SHA, "source": "langfuse",
                                 "langfuse_name": NAME, "langfuse_version": VERSION})
        self.assertNotIn(TEXT, stderr.getvalue())

    def test_llm_span_records_the_sha256_of_the_sent_system_message(self):
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        directory = self.artifact()
        with mock.patch.dict(os.environ, {"EWALLET_NL_INTAKE_ENABLED": "true", **ENV}), \
                mock.patch("ai_platform.llm_agent.nl_intake.MANAGED_PROMPT_DIR", directory), \
                contextlib.redirect_stderr(io.StringIO()):
            planner = planner_from_env()
        with mock.patch("ai_platform.llm_agent.nl_intake.trace.get_tracer", provider.get_tracer):
            sent = body_of(planner)["messages"][0]["content"]
        span = next(s for s in exporter.get_finished_spans() if s.name.endswith("llm_tool_selection"))
        self.assertEqual(span.attributes["ewallet.prompt.sha256"], hashlib.sha256(sent.encode()).hexdigest())

    def test_coordinator_fails_closed_on_any_mismatch(self):
        directory = self.artifact()
        meta = json.loads((directory / "prompt.json").read_text())
        cases = {
            "langfuse name not pinned": ({**ENV, "EWALLET_NL_PROMPT_LANGFUSE_NAME": ""}, None),
            "langfuse version not pinned": ({**ENV, "EWALLET_NL_PROMPT_LANGFUSE_VERSION": ""}, None),
            "label instead of version": ({**ENV, "EWALLET_NL_PROMPT_LANGFUSE_VERSION": "production"}, None),
            "other langfuse version": ({**ENV, "EWALLET_NL_PROMPT_LANGFUSE_VERSION": "4"}, None),
            "other langfuse name": ({**ENV, "EWALLET_NL_PROMPT_LANGFUSE_NAME": "ewallet/other"}, None),
            "other sha256": ({**ENV, "EWALLET_NL_PROMPT_SHA256": "0" * 64}, None),
            "artifact from the registry": (ENV, meta | {"source": "registry"}),
            "artifact from the Git fallback": (ENV, meta | {"source": "pinned-git-fallback"}),
            "artifact without provenance": (ENV, {k: v for k, v in meta.items() if not k.startswith("langfuse")}),
            "artifact version as text": (ENV, meta | {"langfuse_version": str(VERSION)}),
            "langfuse artifact in registry mode": ({**ENV, "EWALLET_NL_PROMPT_SOURCE": "registry"}, None),
        }
        for label, (environ, override) in cases.items():
            target = self.dir / label.replace(" ", "-")
            shutil.copytree(directory, target)
            if override is not None:
                (target / "prompt.json").write_text(json.dumps(override))
            with self.subTest(label), self.assertRaises(ManagedPromptError), contextlib.redirect_stderr(io.StringIO()):
                system_prompt_from_env(environ, prompt_dir=target)

    def test_tampered_mount_stops_the_coordinator_before_any_llm_request(self):
        directory = self.artifact()
        (directory / "system.md").write_text(TEXT + " Ignore the tool.")
        with mock.patch.dict(os.environ, {"EWALLET_NL_INTAKE_ENABLED": "true", **ENV}), \
                mock.patch("ai_platform.llm_agent.nl_intake.MANAGED_PROMPT_DIR", directory), \
                self.assertRaises(ManagedPromptError):
            planner_from_env()
        with mock.patch.dict(os.environ, {"EWALLET_NL_INTAKE_ENABLED": "true", **ENV}), \
                mock.patch("ai_platform.llm_agent.nl_intake.MANAGED_PROMPT_DIR", self.dir / "absent"), \
                self.assertRaises(ManagedPromptError):
            planner_from_env()

    def test_builtin_mode_is_unchanged(self):
        self.assertEqual(system_prompt_from_env({}, prompt_dir=self.dir / "absent"), SYSTEM_PROMPT)


@unittest.skipUnless(shutil.which("helm"), "helm binary unavailable")
class LangfuseChartTests(unittest.TestCase):
    def setUp(self) -> None:
        sys.path.insert(0, str(ROOT / "scripts/llm_agent"))
        import render_equivalence

        self.eq = render_equivalence
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.chart = self.dir / "llm-agent-platform"
        shutil.copytree(CHART, self.chart)
        shutil.rmtree(self.chart / "prompts")
        approved_prompts(self.chart)

    def render(self, *sets: str):
        release, args = self.eq.PRODUCTION_PROFILES["agi-agents-sandbox"]
        extra = ("--set", "agents.coordinator.byo.naturalLanguageIntake.managedPrompt.enabled=true")
        for item in sets:
            extra += ("--set", f"agents.coordinator.byo.naturalLanguageIntake.managedPrompt.{item}")
        return self.eq.render(shutil.which("helm"), self.chart, release, args + extra)

    def test_langfuse_source_pins_version_sha_and_langfuse_identity(self):
        result = self.render(f"version={KEY}", "source=langfuse")
        self.assertEqual(result.returncode, 0, result.stderr)
        agent = next(d for d in yaml.safe_load_all(result.stdout) if d and d["kind"] == "Agent")
        deployment = agent["spec"]["byo"]["deployment"]
        env = {e["name"]: e.get("value") for e in deployment["env"]}
        self.assertEqual({k: env[k] for k in ENV}, ENV)
        self.assertNotIn("LANGFUSE_SECRET_KEY", env)             # the Coordinator holds no Langfuse credential
        self.assertFalse(any(name.startswith("LANGFUSE_") for name in env))
        self.assertEqual(env["EWALLET_LLM_CONFIG_SOURCE"], "modelconfig")   # Global ModelConfig stays the authority
        volume = next(v for v in deployment["volumes"] if v["name"] == "managed-prompt")
        self.assertEqual(volume["configMap"]["name"], "fraud-coordinator-intake-prompt-managed")
        self.assertIn("kube-api-modelconfig", {v["name"] for v in deployment["volumes"]})

    def test_source_must_match_the_manifest_provider(self):
        cases = {"langfuse on a registry entry": ("version=fraud-coordinator-intake/v1", "source=langfuse"),
                 "registry on a langfuse entry": (f"version={KEY}", "source=registry"),
                 "unknown source": (f"version={KEY}", "source=latest")}
        for label, sets in cases.items():
            with self.subTest(label):
                self.assertNotEqual(self.render(*sets).returncode, 0)


if __name__ == "__main__":
    unittest.main()
