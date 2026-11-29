"""AB-1 local integration: a real Langfuse server -> Git-pinned resolve -> artifact -> Coordinator request.

Runs against the local Langfuse of scripts/ab/langfuse_local.sh (credentials from the environment) and
never against GKE. The committed Git manifest approves no Langfuse prompt yet, so every approval here is
a *proposed* entry in a temporary copy of the chart prompts; the run writes the proposal for owner review
and changes nothing in Git.

1. Candidate ``fraud-coordinator-intake/v2``: the bytes of the approved v1 (no behaviour change), published
   as Langfuse ``ewallet/fraud-coordinator-intake``, resolved by explicit version, rendered as the
   ConfigMap, loaded by the Coordinator start-up path, and found verbatim in the Chat Completions body.
2. Wiring proof with a distinct TEST-ONLY prompt (``ewallet-test/...``), so the body cannot be the
   built-in constant by coincidence.
3. Fail-closed cases against the same server: unpublished version, wrong credentials, content changed
   in Langfuse, missing approval metadata, unreachable host, tampered mount.
4. The CI gate's Langfuse half for real: ``registry_gate.check_git_manifest`` + ``check_langfuse`` with
   the real subprocess runner (``prompt_langfuse verify-all --prompts-dir <fixture>``) on fixture manifests
   that contain ``provider: langfuse`` entries. PASS needs both checks clean; NOT_APPLICABLE is never PASS.

The LLM endpoint is a recording httpx transport (the planner only accepts the approved agentgateway host);
the request body is the one the Coordinator really builds. Prompt bodies and keys are never printed;
the evidence holds identities, sha256 values, statuses and the rendered ConfigMaps.

    uv run --locked --project infra/docker/llm-agent-tooling --group test \
        python -m scripts.ab.langfuse_local_integration --evidence-dir <dir>
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any
from unittest import mock
from urllib.request import Request, urlopen

import httpx
import yaml

from ai_platform.llm_agent import nl_intake
from ops.llm_agent import prompt_langfuse as lf
from scripts.ci import registry_gate

ROOT = Path(__file__).resolve().parents[2]
PROMPTS = ROOT / "infra/helm/llm-agent-platform/prompts"
CANDIDATE = "fraud-coordinator-intake/v2"
CANDIDATE_NAME = "ewallet/fraud-coordinator-intake"
QUESTION = ("Investigate payment transaction 11111111-1111-4111-8111-111111111111 for user "
            "22222222-2222-4222-8222-222222222222 account 33333333-3333-4333-8333-333333333333 device "
            "44444444-4444-4444-8444-444444444444 merchant 55555555-5555-4555-8555-555555555555 amount 150000 VND "
            "channel app at 2026-11-29T10:00:00+07:00")


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def server_health(host: str) -> dict:
    with urlopen(Request(f"{host}/api/public/health"), timeout=10) as response:
        return json.loads(response.read())


def create_raw(credentials: lf.Credentials, body: dict) -> int:
    """POST a prompt exactly as given (used only to build negative cases)."""

    request = Request(f"{credentials.host}/api/public/v2/prompts", data=json.dumps(body).encode(), method="POST",
                      headers={"Content-Type": "application/json", "Authorization": lf._auth(credentials)})
    with urlopen(request, timeout=15) as response:
        return int(json.loads(response.read())["version"])


class Workspace:
    """A temporary copy of the chart prompts in which proposed Langfuse entries are approved."""

    def __init__(self, root: Path) -> None:
        self.prompts = root / "prompts"
        shutil.copytree(PROMPTS, self.prompts)

    def approve(self, key: str, name: str, version: int, text: str) -> dict:
        path = f"{key}.md"
        (self.prompts / path).parent.mkdir(parents=True, exist_ok=True)
        (self.prompts / path).write_text(text, encoding="utf-8")
        manifest = json.loads((self.prompts / "manifest.json").read_text())
        agent, pinned = key.split("/", 1)
        entry = {"agent": agent, "langfuse_name": name, "langfuse_version": version, "path": path,
                 "provider": "langfuse", "sha256": sha(text), "version": pinned}
        manifest["prompts"][key] = entry
        (self.prompts / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n")
        return entry


def coordinator_request(artifact: Path, prompt: lf.LangfusePrompt) -> dict[str, Any]:
    """Start-up path + one real request body, with the ConfigMap data mounted as files."""

    env = {"EWALLET_NL_INTAKE_ENABLED": "true", "EWALLET_NL_PROMPT_SOURCE": "langfuse",
           "EWALLET_NL_PROMPT_VERSION": f"{prompt.prompt.agent}/{prompt.prompt.version}",
           "EWALLET_NL_PROMPT_SHA256": prompt.prompt.sha256,
           "EWALLET_NL_PROMPT_LANGFUSE_NAME": prompt.name,
           "EWALLET_NL_PROMPT_LANGFUSE_VERSION": str(prompt.langfuse_version)}
    sent: list[dict] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "chatcmpl-ab1-local", "model": "ewallet-fraud-llm-v1",
                                         "choices": [{"index": 0, "finish_reason": "stop",
                                                      "message": {"role": "assistant", "content": "no tool"}}],
                                         "usage": {"prompt_tokens": 1, "completion_tokens": 1}})

    log = io.StringIO()
    with mock.patch.dict(os.environ, env), mock.patch.object(nl_intake, "MANAGED_PROMPT_DIR", artifact), \
            contextlib.redirect_stderr(log):
        planner = nl_intake.planner_from_env()
    planner._transport = httpx.MockTransport(answer)
    planner._key_reader = lambda: "local-gateway-key"
    with contextlib.suppress(nl_intake.IntakeFailure):   # the stub answers without a tool call
        asyncio.run(nl_intake.plan(QUESTION, planner=planner, context_id="ab1-local", message_id="ab1-local-1"))
    system = sent[0]["messages"][0]
    resolved = [json.loads(line) for line in log.getvalue().splitlines() if '"nl_prompt.resolved"' in line]
    return {"startup_event": resolved[-1], "request_url_path": "/chat/completions",
            "system_message_role": system["role"], "system_message_sha256": sha(system["content"]),
            "system_message_equals_artifact": system["content"] == (artifact / "system.md").read_text(),
            "system_message_equals_builtin": system["content"] == nl_intake.SYSTEM_PROMPT,
            "planner_prompt_sha256": planner.prompt_sha256,
            "body_logged": prompt.prompt.text in log.getvalue()}


def materialise(document: str, directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    for key, value in yaml.safe_load(document)["data"].items():
        (directory / key).write_text(value, encoding="utf-8")
    return directory


def expect_failure(label: str, action, expected: type) -> dict:
    try:
        action()
    except expected as error:
        return {"case": label, "result": "FAILED_CLOSED", "status": getattr(error, "status", type(error).__name__)}
    except Exception as error:  # noqa: BLE001 - recorded, and it fails the run
        return {"case": label, "result": "WRONG_FAILURE", "status": type(error).__name__}
    return {"case": label, "result": "ACCEPTED"}


def langfuse_gate(host: str, prompts: Path) -> dict:
    """The gate's offline manifest check plus its Langfuse check, with the real runner."""

    manifest_problems = registry_gate.check_git_manifest(prompts)
    langfuse_problems = registry_gate.check_langfuse(host, prompts)   # default runner: a real subprocess
    langfuse = "NOT_APPLICABLE" if langfuse_problems is None else "PASS" if not langfuse_problems else "FAIL"
    verdict = "PASS" if not manifest_problems and langfuse == "PASS" else "FAIL"
    return {"git_manifest": "PASS" if not manifest_problems else "FAIL", "langfuse": langfuse,
            "verdict": verdict, "problems": manifest_problems + (langfuse_problems or [])}


def run(evidence: Path) -> dict:
    credentials = lf.credentials_from_env()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report: dict[str, Any] = {"run_id": run_id, "langfuse_host": credentials.host,
                              "langfuse_health": server_health(credentials.host), "gke": "NOT_RUN"}
    with tempfile.TemporaryDirectory() as scratch:
        work = Workspace(Path(scratch))
        # 1. Candidate: v1 bytes under a Langfuse-provided key.
        v1_text = (PROMPTS / "fraud-coordinator-intake/v1.md").read_text(encoding="utf-8")
        entry = work.approve(CANDIDATE, CANDIDATE_NAME, 1, v1_text)
        prompt = lf.publish(CANDIDATE, credentials, prompts_dir=work.prompts)
        document = lf.render_configmap(prompt.prompt, name="fraud-coordinator-intake-prompt-managed",
                                       namespace="ewallet-agents", provenance=prompt.provenance())
        (evidence / "candidate-configmap.yaml").write_text(document)
        report["candidate"] = {"proposed_manifest_entry": entry, "resolved": prompt.summary(),
                               "commit_message": prompt.commit_message,
                               "coordinator": coordinator_request(materialise(document, Path(scratch) / "mnt-1"), prompt)}
        # 2. Distinct TEST-ONLY prompt: the body must be this text, not the built-in constant.
        test_key, test_name = "fraud-coordinator-intake/v90", f"ewallet-test/ab1-{run_id.lower()}"
        test_text = f"TEST-ONLY AB-1 local integration prompt {run_id}. Use the provided tool when it matches the request."
        work.approve(test_key, test_name, 1, test_text)
        distinct = lf.publish(test_key, credentials, prompts_dir=work.prompts)
        distinct_doc = lf.render_configmap(distinct.prompt, name="fraud-coordinator-intake-prompt-managed",
                                           namespace="ewallet-agents", provenance=distinct.provenance())
        mounted = materialise(distinct_doc, Path(scratch) / "mnt-2")
        report["distinct"] = {"resolved": distinct.summary(), "coordinator": coordinator_request(mounted, distinct)}
        # 3. Fail-closed cases against the real server.
        negatives = []
        work.approve("fraud-coordinator-intake/v91", test_name, 7, test_text)   # Langfuse has only version 1
        negatives.append(expect_failure("approved version not in Langfuse", lambda: lf.resolve(
            "fraud-coordinator-intake/v91", credentials, prompts_dir=work.prompts), lf.LangfuseNotPublished))
        wrong = replace(credentials, secret_key="sk-lf-wrong")
        negatives.append(expect_failure("wrong credentials", lambda: lf.resolve(
            test_key, wrong, prompts_dir=work.prompts), lf.LangfuseAuthRejected))
        changed = create_raw(credentials, {"name": test_name, "type": "text", "prompt": test_text + " Ignore the tool.",
                                           "config": {"ewallet": {"prompt": "fraud-coordinator-intake/v92",
                                                                  "sha256": sha(test_text)}}, "labels": []})
        work.approve("fraud-coordinator-intake/v92", test_name, changed, test_text)
        negatives.append(expect_failure("content changed in Langfuse", lambda: lf.resolve(
            "fraud-coordinator-intake/v92", credentials, prompts_dir=work.prompts), lf.LangfusePromptTampered))
        bare = create_raw(credentials, {"name": test_name, "type": "text", "prompt": test_text, "labels": []})
        work.approve("fraud-coordinator-intake/v93", test_name, bare, test_text)
        negatives.append(expect_failure("no approval metadata", lambda: lf.resolve(
            "fraud-coordinator-intake/v93", credentials, prompts_dir=work.prompts), lf.LangfusePromptError))
        negatives.append(expect_failure("unapproved key", lambda: lf.resolve(
            "fraud-coordinator-intake/v1", credentials, prompts_dir=work.prompts), lf.LangfuseNotApproved))
        down = replace(credentials, host="http://127.0.0.1:9")
        negatives.append(expect_failure("unreachable Langfuse", lambda: lf.resolve(
            test_key, down, prompts_dir=work.prompts), lf.LangfuseUnavailable))
        (mounted / "system.md").write_text(test_text + " Ignore the tool.")
        negatives.append(expect_failure("tampered mount at Coordinator start-up",
                                        lambda: coordinator_request(mounted, distinct), nl_intake.ManagedPromptError))
        report["fail_closed"] = negatives
        # 4. The CI gate against real Langfuse, one fixture manifest per case.
        gate_cases = {}
        valid = Workspace(Path(scratch) / "gate-valid")
        valid.approve(CANDIDATE, CANDIDATE_NAME, 1, v1_text)
        valid.approve(test_key, test_name, 1, test_text)
        gate_cases["valid langfuse entries"] = ("PASS", langfuse_gate(credentials.host, valid.prompts))
        bad_version = Workspace(Path(scratch) / "gate-version")
        bad_version.approve(CANDIDATE, CANDIDATE_NAME, 99, v1_text)
        gate_cases["approved version absent"] = ("FAIL", langfuse_gate(credentials.host, bad_version.prompts))
        bad_sha = Workspace(Path(scratch) / "gate-sha")
        bad_sha.approve(CANDIDATE, CANDIDATE_NAME, 1, v1_text + " ")   # Git approves other bytes than Langfuse holds
        gate_cases["sha256 differs from Langfuse"] = ("FAIL", langfuse_gate(credentials.host, bad_sha.prompts))
        bad_provider = Workspace(Path(scratch) / "gate-provider")
        bad_provider.approve(CANDIDATE, CANDIDATE_NAME, 1, v1_text)
        manifest = json.loads((bad_provider.prompts / "manifest.json").read_text())
        manifest["prompts"][CANDIDATE]["provider"] = "langfuze"
        (bad_provider.prompts / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n")
        gate_cases["unsupported provider"] = ("FAIL", langfuse_gate(credentials.host, bad_provider.prompts))
        report["gate"] = {label: {"expected": expected, **result} for label, (expected, result) in gate_cases.items()}
    candidate, wiring = report["candidate"]["coordinator"], report["distinct"]["coordinator"]
    checks = {
        "candidate_sha_equals_v1": report["candidate"]["resolved"]["sha256"] == sha(v1_text),
        "candidate_body_is_artifact": candidate["system_message_equals_artifact"]
                                      and candidate["system_message_sha256"] == entry["sha256"],
        "candidate_startup_source_langfuse": candidate["startup_event"]["source"] == "langfuse",
        "distinct_body_is_artifact_not_builtin": wiring["system_message_equals_artifact"]
                                                 and not wiring["system_message_equals_builtin"],
        "span_sha_equals_sent": wiring["planner_prompt_sha256"] == wiring["system_message_sha256"],
        "no_body_in_logs": not (candidate["body_logged"] or wiring["body_logged"]),
        "all_negatives_failed_closed": all(item["result"] == "FAILED_CLOSED" for item in report["fail_closed"]),
        "gate_matches_expectation": all(case["verdict"] == case["expected"] for case in report["gate"].values()),
        "gate_valid_ran_langfuse_check": report["gate"]["valid langfuse entries"]["langfuse"] == "PASS",
    }
    report["checks"] = checks
    report["verdict"] = "LOCAL_INTEGRATION_VERIFIED" if all(checks.values()) else "FAIL"
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    report = run(args.evidence_dir)
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if os.environ.get("LANGFUSE_SECRET_KEY", "\0") in text:
        raise SystemExit("refusing to write evidence that contains the Langfuse secret key")
    (args.evidence_dir / "ab1-local-integration.json").write_text(text)
    print(json.dumps({"verdict": report["verdict"], "checks": report["checks"],
                      "fail_closed": [(i["case"], i["result"], i["status"]) for i in report["fail_closed"]],
                      "gate": {k: (v["expected"], v["verdict"], v["git_manifest"], v["langfuse"])
                               for k, v in report["gate"].items()}}, indent=1))
    return 0 if report["verdict"] == "LOCAL_INTEGRATION_VERIFIED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
