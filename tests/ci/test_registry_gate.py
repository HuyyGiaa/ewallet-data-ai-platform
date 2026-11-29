"""Prompt Management gate: Git pins and registry readback; never presented as runtime consumption."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

from scripts.ci.registry_gate import PROMPTS, check_git_manifest, gate


def test_the_repository_prompt_manifest_matches_its_files() -> None:
    assert check_git_manifest() == []


def test_a_tampered_prompt_file_fails(tmp_path) -> None:
    copy = tmp_path / "prompts"
    shutil.copytree(PROMPTS, copy)
    manifest = json.loads((copy / "manifest.json").read_text())
    entry = next(iter(manifest["prompts"].values()))
    (copy / entry["path"]).write_text("tampered\n")
    assert any("do not match" in item for item in check_git_manifest(copy))


def test_a_missing_registry_url_is_a_failure_not_a_skip() -> None:
    report = gate("", run=lambda argv: 0)
    assert report["verdict"] == "FAIL" and report["checks"]["registry"] == "FAIL"


def test_registry_verification_uses_the_existing_tool_and_its_exit_code() -> None:
    calls: list[list[str]] = []
    report = gate("http://registry.invalid", run=lambda argv: calls.append(list(argv)) or 0)
    assert report["verdict"] == "PASS"
    assert calls[0][-4:] == ["ops.llm_agent.prompt_registry", "verify-all", "--registry", "http://registry.invalid"]
    assert gate("http://registry.invalid", run=lambda argv: 1)["verdict"] == "FAIL"


def test_the_verdict_never_claims_runtime_prompt_consumption() -> None:
    report = gate("http://registry.invalid", run=lambda argv: 0)
    assert report["runtime_consumption"]["status"] == "NOT_PROVEN"
    assert "nl_intake.py" in report["runtime_consumption"]["reason"]
    assert report["production_changed"] is False


def _with_langfuse_entry(tmp_path, provider: object = "langfuse") -> Path:
    copy = tmp_path / "prompts"
    shutil.copytree(PROMPTS, copy)
    (copy / "fraud-coordinator-intake/v2.md").write_text("TEST-ONLY")
    manifest = json.loads((copy / "manifest.json").read_text())
    manifest["prompts"]["fraud-coordinator-intake/v2"] = {
        "agent": "fraud-coordinator-intake", "path": "fraud-coordinator-intake/v2.md", "version": "v2",
        "sha256": hashlib.sha256(b"TEST-ONLY").hexdigest(), "provider": provider,
        "langfuse_name": "ewallet/fraud-coordinator-intake", "langfuse_version": 1}
    (copy / "manifest.json").write_text(json.dumps(manifest))
    return copy


def test_an_unsupported_provider_fails_the_gate_even_when_every_verifier_passes(tmp_path) -> None:
    prompts = _with_langfuse_entry(tmp_path, provider="langfuze")
    report = gate("http://registry.invalid", langfuse_host="http://127.0.0.1:13000", prompts=prompts,
                  run=lambda argv: 0)
    assert report["verdict"] == "FAIL" and report["checks"]["git-manifest"] == "FAIL"
    assert any("unsupported prompt provider 'langfuze'" in item for item in report["problems"])


def test_registry_verifier_reports_an_unsupported_provider_as_mismatch_not_external(tmp_path) -> None:
    from ops.llm_agent import prompt_registry
    from tests.llm_agent.test_prompt_registry import FakeRegistry

    prompts = _with_langfuse_entry(tmp_path, provider="langfuze")
    manifest = json.loads((prompts / "manifest.json").read_text())["prompts"]
    published = {f"{key.split('/')[0]}-system/{key.split('/')[1]}": {"spec": {"content": (prompts / e["path"]).read_text()}}
                 for key, e in manifest.items() if "provider" not in e}
    report = prompt_registry.verify_all("http://127.0.0.1:12121", prompts_dir=prompts, opener=FakeRegistry(published))
    assert report["fraud-coordinator-intake/v2"].startswith("MISMATCH: unknown prompt provider")
    assert all(value == "MATCH" for key, value in report.items() if key != "fraud-coordinator-intake/v2")
    for phase in ("pre", "post"):
        assert prompt_registry.gate("http://127.0.0.1:12121", phase, prompts_dir=prompts,
                                    opener=FakeRegistry(published))[0] is False


def test_no_pinned_entry_is_skipped_by_every_verifier(tmp_path) -> None:
    """Invariant: each entry is verified by the registry, selected for Langfuse, or fails the manifest check."""

    from ops.llm_agent.prompt_registry import PROVIDERS
    from scripts.ci.registry_gate import langfuse_entries

    for provider in ("registry", "langfuse", "langfuze", "", None, "Langfuse", "agentregistry"):
        prompts = _with_langfuse_entry(tmp_path / str(provider), provider=provider)
        manifest = json.loads((prompts / "manifest.json").read_text())["prompts"]
        flagged = {item.split(":", 1)[0] for item in check_git_manifest(prompts)}
        for key, entry in manifest.items():
            registry_verified = entry.get("provider", "registry") == "registry"
            assert registry_verified or key in langfuse_entries(prompts) or key in flagged, (provider, key)
        assert (provider in PROVIDERS) == ("fraud-coordinator-intake/v2" not in flagged), provider


def test_without_langfuse_entries_the_gate_is_unchanged() -> None:
    calls: list[list[str]] = []
    report = gate("http://registry.invalid", run=lambda argv: calls.append(list(argv)) or 0)
    assert report["checks"]["langfuse"] == "NOT_APPLICABLE" and report["verdict"] == "PASS"
    assert len(calls) == 1   # only the registry tool ran


def test_langfuse_entries_without_a_host_fail_closed(tmp_path) -> None:
    report = gate("http://registry.invalid", prompts=_with_langfuse_entry(tmp_path), run=lambda argv: 0)
    assert report["verdict"] == "FAIL" and report["checks"]["langfuse"] == "FAIL"


def test_langfuse_entries_are_verified_with_the_langfuse_tool(tmp_path) -> None:
    calls: list[list[str]] = []
    prompts = _with_langfuse_entry(tmp_path)
    report = gate("http://registry.invalid", langfuse_host="http://127.0.0.1:13000", prompts=prompts,
                  run=lambda argv: calls.append(list(argv)) or 0)
    assert report["verdict"] == "PASS" and report["checks"]["langfuse"] == "PASS"
    assert calls[1] == ["uv", "run", "--locked", "--project", "infra/docker/llm-agent-tooling", "python", "-m",
                        "ops.llm_agent.prompt_langfuse", "verify-all", "--host", "http://127.0.0.1:13000",
                        "--prompts-dir", str(prompts)]   # the verifier reads the manifest the entries came from
    failed = gate("http://registry.invalid", langfuse_host="http://127.0.0.1:13000", prompts=prompts,
                  run=lambda argv: 0 if "ops.llm_agent.prompt_registry" in argv else 1)
    assert failed["verdict"] == "FAIL" and failed["checks"]["langfuse"] == "FAIL"
    assert "sk-lf" not in json.dumps(failed)
