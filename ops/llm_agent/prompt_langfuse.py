"""Resolve a Git-approved prompt version from Langfuse Prompt Management (AB-1).

Authorities, one per concern:

* Git ``infra/helm/llm-agent-platform/prompts/manifest.json`` approves a prompt: its key
  (``<agent>/vN``), sha256, the Git copy of its bytes and, for ``"provider": "langfuse"`` entries,
  the Langfuse prompt name and the one immutable Langfuse version number that is approved.
* Langfuse stores and versions the prompt content and its metadata. A label (including
  ``production``) is a mutable pointer and is never used to choose what is released.
* agentregistry stays the source of every ``provider: registry`` entry (ops/llm_agent/prompt_registry.py)
  and never serves a ``langfuse`` entry.

Resolution is fail-closed and has no fallback of any kind: an entry absent from the manifest, a
version Langfuse does not have, missing or rejected credentials, an unreachable server, an unexpected
payload, a different name or version, missing or wrong ``config.ewallet`` provenance, or bytes whose
sha256 differs from Git all raise. Nothing is substituted.

Only the official public REST API is used, ``GET /api/public/v2/prompts/{name}?version=N`` (HTTP Basic,
public key : secret key), with the standard library, so the tooling environment gains no dependency.
``configmap`` writes the same artifact as the registry path (``system.md`` + ``prompt.json``) with
``source: langfuse`` and the Langfuse name and version, for the Coordinator to verify at startup.
Prompt bodies and keys are never printed.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, Callable, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen

from ops.llm_agent.prompt_registry import PROMPTS, ResolvedPrompt, configmap as render_configmap

SOURCE = "langfuse"
MAX_RESPONSE_BYTES = 1_048_576
_NAME = re.compile(r"^[A-Za-z0-9._-]{1,64}(/[A-Za-z0-9._-]{1,64}){0,3}$")
_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}


class LangfusePromptError(RuntimeError):
    """The requested Langfuse prompt cannot be resolved safely."""

    status = "MISMATCH"


class LangfuseNotApproved(LangfusePromptError):
    """The key is not a Langfuse-provided entry of the Git manifest."""

    status = "NOT_APPROVED"


class LangfuseCredentialsMissing(LangfusePromptError):
    """No Langfuse public/secret key pair was provided."""

    status = "CREDENTIALS_MISSING"


class LangfuseAuthRejected(LangfusePromptError):
    """Langfuse refused the credentials (HTTP 401/403)."""

    status = "CREDENTIALS_REJECTED"


class LangfuseUnavailable(LangfusePromptError):
    """Langfuse could not be reached or answered with a server error."""

    status = "UNAVAILABLE"


class LangfuseNotPublished(LangfusePromptError):
    """The approved name/version does not exist in Langfuse (HTTP 404)."""

    status = "NOT_PUBLISHED"


class LangfusePromptTampered(LangfusePromptError):
    """Langfuse returned bytes whose sha256 differs from the Git manifest."""

    status = "TAMPERED"


@dataclass(frozen=True)
class Credentials:
    host: str
    public_key: str
    secret_key: str

    def __repr__(self) -> str:  # never show the keys
        return f"Credentials(host={self.host!r}, public_key=<set>, secret_key=<set>)"


@dataclass(frozen=True)
class LangfusePrompt:
    """A verified prompt and the read-only facts recorded about it (labels are evidence, not identity)."""

    prompt: ResolvedPrompt
    name: str
    langfuse_version: int
    labels: tuple[str, ...]
    commit_message: str | None

    def provenance(self) -> dict[str, str | int]:
        return {"langfuse_name": self.name, "langfuse_version": self.langfuse_version}

    def summary(self) -> dict[str, Any]:
        return {"agent": self.prompt.agent, "version": self.prompt.version, "sha256": self.prompt.sha256,
                "source": self.prompt.source, "bytes": len(self.prompt.text.encode()), **self.provenance(),
                "langfuse_labels": list(self.labels)}


def validate_host(host: str) -> str:
    """https anywhere; plain http only on loopback (port-forward) or an in-cluster Service name."""

    parsed = urlparse(host)
    hostname = parsed.hostname or ""
    if parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise LangfusePromptError("Langfuse host must be scheme://host[:port] only")
    if parsed.scheme == "https" and hostname:
        return host.rstrip("/")
    if parsed.scheme == "http" and (hostname in _LOCAL_HOSTS or hostname.endswith(".svc.cluster.local")):
        return host.rstrip("/")
    raise LangfusePromptError("Langfuse host must be https://, or http:// on loopback or *.svc.cluster.local")


def credentials_from_env(environ: Mapping[str, str] = os.environ, host: str = "") -> Credentials:
    host = host or environ.get("LANGFUSE_BASE_URL", "") or environ.get("LANGFUSE_HOST", "")
    public, secret = environ.get("LANGFUSE_PUBLIC_KEY", ""), environ.get("LANGFUSE_SECRET_KEY", "")
    if not host:
        raise LangfuseUnavailable("no Langfuse host (LANGFUSE_BASE_URL or LANGFUSE_HOST)")
    if not (public and secret):
        raise LangfuseCredentialsMissing("LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY are required")
    return Credentials(validate_host(host), public, secret)


def load_manifest(prompts_dir: Path = PROMPTS) -> dict[str, dict]:
    return json.loads((prompts_dir / "manifest.json").read_text(encoding="utf-8"))["prompts"]


def approved_entry(key: str, *, prompts_dir: Path = PROMPTS) -> dict:
    """The manifest entry of ``<agent>/vN``, which must be a complete Langfuse entry with intact Git bytes."""

    entry = load_manifest(prompts_dir).get(key)
    if entry is None:
        raise LangfuseNotApproved(f"{key} is not in the Git prompt manifest")
    if entry.get("provider") != SOURCE:
        raise LangfuseNotApproved(f"{key} is not a Langfuse-provided prompt (provider {entry.get('provider', 'registry')})")
    name, version = entry.get("langfuse_name"), entry.get("langfuse_version")
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise LangfuseNotApproved(f"{key}: langfuse_name is missing or invalid")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise LangfuseNotApproved(f"{key}: langfuse_version must pin one explicit version number")
    if not re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256", ""))):
        raise LangfuseNotApproved(f"{key}: sha256 is missing or invalid")
    git_copy = prompts_dir / str(entry.get("path", ""))
    if not git_copy.is_file() or hashlib.sha256(git_copy.read_bytes()).hexdigest() != entry["sha256"]:
        raise LangfuseNotApproved(f"{key}: the Git copy is missing or does not match its sha256")
    return entry


def _auth(credentials: Credentials) -> str:
    token = base64.b64encode(f"{credentials.public_key}:{credentials.secret_key}".encode()).decode()
    return f"Basic {token}"


def _call(request: Request, opener: Callable[..., Any]) -> Any:
    try:
        with opener(request, timeout=15) as response:
            raw = response.read(MAX_RESPONSE_BYTES + 1)
    except HTTPError as error:
        if error.code == 404:
            raise LangfuseNotPublished("Langfuse has no prompt at this name and version") from error
        if error.code in (401, 403):
            raise LangfuseAuthRejected(f"Langfuse rejected the credentials: HTTP {error.code}") from error
        raise LangfuseUnavailable(f"Langfuse answered HTTP {error.code}") from error
    except (URLError, OSError) as error:
        raise LangfuseUnavailable(f"Langfuse unreachable: {type(error).__name__}") from error
    if len(raw) > MAX_RESPONSE_BYTES:
        raise LangfusePromptError("Langfuse response exceeds the size limit")
    try:
        return json.loads(raw)
    except ValueError as error:
        raise LangfusePromptError("Langfuse response is not JSON") from error


def _verify(key: str, entry: dict, payload: Any) -> LangfusePrompt:
    if not isinstance(payload, dict):
        raise LangfusePromptError("Langfuse prompt payload is not an object")
    name, version = entry["langfuse_name"], entry["langfuse_version"]
    if payload.get("name") != name or payload.get("version") != version or isinstance(payload.get("version"), bool):
        raise LangfusePromptError(f"{key}: Langfuse returned a different prompt name or version")
    if payload.get("type") != "text" or not isinstance(payload.get("prompt"), str):
        raise LangfusePromptError(f"{key}: Langfuse prompt must be a text prompt with a string body")
    labels = payload.get("labels", [])
    if not isinstance(labels, list) or not all(isinstance(label, str) for label in labels):
        raise LangfusePromptError(f"{key}: Langfuse labels are malformed")
    config = payload.get("config")
    expected = {"prompt": key, "sha256": entry["sha256"]}
    if not isinstance(config, dict) or config.get("ewallet") != expected:
        raise LangfusePromptError(f"{key}: Langfuse config.ewallet does not record this Git approval")
    text = payload["prompt"]
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if digest != entry["sha256"]:
        raise LangfusePromptTampered(f"{key}: Langfuse content sha256 {digest} differs from Git {entry['sha256']}")
    agent, pinned = key.split("/", 1)
    commit = payload.get("commitMessage")
    return LangfusePrompt(ResolvedPrompt(agent, pinned, digest, SOURCE, text), name, version, tuple(labels),
                          commit if isinstance(commit, str) else None)


def resolve(key: str, credentials: Credentials, *, prompts_dir: Path = PROMPTS,
            opener: Callable[..., Any] = urlopen) -> LangfusePrompt:
    entry = approved_entry(key, prompts_dir=prompts_dir)
    url = (f"{credentials.host}/api/public/v2/prompts/{quote(entry['langfuse_name'], safe='')}"
           f"?version={entry['langfuse_version']}&resolve=false")
    request = Request(url, headers={"Accept": "application/json", "Authorization": _auth(credentials)})
    return _verify(key, entry, _call(request, opener))


def publish(key: str, credentials: Credentials, *, prompts_dir: Path = PROMPTS,
            opener: Callable[..., Any] = urlopen) -> LangfusePrompt:
    """Create the approved Git bytes as a Langfuse text prompt, then verify the version it received.

    Idempotent: an already-published, verified version is returned unchanged. Langfuse assigns version
    numbers itself, so a different number fails and the Git manifest must be reviewed, never edited to fit.
    """

    entry = approved_entry(key, prompts_dir=prompts_dir)
    try:
        return resolve(key, credentials, prompts_dir=prompts_dir, opener=opener)
    except LangfuseNotPublished:
        pass
    body = {"name": entry["langfuse_name"], "type": "text",
            "prompt": (prompts_dir / entry["path"]).read_text(encoding="utf-8"),
            "config": {"ewallet": {"prompt": key, "sha256": entry["sha256"]}},
            "labels": [], "tags": ["ewallet", "git-approved"],
            "commitMessage": f"{key} sha256 {entry['sha256']}"}
    request = Request(f"{credentials.host}/api/public/v2/prompts", data=json.dumps(body).encode(), method="POST",
                      headers={"Content-Type": "application/json", "Accept": "application/json",
                               "Authorization": _auth(credentials)})
    created = _call(request, opener)
    if not isinstance(created, dict) or created.get("version") != entry["langfuse_version"]:
        got = created.get("version") if isinstance(created, dict) else None
        raise LangfusePromptError(f"{key}: Langfuse assigned version {got}, Git approves {entry['langfuse_version']}")
    return resolve(key, credentials, prompts_dir=prompts_dir, opener=opener)


def langfuse_keys(prompts_dir: Path = PROMPTS) -> list[str]:
    return sorted(key for key, entry in load_manifest(prompts_dir).items() if entry.get("provider") == SOURCE)


def verify_all(credentials: Credentials, *, prompts_dir: Path = PROMPTS,
               opener: Callable[..., Any] = urlopen) -> dict[str, str]:
    report = {}
    for key in langfuse_keys(prompts_dir):
        try:
            resolve(key, credentials, prompts_dir=prompts_dir, opener=opener)
            report[key] = "MATCH"
        except LangfusePromptError as error:
            report[key] = f"{error.status}: {error}"
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["resolve", "configmap", "publish", "verify-all"])
    parser.add_argument("--prompt", help="Git manifest key, e.g. fraud-coordinator-intake/v2")
    parser.add_argument("--host", default="", help="defaults to LANGFUSE_BASE_URL or LANGFUSE_HOST")
    parser.add_argument("--name", help="ConfigMap name (default <agent>-prompt-managed)")
    parser.add_argument("--namespace", default="ewallet-agents")
    parser.add_argument("--prompts-dir", type=Path, default=PROMPTS)
    args = parser.parse_args(argv)
    try:
        credentials = credentials_from_env(host=args.host)
        if args.command == "verify-all":
            report = verify_all(credentials, prompts_dir=args.prompts_dir)
            print(json.dumps(report, indent=1, sort_keys=True))
            return 0 if all(value == "MATCH" for value in report.values()) else 1
        if not args.prompt:
            parser.error("--prompt is required")
        action = publish if args.command == "publish" else resolve
        prompt = action(args.prompt, credentials, prompts_dir=args.prompts_dir)
    except LangfusePromptError as error:
        print(f"prompt_langfuse: {error.status}: {error}", file=sys.stderr)
        return 1
    if args.command == "configmap":
        print(render_configmap(prompt.prompt, name=args.name or f"{prompt.prompt.agent}-prompt-managed",
                               namespace=args.namespace, provenance=prompt.provenance()), end="")
    else:
        print(json.dumps(prompt.summary(), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
