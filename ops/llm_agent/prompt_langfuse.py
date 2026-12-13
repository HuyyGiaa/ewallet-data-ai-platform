"""The Coordinator's system prompt from Langfuse Prompt Management (rubric row 35).

* ``push``  creates a new version of a text prompt from a file and labels it ``production``
  (first upload, or an edit made from the command line instead of the Langfuse UI);
* ``fetch`` reads the version labelled ``production`` and writes the ConfigMap the Coordinator
  mounts (``system.md`` + ``prompt.json``) as JSON for ``kubectl apply``, and prints the version and
  sha256 that Jenkins passes to Helm, so a new prompt version rolls the Coordinator.

Only the public REST API (``/api/public/v2/prompts``, HTTP Basic with the project's key pair) and the
standard library are used, so it runs on the Jenkins controller as is. The keys are read from files
(the Vault-synced Secret mounted in Jenkins) and never printed.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
from pathlib import Path
import sys
from urllib.parse import quote
from urllib.request import Request, urlopen

KEYS = Path("/var/run/ewallet-ci/langfuse")


def _call(host: str, keys: Path, method: str, path: str, body: dict | None = None) -> dict:
    user = (keys / "public-key").read_text().strip() + ":" + (keys / "secret-key").read_text().strip()
    request = Request(host.rstrip("/") + path, method=method,
                      data=None if body is None else json.dumps(body).encode(),
                      headers={"Authorization": "Basic " + base64.b64encode(user.encode()).decode(),
                               "Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read())


def configmap(name: str, version: int, text: str, namespace: str) -> dict:
    """The ConfigMap ``<name>-prompt-managed`` read by ai_platform/llm_agent/nl_intake.py."""
    sha = hashlib.sha256(text.encode()).hexdigest()
    meta = {"agent": name, "version": f"v{version}", "sha256": sha, "source": "langfuse"}
    return {"apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": f"{name}-prompt-managed", "namespace": namespace,
                         "labels": {"app.kubernetes.io/part-of": "ewallet-agents", "ewallet.io/agent": name},
                         "annotations": {"ewallet.io/prompt-version": f"{name}/v{version}",
                                         "ewallet.io/prompt-sha256": sha, "ewallet.io/prompt-source": "langfuse"}},
            "data": {"system.md": text, "prompt.json": json.dumps(meta, sort_keys=True)}}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["push", "fetch"])
    parser.add_argument("--host", default="http://127.0.0.1:3000")
    parser.add_argument("--keys-dir", type=Path, default=KEYS)
    parser.add_argument("--name", default="fraud-coordinator-intake")
    parser.add_argument("--file", type=Path, help="push: the prompt text")
    parser.add_argument("--namespace", default="ewallet-agents")
    parser.add_argument("--out", type=Path, help="fetch: ConfigMap JSON to write")
    args = parser.parse_args(argv)
    if args.command == "push":
        text = args.file.read_text(encoding="utf-8") if args.file else parser.error("push needs --file")
        made = _call(args.host, args.keys_dir, "POST", "/api/public/v2/prompts",
                     {"name": args.name, "type": "text", "prompt": text, "labels": ["production"],
                      "commitMessage": "pushed by ops/llm_agent/prompt_langfuse.py"})
        print(f"PROMPT_PUSHED {args.name} v{made['version']}")
        return 0
    prompt = _call(args.host, args.keys_dir, "GET", f"/api/public/v2/prompts/{quote(args.name, safe='')}?label=production")
    if prompt.get("type") != "text" or not str(prompt.get("prompt", "")).strip():
        print(f"PROMPT_INVALID {args.name}: not a non-empty text prompt", file=sys.stderr)
        return 1
    document = configmap(args.name, int(prompt["version"]), prompt["prompt"], args.namespace)
    if args.out:
        args.out.write_text(json.dumps(document, indent=1), encoding="utf-8")
    meta = json.loads(document["data"]["prompt.json"])
    print(f"PROMPT {args.name} {meta['version']} {meta['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
