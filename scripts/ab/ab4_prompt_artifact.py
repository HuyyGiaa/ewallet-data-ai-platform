"""AB-4: the pinned Langfuse system prompt for the local Coordinator (local Langfuse only, AB-1 tooling).

Publishes ``fraud-coordinator-intake/v2`` — the bytes of the approved v1, so no behaviour change — to the local
Langfuse of ``scripts/ab/langfuse_local.sh`` through a *proposed* manifest entry in a temporary copy of the chart
prompts (the committed manifest approves no Langfuse prompt; nothing in Git changes), resolves it by explicit
version, renders the ConfigMap the chart would mount and materialises it into ``--out`` (``system.md`` and
``prompt.json``). ``--pins`` receives the Coordinator's pinning environment (version, sha256, Langfuse name and
version). Both arms of the experiment and the offline evaluation use this one prompt. Credentials come from the
environment and are never printed.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile

from ops.llm_agent import prompt_langfuse as lf
from scripts.ab.langfuse_local_integration import CANDIDATE, CANDIDATE_NAME, PROMPTS, Workspace, materialise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pins", type=Path, required=True)
    args = parser.parse_args(argv)
    credentials = lf.credentials_from_env()
    with tempfile.TemporaryDirectory() as scratch:
        work = Workspace(Path(scratch))
        v1_text = (PROMPTS / "fraud-coordinator-intake/v1.md").read_text(encoding="utf-8")
        entry = work.approve(CANDIDATE, CANDIDATE_NAME, 1, v1_text)
        published = lf.publish(CANDIDATE, credentials, prompts_dir=work.prompts)
        resolved = lf.resolve(CANDIDATE, credentials, prompts_dir=work.prompts)
        document = lf.render_configmap(resolved.prompt, name="fraud-coordinator-intake-prompt-managed",
                                       namespace="ewallet-agents", provenance=resolved.provenance())
    materialise(document, args.out)
    pins = {"EWALLET_NL_PROMPT_VERSION": f"{resolved.prompt.agent}/{resolved.prompt.version}",
            "EWALLET_NL_PROMPT_SHA256": resolved.prompt.sha256,
            "EWALLET_NL_PROMPT_LANGFUSE_NAME": resolved.name,
            "EWALLET_NL_PROMPT_LANGFUSE_VERSION": str(resolved.langfuse_version)}
    args.pins.write_text(json.dumps(pins, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"proposed_manifest_entry": entry, "published": published.summary(), "pins": pins,
                      "artifact_files": sorted(p.name for p in args.out.iterdir())}, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
