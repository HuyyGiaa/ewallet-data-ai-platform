"""Submit the compiled F9 package to standalone KFP 2.17.3 and wait for it.

The KFP API is reached through ``kubectl port-forward svc/ml-pipeline-ui``.
The package checksum, every parameter and the final task states are written
to the evidence file; nothing is inferred from a previous run.

Idempotent by run name: if the experiment already holds a run with the same
name (for example the retraining run of one monitoring window), that run is
followed instead of submitting a duplicate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import kfp


PACKAGE = Path("ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml")


def find_run(client, experiment_id: str, run_name: str):
    """The existing run of this experiment with exactly this display name, if any."""
    predicate = {"key": "display_name", "operation": "EQUALS", "string_value": run_name}
    response = client.list_runs(
        experiment_id=experiment_id, page_size=5, filter=json.dumps({"predicates": [predicate]})
    )
    runs = [run for run in (response.runs or []) if run.display_name == run_name]
    return runs[0] if runs else None


def submit_once(client, package: str, experiment: str, run_name: str, parameters: dict):
    """Return ``(run_id, experiment_id, reused)``; never submits a second run of one name."""
    experiment_id = client.create_experiment(experiment).experiment_id
    existing = find_run(client, experiment_id, run_name)
    if existing is not None:
        return existing.run_id, experiment_id, True
    run = client.create_run_from_pipeline_package(
        package, arguments=parameters, run_name=run_name,
        experiment_name=experiment, enable_caching=False,
    )
    return run.run_id, experiment_id, False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="http://127.0.0.1:8888")
    parser.add_argument("--expected-package-sha256", required=True)
    parser.add_argument("--experiment", default="f9-fraud-canonical")
    parser.add_argument("--run-name", required=True)
    parser.add_argument("--timeout-seconds", type=int, default=5400)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--param", action="append", default=[], help="name=value")
    parser.add_argument("--package", type=Path, default=PACKAGE)
    args = parser.parse_args(argv)

    package_sha = hashlib.sha256(args.package.read_bytes()).hexdigest()
    if package_sha != args.expected_package_sha256:
        raise SystemExit(f"package checksum {package_sha} != expected")
    parameters = dict(item.split("=", 1) for item in args.param)

    client = kfp.Client(host=args.host)
    run_id, experiment_id, reused = submit_once(
        client, str(args.package), args.experiment, args.run_name, parameters
    )
    evidence = {
        "schema_version": "f9-kfp-run-evidence-v1",
        "submitted_at": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "run_name": args.run_name,
        "reused_existing_run": reused,
        "experiment_id": experiment_id,
        "package_sha256": package_sha,
        "parameters": parameters,
    }
    args.evidence.parent.mkdir(parents=True, exist_ok=True)
    args.evidence.write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"run_id": run_id, "reused_existing_run": reused}), flush=True)

    deadline = time.monotonic() + args.timeout_seconds
    detail = client.get_run(run_id)
    while detail.state not in {"SUCCEEDED", "FAILED", "SKIPPED", "CANCELED"}:
        if time.monotonic() > deadline:
            evidence["state"] = "TIMED_OUT"
            break
        time.sleep(20)
        detail = client.get_run(run_id)
        print(json.dumps({"state": detail.state}), flush=True)
    else:
        evidence["state"] = detail.state
    tasks = (detail.run_details.task_details or []) if detail.run_details else []
    evidence.update(
        finished_at=datetime.now(timezone.utc).isoformat(),
        tasks={
            task.display_name: {"state": task.state, "pod": getattr(task, "pod_name", None)}
            for task in tasks
        },
    )
    args.evidence.write_text(json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n")
    print(json.dumps({"state": evidence["state"]}))
    return 0 if evidence["state"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    sys.exit(main())
