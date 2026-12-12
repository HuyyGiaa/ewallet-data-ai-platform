"""Minimal Airflow 3 REST client for the RAG-V2 release (scripts/ci/rag_release.sh). Stdlib only.

    python3 -m scripts.ci.airflow_api release --sha SHA [--timeout S]   DAG parsed from this release, no import errors
    python3 -m scripts.ci.airflow_api active-runs                       number of queued/running RAG DAG runs
    python3 -m scripts.ci.airflow_api trigger --run-id ID --conf JSON
    python3 -m scripts.ci.airflow_api wait --run-id ID --evidence-dir DIR [--timeout S]
        terminal state, task states and the build/activate decisions -> DIR/dag-run.json; exit 0 only on success

The password of the Airflow user ``jenkins`` comes from $AIRFLOW_PASSWORD (never argv or logs);
$AIRFLOW_URL defaults to the in-cluster Service.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

DAG_ID = "rag_fraud_policy_ingestion"
URL = os.environ.get("AIRFLOW_URL", "http://airflow-api.ewallet-airflow.svc.cluster.local:8080").rstrip("/")
TERMINAL = {"success", "failed"}


class Api:
    def __init__(self) -> None:
        self._token = ""

    def call(self, method: str, path: str, body: Any = None, *, auth: bool = True) -> Any:
        if auth and not self._token:
            self._token = self.call("POST", "/auth/token", {"username": os.environ.get("AIRFLOW_USER", "jenkins"),
                                                            "password": os.environ["AIRFLOW_PASSWORD"]},
                                    auth=False)["access_token"]
        request = urllib.request.Request(URL + path, method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Content-Type": "application/json", "Accept": "application/json",
                                                  **({"Authorization": f"Bearer {self._token}"} if auth else {})})
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read() or b"null")


def release(api: Api, sha: str, timeout: int) -> int:
    """The scheduler's DAG carries tag release:<sha12> and nothing failed to import."""
    want = f"release:{sha[:12]}"
    deadline = time.monotonic() + timeout
    seen: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            dag = api.call("GET", f"/api/v2/dags/{DAG_ID}")
            errors = api.call("GET", "/api/v2/importErrors")
            seen = {"tags": sorted(tag["name"] for tag in dag.get("tags", [])), "is_paused": dag.get("is_paused"),
                    "import_errors": errors.get("total_entries")}
            if want in seen["tags"] and not seen["import_errors"] and not seen["is_paused"]:
                print("AIRFLOW_RELEASE " + json.dumps({"expected": want, **seen}))
                return 0
        except (urllib.error.URLError, OSError, KeyError, ValueError) as exc:
            seen = {"error": type(exc).__name__}
        time.sleep(10)
    print("AIRFLOW_RELEASE_MISMATCH " + json.dumps({"expected": want, **seen}))
    return 1


def active_runs(api: Api) -> int:
    try:
        runs = api.call("GET", f"/api/v2/dags/{DAG_ID}/dagRuns?state=queued&state=running")
    except urllib.error.HTTPError as exc:
        if exc.code != 404:   # 404: the DAG is not deployed yet (bootstrap image), so nothing is running
            raise
        runs = {}
    print(runs.get("total_entries", 0))
    return 0


def trigger(api: Api, run_id: str, conf: dict[str, Any]) -> int:
    run = api.call("POST", f"/api/v2/dags/{DAG_ID}/dagRuns", {"dag_run_id": run_id, "logical_date": None, "conf": conf})
    print("AIRFLOW_TRIGGERED " + json.dumps({"dag_run_id": run["dag_run_id"], "state": run["state"]}))
    return 0


def _log_text(api: Api, run_id: str, task_id: str, try_number: int) -> str:
    try:
        log = api.call("GET", f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}")
    except urllib.error.HTTPError:
        return ""
    content = log.get("content", "")
    return content if isinstance(content, str) else "\n".join(str(item.get("event", item)) if isinstance(item, dict)
                                                              else str(item) for item in content)


def _field(text: str, marker: str, name: str) -> str | None:
    """``name=<json>`` on the ``[rag:...] <marker>`` line (ops.llm_agent.rag_ingest.log)."""
    for line in text.splitlines():
        if marker in line:
            found = re.search(rf'{name}=("[^"]*"|true|false|null)', line.replace('\\"', '"'))
            if found:
                return json.loads(found.group(1)) if found.group(1) != "null" else None
    return None


def wait(api: Api, run_id: str, evidence: Path, timeout: int) -> int:
    deadline = time.monotonic() + timeout
    run: dict[str, Any] = {}
    while time.monotonic() < deadline:
        run = api.call("GET", f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}")
        if run["state"] in TERMINAL:
            break
        time.sleep(15)
    tasks = api.call("GET", f"/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances")["task_instances"]
    states = {t["task_id"]: {"state": t["state"], "try": t.get("try_number"), "start": t.get("start_date"),
                             "end": t.get("end_date")} for t in tasks}
    logs = {task: _log_text(api, run_id, task, max(1, int(info["try"] or 1)))
            for task, info in states.items()
            if task in ("build_candidate_index", "activate_revision", "publish_datahub_lineage")}
    build, activate = logs.get("build_candidate_index", ""), logs.get("activate_revision", "")
    summary = {
        "dag_run_id": run_id, "state": run.get("state"), "start": run.get("start_date"), "end": run.get("end_date"),
        "tasks": states,
        "revision_id": _field(build, "[rag:build] candidate", "revision_id"),
        "created": _field(build, "[rag:build] candidate", "created"),
        "active_before": _field(build, "[rag:build] candidate", "active"),
        "activation": next((s for s in ("SWITCHED", "ALREADY_ACTIVE") if f"[rag:activate] {s}" in activate), None),
        # publish_with_readback + search/lineage visibility (ops.llm_agent.rag_ingest datahub)
        "datahub": ("PUBLISHED_AND_READ_BACK" if "[rag:datahub] published with readback" in logs.get("publish_datahub_lineage", "")
                    else "PLAN_ONLY_NOT_PUBLISHED" if "[rag:datahub] PLAN_ONLY" in logs.get("publish_datahub_lineage", "") else None),
    }
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "dag-run.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    for task, text in logs.items():
        (evidence / f"{task}.log").write_text(text, encoding="utf-8")
    print("AIRFLOW_DAG_RUN " + json.dumps({k: summary[k] for k in ("dag_run_id", "state", "revision_id", "created",
                                                                     "active_before", "activation", "datahub")}))
    return 0 if run.get("state") == "success" else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("release", "active-runs", "trigger", "wait"))
    parser.add_argument("--sha", default="")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--conf", default="{}")
    parser.add_argument("--evidence-dir", type=Path, default=Path("."))
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args(argv)
    api = Api()
    if args.command == "release":
        return release(api, args.sha, args.timeout)
    if args.command == "active-runs":
        return active_runs(api)
    if args.command == "trigger":
        return trigger(api, args.run_id, json.loads(args.conf))
    return wait(api, args.run_id, args.evidence_dir, args.timeout)


if __name__ == "__main__":
    sys.exit(main())
