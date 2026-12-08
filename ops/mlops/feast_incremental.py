"""Run one stage of the incremental Feast Online materialization workflow.

The Airflow DAG calls this module once per task. Each stage writes one JSON
artifact into the run directory, and a retried stage reuses a finished artifact,
so a window decision cannot change halfway through a run. Stages in order:

``config`` validates the request; ``source`` checks the immutable snapshot
identity; ``window`` asks the operator for registry state and decides the window;
``materialize`` runs the existing operator Job; ``completion`` confirms that the
registry advanced; ``readback`` runs online parity; ``provenance`` records the run.

Inputs arrive only through ``C1_*`` environment variables, so Airflow params are
never rendered into shell source. Kubernetes work goes through
``scripts/mlops/feast_online_job.sh``. A run without ``C1_MODE=execute`` and the
matching approval token renders the Job manifests and changes nothing.

``C1_SOURCE_KIND=canonical`` (FS-01) keeps the same eight stages but reads the
canonical Delta tables in place through ``ops.mlops.canonical_materialization``:
``source`` attests one Delta version per table with a read-only ``inspect`` Job,
progress is the state record of the claimed verification database, the first
load is the explicit ``C1_INITIAL_START`` window, and DataHub publication is
skipped (no canonical-path lineage, FS-06).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import os
import subprocess
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, Protocol, Sequence

from ai_platform.features.feast.cloud_boundary import FEATURE_TABLES
from ai_platform.features.feast.materialization_plan import (
    PROVENANCE_SCHEMA,
    decide_canonical_window,
    ExistingJob,
    MaterializationRequest,
    ViewState,
    WindowError,
    WindowState,
    decide_window,
    existing_job_from_kubernetes,
    job_name,
    parse_utc,
    provenance_digest,
    resolve_materialize_job,
    verify_completion,
    verify_online_store,
    verify_readback,
)
from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.orchestration.airflow.python_runtime import (
    DATAHUB_PROJECT,
    resolve_datahub_uv,
)


LOGGER = logging.getLogger("ewallet.feast_incremental")
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
JOB_SCRIPT = REPOSITORY_ROOT / "scripts/mlops/feast_online_job.sh"
STAGES = (
    "config",
    "source",
    "window",
    "materialize",
    "completion",
    "readback",
    "provenance",
    "datahub",
)
ARTIFACTS = {stage: f"{index:02d}-{stage}.json" for index, stage in enumerate(STAGES, 1)}
ARTIFACTS["datahub"] = "08-datahub-lineage.json"
PASS, SKIPPED, DRY_RUN = "PASS", "SKIPPED", "DRY_RUN"


class StageError(RuntimeError):
    """A stage could not prove its result; the task must fail."""


@dataclass(frozen=True)
class RunContext:
    """Everything one stage needs, read once from the environment."""

    request: MaterializationRequest
    execution_policy: str
    run_dir: Path
    run_id: str
    execute: bool
    approval: str
    attempt: int
    expected_manifest_sha256: str
    sample_size: int
    environment: Mapping[str, str]

    @property
    def expected_approval(self) -> str:
        """Token an owner copies from a dry run to authorize this exact window."""

        return f"approve-{self.request.window_id}"

    @property
    def fingerprint(self) -> str:
        """Digest that ties artifacts to one request."""

        encoded = json.dumps(self.request.as_dict(), sort_keys=True).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class FeastCluster(Protocol):
    """Boundary to Kubernetes; tests replace it with a fake."""

    def list_window_jobs(self, window_id: str) -> Sequence[ExistingJob]:
        """Return Jobs labelled with this window."""

    def run_operator(self, name: str, window_id: str, arguments: Sequence[str]) -> dict[str, object]:
        """Run or join one operator Job and return its evidence document."""

    def render_operator(self, name: str, window_id: str, arguments: Sequence[str]) -> str:
        """Return the Job manifest without applying it."""


class SnapshotReader(Protocol):
    """Boundary to the immutable snapshot's control file."""

    def read(self, uri: str) -> bytes:
        """Return the bytes of one object."""


class DataHubPublisher(Protocol):
    """Locked subprocess boundary for DataHub publication."""

    def publish(
        self, context: RunContext, provenance: Mapping[str, object]
    ) -> dict[str, object]:
        """Render or publish the current-run lineage and return verified evidence."""


class UvDataHubPublisher:
    """Invoke the dedicated DataHub project without modifying Airflow's Conda env."""

    def publish(
        self, context: RunContext, provenance: Mapping[str, object]
    ) -> dict[str, object]:
        uv = resolve_datahub_uv(REPOSITORY_ROOT, dict(os.environ))
        command = [
            uv,
            "run",
            "--locked",
            "--project",
            str(REPOSITORY_ROOT / DATAHUB_PROJECT),
            "python",
            "-m",
            "data_platform.metadata.datahub.lineage.feast_materialization",
            "--provenance",
            str(context.run_dir / ARTIFACTS["provenance"]),
        ]
        if context.execute:
            gms_url = os.environ.get("DATAHUB_GMS_URL", "").strip()
            if not gms_url:
                # No real GMS configured: publishing is disabled and reported as such;
                # the materialization is unaffected. Never substitute a placeholder URL.
                return {
                    "status": "DISABLED",
                    "verification_status": "DISABLED",
                    "reason": "DATAHUB_GMS_URL is not configured; metadata publishing is disabled",
                    "dag_run_id": provenance["airflow"]["run_id"],
                    "published_urns": [],
                    "aspect_results": [],
                }
            command.extend(("--publish", "--gms-url", gms_url))
        result = subprocess.run(
            command,
            cwd=REPOSITORY_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise StageError(
                "DataHub lineage subprocess failed: "
                + (result.stderr.strip() or result.stdout.strip())[-1200:]
            )
        try:
            payload = json.loads(result.stdout.strip().splitlines()[-1])
        except (IndexError, json.JSONDecodeError) as error:
            raise StageError("DataHub lineage subprocess returned no JSON evidence") from error
        expected = "PASS" if context.execute else "DRY_RUN"
        if payload.get("verification_status") != expected:
            raise StageError("DataHub lineage subprocess did not verify the requested mode")
        return payload


class GsutilReader:
    """Read one object with the ambient gcloud credentials."""

    def read(self, uri: str) -> bytes:
        """Return the object's bytes, or raise :class:`StageError`."""

        result = subprocess.run(["gsutil", "cat", uri], capture_output=True, check=False)
        if result.returncode != 0:
            raise StageError(f"cannot read {uri}: {result.stderr.decode(errors='replace')[:400]}")
        return result.stdout


class KubectlFeastCluster:
    """Run the existing operator through ``feast_online_job.sh``."""

    def __init__(self, context: RunContext) -> None:
        self.context = context
        self.kube_context = context.environment.get("KUBE_CONTEXT", "")

    def _environment(self, window_id: str) -> dict[str, str]:
        request = self.context.request
        canonical = {}
        if request.canonical:
            canonical = {
                "FEAST_SOURCE_KIND": "canonical",
                "DATA_BUCKET": request.bucket,
                "MATERIALIZATION_REQUEST_B64": _b64(request.as_dict()),
            }
            source = self.context.run_dir / ARTIFACTS["source"]
            if source.is_file():
                versions = json.loads(source.read_text(encoding="utf-8")).get("delta_versions")
                if versions:
                    canonical["ATTESTED_VERSIONS_B64"] = _b64(versions)
        return {
            **canonical,
            **os.environ,
            **self.context.environment,
            "ONLINE_REGISTRY_URI": request.registry_uri,
            "FEAST_OFFLINE_DATA_ROOT": request.snapshot_root,
            "FEAST_WINDOW_ID": window_id,
            "ONLINE_STORE_ID": request.online_store_id,
            "EXECUTION_POLICY": self.context.execution_policy,
            "REDIS_CAMPAIGN_ID": request.online_registry_id,
            "DATASET_VERSION": request.dataset_version,
            "FEATURE_RUN_ID": request.feature_run_id,
            "SNAPSHOT_ID": request.feast_snapshot_id,
            "ESTIMATED_REDIS_BYTES": str(request.estimated_redis_bytes),
        }

    def list_window_jobs(self, window_id: str) -> Sequence[ExistingJob]:
        """Return Jobs labelled with this window."""

        command = ["kubectl"]
        if self.kube_context:
            command += ["--context", self.kube_context]
        command += [
            "-n", "ml-platform", "get", "jobs",
            "-l", f"ewallet.feast/window-id={window_id}", "-o", "json",
        ]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            raise StageError(f"cannot list Jobs: {result.stderr[:400]}")
        return [
            existing_job_from_kubernetes(item)
            for item in json.loads(result.stdout).get("items", [])
            if str(item["metadata"]["name"]).startswith("feast-inc-")
        ]

    def run_operator(self, name: str, window_id: str, arguments: Sequence[str]) -> dict[str, object]:
        """Run or join one operator Job and return its evidence document."""

        result = subprocess.run(
            [str(JOB_SCRIPT), name, "--execute", "--", *arguments],
            capture_output=True,
            text=True,
            check=False,
            env=self._environment(window_id),
        )
        if result.returncode != 0:
            raise StageError(f"operator Job {name} failed: {result.stderr[-1200:]}")
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        if not lines:
            raise StageError(f"operator Job {name} printed no evidence")
        return parse_operator_evidence(lines[-1], name)

    def render_operator(self, name: str, window_id: str, arguments: Sequence[str]) -> str:
        """Return the Job manifest without applying it."""

        result = subprocess.run(
            [str(JOB_SCRIPT), name, "--", *arguments],
            capture_output=True,
            text=True,
            check=False,
            env=self._environment(window_id),
        )
        if result.returncode != 0:
            raise StageError(f"cannot render Job {name}: {result.stderr[-600:]}")
        return result.stdout


def _b64(value: object) -> str:
    return base64.b64encode(json.dumps(value, sort_keys=True).encode("utf-8")).decode("ascii")


def parse_operator_evidence(line: str, name: str) -> dict[str, object]:
    """Parse the evidence line a Job printed, failing on anything else."""

    try:
        value = json.loads(line)
    except json.JSONDecodeError as error:
        raise StageError(f"operator Job {name} did not print JSON evidence") from error
    if not isinstance(value, dict) or value.get("schema_version") != "feast-online-operation-evidence-v1":
        raise StageError(f"operator Job {name} printed an unknown evidence document")
    return value


def context_from_environment(environment: Mapping[str, str]) -> RunContext:
    """Build a run context from ``C1_*`` variables.

    Raises:
        WindowError: A value breaks the request contract.
        StageError: A required variable is missing or invalid.
    """

    def required(name: str) -> str:
        value = environment.get(name, "").strip()
        if not value:
            raise StageError(f"{name} is required")
        return value

    cutover = environment.get("C1_STREAMING_CUTOVER", "").strip()
    initial = environment.get("C1_INITIAL_START", "").strip()
    request = MaterializationRequest(
        bucket=required("C1_DATA_BUCKET"),
        dataset_version=required("C1_DATASET_VERSION"),
        feature_run_id=required("C1_FEATURE_RUN_ID"),
        feast_snapshot_id=required("C1_FEAST_SNAPSHOT_ID"),
        online_registry_id=required("C1_ONLINE_REGISTRY_ID"),
        online_store_id=required("C1_ONLINE_STORE_ID"),
        execution_policy=required("C1_EXECUTION_POLICY"),
        redis_secret=required("FEAST_REDIS_SECRET"),
        estimated_redis_bytes=int(required("C1_ESTIMATED_REDIS_BYTES")),
        target_end=parse_utc(required("C1_TARGET_END"), "target_end"),
        streaming_cutover=parse_utc(cutover, "streaming_cutover") if cutover else None,
        max_window=timedelta(hours=float(environment.get("C1_MAX_WINDOW_HOURS", "6"))),
        source_kind=environment.get("C1_SOURCE_KIND", "snapshot").strip() or "snapshot",
        initial_start=parse_utc(initial, "initial_start") if initial else None,
    )
    mode = environment.get("C1_MODE", "dry_run")
    if mode not in {"dry_run", "execute"}:
        raise StageError("C1_MODE must be dry_run or execute")
    run_id = required("C1_RUN_ID")
    root = Path(required("C1_EVIDENCE_ROOT")).expanduser()
    safe_run_id = "".join(char if char.isalnum() or char in "-_." else "_" for char in run_id)
    return RunContext(
        request=request,
        execution_policy=request.execution_policy,
        run_dir=root / safe_run_id,
        run_id=run_id,
        execute=mode == "execute",
        approval=environment.get("C1_APPROVAL", ""),
        attempt=max(1, int(environment.get("C1_ATTEMPT", "1"))),
        expected_manifest_sha256=environment.get("C1_EXPECTED_MANIFEST_SHA256", "").strip(),
        sample_size=int(environment.get("C1_SAMPLE_SIZE", "5")),
        environment={
            key: environment[key]
            for key in ("FEAST_ONLINE_IMAGE", "FEAST_REDIS_SECRET", "KUBE_CONTEXT", "FEAST_ONLINE_GIT_SHA")
            if environment.get(key)
        },
    )


def _load(context: RunContext, stage: str) -> dict[str, object]:
    path = context.run_dir / ARTIFACTS[stage]
    if not path.is_file():
        raise StageError(f"stage {stage} has no artifact; an upstream task did not finish")
    return json.loads(path.read_text(encoding="utf-8"))


def _finished(context: RunContext, stage: str) -> dict[str, object] | None:
    """Return a stage's artifact when it exists, after checking it fits this run."""

    path = context.run_dir / ARTIFACTS[stage]
    if not path.is_file():
        return None
    value = json.loads(path.read_text(encoding="utf-8"))
    if value.get("run_fingerprint") != context.fingerprint:
        raise StageError(f"{path} belongs to a different request; use a new run id")
    return value


def _write(context: RunContext, stage: str, value: Mapping[str, object]) -> dict[str, object]:
    record = {
        "stage": stage,
        "run_id": context.run_id,
        "window_id": context.request.window_id,
        "run_fingerprint": context.fingerprint,
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        **value,
    }
    context.run_dir.mkdir(parents=True, exist_ok=True)
    path = context.run_dir / ARTIFACTS[stage]
    with path.open("x", encoding="utf-8") as stream:
        json.dump(record, stream, indent=2, sort_keys=True, default=str)
        stream.write("\n")
    LOGGER.info(json.dumps({"event": "stage_finished", "stage": stage, "status": record.get("status"),
                            "run_id": context.run_id, "window_id": context.request.window_id}))
    return record


def _require_execution(context: RunContext) -> None:
    if context.approval != context.expected_approval:
        raise StageError(
            f"execute mode needs C1_APPROVAL={context.expected_approval}, "
            "copied from a dry run of this exact window"
        )


def stage_config(context: RunContext, _cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Validate the request and, in execute mode, its approval token."""

    if context.execute:
        _require_execution(context)
    return _write(
        context,
        "config",
        {
            "status": PASS,
            "mode": "execute" if context.execute else "dry_run",
            "request": context.request.as_dict(),
            "approval_token_for_this_window": context.expected_approval,
        },
    )


def validate_export_manifest(
    request: MaterializationRequest, raw: bytes, expected_sha256: str
) -> dict[str, object]:
    """Check that a snapshot's control file describes exactly this snapshot.

    Args:
        request: Requested window identity.
        raw: Bytes of ``_control/export_manifest.json``.
        expected_sha256: Pinned manifest digest, or empty when none is pinned.

    Returns:
        The manifest digest and per-table row counts.

    Raises:
        StageError: Identity, table set, row counts or digest do not match.
    """

    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 and digest != expected_sha256:
        raise StageError(f"snapshot manifest digest {digest} is not the pinned digest")
    manifest = json.loads(raw)
    if manifest.get("dataset_version") != request.dataset_version:
        raise StageError("snapshot manifest belongs to another dataset version")
    tables = manifest.get("tables")
    if not isinstance(tables, dict) or sorted(tables) != sorted(FEATURE_SPECS):
        raise StageError("snapshot manifest does not list the four FeatureViews")
    rows = {}
    for view, spec in FEATURE_SPECS.items():
        table = tables[view]
        if table.get("target") != f"{request.snapshot_root}/{spec['table']}":
            raise StageError(f"{view}: manifest target is outside this snapshot")
        if table.get("entity_key") != spec["entity_key"]:
            raise StageError(f"{view}: manifest entity key drifted")
        if not str(table.get("event_timestamp_type", "")).endswith("tz=UTC]"):
            raise StageError(f"{view}: event_timestamp is not stored as UTC")
        if int(table.get("output_rows", -1)) != int(table.get("source_rows", -2)) or int(table["output_rows"]) <= 0:
            raise StageError(f"{view}: exported rows differ from source rows")
        rows[view] = int(table["output_rows"])
    if sorted(spec["table"] for spec in FEATURE_SPECS.values()) != sorted(FEATURE_TABLES):
        raise StageError("Feast and cloud boundary table lists disagree")
    return {"manifest_sha256": digest, "rows": rows}


def validate_canonical_source(evidence: Mapping[str, object]) -> dict[str, object]:
    """Check the ``inspect`` evidence: four views, 31 features, clean schema, data."""

    views = evidence.get("views")
    if evidence.get("status") != PASS or not isinstance(views, list):
        raise StageError(f"canonical source inspection status is {evidence.get('status')!r}")
    if sorted(str(view.get("view")) for view in views) != sorted(FEATURE_SPECS):
        raise StageError("canonical source does not hold the four FeatureViews")
    for view in views:
        spec = FEATURE_SPECS[str(view["view"])]
        if view.get("schema_problems") or int(view.get("features", -1)) != len(spec["features"]):
            raise StageError(f"{view['view']}: schema problems {view.get('schema_problems')}")
        if int(view.get("rows", 0)) <= 0 or view.get("batch_max_event_timestamp") is None:
            raise StageError(f"{view['view']}: no batch rows before the streaming cutover")
    if int(evidence.get("historical_features", 0)) != sum(len(s["features"]) for s in FEATURE_SPECS.values()):
        raise StageError("canonical source feature count differs from the frozen contract")
    versions = evidence.get("delta_versions")
    if not isinstance(versions, dict) or sorted(versions) != sorted(FEATURE_SPECS):
        raise StageError("canonical source did not attest a Delta version per table")
    return {name: int(version) for name, version in versions.items()}


def stage_source(context: RunContext, cluster: FeastCluster, reader: SnapshotReader) -> dict[str, object]:
    """Validate the source identity: snapshot manifest, or attested canonical versions."""

    if context.request.canonical:
        window_id = context.request.window_id
        name = _read_job_name(context, "src")
        if not context.execute:
            manifest = cluster.render_operator(_read_job_name(context, "src", 1), window_id, ["inspect"])
            return _write(context, "source", {"status": DRY_RUN, "inspect_job_manifest": manifest})
        _require_execution(context)
        evidence = cluster.run_operator(name, window_id, ["inspect"])
        versions = validate_canonical_source(evidence)
        return _write(context, "source", {"status": PASS, "source_kind": "canonical",
                                          "source_root": context.request.snapshot_root,
                                          "delta_versions": versions, "evidence": evidence})
    uri = f"{context.request.snapshot_root}/_control/export_manifest.json"
    summary = validate_export_manifest(
        context.request, reader.read(uri), context.expected_manifest_sha256
    )
    return _write(context, "source", {"status": PASS, "manifest_uri": uri, **summary})


def _read_job_name(context: RunContext, kind: str, attempt: int | None = None) -> str:
    """Name a read-only Job (source, state, parity) for this DagRun only.

    Materialize Jobs stay window-scoped, so a retry attaches to or reuses the
    window's Job. A read-only Job must report the state at this run: with a
    window-scoped name, a replay of the same request would re-read an earlier
    run's evidence (stale Delta versions and progress).
    """

    scope = hashlib.sha256(context.run_id.encode("utf-8")).hexdigest()[:6]
    return job_name(f"{kind}-{scope}", context.request.window_id, attempt or context.attempt)


def _state_job(context: RunContext, cluster: FeastCluster, phase: str) -> dict[str, object]:
    return cluster.run_operator(
        _read_job_name(context, f"state-{phase}"), context.request.window_id, ["state"]
    )


def _views(evidence: Mapping[str, object]) -> list[ViewState]:
    return [ViewState.from_evidence(item) for item in evidence["views"]]


def stage_window(context: RunContext, cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Read registry state through a read-only Job and decide the window."""

    if not context.execute:
        window_id = context.request.window_id
        manifest = cluster.render_operator(_read_job_name(context, "state-pre", 1), window_id, ["state"])
        return _write(context, "window", {"status": DRY_RUN, "state_job_manifest": manifest})
    _require_execution(context)
    evidence = _state_job(context, cluster, "pre")
    try:
        preflight = verify_online_store(context.request, evidence.get("online_store", {}))
    except (TypeError, ValueError, WindowError) as error:
        raise StageError(str(error)) from error
    if context.request.canonical:
        decision = decide_canonical_window(context.request, _views(evidence))
    else:
        decision = decide_window(context.request, _views(evidence))
    return _write(
        context,
        "window",
        {
            "status": PASS,
            "decision": decision.as_dict(),
            "state_evidence": evidence,
            "online_store_preflight": preflight,
            "registry_generation": evidence.get("registry_generation_after"),
        },
    )


def stage_materialize(context: RunContext, cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Run, join or reuse the materialization Job for a pending window."""

    window_id = context.request.window_id
    command = "materialize" if context.request.canonical else "materialize-incremental"
    arguments = [command, "--end", context.request.target_end.isoformat()]
    if not context.execute:
        manifest = cluster.render_operator(job_name("inc", window_id, 1), window_id, arguments)
        return _write(context, "materialize", {"status": DRY_RUN, "job_manifest": manifest})
    _require_execution(context)
    decision = _load(context, "window")["decision"]
    if decision["state"] in {WindowState.COMPLETED.value, WindowState.NO_NEW_DATA.value}:
        return _write(context, "materialize", {"status": SKIPPED, "reason": decision["reason"]})
    action, name = resolve_materialize_job(window_id, cluster.list_window_jobs(window_id))
    evidence = cluster.run_operator(name, window_id, arguments)
    if context.request.canonical:
        _require_attested_by_this_run(context, evidence, name)
    return _write(
        context,
        "materialize",
        {"status": PASS, "job_action": action.value, "job_name": name, "evidence": evidence},
    )


def _require_attested_by_this_run(
    context: RunContext, evidence: Mapping[str, object], name: str
) -> None:
    """Fail closed unless the Job loaded the Delta versions this DagRun attested.

    An ATTACH or REUSE Job was started by an earlier DagRun, possibly with other
    attested versions; this run's provenance must not claim versions it did not load.
    """

    expected = _load(context, "source").get("delta_versions")
    found = evidence.get("attested_versions")
    if not isinstance(expected, dict) or not isinstance(found, dict):
        raise StageError(f"materialize Job {name}: attested Delta versions are missing or malformed")
    if sorted(found) != sorted(expected) or any(
        isinstance(found[view], bool) or not isinstance(found[view], int) or found[view] != expected[view]
        for view in expected
    ):
        raise StageError(
            f"materialize Job {name} loaded Delta versions {found}, not the versions "
            f"this run attested {expected}"
        )


def stage_completion(context: RunContext, cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Confirm through a fresh registry read that the window was recorded."""

    if not context.execute:
        return _write(context, "completion", {"status": DRY_RUN})
    decision = _load(context, "window")["decision"]
    if decision["state"] == WindowState.NO_NEW_DATA.value:
        return _write(context, "completion", {"status": SKIPPED, "reason": decision["reason"]})
    evidence = _state_job(context, cluster, "post")
    try:
        verify_completion(context.request, _views(evidence))
    except WindowError as error:
        raise StageError(str(error)) from error
    return _write(context, "completion", {"status": PASS, "state_evidence": evidence})


def stage_readback(context: RunContext, cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Compare Redis with offline point-in-time values for the loaded window."""

    if not context.execute:
        return _write(context, "readback", {"status": DRY_RUN})
    decision = _load(context, "window")["decision"]
    if decision["state"] == WindowState.NO_NEW_DATA.value:
        return _write(context, "readback", {"status": SKIPPED, "reason": decision["reason"]})
    end = context.request.target_end
    if decision["start"]:
        start = parse_utc(str(decision["start"]))
    else:
        start = end - context.request.max_window
    window_id = context.request.window_id
    evidence = cluster.run_operator(
        _read_job_name(context, "parity"),
        window_id,
        ["parity", "--cutover", end.isoformat(), "--sample-window-start", start.isoformat(),
         "--sample-size", str(context.sample_size)],
    )
    summary = verify_readback(evidence, start=start, end=end)
    return _write(context, "readback", {"status": PASS, "summary": summary, "evidence": evidence})


def stage_provenance(context: RunContext, _cluster: FeastCluster, _reader: SnapshotReader) -> dict[str, object]:
    """Record the run identity and a digest of every stage artifact."""

    artifacts = {}
    for stage in STAGES[: STAGES.index("provenance")]:
        path = context.run_dir / ARTIFACTS[stage]
        if not path.is_file():
            raise StageError(f"cannot record provenance without stage {stage}")
        artifacts[ARTIFACTS[stage]] = hashlib.sha256(path.read_bytes()).hexdigest()
    outcome = "DRY_RUN"
    decision = None
    if context.execute:
        decision = _load(context, "window")["decision"]
        outcome = str(decision["state"])
    record: dict[str, object] = {
        "schema_version": PROVENANCE_SCHEMA,
        "status": PASS,
        "outcome": outcome,
        "window_decision": decision,
        "request": context.request.as_dict(),
        "manifest_sha256": _load(context, "source").get("manifest_sha256"),
        "operator_image": context.environment.get("FEAST_ONLINE_IMAGE"),
        "git_sha": context.environment.get("FEAST_ONLINE_GIT_SHA"),
        "airflow": {
            "dag_id": os.environ.get("C1_AIRFLOW_DAG_ID"),
            "run_id": context.run_id,
        },
        "artifacts": artifacts,
    }
    if context.request.canonical:
        record["source_kind"] = "canonical"
        record["attested_delta_versions"] = _load(context, "source").get("delta_versions")
    record["provenance_digest"] = provenance_digest(record)
    return _write(context, "provenance", record)


def stage_datahub(
    context: RunContext,
    _cluster: FeastCluster,
    _reader: SnapshotReader,
    publisher: DataHubPublisher,
) -> dict[str, object]:
    """Publish the genuine materialization lineage and verify every aspect."""

    provenance = _load(context, "provenance")
    if context.request.canonical:
        return _write(
            context,
            "datahub",
            {
                "status": SKIPPED,
                "verification_status": SKIPPED,
                "reason": "canonical-source DataHub lineage is not implemented (FS-06); "
                          "the provenance record is the lineage evidence",
                "dag_run_id": provenance["airflow"]["run_id"],
                "published_urns": [],
                "aspect_results": [],
            },
        )
    if context.execute and provenance.get("outcome") in {
        WindowState.COMPLETED.value,
        WindowState.NO_NEW_DATA.value,
    }:
        return _write(
            context,
            "datahub",
            {
                "status": SKIPPED,
                "verification_status": SKIPPED,
                "reason": (
                    f"{provenance['outcome']} produced no new materialization lineage"
                ),
                "dag_run_id": provenance["airflow"]["run_id"],
                "dataset_version": provenance["request"]["dataset_version"],
                "snapshot_id": provenance["request"]["feast_snapshot_id"],
                "online_store_id": provenance["request"]["online_store_id"],
                "published_urns": [],
                "aspect_results": [],
                "semantic_readback": {"verified": 0, "mismatches": 0},
            },
        )
    result = publisher.publish(context, provenance)
    return _write(context, "datahub", result)


_RUNNERS = {
    "config": stage_config,
    "source": stage_source,
    "window": stage_window,
    "materialize": stage_materialize,
    "completion": stage_completion,
    "readback": stage_readback,
    "provenance": stage_provenance,
}


def run_stage(
    stage: str,
    context: RunContext,
    cluster: FeastCluster,
    reader: SnapshotReader,
    datahub_publisher: DataHubPublisher | None = None,
) -> dict[str, object]:
    """Run one stage, or return its artifact when an earlier attempt finished it.

    Args:
        stage: One of :data:`STAGES`.
        context: Validated run context.
        cluster: Kubernetes boundary.
        reader: Snapshot control-file boundary.

    Returns:
        The stage artifact.
    """

    finished = _finished(context, stage)
    if finished is not None:
        LOGGER.info(json.dumps({"event": "stage_reused", "stage": stage, "run_id": context.run_id}))
        return finished
    if stage == "datahub":
        return stage_datahub(
            context,
            cluster,
            reader,
            datahub_publisher or UvDataHubPublisher(),
        )
    return _RUNNERS[stage](context, cluster, reader)


def main(argv: Sequence[str] | None = None) -> int:
    """Run one stage from the command line and return a process exit code."""

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=STAGES, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    context = context_from_environment(os.environ)
    result = run_stage(args.stage, context, KubectlFeastCluster(context), GsutilReader())
    print(json.dumps({key: result.get(key) for key in ("stage", "status", "window_id")}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
