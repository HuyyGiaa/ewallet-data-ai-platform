"""Submit (or plan) one stable-lakehouse stage for the local Airflow DAG.

``--target dataproc`` renders a Dataproc Serverless batch for
``data_platform/processing/spark/lakehouse/run_stage.py`` with the same packaging,
jars and Spark properties as the existing DP submitters. Without ``--execute`` it
only prints the command: nothing is submitted and nothing is written.
With ``--execute`` it submits, waits for the batch (gcloud waits by default) and
reads back the batch state, failing unless it is ``SUCCEEDED``.

``--target local`` runs the same stage with the local Spark profile (``file://``
roots), for local development of the DAG without GCP.

``--stage landing`` runs ``lakehouse/landing.py`` instead: one deterministic
landing batch for an acceptance campaign (``--batch-id`` and counts).

Concurrency guard: an executed stage holds an exclusive, non-blocking lock file
per lakehouse root (``EWALLET_LAKEHOUSE_LOCK_DIR``, default
``~/.cache/ewallet-lakehouse/locks``) for its whole duration, including the wait
for the Dataproc batch. Airflow runs on this one machine (owner decision H1), so
the manual DAG, the daily DAG and any CLI run share the lock: a second stage on
the same root fails immediately instead of writing concurrently. Dry runs take no
lock and submit nothing.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from data_platform.processing.spark.lakehouse.layout import MODES, STAGES, LakehouseLayout, RunContext

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STAGE_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/run_stage.py"
LANDING_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/landing.py"
SMOKE_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/smoke.py"
COHORT_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/cohort.py"
CLONE_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/clone.py"
COMPARE_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/compare.py"
BRONZE_RULES_SCRIPT = REPOSITORY_ROOT / "data_platform/quality/validate_bronze.py"
SCRIPTS = {"landing": LANDING_SCRIPT, "smoke": SMOKE_SCRIPT, "cohort": COHORT_SCRIPT, "clone": CLONE_SCRIPT,
           "compare": COMPARE_SCRIPT, "bronze-rules": BRONZE_RULES_SCRIPT}
JOBS = (*STAGES, "landing", "smoke", "cohort", "clone", "compare", "bronze-rules")
GCP_RUNTIME_PROFILE = REPOSITORY_ROOT / "configs/environments/gcp/platform.yaml"
DEFAULT_ARCHIVE = REPOSITORY_ROOT / "tmp/dataproc/ewallet-python.zip"
_SPARK_STAGE = {"dp1": "dp1-bronze", "dp2": "dp2-gold", "dp3": "dp3-features", "landing": "dp1-bronze",
                "smoke": "dp1-bronze", "cohort": "dp2-gold", "clone": "dp1-bronze",
                "compare": "dp2-gold", "bronze-rules": "dp1-bronze"}


class LakehouseTaskError(RuntimeError):
    pass


def lock_path(root: str) -> Path:
    base = Path(os.environ.get("EWALLET_LAKEHOUSE_LOCK_DIR") or Path.home() / ".cache/ewallet-lakehouse/locks")
    return base / f"{hashlib.sha256(root.rstrip('/').encode()).hexdigest()[:24]}.lock"


@contextmanager
def root_lock(root: str) -> Iterator[Path]:
    """Hold the per-root lock or fail at once (no waiting, no distributed locking)."""
    path = lock_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a+", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise LakehouseTaskError(f"another lakehouse stage is running on {root} (lock {path})") from error
        handle.seek(0)
        handle.truncate()
        handle.write(json.dumps({"pid": os.getpid(), "root": root}) + "\n")
        handle.flush()
        try:
            yield path
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def landing_arguments(args: argparse.Namespace, *, environment: str) -> list[str]:
    return [f"--lakehouse-root={args.lakehouse_root}", f"--batch-id={args.batch_id}",
            f"--dataset-version={args.dataset_version}", f"--new={args.new}", f"--duplicate={args.duplicate}",
            f"--moved={args.moved}", f"--late={args.late}", f"--late-days={args.late_days}",
            f"--environment={environment}"]


def stage_arguments(args: argparse.Namespace, *, environment: str) -> list[str]:
    if args.stage == "landing":
        return landing_arguments(args, environment=environment)
    if args.stage == "smoke":
        return [f"--lakehouse-root={args.lakehouse_root}", f"--environment={environment}"]
    if args.stage == "bronze-rules":  # the original EDAI-1 Bronze validator on <root>/bronze (read only)
        return [f"--environment={environment}", f"--bronze-root={args.lakehouse_root.rstrip('/')}/bronze",
                "--include-fraud-labels", "--include-merchant-history", f"--dataset-version={args.dataset_version}",
                f"--run-id={args.run_id}", *([f"--report-uri={args.report_uri}"] if args.report_uri else [])]
    if args.stage == "compare":  # left = --lakehouse-root (under test), right = --source-root (reference)
        return [f"--left-root={args.lakehouse_root}", f"--right-root={args.source_root}",
                *([f"--report-uri={args.report_uri}"] if args.report_uri else []),
                f"--pit-modulus={args.pit_sample_modulus}", f"--environment={environment}"]
    if args.stage == "clone":  # --lakehouse-root is the fresh acceptance root; --source-root is read only
        return [f"--output-root={args.lakehouse_root}", f"--source-root={args.source_root}",
                f"--zones={args.clone_zones}", *(["--no-progress"] if args.clone_no_progress else []),
                f"--environment={environment}"]
    if args.stage == "cohort":  # --lakehouse-root is the fresh acceptance root; --source-root is read only
        return [f"--output-root={args.lakehouse_root}", f"--source-root={args.source_root}",
                f"--source-manifest-uri={args.source_manifest_uri}", f"--dataset-version={args.dataset_version}",
                f"--run-id={args.run_id}", f"--git-sha={args.git_sha}",
                f"--silver-version-transactions={args.silver_version_transactions}",
                f"--silver-version-devices={args.silver_version_devices}",
                f"--user-modulus={args.user_modulus}", f"--merchant-modulus={args.merchant_modulus}",
                f"--live-hours={args.live_hours}", f"--environment={environment}"]
    values = [
        f"--stage={args.stage}", f"--mode={args.mode}", f"--lakehouse-root={args.lakehouse_root}",
        f"--run-id={args.run_id}", f"--dataset-version={args.dataset_version}", f"--git-sha={args.git_sha}",
        f"--environment={environment}", f"--max-lateness-days={args.max_lateness_days}",
        f"--pit-sample-modulus={args.pit_sample_modulus}",
    ]
    if args.airflow_run_id:
        values.append(f"--airflow-run-id={args.airflow_run_id}")
    if args.source_manifest_uri:
        values.append(f"--source-manifest-uri={args.source_manifest_uri}")
    if args.source_dir:
        values.append(f"--source-dir={args.source_dir}")
    for flag in ("overwrite_existing", "allow_backfill", "allow_legacy_root", "no_merchant_history"):
        if getattr(args, flag):
            values.append("--" + flag.replace("_", "-"))
    return values


def dataproc_command(args: argparse.Namespace, runtime: Any, *, archive_path: Path,
                     jar_paths: Sequence[Path]) -> tuple[str, ...]:
    from ops.gcp.dataproc_batch_properties import (
        build_dataproc_batch_properties,
        resolve_submission_profile,
        serialize_dataproc_batch_properties,
    )

    if not args.lakehouse_root.startswith(f"gs://{runtime.data_bucket}/"):
        raise LakehouseTaskError(f"lakehouse root must be inside gs://{runtime.data_bucket}/")
    if not args.datahub_gms_url:
        raise LakehouseTaskError(
            "the GCP runtime profile needs services.datahub_gms_url: pass --datahub-gms-url (or set "
            "DATAHUB_GMS_URL). The lakehouse stages never call DataHub; the value is recorded in the batch "
            "arguments and no default is invented")
    properties = serialize_dataproc_batch_properties(build_dataproc_batch_properties(
        performance_tier=runtime.performance_tier, data_bucket=runtime.data_bucket,
        profile=resolve_submission_profile(spark_profile="optimized", performance_profile=None),
        stage=_SPARK_STAGE[args.stage],
    ))
    return (
        "gcloud", "dataproc", "batches", "submit", "pyspark",
        str(SCRIPTS.get(args.stage, STAGE_SCRIPT)),
        f"--batch={args.run_id}", f"--project={runtime.project_id}", f"--region={runtime.region}",
        "--version=2.2", f"--service-account={runtime.service_account_email}", f"--subnet={runtime.subnet}",
        "--jars=" + ",".join(str(p) for p in jar_paths), f"--py-files={archive_path}",
        f"--files={GCP_RUNTIME_PROFILE}", f"--deps-bucket=gs://{runtime.temporary_bucket}",
        f"--staging-bucket={runtime.temporary_bucket}", f"--ttl={args.ttl}",
        f"--labels=component=lakehouse,stage={args.stage},mode={args.mode}",
        f"--properties={properties}",
        "--",
        *stage_arguments(args, environment="gcp"),
        f"--runtime-config-file={GCP_RUNTIME_PROFILE.name}",
        f"--project-id={runtime.project_id}", f"--region={runtime.region}",
        f"--data-bucket={runtime.data_bucket}", f"--datahub-gms-url={args.datahub_gms_url}",
    )


def local_command(args: argparse.Namespace) -> tuple[str, ...]:
    if not args.lakehouse_root.startswith("file:///"):
        raise LakehouseTaskError("--target local needs a file:// lakehouse root")
    module = args.stage if args.stage in SCRIPTS else "run_stage"
    return (sys.executable, "-m", f"data_platform.processing.spark.lakehouse.{module}",
            *stage_arguments(args, environment="local"))


def batch_state(args: argparse.Namespace, runtime: Any, runner: Callable[..., Any]) -> str:
    completed = runner(["gcloud", "dataproc", "batches", "describe", args.run_id, f"--project={runtime.project_id}",
                        f"--region={runtime.region}", "--format=json"], check=True, text=True, capture_output=True)
    return str(json.loads(completed.stdout).get("state", "UNKNOWN"))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stage", choices=JOBS, required=True)
    parser.add_argument("--mode", choices=MODES, default="incremental")
    parser.add_argument("--target", choices=("dataproc", "local"), default="dataproc")
    parser.add_argument("--lakehouse-root", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--git-sha", default="unknown")
    parser.add_argument("--airflow-run-id")
    parser.add_argument("--source-manifest-uri")
    parser.add_argument("--source-dir")
    parser.add_argument("--overwrite-existing", action="store_true")
    parser.add_argument("--allow-backfill", action="store_true")
    parser.add_argument("--allow-legacy-root", action="store_true")
    parser.add_argument("--no-merchant-history", action="store_true")
    parser.add_argument("--max-lateness-days", type=int, default=45)
    parser.add_argument("--pit-sample-modulus", type=int, default=1000)
    parser.add_argument("--ttl", default="4h")
    parser.add_argument("--terraform-output-json", type=Path)
    parser.add_argument("--batch-id", help="landing batch id (--stage landing)")
    parser.add_argument("--new", type=int, default=200)
    parser.add_argument("--duplicate", type=int, default=5)
    parser.add_argument("--moved", type=int, default=2)
    parser.add_argument("--late", type=int, default=3)
    parser.add_argument("--late-days", type=int, default=10)
    parser.add_argument("--source-root", help="accepted root read by --stage cohort/clone/compare")
    parser.add_argument("--clone-zones", default="bronze,silver,gold,features")
    parser.add_argument("--clone-no-progress", action="store_true")
    parser.add_argument("--report-uri", help="--stage compare: JSON report destination")
    parser.add_argument("--silver-version-transactions", type=int)
    parser.add_argument("--silver-version-devices", type=int)
    parser.add_argument("--user-modulus", type=int, default=200)
    parser.add_argument("--merchant-modulus", type=int, default=1000)
    parser.add_argument("--live-hours", type=float, default=48.0)
    parser.add_argument("--datahub-gms-url", default=os.environ.get("DATAHUB_GMS_URL") or None,
                        help="services.datahub_gms_url for the GCP profile (--target dataproc); default $DATAHUB_GMS_URL")
    parser.add_argument("--execute", action="store_true", help="really submit / run; default prints the plan only")
    args = parser.parse_args(argv)
    # Validate the root and identity before anything else (same rules as the stage itself).
    if args.stage == "landing":
        from data_platform.processing.spark.lakehouse.landing import LandingSpec

        if args.allow_legacy_root:
            parser.error("--stage landing never writes below the legacy prefix")
        LakehouseLayout(args.lakehouse_root)
        if not args.batch_id:
            parser.error("--stage landing needs --batch-id")
        LandingSpec(batch_id=args.batch_id, dataset_version=args.dataset_version, new=args.new,
                    duplicate=args.duplicate, moved=args.moved, late=args.late, late_days=args.late_days)
        RunContext(stage="dp1", mode="incremental", run_id=args.run_id, dataset_version=args.dataset_version)
    elif args.stage == "bronze-rules":
        LakehouseLayout(args.lakehouse_root)
        RunContext(stage="dp1", mode="full", run_id=args.run_id, dataset_version=args.dataset_version)
    elif args.stage == "compare":
        if not args.source_root:
            parser.error("--stage compare needs --source-root (the reference root)")
        LakehouseLayout(args.lakehouse_root)
        LakehouseLayout(args.source_root)
        RunContext(stage="dp2", mode="full", run_id=args.run_id, dataset_version=args.dataset_version)
    elif args.stage == "clone":
        if "acceptance" not in args.lakehouse_root.rstrip("/").rsplit("/", 1)[-1] or not args.source_root:
            parser.error("--stage clone needs --source-root and a fresh root whose last segment contains 'acceptance'")
        LakehouseLayout(args.lakehouse_root)
        LakehouseLayout(args.source_root)
        RunContext(stage="dp1", mode="full", run_id=args.run_id, dataset_version=args.dataset_version)
    elif args.stage == "cohort":
        if "acceptance" not in args.lakehouse_root.rstrip("/").rsplit("/", 1)[-1]:
            parser.error("--stage cohort writes a fresh root whose last segment contains 'acceptance'")
        if not (args.source_root and args.source_manifest_uri and args.silver_version_transactions is not None
                and args.silver_version_devices is not None):
            parser.error("--stage cohort needs --source-root, --source-manifest-uri and both pinned Silver versions")
        LakehouseLayout(args.lakehouse_root)
        LakehouseLayout(args.source_root)
        RunContext(stage="dp2", mode="full", run_id=args.run_id, dataset_version=args.dataset_version)
    elif args.stage == "smoke":
        if "smoke" not in args.lakehouse_root.rstrip("/").rsplit("/", 1)[-1]:
            parser.error("--stage smoke needs a dedicated root whose last segment contains 'smoke'")
        LakehouseLayout(args.lakehouse_root)
        RunContext(stage="dp1", mode="incremental", run_id=args.run_id, dataset_version=args.dataset_version)
    else:
        LakehouseLayout(args.lakehouse_root, allow_legacy_root=args.allow_legacy_root)
        RunContext(stage=args.stage, mode=args.mode, run_id=args.run_id, dataset_version=args.dataset_version)
    if args.stage == "dp1" and args.mode == "full" and not (args.source_manifest_uri or args.source_dir):
        parser.error("DP1 mode=full needs --source-manifest-uri or --source-dir")
    return args


def main(argv: Sequence[str] | None = None, *, runner: Callable[..., Any] = subprocess.run) -> int:
    args = parse_args(argv)
    if args.target == "local":
        command = local_command(args)
        if not args.execute:
            print("DRY RUN (local) — not executed:\n" + " ".join(command))
            return 0
        with root_lock(args.lakehouse_root):
            runner(list(command), check=True, cwd=REPOSITORY_ROOT)
        return 0

    from ops.gcp.submit_bronze_to_silver import _load_outputs
    from ops.gcp.submit_dataproc_delta_smoke import dependency_jar_paths, ensure_delta_dependencies
    from ops.gcp.submit_source_to_bronze import apply_dataset_bucket, load_cloud_runtime

    runtime = apply_dataset_bucket(load_cloud_runtime(_load_outputs(args.terraform_output_json, runner)),
                                   args.dataset_version)
    jars, archive = dependency_jar_paths(), DEFAULT_ARCHIVE
    if args.execute:
        from ops.gcp.package_python_job import build_python_archive

        jars = ensure_delta_dependencies()
        archive = build_python_archive(REPOSITORY_ROOT, DEFAULT_ARCHIVE)
    command = dataproc_command(args, runtime, archive_path=archive, jar_paths=jars)
    if not args.execute:
        print("DRY RUN — no Dataproc batch was submitted and nothing was written:\n" + " ".join(command))
        return 0
    with root_lock(args.lakehouse_root):
        runner(list(command), check=True)
        state = batch_state(args, runtime, runner)
    if state != "SUCCEEDED":
        raise LakehouseTaskError(f"Dataproc batch {args.run_id} ended in state {state}")
    print(f"Dataproc batch {args.run_id} SUCCEEDED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
