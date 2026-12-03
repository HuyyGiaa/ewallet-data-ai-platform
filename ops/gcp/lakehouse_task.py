"""Submit (or plan) one stable-lakehouse stage for the local Airflow DAG.

``--target dataproc`` renders a Dataproc Serverless batch for
``data_platform/processing/spark/lakehouse/run_stage.py`` with the same packaging,
jars and Spark properties as the existing DP submitters. Without ``--execute`` it
only prints the command: nothing is submitted and nothing is written.
With ``--execute`` it submits, waits for the batch (gcloud waits by default) and
reads back the batch state, failing unless it is ``SUCCEEDED``.

``--target local`` runs the same stage with the local Spark profile (``file://``
roots), for local development of the DAG without GCP.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from data_platform.processing.spark.lakehouse.layout import MODES, STAGES, LakehouseLayout, RunContext

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STAGE_SCRIPT = REPOSITORY_ROOT / "data_platform/processing/spark/lakehouse/run_stage.py"
GCP_RUNTIME_PROFILE = REPOSITORY_ROOT / "configs/environments/gcp/platform.yaml"
DEFAULT_ARCHIVE = REPOSITORY_ROOT / "tmp/dataproc/ewallet-python.zip"
_SPARK_STAGE = {"dp1": "dp1-bronze", "dp2": "dp2-gold", "dp3": "dp3-features"}


class LakehouseTaskError(RuntimeError):
    pass


def stage_arguments(args: argparse.Namespace, *, environment: str) -> list[str]:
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
    properties = serialize_dataproc_batch_properties(build_dataproc_batch_properties(
        performance_tier=runtime.performance_tier, data_bucket=runtime.data_bucket,
        profile=resolve_submission_profile(spark_profile="optimized", performance_profile=None),
        stage=_SPARK_STAGE[args.stage],
    ))
    return (
        "gcloud", "dataproc", "batches", "submit", "pyspark", str(STAGE_SCRIPT),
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
    )


def local_command(args: argparse.Namespace) -> tuple[str, ...]:
    if not args.lakehouse_root.startswith("file:///"):
        raise LakehouseTaskError("--target local needs a file:// lakehouse root")
    return (sys.executable, "-m", "data_platform.processing.spark.lakehouse.run_stage",
            *stage_arguments(args, environment="local"))


def batch_state(args: argparse.Namespace, runtime: Any, runner: Callable[..., Any]) -> str:
    completed = runner(["gcloud", "dataproc", "batches", "describe", args.run_id, f"--project={runtime.project_id}",
                        f"--region={runtime.region}", "--format=json"], check=True, text=True, capture_output=True)
    return str(json.loads(completed.stdout).get("state", "UNKNOWN"))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stage", choices=STAGES, required=True)
    parser.add_argument("--mode", choices=MODES, required=True)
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
    parser.add_argument("--execute", action="store_true", help="really submit / run; default prints the plan only")
    args = parser.parse_args(argv)
    # Validate the root and identity before anything else (same rules as the stage itself).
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
    runner(list(command), check=True)
    state = batch_state(args, runtime, runner)
    if state != "SUCCEEDED":
        raise LakehouseTaskError(f"Dataproc batch {args.run_id} ended in state {state}")
    print(f"Dataproc batch {args.run_id} SUCCEEDED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
