"""Stable-lakehouse DP1 -> DP2 -> DP3 (DATA-R1): the routine operational path.

Three strictly ordered tasks. Each task runs one stage through
``ops.gcp.lakehouse_task`` as a single Dataproc Serverless batch (or local Spark),
and the stage's quality gates run inside that batch: a failing gate fails the
task, so the next stage never starts and progress is not recorded. Stages are
idempotent, so a retry or a manual re-run is safe.

* ``lakehouse_incremental`` is triggered manually (full or incremental, dry run by
  default). A daily cadence is optional: after acceptance the owner sets
  ``schedule="@daily"`` on this one DAG (and triggers with ``execute=true``); no
  second scheduled DAG exists. Airflow runs on the laptop, so a run after a gap
  processes all pending changes; stages with nothing new skip inside the batch.
* ``execute=false`` (default) only renders the Dataproc commands: nothing is
  submitted and nothing is written.
* Paid stages never retry automatically (``retries=0``, as the EDAI-1 DAGs): a
  failed stage records no progress and is re-run by an explicit decision.
* ``mode=full`` is the initial load or an approved rebuild; it refuses to replace
  existing tables unless ``overwrite_existing`` is set.
* DP3 publishes the ``lakehouse/features`` Asset for downstream consumers (M2 Feast).

The campaign DAGs (dp1_source_to_bronze, dp2_bronze_to_curated,
dp3_historical_features) remain unchanged as the benchmark/rehearsal mode.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, Param

from data_platform.config.dataset_identity import REHEARSAL_5GB, REHEARSAL_DATA_BUCKET
from data_platform.orchestration.airflow.python_runtime import python_module_command, python_task_environment

REPOSITORY_ROOT = Path(__file__).resolve().parents[4]
FEATURES_ASSET = Asset("ewallet://lakehouse/features")
STAGE_TIMEOUT = {"dp1": timedelta(hours=3), "dp2": timedelta(hours=6), "dp3": timedelta(hours=4)}
_FLAG = "{{{{ '--{flag}' if params.{param} else '' }}}}"

PARAMS = {
    "mode": Param("incremental", type="string", enum=["incremental", "full"]),
    "target": Param("dataproc", type="string", enum=["dataproc", "local"]),
    "execute": Param(False, type="boolean"),
    "lakehouse_root": Param(f"gs://{REHEARSAL_DATA_BUCKET}/lakehouse-v2", type="string",
                            pattern=r"^(gs://[a-z0-9._-]+/[A-Za-z0-9._/-]+|file:///[A-Za-z0-9._/-]+)$"),
    "dataset_version": Param(REHEARSAL_5GB, type="string", pattern=r"^[a-z0-9][a-z0-9.-]{1,62}$"),
    "git_sha": Param("unknown", type="string", pattern=r"^([0-9a-f]{7,40}|unknown)$"),
    "source_manifest_uri": Param("", type="string", pattern=r"^(|gs://[A-Za-z0-9._/-]+\.json)$"),
    "source_dir": Param("", type="string", pattern=r"^(|/[A-Za-z0-9._/-]+)$"),
    "overwrite_existing": Param(False, type="boolean"),
    "allow_backfill": Param(False, type="boolean"),
    "max_lateness_days": Param(45, type="integer", minimum=1, maximum=400),
    "terraform_output_json": Param("", type="string", pattern=r"^(|/[A-Za-z0-9_./-]+\.json)$"),
}


def stage_environment(stage: str) -> dict[str, str]:
    """Parameters reach the command only as environment values (expanded once by Bash)."""
    return {
        **python_task_environment(REPOSITORY_ROOT),
        "LH_STAGE": stage,
        "LH_MODE": "{{ params.mode }}",
        "LH_TARGET": "{{ params.target }}",
        "LH_ROOT": "{{ params.lakehouse_root }}",
        "LH_DATASET": "{{ params.dataset_version }}",
        "LH_GIT_SHA": "{{ params.git_sha }}",
        # run_after is set for every DagRun; ts_nodash is undefined for a manual run without a logical date.
        "LH_RUN_ID": f"lh-{stage}-" + "{{ dag_run.run_after.strftime('%Y%m%dT%H%M%S') | lower }}",
        "LH_AIRFLOW_RUN": "{{ run_id }}",
        "LH_MAX_LATENESS": "{{ params.max_lateness_days }}",
        "LH_MANIFEST": "{{ '--source-manifest-uri=' ~ params.source_manifest_uri if params.source_manifest_uri else '' }}",
        "LH_SOURCE_DIR": "{{ '--source-dir=' ~ params.source_dir if params.source_dir else '' }}",
        "LH_TF_OUTPUT": ("{{ '--terraform-output-json=' ~ params.terraform_output_json "
                         "if params.terraform_output_json else '' }}"),
        "LH_EXECUTE": _FLAG.format(flag="execute", param="execute"),
        "LH_OVERWRITE": _FLAG.format(flag="overwrite-existing", param="overwrite_existing"),
        "LH_BACKFILL": _FLAG.format(flag="allow-backfill", param="allow_backfill"),
    }


def stage_command() -> str:
    # Optional flags are unquoted so an empty value disappears; each is either empty
    # or a single validated token.
    return (
        python_module_command("ops.gcp.lakehouse_task")
        + ' --stage "$LH_STAGE" --mode "$LH_MODE" --target "$LH_TARGET" --lakehouse-root "$LH_ROOT"'
        + ' --run-id "$LH_RUN_ID" --dataset-version "$LH_DATASET" --git-sha "$LH_GIT_SHA"'
        + ' --airflow-run-id "$LH_AIRFLOW_RUN" --max-lateness-days "$LH_MAX_LATENESS"'
        + " $LH_MANIFEST $LH_SOURCE_DIR $LH_TF_OUTPUT $LH_EXECUTE $LH_OVERWRITE $LH_BACKFILL"
    )


def add_stage_tasks() -> None:
    previous = None
    for stage in ("dp1", "dp2", "dp3"):
        task = BashOperator(
            task_id=stage,
            bash_command=stage_command(),
            env=stage_environment(stage),
            append_env=True,
            cwd=str(REPOSITORY_ROOT),
            execution_timeout=STAGE_TIMEOUT[stage],
            outlets=[FEATURES_ASSET] if stage == "dp3" else [],
        )
        if previous is not None:
            previous >> task
        previous = task


COMMON = {
    "start_date": pendulum.datetime(2026, 12, 1, tz="UTC"),
    "catchup": False,
    "max_active_runs": 1,
    "max_active_tasks": 1,
    "default_args": {"retries": 0},
}

with DAG(
    dag_id="lakehouse_incremental",
    description="Stable Delta lakehouse: DP1 -> DP2 -> DP3, full or incremental, gated in-batch (manual)",
    schedule=None,
    params=PARAMS,
    tags=["ewallet", "lakehouse", "data-r1", "manual"],
    **COMMON,
) as dag:
    add_stage_tasks()
