"""RAG-V2 fraud-policy ingestion: GCS/repo corpus -> Feast -> PostgreSQL/pgvector, with revision lifecycle.

discover -> parse/chunk -> embed -> build candidate revision (Feast publication
to its own pgvector table) -> validate the candidate in PostgreSQL -> activate
(one transaction) -> DataHub lineage and quality assertions.

The DAG only orchestrates: every task runs one stage of ``ops.llm_agent.rag_ingest``
in the uv-locked runtime ``infra/docker/rag-ingestion``. A rejected candidate
fails ``validate_candidate_index``; ``activate_revision`` is then skipped and the
active revision is untouched, while ``publish_datahub_lineage`` (all_done) still
records the FAILURE assertions and fails the run.
"""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

from data_platform.orchestration.airflow.rag_params import (
    RAG_PARAM_SCHEMAS,
    rag_stage_command,
    rag_task_environment,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[4]

# Params are templated only into environment VALUES (see rag_params); Bash
# expands each "${VAR}" once without re-parsing shell metacharacters.
RAG_PARAMS = {name: Param(**schema) for name, schema in RAG_PARAM_SCHEMAS.items()}
RAG_ENV = rag_task_environment(REPOSITORY_ROOT)
# The CD image bakes its Git SHA; the tag lets Jenkins read back which release Airflow parsed.
RELEASE_SHA = os.environ.get("EWALLET_RELEASE_SHA", "")
RELEASE_TAGS = [f"release:{RELEASE_SHA[:12]}"] if len(RELEASE_SHA) == 40 else []

# task_id, stage, timeout, retries, trigger rule
TASKS = (
    ("discover_documents", "discover", timedelta(minutes=5), 2, "all_success"),
    ("parse_and_chunk", "chunk", timedelta(minutes=5), 0, "all_success"),
    ("generate_embeddings", "embed", timedelta(minutes=20), 1, "all_success"),
    ("build_candidate_index", "build", timedelta(minutes=15), 0, "all_success"),
    ("validate_candidate_index", "validate", timedelta(minutes=15), 0, "all_success"),
    ("activate_revision", "activate", timedelta(minutes=5), 0, "all_success"),
    ("publish_datahub_lineage", "datahub", timedelta(minutes=10), 0, "all_done"),
)


with DAG(
    dag_id="rag_fraud_policy_ingestion",
    description="RAG-V2: fraud-policy documents to Feast/pgvector candidate revision, validate, activate",
    start_date=pendulum.datetime(2026, 12, 10, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retry_delay": timedelta(minutes=1)},
    params=RAG_PARAMS,
    tags=["ewallet", "llm-agent", "rag-v2", "feast", "pgvector", "datahub", "manual", *RELEASE_TAGS],
) as dag:
    previous = None
    for task_id, stage, timeout, retries, trigger_rule in TASKS:
        task = BashOperator(
            task_id=task_id,
            bash_command=rag_stage_command(stage),
            execution_timeout=timeout,
            retries=retries,
            trigger_rule=trigger_rule,
            cwd=str(REPOSITORY_ROOT), env=RAG_ENV, append_env=True,
        )
        if previous is not None:
            previous >> task
        previous = task
