# RAG-V2 ingestion task runtime (rag_fraud_policy_ingestion DAG stages, ops.llm_agent.rag_ingest)
# and the RAG-V2 CD verification Job (ops.llm_agent.rag_smoke against PostgreSQL/pgvector).
# Build context: repository root. Dependencies come only from the reviewed
# uv.lock beside this file (--locked never re-resolves; uv checks every hash).
# The embedding model is fetched at build time at the manifest's immutable
# revision and read offline at runtime, so the pod needs no Internet egress.
FROM python:3.11.18-slim-trixie@sha256:07d4824036af339fa1b6ef769cc99d9c10a141769538b52b3b597c84f7a7b535 AS deps

COPY --from=ghcr.io/astral-sh/uv:0.13.5@sha256:32a7bb39b496babbd997b0a39a4d66c126bdaf5661b302bf6f06abda8deca6ff /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy
WORKDIR /opt/rag-project
COPY infra/docker/rag-ingestion/pyproject.toml infra/docker/rag-ingestion/uv.lock ./
# acryl-datahub declares pip, but nothing at runtime runs pip; its vendored msgpack/urllib3/pkg_resources
# were Trivy findings of rag-pipeline #10 (Batch 2B-1). The venv keeps every locked runtime package but pip.
RUN uv sync --locked --no-dev --no-install-project --no-cache --python /usr/local/bin/python3.11 \
 && uv pip uninstall --python /opt/venv/bin/python pip

FROM deps AS rag-model
ARG RAG_MODEL_ID=sentence-transformers/all-MiniLM-L6-v2
ARG RAG_MODEL_REVISION=1110a243fdf4706b3f48f1d95db1a4f5529b4d41
RUN /opt/venv/bin/python -c "import sys; from huggingface_hub import hf_hub_download; \
[hf_hub_download(repo_id=sys.argv[1], filename=f, revision=sys.argv[2], cache_dir='/opt/hf-cache') \
 for f in ('modules.json', '1_Pooling/config.json', 'tokenizer.json', 'onnx/model.onnx')]" \
    "$RAG_MODEL_ID" "$RAG_MODEL_REVISION"

FROM python:3.11.18-slim-trixie@sha256:07d4824036af339fa1b6ef769cc99d9c10a141769538b52b3b597c84f7a7b535 AS runtime

ARG EWALLET_RELEASE_SHA=unknown
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    EWALLET_RAG_MODEL_CACHE=/opt/hf-cache \
    HF_HUB_OFFLINE=1 \
    EWALLET_RELEASE_SHA=${EWALLET_RELEASE_SHA}
LABEL org.opencontainers.image.revision=${EWALLET_RELEASE_SHA} \
      org.opencontainers.image.title="E-Wallet RAG ingestion runtime"
WORKDIR /workspace
# The base image's own pip/setuptools/wheel (system site-packages) are unused: the task runs /opt/venv.
# They carried the wheel and jaraco.context findings of rag-pipeline #10.
RUN apt-get update \
 && apt-get -y --no-install-recommends upgrade \
 && rm -rf /var/lib/apt/lists/* \
 && /usr/local/bin/python3.11 -m pip uninstall --yes --no-input pip setuptools wheel \
 && rm -f /usr/local/bin/pip /usr/local/bin/pip3 /usr/local/bin/pip3.11 /usr/local/bin/wheel \
 && groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home app
COPY --from=deps /opt/venv /opt/venv
COPY --from=rag-model /opt/hf-cache /opt/hf-cache
COPY ai_platform/__init__.py ai_platform/__init__.py
COPY ai_platform/inference ai_platform/inference
COPY ai_platform/llm_agent ai_platform/llm_agent
COPY data_platform/__init__.py data_platform/__init__.py
COPY data_platform/metadata data_platform/metadata
COPY ops/__init__.py ops/__init__.py
COPY ops/llm_agent ops/llm_agent
COPY data/llm_agent/rag data/llm_agent/rag
USER 10001:10001
ENTRYPOINT ["python", "-m", "ops.llm_agent.rag_smoke"]

# Shared Airflow control plane on GKE (infra/kubernetes/airflow/shared-airflow.yaml), build target "airflow".
# The official Airflow 3 image runs api-server, scheduler and dag-processor; the RAG tasks run the same
# uv-locked /opt/venv and model cache as the runtime target above, built from the same Git SHA, so the DAG
# and every module it calls belong to one commit. Only the RAG DAG is onboarded; other DAGs are added later.
FROM apache/airflow:3.3.1-python3.11@sha256:9417c2bba39de23e375f1fe98f284aee1561cedafd521edf1171b26c3b1e46e5 AS airflow

ARG EWALLET_RELEASE_SHA=unknown
ENV EWALLET_RELEASE_SHA=${EWALLET_RELEASE_SHA} \
    EWALLET_RAG_PYTHON=/opt/venv/bin/python \
    EWALLET_RAG_MODEL_CACHE=/opt/hf-cache \
    HF_HUB_OFFLINE=1 \
    PYTHONPATH=/opt/ewallet \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/ewallet/data_platform/orchestration/airflow/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False
LABEL org.opencontainers.image.revision=${EWALLET_RELEASE_SHA} \
      org.opencontainers.image.title="E-Wallet shared Airflow (RAG-V2 DAG)"
# The Airflow base keeps its own CPython 3.11 under /usr/python, so the RAG venv is synced here from the
# same uv.lock (--locked: no re-resolution, every hash checked) instead of copying a venv between interpreters.
USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.5@sha256:32a7bb39b496babbd997b0a39a4d66c126bdaf5661b302bf6f06abda8deca6ff /uv /usr/local/bin/uv
COPY infra/docker/rag-ingestion/pyproject.toml infra/docker/rag-ingestion/uv.lock /opt/rag-project/
RUN cd /opt/rag-project \
 && UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy \
    uv sync --locked --no-dev --no-install-project --no-cache --python /usr/python/bin/python3.11 \
 && uv pip uninstall --python /opt/venv/bin/python pip \
 && rm /usr/local/bin/uv
COPY --from=rag-model /opt/hf-cache /opt/hf-cache
WORKDIR /opt/ewallet
COPY ai_platform/__init__.py ai_platform/__init__.py
COPY ai_platform/inference ai_platform/inference
COPY ai_platform/llm_agent ai_platform/llm_agent
COPY data_platform/__init__.py data_platform/__init__.py
COPY data_platform/metadata data_platform/metadata
COPY data_platform/orchestration/__init__.py data_platform/orchestration/__init__.py
COPY data_platform/orchestration/airflow/__init__.py data_platform/orchestration/airflow/rag_params.py data_platform/orchestration/airflow/
COPY data_platform/orchestration/airflow/dags/rag_fraud_policy_ingestion.py data_platform/orchestration/airflow/dags/
COPY ops/__init__.py ops/__init__.py
COPY ops/llm_agent ops/llm_agent
COPY data/llm_agent/rag data/llm_agent/rag
USER airflow
