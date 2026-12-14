# E-Wallet Data & AI Platform

Fraud intelligence for a synthetic e-wallet. Transactions, logins and balances feed a Delta lakehouse and streaming
features, a fraud model scores every transaction, and sandboxed agents explain each score from the same data. Built as
EDAI coursework in three layers on GCP; all data is synthetic, with duplicates, skew, schema changes and late events
injected at known rates. Every result below links to the report that measured it.

> All transaction data is synthetic. Each figure holds for the named run and dataset only.

## Table of contents

- [Architecture](#architecture)
- [Layer 1: data platform](#layer-1-data-platform)
- [Layer 2: ML platform](#layer-2-ml-platform)
- [Layer 3: LLM and agent platform](#layer-3-llm-and-agent-platform)
- [CI/CD, infrastructure and security](#cicd-infrastructure-and-security)
- [Technology stack](#technology-stack)
- [Repository structure](#repository-structure)
- [Documentation map](#documentation-map)
- [Getting started](#getting-started)

## Architecture

### Data and ML platform

Airflow runs the DP1, DP2 and DP3 Spark batches on Dataproc Serverless, which turn the generated sources into Bronze,
Silver, Gold and historical-feature Delta tables on GCS, with lineage and quality in DataHub. Streaming events go
through Redpanda into Flink, which keeps the Feast online store (Redis) fresh. Kubeflow trains and evaluates models
from point-in-time snapshots and logs them to MLflow; KServe serves the fraud model behind the Fraud API, and the
Feature API serves online features through the Istio gateway with KEDA autoscaling.

![E-Wallet Data and ML Platform Architecture](docs/architecture/ewallet_data_ml_architecture.png)

### LLM and agent platform

Chat and A2A requests reach the Fraud Coordinator, which delegates work to SandboxAgent specialists in gVisor worker
pools, calls tools through the MCP Gateway, and sends every model call through the LLM gateway to vLLM, configured by
one global ModelConfig. A RAG pipeline publishes fraud-policy knowledge to the Feast online store, and OpenTelemetry,
Prometheus, Loki, Tempo and Grafana observe the whole path.

![E-Wallet LLM and Agent Platform Architecture](docs/architecture/ewallet_llm_agent_architecture.png)

### Datasets

The platform runs on two datasets from the same deterministic generator, with the same schema:

| Dataset | Size | Used for |
|---|---|---|
| `canonical-100gb-v2` | **100,050,931,097 bytes**, 3,721 shards, 372.1 M transactions | Proving that DP1–DP3 scale on Spark, plus DataHub governance and schema checks at that volume |
| `rehearsal-5gb-v1` | **5,000,608,241 bytes**, 186 shards, 18.6 M transactions | The running system: Feature Store, training, serving, A/B, point-in-time checks, Docker and storage experiments |

## Layer 1: data platform

- **Data:** deterministic sharded generator with a final manifest; **2.00 %** controlled duplicates, all removed in
  Silver. [Generator](docs/edai1/data_generator/DATA_GENERATION_AND_SIMULATION.md).
- **Batch (100 GB):** three Airflow DAGs run DP1 (Source to Bronze), DP2 (Silver and Gold) and DP3 (point-in-time
  features) as Spark batches on Dataproc Serverless. Both Spark profiles passed all **260** validation rules with
  identical values; the Optimised profile cut DagRun time by **19.7 %** and DCU-hours by **25.7 %**, and Gold disk
  spill fell from **248.9 GB to 28.5 GB**. [Batch processing](docs/edai1/BATCH_PROCESSING_AND_ORCHESTRATION.md).
- **Streaming:** Redpanda and Flink with event-time windows, deduplication and late-event routing. Locally at
  100 events/s the optimised profile completed **96.87** events/s against **33.86** for the baseline, with
  identical outputs. [Flink](docs/edai1/streaming/FLINK_STREAMING.md).
- **Governance (100 GB):** DataHub holds 44 datasets, 3 DataFlows and 8 DataJobs with lineage; **141/141** records
  read back and **263/263** assertions PASS, all built from verified run records.
  [DataHub](docs/edai1/datahub/DATAHUB_GOVERNANCE.md).
- **Schema (100 GB):** 44 tables across Source, Bronze, Silver and Gold, a Gold fact constellation with 33 logical
  references, an SCD Type 2 merchant dimension (**1,562,990** versions, **0** interval violations) and typed
  `event_timestamp` / `created` on every feature table. [Schema](docs/edai1/schema/SCHEMA_DESIGN.md).
- **Storage (5 GB):** partition pruning reads **7 of 151** files and runs **3.0 to 3.3 times** faster; compaction
  was a no-op and Z-order was not adopted. A covering PostgreSQL index cut the median query from **174.073 ms to
  0.108 ms**. [Storage](docs/edai1/storage/STORAGE_OPTIMIZATION.md).
- **Docker (5 GB):** multi-stage, non-root image shrank from **396.9 MB to 44.2 MB** (−88.87 %) with the same
  45-check result. [Docker](docs/edai1/docker/DOCKER_OPTIMIZATION.md).
- **Novel ideas:** deterministic sharding gives byte-identical output for 1, 2 or 4 workers
  ([sharding](docs/edai1/novel_ideas/01_DETERMINISTIC_SHARDING.md)); point-in-time checks match an independent
  oracle with **0 mismatches** in 155 comparisons ([PIT](docs/edai1/novel_ideas/02_PIT_LEAKAGE_PREVENTION.md)).

## Layer 2: ML platform

- **Feature Store (5 GB):** Feast with a GCS offline store and a Redis online store, filled by an Airflow
  incremental DAG and by the Flink job through a PushSource. Offline and online agree with **0 mismatches** on GKE
  (155 batch and 203 streaming comparisons). [Feature Store](docs/edai2/mlops/FEATURE_STORE.md).
- **Training:** Kubeflow Pipelines validates an immutable snapshot, trains four candidates, selects on validation
  and tests only the winner; MLflow records data, code and image. Run F9 produced RF v4 and HGB v5 (test PR-AUC
  **0.8179** and **0.8198**). [ML pipeline](docs/edai2/mlops/ML_PIPELINE_SERVING.md).
- **Serving:** KServe serves the model from a digest-pinned image behind the Fraud API; HGB v5 is in production
  with **600/600** HTTP 200 and p95 **0.074 s**. KEDA scales the Feature API and Fraud API between 1 and 3
  replicas with 0 failures. [KEDA](docs/edai2/mlops/SERVING_AUTOSCALING_KEDA.md).
- **A/B testing:** an isolated RF/HGB experiment passed canary 90/10 and A/B 50/50 with **0 failures** and
  **0 fallbacks**, without touching production. [A/B](docs/edai2/mlops/ML_AB_DESIGN.md).

## Layer 3: LLM and agent platform

- **LLM serving:** Qwen3-0.6B on CPU vLLM in GKE, reached only through agentgateway (auth, token budgets,
  timeouts, failover) and configured by one global kagent ModelConfig. CPU thread binding gave **+54.5 %**
  output tokens/s; llm-d EPP routing gave mixed results and is not deployed.
  [LLM platform](docs/edai2/llm/LLM_PLATFORM.md) · [benchmarks](docs/edai2/llm/BENCHMARK_RESULTS.md).
- **Agents:** a Fraud Coordinator uses the LLM only to turn a question into a typed request, then delegates over
  A2A to two SandboxAgents that run under gVisor on one shared WorkerPool and call tools only through the MCP
  Gateway. The fraud score always comes from the model, never the LLM. The GKE replay completed **100/100** tasks
  and **24/24** session turns while the Coordinator and WorkerPool scaled from 2 to 3 and back.
  [Architecture](docs/edai2/agents/AGENT_PLATFORM_ARCHITECTURE.md) ·
  [evidence](docs/edai2/agents/AGENT_PLATFORM_EVIDENCE.md).
- **RAG:** fraud-policy documents are chunked, embedded, published through Feast and retrieved with citations;
  Airflow runs ingestion and DataHub records lineage; Jenkins releases the MCP server, the DAG and the index.
  [RAG](docs/edai2/rag/RAG_PIPELINE.md).
- **Novel idea:** grounded agent intake and exact agent telemetry.
  [Novel ideas](docs/edai2/novel_ideas/NOVEL_IDEAS.md).

## CI/CD, infrastructure and security

- **CI/CD:** four Jenkins jobs on GKE (RAG, Streaming, Agents, Coordinator) release on every push to `main`: each
  tests only what changed, builds images with Cloud Build, deploys them by digest with its own narrow identity,
  checks the running system and rolls back on failure. The Coordinator's prompt is released from Langfuse.
  [Architecture](docs/edai2/cicd/CICD_ARCHITECTURE.md) · [operations](docs/edai2/cicd/CICD_OPERATIONS.md) ·
  [evidence](docs/edai2/cicd/CICD_RELEASE_EVIDENCE.md).
- **External gateway:** an Istio gateway with Gateway API (TLS, Basic Auth, rate limits), private by default and
  published only during supervised campaigns; the accepted campaign served **4** routes over HTTPS and cleaned up
  completely. [Gateway](docs/edai2/gateway/EXTERNAL_GATEWAY_EVIDENCE.md).
- **Service mesh:** Istio ambient mTLS with default-deny AuthorizationPolicy and NetworkPolicy.
  [Security](docs/edai2/platform/GATEWAY_IAC_SECURITY_AB.md).
- **Infrastructure and secrets:** Terraform for the GCP foundation; Vault with Cloud KMS auto-unseal and External
  Secrets Operator. [Vault](docs/edai2/platform/VAULT.md).
- **Observability:** Prometheus, Grafana, Loki, Tempo and OpenTelemetry, with credentials and prompts redacted.
  [Observability](docs/edai2/observability/OBSERVABILITY.md).

## Technology stack

| Layer | Technologies |
|---|---|
| Data | Python, Parquet, Spark, Delta Lake, Dataproc Serverless, Airflow, DataHub, Trino, PostgreSQL |
| Streaming | Redpanda, Apache Flink, Redis |
| ML | Feast, Kubeflow Pipelines, scikit-learn, MLflow, KServe, FastAPI, KEDA |
| LLM and agents | vLLM (CPU), Qwen3-0.6B, agentgateway, kagent, Agent Substrate, gVisor, A2A, MCP |
| Platform | GKE, Helm, Terraform, Jenkins, Cloud Build, Trivy, Istio, Vault, Prometheus, Grafana, Loki, Tempo |

## Repository structure

```text
ewallet-data-ai-platform/
├── data_platform/   # generators, Spark jobs, Flink, Airflow DAGs, validators, contracts, DataHub, schema
├── ai_platform/     # Feast, training, inference APIs, agents and MCP tools
├── configs/         # local, development and GCP profiles
├── infra/           # Docker Compose, Kubernetes, Helm charts, Terraform
├── jenkins/         # shared pipeline and catalogs
├── ops/             # validation and cloud operators
├── scripts/         # entry points
├── tests/           # unit, contract, integration and E2E tests
└── docs/            # reports, runbooks and evidence
```

Each Python component has its own `pyproject.toml` and `uv.lock`; there is no repository-wide environment.

## Documentation map

| Area | Reports |
|---|---|
| EDAI-1 overview | [EDAI-1 index](docs/edai1/README.md) |
| Data | [Generator](docs/edai1/data_generator/DATA_GENERATION_AND_SIMULATION.md) · [Batch](docs/edai1/BATCH_PROCESSING_AND_ORCHESTRATION.md) · [Flink](docs/edai1/streaming/FLINK_STREAMING.md) · [Storage](docs/edai1/storage/STORAGE_OPTIMIZATION.md) · [Docker](docs/edai1/docker/DOCKER_OPTIMIZATION.md) · [DataHub](docs/edai1/datahub/DATAHUB_GOVERNANCE.md) · [Schema](docs/edai1/schema/SCHEMA_DESIGN.md) |
| EDAI-2 overview | [EDAI-2 index](docs/edai2/README.md) |
| ML | [Feature Store](docs/edai2/mlops/FEATURE_STORE.md) · [ML pipeline](docs/edai2/mlops/ML_PIPELINE_SERVING.md) · [A/B](docs/edai2/mlops/ML_AB_DESIGN.md) · [KEDA](docs/edai2/mlops/SERVING_AUTOSCALING_KEDA.md) |
| LLM and agents | [LLM](docs/edai2/llm/LLM_PLATFORM.md) · [Benchmarks](docs/edai2/llm/BENCHMARK_RESULTS.md) · [Agents](docs/edai2/agents/AGENT_PLATFORM_ARCHITECTURE.md) · [RAG](docs/edai2/rag/RAG_PIPELINE.md) |
| Platform | [CI/CD](docs/edai2/cicd/CICD_ARCHITECTURE.md) · [Gateway](docs/edai2/gateway/EXTERNAL_GATEWAY_ARCHITECTURE.md) · [Security](docs/edai2/platform/GATEWAY_IAC_SECURITY_AB.md) · [Vault](docs/edai2/platform/VAULT.md) · [Observability](docs/edai2/observability/OBSERVABILITY.md) · [Testing](docs/edai2/testing/TESTING.md) |
| Novel ideas | [Sharding](docs/edai1/novel_ideas/01_DETERMINISTIC_SHARDING.md) · [Point-in-time](docs/edai1/novel_ideas/02_PIT_LEAKAGE_PREVENTION.md) · [Agent intake](docs/edai2/novel_ideas/NOVEL_IDEAS.md) |
| Operations | [Runbook index](docs/runbooks/README.md) |

## Getting started

Local only; nothing here deploys to the cloud. Needs Linux or WSL2, Git, Docker with Compose v2 and
[`uv`](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/HuyyGiaa/ewallet-data-ai-platform.git
cd ewallet-data-ai-platform
cp .env.example .env
uv sync --locked --project ai_platform/features/feast
PYTHONPATH=. uv run --locked --project ai_platform/features/feast python -m unittest discover -s tests -t .
```

GKE, MLOps, agent, gateway and CI/CD procedures are in the [runbook index](docs/runbooks/README.md); they use
real cloud resources and need owner approval.
