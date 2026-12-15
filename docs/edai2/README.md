# EDAI-2: ML, LLM and Agent Platform

EDAI-2 extends the data platform into a fraud-intelligence system on GKE:

- a feature store with offline and online stores;
- a Kubeflow training pipeline with MLflow tracking;
- a KServe fraud model behind a FastAPI service;
- a CPU-served LLM behind agentgateway;
- fraud-investigation agents that combine features, model scores and a policy knowledge base through MCP tools;
- Jenkins CI/CD;
- a full observability stack.

The overall architecture, with numbered data and investigation flows, is in the [root README](../../README.md#system-architecture).

## Technical reports

| Topic | Report |
|---|---|
| LLM serving, agentgateway, global ModelConfig and BYO resolver | [LLM Inference Platform](llm/LLM_PLATFORM.md) |
| LLM benchmarks EXP-V1 / EXP-V2 and gateway policy evidence | [LLM Benchmark Results](llm/BENCHMARK_RESULTS.md) |
| Feast Offline/Online, incremental materialization, streaming features, consistency | [Feature Store](mlops/FEATURE_STORE.md) |
| Feast, Kubeflow Pipelines, MLflow, KServe, Fraud API | [Feature Store, Training Pipeline, Registry and Serving](mlops/ML_PIPELINE_SERVING.md) |
| RF/HGB A/B experiment, isolated experiment API, promotion and rollback | [ML A/B Testing and Promotion](mlops/ML_AB_DESIGN.md) |
| Coordinator and specialist agents, MCP tools, Agent Registry, MCP/A2A gateways, scaling, sandbox pilot | [Agent Platform architecture](agents/AGENT_PLATFORM_ARCHITECTURE.md) |
| Agent Platform final GKE integration: Coordinator to Sandbox Specialists to MCP Gateway to backends, KEDA, MCP failover, shared WorkerPool, tracing (campaign `agi-20261115T145608Z`) | [Agent Platform operations](agents/AGENT_PLATFORM_OPERATIONS.md) · [Agent Platform evidence (owner replay `replay-20261118T161231Z`)](agents/AGENT_PLATFORM_EVIDENCE.md) |
| RAG ingestion, retrieval, governance and its Jenkins release | [RAG Knowledge Pipeline](rag/RAG_PIPELINE.md) |
| Test strategy and Jenkins test results | [Testing and Continuous Verification](testing/TESTING.md) |
| Unit coverage, equivalence and boundary testing, mutation testing, property-based idempotency, Locust load testing | [Unit test coverage](testing/UNIT_TEST_COVERAGE.md), [Equivalence and boundary testing](testing/EQUIVALENCE_BOUNDARY_TESTING.md), [Mutation testing](testing/MUTATION_TESTING.md), [Property-based idempotency](testing/PROPERTY_BASED_IDEMPOTENCY.md), [Locust load test on GKE](testing/LOCUST_LOAD_TEST_GKE.md) |
| KEDA autoscaling of the Feature and Fraud APIs (G5-B) | [Serving Autoscaling with KEDA](mlops/SERVING_AUTOSCALING_KEDA.md) |
| Jenkins pipelines (RAG, Streaming, Agents, Coordinator), Cloud Build, release and rollback, Langfuse prompt releases (campaign `simple-20261214`) | [CI/CD architecture](cicd/CICD_ARCHITECTURE.md), [operations](cicd/CICD_OPERATIONS.md), [release evidence](cicd/CICD_RELEASE_EVIDENCE.md) |
| Metrics (ML serving, compute), logs, traces, LLM and agent telemetry | [Observability](observability/OBSERVABILITY.md) |
| External routing: Istio gateway, Gateway API routes, TLS, Basic Auth, rate limits, public campaign lifecycle | [External Gateway architecture](gateway/EXTERNAL_GATEWAY_ARCHITECTURE.md), [operations](gateway/EXTERNAL_GATEWAY_OPERATIONS.md), [evidence (campaign `g3b-owner-evidence-20261124T083106Z`)](gateway/EXTERNAL_GATEWAY_EVIDENCE.md) |
| Terraform, access control, network security, secrets | [Platform Infrastructure and Security](platform/GATEWAY_IAC_SECURITY_AB.md) |
| Novel ideas | [Grounded Agent Intake and Exact Agent Telemetry](novel_ideas/NOVEL_IDEAS.md) |

**Detailed experiment records:**

- [Official EXP-V1 / EXP-V2 benchmark results](llm/BENCHMARK_RESULTS.md);
- historical O1 and G2 experiment logs, archived: [vLLM serving-parameter benchmark](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai2/llm/vllm_cpu_o1_benchmark.md) and [llm-d routing benchmark](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai2/llm/llmd_g2_routing_benchmark.md).

## Evidence

Screenshots used by the reports are in [`docs/evidence/edai2/screenshots/`](../evidence/edai2/screenshots). There are two submission-facing kinds:

- **Application screenshots.** kagent, Agent Registry, Grafana, Tempo, Loki, Kubeflow, MLflow and Jenkins; their provenance is in `PROVENANCE.json`.
- **Native read-only captures of the running cluster.** For example, the kagent agents page and a Grafana query.

The former `runtime/01–08` programmatic renders are retained only as
historical artifacts and are no longer embedded. Submission-facing reports
link their original `runtime/raw/*.txt` transcripts and mark literal
screenshot gaps.

Operating instructions for reaching the UIs are in the [UI access runbook](../runbooks/edai2/UI_REPLAY.md).

## Historical documents

Superseded reports are listed in the [historical-document register](HISTORICAL_DOCUMENTS.md).
