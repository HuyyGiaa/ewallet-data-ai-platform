# Observability: Metrics, Logs, Traces, LLM and Agent Telemetry

This report describes the observability stack of the GKE deployment and the telemetry it collects for:

- the ML serving path (Fraud API, Feature API, KServe predictors);
- the cluster's compute resources;
- application logs;
- distributed traces;
- the LLM server;
- the agents and their MCP tools.

Every value quoted below was read from the running system under real or bounded synthetic traffic. Exact PromQL, LogQL and TraceQL queries accompany each section.

## 1. Architecture

```text
Fraud API ─┐ (1) /metrics scrape                 BYO agents ─(4) OTLP metrics, traces, logs─┐
KServe ────┤                                     gateways  ─(5) OTLP traces──────────────────┤
vLLM ──────┤                                                                                 ▼
kubelet/cAdvisor ─(2) TLS scrape, nodes/metrics─▶ Prometheus ◀─(6) Prometheus exporter── otel-collector ─(7)─▶ Tempo
pod stdout ─(3) Alloy pod-log forwarder──────────────────────────────────────────────────▶ Loki ◀─(8) OTLP logs─┘
                                                     ▼
                                           Grafana (dashboards as code)
```

The stack runs inside the `ewallet-agents` namespace and is deployed by the `llm-agent` Helm chart.

**Collection paths:**

- **Pull.** Prometheus scrapes Prometheus endpoints directly: the Fraud API, KServe, vLLM and the kubelets.
- **Push.** Applications instrumented with OpenTelemetry (the BYO agents and the agentgateway instances) send OTLP to a single collector. The collector exports metrics to Prometheus, traces to Tempo and logs to Loki.
- **Log forwarding.** Workloads that only write to stdout (the gateways, the Fraud API, KServe) are picked up by a Grafana Alloy forwarder. It has namespaced read-only RBAC and redacts known secret patterns before shipping.

Dashboards are provisioned from JSON in the chart, so they are versioned with the code.

| Concern | Source |
|---|---|
| Prometheus, Loki, Tempo, Grafana, kubelet scrape jobs | [`templates/observability-stack.yaml`](../../../infra/helm/llm-agent-platform/templates/observability-stack.yaml) |
| OpenTelemetry collector | [`templates/otel-collector.yaml`](../../../infra/helm/llm-agent-platform/templates/otel-collector.yaml) |
| Alloy pod-log forwarder | [`templates/pod-logs.yaml`](../../../infra/helm/llm-agent-platform/templates/pod-logs.yaml) |
| Gateway tracing configuration | `gatewayTracing` in [`templates/_helpers.tpl`](../../../infra/helm/llm-agent-platform/templates/_helpers.tpl) |
| Dashboards | [`dashboards/`](../../../infra/helm/llm-agent-platform/dashboards): `ml-platform`, `serving-keda`, `ab-experiments`, `platform-overview`, `logs-operations`, `distributed-tracing`, `llm-runtime`, `agent-mcp` |
| ML serving metrics | [`observability.py`](../../../ai_platform/inference/observability.py), [`ab_telemetry.py`](../../../ai_platform/inference/ab_telemetry.py), [`feature_app.py`](../../../ai_platform/inference/feature_app.py); tests [`test_metric_units.py`](../../../tests/inference/test_metric_units.py), [`test_ml_serving_observability.py`](../../../tests/observability/test_ml_serving_observability.py) |
| Agent counters and PII screen | [`agent_metrics.py`](../../../ai_platform/llm_agent/agent_metrics.py), [`prompt_safety.py`](../../../ai_platform/llm_agent/prompt_safety.py), [`byo_runtime.py`](../../../ai_platform/llm_agent/byo_runtime.py) |
| Value overlays | [`infra/helm/llm-agent-platform/n12/`](../../../infra/helm/llm-agent-platform/n12) |
| Tests | [`test_n12_agent_telemetry.py`](../../../tests/llm_agent/test_n12_agent_telemetry.py), [`test_n12_chart.py`](../../../tests/llm_agent/test_n12_chart.py) |

## 2. ML serving metrics (Fraud API, Feature API, KServe)

### 2.1 Instrumentation and collection

| Component | Instrumentation | Prometheus job | Main series |
|---|---|---|---|
| Fraud API (`ml-platform/fraud-api`) | OpenTelemetry SDK, Prometheus reader on `/metrics` ([`observability.py`](../../../ai_platform/inference/observability.py), [`ab_telemetry.py`](../../../ai_platform/inference/ab_telemetry.py)) | `fraud-api-pods` (DNS discovery of every pod, 15 s) | `fraud_inference_requests_total{outcome}`, `fraud_inference_errors_total{error_code}`, `fraud_inference_stage_latency_seconds{stage}`, `backend_client_*{backend, operation}`, `feast_feature_freshness_seconds`, `fraud_ab_*{experiment, assigned_arm, served_arm, model_version, fallback}` |
| Feature API (`ml-platform/feature-api`) | Same SDK ([`feature_app.py`](../../../ai_platform/inference/feature_app.py)) | `feature-api-pods` | `feature_api_requests_total{outcome}`, `feature_api_request_latency_seconds`, `backend_client_*` |
| KServe predictors (`fraud-serving`) | KServe model server, `/metrics` | `kserve-fraud-detector-rf`, `kserve-fraud-detector-hgb` (label `isvc`); `kserve-fraud-detector` is the legacy v1 predictor | `request_predict_seconds` |
| Isolated experiment API (only while an experiment runs) | Same image as the Fraud API | `fraud-api-exp-pods` | `fraud_ab_*` of the experiment |

All series use bounded labels: outcomes, error codes, arm names, model versions, backend operations and the experiment ID. No user, account or transaction identifier is a label. Latency histograms use second-scale buckets (5 ms to 30 s); freshness uses 1 s to 30 days.

The scrape jobs and their NetworkPolicy pairs are opt-in chart values (`observabilityStack.mlPlatform.kserveArms`, `.experimentApi`) rendered by [`observability-stack.yaml`](../../../infra/helm/llm-agent-platform/templates/observability-stack.yaml) and [`observability-ml-network.yaml`](../../../infra/helm/llm-agent-platform/templates/observability-ml-network.yaml). Three dashboards read them: `ml-platform` (Figure OBS-1), `serving-keda`, and `ab-experiments` ([ML_AB_DESIGN.md §7](../mlops/ML_AB_DESIGN.md#7-observability-and-telemetry)).

### 2.2 Corrections accepted on GKE (2026-12-08)

The 2026-12-08 serving acceptance recorded six defects, OD-1 to OD-6 ([ML_PIPELINE_SERVING.md §7.2](../mlops/ML_PIPELINE_SERVING.md#72-observability-defects-recorded-2026-12-08-and-their-correction)). They were corrected in commits `4378ad5e`, `55870b54`, `a68cee62` and `28059390`, and verified on GKE the same evening:

| ID | Defect | Correction | Verified result |
|---|---|---|---|
| OD-1 | Second-valued histograms used millisecond-scale default buckets, so every p95 read 4.75 s | Explicit second-scale buckets (`LATENCY_BUCKETS_SECONDS`, `FRESHNESS_BUCKETS_SECONDS`); Fraud API and Feature API rolled to the telemetry-only image `fraud-api@sha256:6a69e413…` | Request p95 0.074 s against 0.070 s measured by the client; KServe `infer` p95 0.049 s; Feast `get_features` p95 0.0096 s; no sample above 2.5 s |
| OD-2 | ML Platform panels queried only the agents' `ewallet_`-prefixed series | Each panel shows the API series (`backend_client_*`, per job) and the agent-tool series separately | API series present with job, backend and operation |
| OD-3 | `increase()` over the range extrapolated, and the pod was scraped by two jobs | Every Fraud API query reads `job="fraud-api-pods"`; "in range" counts are the counter at the range end minus its value at the range start (0 for a series created inside the range) | 500 shown for 500 requests sent (Figure OBS-1); 391.8 with the former `increase()` query on the same data |
| OD-4 | `feature_api_requests_total` covers only the public lookup | Kept by design; rejected lookups are now counted without a latency sample | 200 lookups gave 200 counts and 200 latency samples; 5 rejected (HTTP 422) counted, 0 latency samples |
| OD-5 | A/B dashboard not deployed | Shipped with the experiment API values; every `fraud_ab_*` query is scoped by `$experiment` and the per-pod jobs | Dashboard provisioned; panel counts equal the request logs ([ML_AB_DESIGN.md §6.6](../mlops/ML_AB_DESIGN.md#66-isolated-rfhgb-ab-on-gke-2026-12-08)) |
| OD-6 | Only the legacy v1 predictor was scraped | Per-InferenceService jobs for RF v4 and HGB v5 | HGB v5 predictor (`isvc="fraud-detector-hgb"`): `request_predict_seconds` count 500 for the 500 requests, p95 0.038 s |

The agent and MCP tool images still use the SDK default buckets for their `ewallet_backend_client_*` histograms; they were not rebuilt.

### 2.3 Verification traffic

Between 18:58:34Z and 19:01:40Z on 2026-12-08, bounded synthetic requests (not customer traffic) went through the production Fraud API route, `fraud-production` (HGB v5 100 %), from an in-cluster runner:

1. 300 requests from 300 canonical users: all HTTP 200, all served by `hgb-champion` v5, 0 fallbacks;
2. 5 schema-invalid requests to each API (HTTP 422);
3. 200 Feature API lookups followed by 200 Fraud API predictions (serving oracle): all HTTP 200.

![Grafana ML Platform dashboard](../../evidence/edai2/mlops/od-ml-ab-20261209/screenshots/OBS-UI-01-Grafana-ML-Platform.png)

*Figure OBS-1 — Grafana "E-Wallet ML Platform", 2026-12-09 01:50–02:15 Asia/Ho_Chi_Minh (2026-12-08 18:50–19:15Z).*

- *Total requests **500** (steps 1 and 3) and failed requests **0**. The 422 requests of step 2 never start an inference request; they are counted in `fraud_inference_errors_total{error_code="invalid_request"}`.*
- *MLflow and KFP health checks = 1.*
- *Requests per second and request outcomes: `success` only.*
- *Feast and KServe client latency p95: the request-path series (`get_features`, `infer`) appear with the traffic and stay in milliseconds. The two flat lines near 4.75 s before about 02:00 are the **readiness-check** series (`operation="ready"`) of pods still running the pre-fix image; the Fraud API and Feature API were rolled to the corrected image at 01:54 and 01:58 local time, and the old samples leave the 5-minute rate window shortly after. They are neither inference latency nor a result.*
- *Backend errors: one all-zero series; feature freshness about 0.97 s (feature timestamp one second before each request's event time).*

*Owner capture from the local replay of the exported GKE Prometheus data (§2.5), two-column layout of `28059390`; SHA-256 `31de1baa…6fbe`.*

### 2.4 Count and latency correctness

A dashboard number is accepted only when it matches independent request evidence:

- **Counts.** [`metrics_reconcile.py`](../../../ops/experiments/metrics_reconcile.py) compares the increase of the router counter over a traffic window with the runner's per-request log, per assigned arm, served arm, model version, fallback and outcome. It requires exact equality and no counter reset in the window. Production slice: 300 = 300 ([reconcile](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/03-production-slice-reconcile.json)).
- **Latency.** The server-side p95, interpolated from the buckets like `histogram_quantile`, may not exceed the bucket that holds the client p95, because a server time cannot exceed the client time of the same request. Production slice: 0.074 s in the (0.05, 0.075] bucket of the client p95 0.070 s.
- **Range counts.** The panels were evaluated over the same window with both forms: 391.8 with the former `increase()` query ([before the fix](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/03-panels-before-fix.json)), 500 with the end-minus-start form (Figure OBS-1); the per-series values are in [metric queries](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/03-metric-queries.json).

Readiness checks share the `backend_client_*` histograms with label `operation="ready"`. Request-path latency is read from `operation="get_features"` and `operation="infer"` only.

### 2.5 Retention and replay

Prometheus keeps its TSDB in pod-local storage for 24 h, so a GKE sleep deletes it. [`metrics_evidence.sh`](../../../scripts/observability/metrics_evidence.sh) `export` copies the live TSDB, the provisioned dashboards and the scrape configuration before sleep; `replay` serves that copy on the workstation (127.0.0.1) with the same Prometheus and Grafana images and no scrape job, so only recorded samples are shown. All evaluated panel values of the replay equal the values read on the live cluster ([comparison](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/08-replay-vs-live.json)). Figure OBS-1 and the A/B figures were captured from this replay after the cluster slept.

### 2.6 Historical: first Fraud API panel check (N12, 2026-11-25)

The first check sent 30 requests (5 rejected with `424 missing_feature`) and read the Service-level `fraud-api` job with `increase()`, which showed 30.4 requests and 5.12 failures: the OD-3 extrapolation later corrected in §2.2. Its screenshots are kept for traceability: [requests per second](../../evidence/edai2/screenshots/observability/46_fraud_api_req_per_sec.png), [total](../../evidence/edai2/screenshots/observability/46_fraud_api_total_requests.png), [failed](../../evidence/edai2/screenshots/observability/46_fraud_api_failed_requests.png). Figure OBS-1 supersedes them.

## 3. Compute telemetry (CPU, memory, network, disk)

Prometheus scrapes each kubelet directly over verified TLS at `https://<node>:10250/metrics/cadvisor` and `/metrics`. All 8 kubelet targets are up.

**Least privilege.** The ClusterRole grants only `get` on `nodes` and `nodes/metrics`. `kubectl auth can-i --subresource` confirms that the service account cannot reach `nodes/proxy`, logs, stats, pods or Secrets. A chart test ([`test_n12_chart.py`](../../../tests/llm_agent/test_n12_chart.py)) prevents this from regressing.

Values observed at capture time:

| Signal | Example |
|---|---|
| CPU | Grafana pod 0.012 cores (top consumer at idle) |
| Memory | `vllm-primary` 6.43 GB working set |
| Network | receive: Prometheus 22.8 kB/s; transmit: drift-specialist 0.8 kB/s |
| Disk I/O | Grafana 57.9 kB/s |
| Node root filesystem | 20–29 % used on the four nodes |
| Persistent volumes | usage ratio for 15 PVCs |

![CPU](../../evidence/edai2/screenshots/observability/47_cpu.png)

![Memory](../../evidence/edai2/screenshots/observability/47_memory.png)

![Network](../../evidence/edai2/screenshots/observability/47_network.png)

![Disk I/O](../../evidence/edai2/screenshots/observability/47_disk_io.png)

![Node filesystem](../../evidence/edai2/screenshots/observability/47_node_fs.png)

![PVC usage](../../evidence/edai2/screenshots/observability/47_pvc.png)

*Grafana `platform-overview` dashboard: per-pod CPU, memory, network and disk I/O from cAdvisor; node filesystem and PVC usage from the kubelet.*

## 4. Logs

Loki receives logs from eight services:

| Services | Delivery |
|---|---|
| fraud-coordinator, feature-rag-specialist, feature-rag-mcp | OTLP audit logs from the applications |
| a2a-gateway, agentgateway, mcp-gateway, fraud-api, fraud-detector (KServe) | Alloy pod-log forwarder |

**Correlation.** Every agent log line carries the business `request_id` and the W3C trace ID, so one investigation can be followed across services. For trace `6de09d68d7a4b70fc9012b00e41d13d7`:

- mcp-gateway: 8 lines;
- a2a-gateway: 1 line;
- feature-rag-mcp: 3 lines.

**Redaction check.** A scan of 6,256 shipped lines found none of the real credential values and no credential patterns.

![Gateway and MCP logs by trace ID](../../evidence/edai2/screenshots/observability/48_loki_gateways_by_trace.png)

*Loki query by trace ID across the gateways and the MCP server.*

![Fraud API and KServe logs](../../evidence/edai2/screenshots/observability/48_loki_fraud_api_kserve.png)

*Fraud API and KServe predictor logs in Loki.*

![Log volume by service](../../evidence/edai2/screenshots/observability/48_loki_volume_by_service.png)

*Log volume for each of the eight services.*

![Agent audit logs by request ID](../../evidence/edai2/screenshots/observability/48_loki_agents_by_request_id.png)

*Agent audit events for request `nl-eb00ade694f158ff85b004a35a9d1051`.*

## 5. Distributed traces

The BYO agents create spans for:

- the A2A task;
- the LLM planning call;
- each MCP tool call;
- the Feast and KServe clients behind the tools.

The three agentgateway instances (LLM, MCP and A2A) export their own spans, configured through `gatewayTracing`. Context propagates through every hop with W3C `traceparent`.

Trace `f341b410568fb649ee0f95bba50cd27d` is one real analyst question asked in the kagent UI. It contains **251 spans** and follows the full path:

1. kagent;
2. fraud-coordinator;
3. LLM gateway to vLLM;
4. a2a-gateway;
5. feature-rag-specialist;
6. mcp-gateway;
7. feature-rag-mcp;
8. Feast, KServe and RAG.

Every cross-service edge has a correct parent link. The spans contain no credentials and no PII.

![Trace waterfall](../../evidence/edai2/screenshots/observability/49_tempo_trace.png)

*Grafana Tempo trace view of `f341b410…`.*

![Gateway spans](../../evidence/edai2/screenshots/observability/49_tempo_gateway_spans.png)

*TraceQL span table: spans emitted by the A2A, MCP and LLM gateways within the same trace.*

## 6. LLM telemetry

vLLM exports token counts and latency histograms. agentgateway independently exports `gen_ai` token metrics. The two sources agree.

**PII screening.** Before any prompt leaves an agent, the PII screen ([`prompt_safety.py`](../../../ai_platform/llm_agent/prompt_safety.py)) runs:

- It masks e-mail addresses, Vietnamese mobile numbers and Luhn-valid card numbers.
- It counts the prompt as `clean` or `pii_masked`, and counts detections by type.
- Detected values are never exported or logged.

| Measure | Source | Value |
|---|---|---|
| Input tokens per request | `vllm:request_prompt_tokens` (sum/count); agentgateway `gen_ai_token_type="input"` | 707 |
| Output tokens per request | `vllm:request_generation_tokens` | 264 |
| Total tokens per request | sum of the two | 971 |
| End-to-end generation time | `vllm:e2e_request_latency_seconds` p50 / p95 | 50 s / 114 s |
| Time to first token | `vllm:time_to_first_token_seconds` p50 / p95 | 5 s / 38 s |
| Prompts caught by the PII screen | `ewallet_llm_prompts_screened_total{result="pii_masked"}`; `…pii_detections_total{pii_type}` | 1 prompt (email 1, phone 1) |
| PII in logs or answers | Loki search | none |

The latencies reflect a 0.6B-parameter model served on 2 CPU cores, with agent prompts of about 700 tokens.

![Tokens per request](../../evidence/edai2/screenshots/llm/02_grafana_tokens_per_request.png)

![TTFT](../../evidence/edai2/screenshots/llm/03_grafana_ttft.png)

![Generation round-trip](../../evidence/edai2/screenshots/llm/04_grafana_generation_rtt.png)

*Grafana `llm-runtime` dashboard: tokens per request, TTFT and end-to-end generation latency.*

![Prompts caught by the PII screen](../../evidence/edai2/screenshots/observability/50_pii_caught.png)

![PII detections by type](../../evidence/edai2/screenshots/observability/50_pii_by_type.png)

*Request `nl-89422d35e28d62650705782f2f25b1f0` was a kagent UI prompt containing a synthetic e-mail address and phone number. The kagent chat path is documented in [Agent evidence §5](../agents/AGENT_PLATFORM_EVIDENCE.md#4-kagent-chat).*

## 7. Agent and MCP telemetry

Each BYO agent exports `ewallet_agent_invocations_total{agent, mode, outcome}`. The MCP server exports per-tool call and failure counters.

**Bounded labels.** Every label comes from a closed set, so the number of series is fixed.

**Correct counts across replicas and restarts.** Three design choices make the counts exact:

- each pod reports its own `service.instance.id`, so the two replicas never overwrite each other in the collector;
- every series is created at zero when the process starts, so the first real call is visible to range queries;
- the dashboard computes `max − min` per series over the selected window and sums across pods, so a pod restart does not lose or double-count calls.

The dashboard was compared with the agents' audit log over fixed windows:

| Measure | Dashboard | Audit / server logs |
|---|---|---|
| Agent calls, two replicas serving | 6 | 6 |
| Agent calls across a pod replacement | 9 | 9 |
| MCP calls per tool | `feature_lookup` 17, `fraud_scoring` 16, `knowledge_search` 19 | equal |
| MCP failures per tool | `feature_lookup` 1 (an unknown customer; the specialist refused to answer rather than invent features) | equal |

![Agent calls across a pod replacement](../../evidence/edai2/screenshots/observability/51_agent_calls_replacement_window.png)

![Agent calls by outcome](../../evidence/edai2/screenshots/observability/51_agent_calls_by_outcome.png)

![MCP calls per tool](../../evidence/edai2/screenshots/observability/51_mcp_calls_per_tool.png)

![MCP failures per tool](../../evidence/edai2/screenshots/observability/51_mcp_failures_per_tool.png)

*Grafana `agent-mcp` dashboard: calls per agent, calls by outcome, calls per MCP tool, and failures per tool.*

## 8. Lessons from the rollout

Several issues appeared only with real traffic. They shaped the final design:

| Observation | Cause | Resolution |
|---|---|---|
| Per-agent counts were too low with two replicas | Both replicas exported identical series, which overwrote each other in the collector | Per-pod `service.instance.id` |
| The first call after a pod started was missing | A counter appeared already at 1, so `increase()` saw no change | Zero-initialised series |
| Totals were slightly too high | `increase()` extrapolates to the window edges | `max − min` panels for exact counts |
| Gateway spans were absent after a configuration reload | agentgateway starts its tracer only at process start | One controlled restart after enabling tracing |
