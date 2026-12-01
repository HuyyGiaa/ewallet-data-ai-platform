# AB-5 Agent configuration A/B — audit, contract and GKE readiness

Status: **implemented and rehearsed locally (uncommitted, awaiting owner review)**; GKE_NOT_RUN. Runbook:
[AB5_AGENT_AB_RUNBOOK.md](../../runbooks/edai2/AB5_AGENT_AB_RUNBOOK.md). No PostgreSQL schema change, no new lifecycle
state, no production change.

## 1. What AB-5 compares

One approved request parameter of the Coordinator's tool-selection call, on ONE champion model: control
`temperature 0.0`, candidate `temperature 0.3` (proposed calibration values, not owner thresholds), `max_tokens 384`
on both. Both arms use the same Global ModelConfig model, authenticated agentgateway route, pinned Langfuse prompt,
tool schemas, A2A/MCP workflow and labelled suite. The AB-2 policy kind `agent` already required exactly this (same
`model`, `modelconfig`, `prompt_key`, `prompt_sha256`, `tool_contract_sha256`; exactly one `sampling` parameter
different); AB-5 makes the runtime keep it.

**Champion dependency.** The champion is whatever sits behind the Global ModelConfig route after the AB-4 live
acceptance: Qwen3-8B on GPU if promoted, Qwen3-0.6B on CPU otherwise. Nothing in AB-5 hardcodes either: the arm
identity's `model` is `<served name>=<repo>@<revision>` of the approved champion, the expected answerer is derived
from it, and both arms request the ModelConfig model. The local rehearsal uses the CPU Qwen3-0.6B and is labelled
`LOCAL_CHAMPION_SIMULATION`; it establishes no GKE champion identity.

## 2. Architecture audit (Part A)

| Requirement | Existing implementation (HEAD d01ab3c4) | Gap | Minimal change | Test |
|---|---|---|---|---|
| Global ModelConfig is the only model authority | `nl_intake.planner_from_env` resolves the CR (`model_config.resolve_from_env`); AB-4 (`kind: llm`) checks the control alias = ModelConfig model | **Legacy `kind: agent` built each planner with `variant.model`**: any gateway alias, e.g. `ewallet-agent-candidate` (a duplicate route to the same vLLM, `c7/agent-ab-cpu.yaml`) or another model (`c7/agent-ab-qwen-1-7b.yaml`) | `agent_ab._check_agent`: an agent variant names no model; `planner_from_env` gives both arms the ModelConfig model; legacy model-swap overlay and config removed, `c7/agent-ab-cpu.yaml` rewritten (no route) | `test_agent_ab.ModelConfigAuthorityTests`, `test_global_modelconfig_resolver` (CR → both arms), `test_c7_chart.AgentVariantTests` |
| Exactly one request parameter varies | legacy sampling overlay changed temperature AND max_tokens | two parameters changed | `_check_agent`: exactly one of `temperature`/`max_tokens` differs | `test_agent_ab.ConfigurationTests` |
| Immutable sampling-config versions | none | — | `sampling_version()` = `sc-<sha256[:12]>` of the sampling; the Coordinator refuses a config whose version is not its sampling's | `test_the_config_version_is_content_addressed`, live `fault invalid-config` |
| Conversation stickiness (`context_id`, experiment, salt) | AB-4 `ExperimentPlanner.assign` on the shared `RedisAssignmentStore` (`SET NX`), `kind: llm` only; legacy agent path was a non-sticky hash | agent path not sticky, no store, no AB-2 telemetry | every experiment is sticky through the same store; the Coordinator handles both kinds on one path (`_experiment`) | `test_agent_ab.StickyConversationTests` (stages, replicas, restart, concurrency, store outage, missing context) |
| Attribution from what really ran | AB-4: served model + route label | for one champion the route cannot tell the arms apart | agent arm attributed from the sampling the request body carried (`ToolSelection.request_sampling`); another model/route = version mismatch; a sampling of no arm = `unknown` | `AttributionTests`, live attribution + vLLM log join |
| Applied configuration visible | audit `ab_variant`, `served_model`, `llm_backend` | sampling not in audit/trace/result | audit `ab_config_version`, `request_temperature`, `request_max_tokens`, `llm_response_id`; span `ewallet.ab.config_version`, `gen_ai.request.temperature/max_tokens`; result `agent_experiment.request_sampling` | `test_audit_and_runtime_show_the_applied_configuration`, live `traces` |
| Runtime readback of the applied configuration | `/v1/runtime` arms from the config document | config intent, not the running planner | arms read from the live planners (`request_config`, `config_version`, `tool_contract_sha256`); baseline `request` sampling | `test_audit_and_runtime_show_the_applied_configuration`, live readback |
| Pinned Langfuse prompt | AB-1 `system_prompt_from_env` (`langfuse`), AB-4 `ab4_prompt_artifact.py` | — | reused unchanged; identity `prompt_sha256` must equal the baseline's pin (`AgentPlanner`) | `PlannerTests`, live readback |
| Tool schemas identical | `WORKFLOW_TOOLS` shared | not hashed | `OpenAIToolPlanner.tool_contract_sha256` (canonical JSON) in identity, runtime and artifact | `OfflineArtifactTests` |
| Labelled agent evaluation of real workflows | `ops/experiments/agent_ab_eval.py`: fraud-only intake, two categories, `variant.model` | no drift/combined/A2A/MCP/security/PII cases; no workflow execution | locked 20-case suite (10 categories) + `ops/abtest/agent_rubric.py`; `scripts/ab/ab5_eval.py` runs each case through the REAL Coordinator app; `agent_ab_eval` kept for AB-4 (refuses `kind: agent`) | `test_ab5_eval` (oracle = all success, wrong oracle = failures, 429 = infra) |
| A2A/MCP in the loop | `tests/llm_agent/test_agi_end_to_end` wiring (real Specialists, real drift MCP, simulated gateways) | test-only | `scripts/ab/ab5_downstream.py` reuses that wiring as the local A2A Gateway (and in-process for the eval) | `test_ab5_eval`, live workflow traffic |
| AB-2 controller/evaluator | shared; `Kind.AGENT` policy contract existed; no agent reader/planner | — | `ops/abtest/agent.py`: `AgentPlanner`, `agent_queries` (champion `backend_up` per arm, `llm_tokens` usage), `offline_artifact`; no second evaluator | `test_agent` (planner, queries on real Prometheus, artifact, gate scenarios, PostgreSQL controller) |
| Tool-selection failure vs serving error | `agent_metrics._AB_FAILURES` | **workflow `incomplete_tool_selection` fell to `other_error` → counted in `error_rate`** (found by the local smoke run) | mapped to `invalid_tool` | `test_a_tool_selection_failure_is_never_a_serving_error` |

No material architecture conflict was found; no STOP condition was hit.

## 3. Contract (exact changes)

* `EWALLET_AGENT_AB_CONFIG`, `kind: agent`: `sticky: true`, `revision`, variants `{name, weight, temperature,
  max_tokens, served_model, backend, config_version}` — **no `model`**; both arms the same `served_model`/`backend`;
  exactly one sampling parameter different; `config_version == sampling_version(sampling)`. `kind: llm` (AB-4) is
  unchanged except that it is now always sticky (it already had to be).
* Coordinator: one experiment path for both kinds; agent attribution from `request_sampling`; audit and span fields
  above; `/v1/runtime` arms from the live planners, `kind`, and `request` (the baseline's sampling).
* Chart: `abExperiment` renders the AB-5 config (`kind agent`, `sticky`, `revision`) and requires
  `assignmentStore.secretName/secretKey` (the sticky store URL Secret); no `modelExperiments` route.
* AB-2 adapters: `ops/abtest/agent.py` (planner, queries, artifact); `llm.runtime_document` carries `request`.

## 4. Rollback semantics

An Agent A/B rollback removes the experiment config: the Coordinator returns to its single planner — the same
champion, ModelConfig, prompt and tools, baseline sampling (`request: {temperature: 0, max_tokens: 384}` read back
from the live planner). It never touches the model or the gateway (that is the AB-4 model rollback). D2 applies
unchanged: the rollback is VERIFIED only when the routing readback matches AND the champion serves through the
gateway; otherwise RECONCILE_REQUIRED, never a re-execution.

One Coordinator carries one experiment config at a time. An experiment that PASSES keeps it at
PROMOTION_PENDING_APPROVAL until the owner PROMOTEs or RESTOREs; meanwhile the executor's precondition (the expected
runtime revision) refuses any other experiment's mutation — observed in clean-start attempt 1, where a second
experiment's PREPARE changed nothing and went to RECONCILE_REQUIRED. On GKE a second Agent experiment therefore waits
for the first to be terminal (owner decision; not automated by AB-5).

## 5. Sampling fairness (verified on the accepted run)

The request body differs in exactly one parameter: both arms send `{temperature, max_tokens 384}` and nothing else
that samples (`nl_intake.OpenAIToolPlanner`), with the same champion, route, pinned prompt (sha256 `cbb0c51b…`) and
tool contract (`c40fd5c8…`). vLLM (0.32.0, the pinned image) builds each request's `SamplingParams` as "request →
server default (the model's `generation_config.json`) → OpenAI default", so **both arms receive the same defaults**:
`top_p 0.95, top_k 20, min_p 0, repetition_penalty 1.0`. Then `SamplingParams.__post_init__` turns any
`temperature < 1e-5` into greedy decoding and sets `top_p 1.0, top_k 0, min_p 0`: for the control those defaults are
inert, which is why its request log shows `top_p=1.0, top_k=0`.

Accepted run, vLLM request log joined by response id (71/71): one distinct `SamplingParams` per arm; every field
equal (n, penalties, min_p, seed, stop, max_tokens, min_tokens, logprobs, structured outputs, …) except `temperature
0.0 / 0.3` and the two fields greedy decoding normalises (`top_p 1.0 / 0.95`, `top_k 0 / 20`). Verdict: **one
request parameter differs; the applied candidate configuration is "T = 0.3 with the champion's default nucleus/top-k
sampling", the control is greedy.** Sending `top_p`/`top_k` explicitly would change nothing (greedy normalises them
again); AB-5 adds no request parameter.

## 6. GKE readiness (offline proposal; GKE_NOT_RUN)

| Area | State | Gate before a live campaign |
|---|---|---|
| Champion | AB-4 live acceptance not run (8B/L4 GKE_NOT_RUN, GPU quota 0) | owner records the champion identity (`<served>=<repo>@<revision>`) after AB-4; both outcomes need only the arm identity and the route label |
| Coordinator deployment | BYO Agent `fraud-coordinator`, production `workflows: [fraud]` | AB-5 drift/combined categories need `[fraud, drift]` (staging profile) — owner decision; otherwise the suite's fraud categories only |
| Config delivery / executor | chart renders the PREPARED config statically (`c7/agent-ab-cpu.yaml`) | stage changes and rollback are the AB-6 executor (Helm values or a ConfigMap + rollout stamped with `execution_id`) |
| Sticky store | chart requires a Secret; none exists; Feast Redis DBs 0-15 are all bound | owner-approved Redis (DB, ACL, no TTL) and the Secret `ab-assignment-redis` |
| ModelConfig | resolver live on GKE since the ModelConfig campaign | none (the same CR); confirm generation and `Accepted` |
| Langfuse prompt | AB-1 integration; committed manifest has 0 Langfuse entries | owner approves the Langfuse prompt entry, or `registry` source with the same sha256 |
| Telemetry | Coordinator `llm_ab_*` via OTLP → collector → Prometheus | `agent_queries(champion_job=<the chart's vLLM job>)`; Tempo traces carry the new attributes |
| Backend-side sampling proof | local only (`--enable-log-requests`) | enabling request logging on the champion vLLM (INFO, no prompts) is a chart change — owner decision; otherwise request-side proof only |
| A2A/MCP | real on GKE (kagent A2A gateway, MCP gateway, Specialists) | none for AB-5; failure drills on GKE are owner-scheduled |
| Cost and quota | agentgateway 24k tokens/h per requested model, shared by both arms | budget the suite (≈ 34 LLM calls ≈ 33k tokens) and each stage; never raise the quota for the experiment |
| Thresholds | rehearsal-only numbers (`configs/experiments/agent-ab/ab5-rehearsal-numbers.json`) | owner-approved numbers and floors |
