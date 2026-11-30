# AB-4 — LLM inference A/B (Qwen3-0.6B CPU → Qwen3-8B L4), local rehearsal on real processes

Status: **implemented and rehearsed locally end to end with the owner-approved control-health fix (D1/D1b/D2/D3,
[AB4_CONTROL_HEALTH_DECISION.md](../../workplans/edai2/AB4_CONTROL_HEALTH_DECISION.md)); uncommitted, awaiting
review; the 8B arm and GKE are not run.** Nothing on GKE, Vast.ai, a GPU,
the production Langfuse, MLflow, Vault, IAM/RBAC or any shared Redis/PostgreSQL was touched. The `bash` blocks of
sections 2–8 are the rehearsal script, run top to bottom from a clean start (section 10 records that run).

Command labels:

| Label | Meaning |
|---|---|
| `LOCAL_EXECUTED` | run as written on real local processes; the result is in section 10 |
| `LOCAL_SIMULATED` | run as written, but the candidate behind the route is the protocol simulator |
| `STATIC_VALIDATED` | rendered or checked, never applied |
| `GKE_NOT_RUN` | needs GKE, the L4 GPU or quota; not executed |
| `OWNER_APPROVAL_REQUIRED` | an owner decision or command, never run by the rehearsal |

## 1. What runs, and who owns what

| Part | Source | Locally |
|---|---|---|
| Control arm | Qwen3-0.6B `c1899de2…`, vLLM CPU 0.32.0 (chart `vllm`, pinned image and weights), served `ewallet-fraud-llm-v1`, route `primary` | **real** model |
| Candidate arm (contract) | Qwen3-8B on one NVIDIA L4 24 GB, vLLM CUDA, served `ewallet-fraud-llm-8b`, route `qwen3-8b-l4` ([c7/llm-ab4-qwen3-8b-l4.yaml](../../../infra/helm/llm-agent-platform/c7/llm-ab4-qwen3-8b-l4.yaml)) | `STATIC_VALIDATED`, `GKE_NOT_RUN` |
| Candidate arm (rehearsal) | [llm_candidate_sim.py](../../../scripts/ab/llm_candidate_sim.py), served `ab4-protocol-sim`, route `ab4-protocol-sim` ([c7/llm-ab4-local-sim.yaml](../../../infra/helm/llm-agent-platform/c7/llm-ab4-local-sim.yaml)) | **PROTOCOL SIMULATION**: never named or counted as Qwen3-8B |
| Gateway | agentgateway v1.7.0, chart-rendered config, API key strict; alias `ewallet-fraud-llm` (control, = Global ModelConfig model) and `ewallet-fraud-llm-candidate` (one weight-100 target, so no fallback to CPU) | **real** |
| Coordinator | `byo_coordinator` with `ExperimentPlanner`: sticky assignment per `context_id` in Redis (`SET NX`, no TTL), cohort `new`/`sticky`, attribution from the served `model` + `x-ewallet-backend`, readback `GET /v1/runtime` | **real** process |
| Prompt | `fraud-coordinator-intake/v2` (the bytes of approved v1) from the **local** Langfuse (AB-1 tooling), mounted for both arms | real local Langfuse, purged after use |
| Telemetry | OTLP → otel-collector (chart config) → Prometheus job `otel-collector`; backends scraped as job `llm-backends` with a static `arm` label | **real** |
| Experiment state, controller | AB-2 PostgreSQL 17, [llm.py](../../../ops/abtest/llm.py) (`LLM_QUERIES`, `LlmPlanner`, `LlmEvidenceReader`, `offline_artifact`) | real |
| Executor | [llm_local.py](../../../ops/abtest/llm_local.py) `LocalCoordinatorRuntime`: precondition → journal → `EWALLET_AGENT_AB_CONFIG` → Coordinator restart stamped with `execution_id` → readback | **real** local stand-in for a Deployment rollout |
| Approvals | `ab_approver`, mode `local_simulation` | **simulated** owner identity |
| Gate numbers | `rehearsal-only-numbers.json` (section 2) | **rehearsal only, chosen before any result — not owner thresholds** |

Rules the code enforces: the Coordinator always calls agentgateway (never a backend); the control alias must be the
ModelConfig model; both arms share the prompt pin, tool schemas, temperature and `max_tokens`; a 0 % candidate
never serves; a candidate request is counted durably *before* the call; an assignment-store outage serves the
control with cohort `unknown` (HOLD); an answer whose route label is missing or foreign is `served_arm=unknown`
(HOLD); the right route with another model is a version mismatch (FAIL); the candidate route answered by the
control is a fallback (FAIL above the bound); 429, 503 and a gateway 504 stay apart (`rate_limited`,
`unavailable`, `timeout`). The controller never plans PROMOTE.

Known limits found by the rehearsal (section 11): the chart's agentgateway budget of **24 000 tokens per hour
per requested model** allows about 26 control intakes an hour (≈ 640 prompt + 220 completion tokens each); the
shared AB-2 evaluator judges absolute rules on the candidate only, so a failing control passes the gate —
**do not run sections 5–7 as an acceptance until D1 is decided.**

## 2. One-time preparation — `LOCAL_EXECUTED`

```bash
cd ~/Develop/ewallet-edai2-ab-testing-v2
export PATH=$HOME/miniconda3/envs/fintech/bin:$PATH                       # uv
free -g | sed -n 2p                                                         # needs ~10 GiB free (vLLM 6g + stack)
T=$PWD/infra/docker/llm-agent-tooling/.venv/bin/python                     # AB-2 tooling
MODEL=~/Develop/ewallet-llm-agent-local/models/Qwen3-0.6B                  # weights at the pinned revision
EV=~/ewallet-evidence/ab4/runbook-$(date -u +%Y%m%dT%H%M%SZ)               # evidence stays outside Git
RUN=$EV/run; mkdir -p $EV
KEYS=~/.local/state/ewallet-ab4/keys.env
L() { $T -m ops.abtest.llm_local "$@"; }
ab() { $T -m ops.abtest.cli "$@"; }
field() { $T -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
pending() { ab show $KEY | field 'd["open_action"]["id"]'; }
tick() { L tick $KEY --run-dir $RUN | tee $RUN/tick-$1.json | field 'd["tick"], d["state_after"], d["reasons"]'; }
preview() { L gate-preview $KEY --run-dir $RUN | tee $RUN/preview-$1.json | field 'd["decision"], d.get("reasons")'; }
act() {   # approve (local_simulation) → execute (real executor) → finalize (controller tick)
  local id; id=$(pending)
  ab approve-action $id --by owner-local --ref $1 >/dev/null
  L execute $id --run-dir $RUN ${2:-} > $RUN/execute-$1.json; field 'd["execution"]' < $RUN/execute-$1.json
  tick $1-finalize
}
traffic() { L traffic --run-dir $RUN --experiment $KEY "$@" | field 'd["requests"], d["http_failed"], d["seconds_max"]'; }
budget_wait() {   # $1 = control tokens the phase needs; real probes; not enough → wait for a refill; BLOCKED → stop
  L budget-wait --run-dir $RUN --need "${1:-0}" ${2:-} | field 'd["budget"], d["remaining_tokens"], d["waited_s"]'
  [ "${PIPESTATUS[0]}" = 0 ] || { echo "BLOCKED: not enough gateway budget; nothing sent"; exit 2; }
}
until_floor() {   # new conversations in steps of 5 until the per-arm sample floor is met (at most 8 steps);
  # EMPTY = no series yet: each stage change restarts the Coordinator, so a stage starts without any
  for _ in 1 2 3 4 5 6 7 8; do
    L gate-preview $KEY --run-dir $RUN | grep -qE "INSUFFICIENT_SAMPLES|evidence:EMPTY" || return 0
    budget_wait 5000 --candidate                          # each batch is covered (~1,000 tokens per control call)
    traffic --new 5 --workers 2 --tag $1 >/dev/null; sleep 20
  done; return 1
}
# credentials: generated once, mode 600, never printed
mkdir -p ~/.local/state/ewallet-ab4 && chmod 700 ~/.local/state/ewallet-ab4
( umask 077; [ -f $KEYS ] || printf 'VLLM_API_KEY=%s\nGATEWAY_CLIENT_KEY=%s\nREDIS_PASSWORD=%s\n' \
    $(openssl rand -hex 24) $(openssl rand -hex 24) $(openssl rand -hex 24) > $KEYS )
# the weights are the pinned revision (Hugging Face file hashes)
( cd $MODEL/c1899de289a04d12100db370d81485cdf75e47ca && sha256sum -c --quiet ) <<'EOF' && echo weights OK
660db3b73d788119c04535e48cf9be5f55bc3100841a718637ae695b442f27dd  ./config.json
2325da0f15bb848e018c5ae071b7943332e9f871d6b60e2ed22ca97d4cb993d2  ./generation_config.json
8831e4f1a044471340f7c0a83d7bd71306a5b867e95fd870f74d0c5308a904d5  ./merges.txt
f47f71177f32bcd101b7573ec9171e6a57f4f4d31148d38e382306f42996874b  ./model.safetensors
d5d09f07b48c3086c508b30d1c9114bd1189145b74e982a265350c923acd8101  ./tokenizer_config.json
aeb13307a71acd8fe81861d94ad54ab689df773318809eed3cbe794b4492dae4  ./tokenizer.json
ca10d7e9fb3ed18575dd1e277a2579c16d108e32f27439684afa0e10b1440910  ./vocab.json
EOF
# the pinned prompt: local Langfuse only, purged right after (it needs ~3 GiB while up)
scripts/ab/langfuse_local.sh up >/dev/null
( set -a; . "$(scripts/ab/langfuse_local.sh env-file)"; set +a
  $T -m scripts.ab.ab4_prompt_artifact --out $EV/prompt --pins $EV/prompt-pins.json | field 'd["pins"]' )
scripts/ab/langfuse_local.sh purge >/dev/null
cmp $EV/prompt/system.md infra/helm/llm-agent-platform/prompts/fraud-coordinator-intake/v1.md && echo "prompt = approved v1"
# rehearsal-only gate numbers (chosen before any result; NOT owner thresholds)
$T - $EV <<'EOF'
import json, sys
def r(cat, metric, cmp, bound, viol="FAIL"):
    return {"category": cat, "metric": metric, "comparator": cmp, "bound": bound, "on_violation": viol}
def scoped(rule, scope):   # active_arms: every arm serving traffic; all_arms: both (rollback readiness)
    return {**rule, "scope": scope}
traffic = [scoped(r("attribution", "backend_up", "min", 1), "all_arms"),
           r("fallback", "derived:fallback_rate", "max", 0.2),
           scoped(r("operational", "error_rate", "max", 0.3), "active_arms"),
           scoped(r("operational", "rate_limited_rate", "max", 0, "HOLD"), "active_arms"),
           scoped(r("operational", "latency_p95_s", "max", 200, "HOLD"), "active_arms"),
           r("safety", "invalid_tool_rate", "max", 0.5), r("resource_cost", "gpu_oom_events", "max", 0)]
stage = lambda rules, floor: {"min_duration_s": 10, "deadline_s": 3600, "freshness_max_s": 60,
                              "min_independent_samples": floor, "rules": rules}
numbers = {"stages": {
    "OFFLINE_EVAL": stage([r("offline_quality", "labelled_eval.task_success_rate", "delta_to_control_min", -1.0),
                           r("safety", "labelled_eval.off_topic_tool_calls", "max", 0)], 20),
    "PREPARED": stage([scoped(r("attribution", "backend_up", "min", 1), "all_arms")], 2),
    "CANARY_10": stage(traffic, 2), "AB_50": stage(traffic, 3), "VERIFY_100": stage(traffic, 3)},
  "budget": {"max_total_duration_s": 14400, "limits": {}}, "approval_deadline_s": 3600, "envelope": []}
for name, extra in (("rehearsal-only-numbers.json", {}), ("rehearsal-only-numbers-8b.json", {"gpu_hours": 1.0})):
    out = dict(numbers, budget={**numbers["budget"], "limits": extra})
    json.dump(out, open(f"{sys.argv[1]}/{name}", "w"), indent=1)
EOF
```

The offline quality bound `delta_to_control_min -1.0` accepts any quality delta on purpose: the simulator is not
a model, so this rehearsal proves the protocol, never quality. The owner sets the real bound before the 8B run.

## 3. Stack, database, policies, baseline and the rollback drill — `LOCAL_EXECUTED`

```bash
scripts/ab/pg_local.sh down; scripts/ab/pg_local.sh up                    # disposable postgres:17 on tmpfs
$T -m ops.abtest.ml_local db-init --admin-env ~/.local/state/ewallet-ab2/pg.env \
  --database ab4_runbook --out ~/.local/state/ewallet-ab4/roles.env | field 'd["database"]'
set -a; . ~/.local/state/ewallet-ab4/roles.env; set +a                     # AB_DSN_* (mode 600, never printed)
L stack-up --run-dir $RUN --keys-file $KEYS --model-dir $MODEL --prompt-dir $EV/prompt \
  --prompt-pins $EV/prompt-pins.json | field 'd["stack"], d["readback"]["runtime"]["model"]'
# identities from the chart; the 8B candidate is a contract with no built image or pinned revision yet
L arms --out $EV/arms-sim.json | field 'd["candidate"]'
L arms --overlay infra/helm/llm-agent-platform/c7/llm-ab4-qwen3-8b-l4.yaml --out $EV/arms-8b.json \
  --candidate-repo Qwen/Qwen3-8B --candidate-revision UNPINNED-GKE-GATE \
  --candidate-image not-built.invalid/fraud-llm-8b@sha256:$(printf '0%.0s' $(seq 64)) | field 'd["candidate"]'
for e in sim:ab4-mech-sim:rehearsal-only-numbers 8b:ab4-qwen3-8b-l4:rehearsal-only-numbers-8b; do
  IFS=: read a id numbers <<<"$e"
  L policy --arms $EV/arms-$a.json --numbers $EV/$numbers.json --experiment-id $id --salt $id-runbook \
    --out $EV/policy-$a.json | field 'd["sha256"]'
  ab register $EV/policy-$a.json | field 'd["registered"]'
  ab approve-policy $id.r1 --by owner-local --ref ab4-runbook >/dev/null
  L readback --run-dir $RUN --experiment $id.r1 --runtime-only > $EV/baseline-$a.json
  ab baseline $id.r1 $EV/baseline-$a.json | field 'd["baseline_snapshot_sha256"]'
done
KEY=ab4-mech-sim.r1
L rollback-drill $KEY --run-dir $RUN | field 'd["rollback_drill"]'          # PASSED: baseline→50/50→baseline
```

## 4. Qwen3-8B on L4 — `GKE_NOT_RUN`

```bash
KEY=ab4-qwen3-8b-l4.r1; sleep 12; tick 8b-offline        # HOLD: no offline artifact, no candidate exists
KEY=ab4-mech-sim.r1
```

The 8B experiment stays in OFFLINE_EVAL with `MISSING_ARTIFACT` until a real 8B offline evaluation is recorded on
GKE (section 12). Nothing is fabricated for it.

## 5. Offline evaluation, then PREPARE — `LOCAL_SIMULATED`

Token plan (control model, ≈ 900 tokens per intake measured: ≈ 676 prompt + 222 completion): offline 24 intakes
≈ 21 600 and PREPARED 2 ≈ 1 800 fit the fresh gateway's first period; CANARY_10 + AB_50 ≈ 24 intakes ≈ 21 600
need a full second period; VERIFY_100 and the faults send only candidate traffic plus a few ~15-token probes.

```bash
budget_wait 21600                                         # offline: 24 control calls
L offline $KEY --run-dir $RUN --scope PROTOCOL_SIMULATION_CANDIDATE \
  | field 'd["offline"], d["identity_matches_policy"], d["cases"]'          # RECORDED, both True, 24
# a 429 in any case refuses the run (OFFLINE_INFRA_ERRORS): nothing is recorded; rerun after budget_wait
tick offline                                              # PASS → PREPARE proposed
budget_wait 1800                                          # PREPARED: 2 control calls
act prepare
traffic --new 2 --workers 2 --tag prepared; sleep 20      # all control: the candidate weight is 0
tick prepared                                             # PASS → SET_WEIGHTS CANARY_10
tick prepared-duplicate                                   # WAITING_ACTION: the same decision is not recorded twice
```

## 6. CANARY_10 → AB_50 → VERIFY_100 → PROMOTION_PENDING_APPROVAL, with recovery — `LOCAL_SIMULATED`

```bash
budget_wait 21600 --candidate                             # CANARY_10 + AB_50: ~22 control calls measured, both aliases up
act canary
until_floor canary                                        # ~20 new: the candidate needs 2 of its 10 %
sleep 20; tick canary                                     # PASS → SET_WEIGHTS AB_50

budget_wait 6000 --candidate                              # AB_50: ~6 control calls before its until_floor
act ab50
traffic --new 4 --sticky 4 --workers 2 --tag ab50-1
L fault coordinator-restart --run-dir $RUN | field 'd["execution_id"]'       # same config, new process
traffic --sticky 4 --sticky-arm candidate --tag ab50-after-restart
until_floor ab50; sleep 20; tick ab50                     # PASS → SET_WEIGHTS VERIFY_100

A=$(pending); ab approve-action $A --by owner-local --ref verify >/dev/null
L execute $A --run-dir $RUN --lease 0.1 | field 'd["execution"]'         # the lease runs out before the restart ends (deterministic): not reported
tick verify-lease-expired                                 # RECONCILE_REQUIRED
L reconcile $A --run-dir $RUN | tee $RUN/reconcile-1.json | field 'd["state"], d["outcome"]'         # from the live readback, never a retry
traffic --new 3 --sticky 2 --sticky-arm candidate --tag verify; sleep 20
tick verify                                               # PASS → PROMOTION_PENDING_APPROVAL
tick pending                                              # AWAITING_APPROVAL: PROMOTE is an owner action
L attribution --run-dir $RUN --tag verify | field 'd["assigned_to_served"], d["conversations_with_two_variants"]' # 0
```

What to check: no conversation changes arm across stage changes or the restart
(`conversations_with_two_variants` is 0, over the logs of every Coordinator instance); at VERIFY_100 every new
conversation is `candidate` while earlier control conversations stay on control (and are judged by the per-arm
rules); the lease-expired execute is resolved by `reconcile` from the live readback.

## 7. Safety faults (gate preview, read-only), then a real FAIL and a D2 rollback — `LOCAL_SIMULATED`

At PROMOTION_PENDING_APPROVAL every new conversation is a candidate one, so the faults spend no control tokens.
`gate-preview` evaluates the open window without recording anything; the faults accumulate in it, so each
preview shows the newest reason next to the earlier ones.

```bash
wait_control() { until curl -sf -o /dev/null http://127.0.0.1:18501/health; do sleep 5; done; sleep 10; }  # + 2 scrapes (up == 1)
budget_wait 2000                                          # the D2 serving probes go through the control's budget
L fault prometheus-stop --run-dir $RUN >/dev/null; preview prometheus-down        # HOLD evidence:QUERY_ERROR
L fault prometheus-start --run-dir $RUN >/dev/null; sleep 20
docker stop ewallet-ab4-otel >/dev/null; sleep 75; preview collector-down         # HOLD: no fresh series
docker start ewallet-ab4-otel >/dev/null; sleep 30; preview recovered             # PASS
# D1 live: the control fails while the candidate is healthy → HOLD CONTROL_UNHEALTHY, never PASS
docker stop ewallet-ab4-vllm-primary >/dev/null
traffic --sticky 2 --sticky-arm control --tag control-down; sleep 25
preview control-down                                      # HOLD: control error_rate 1, backend_up 0
docker start ewallet-ab4-vllm-primary >/dev/null; wait_control
# D3 live: a burst above the gateway's request limit → the gateway's own 429 → rate_limited → HOLD, not an error
traffic --new 30 --workers 30 --tag gateway-burst; sleep 20; preview gateway-burst
for f in rate_limited unavailable timeout; do             # backend 429 (a serving error) / 503 / gateway 504
  L fault $f --run-dir $RUN >/dev/null; traffic --new 2 --workers 2 --tag fault-$f; sleep 20; preview $f
done                                                      # FAIL operational once the candidate error_rate > 0.3
L fault wrong_model --run-dir $RUN >/dev/null; traffic --new 2 --tag fault-wrong-model; sleep 20
preview wrong-model                                       # + FAIL attribution:VERSION_MISMATCH
L fault oom --run-dir $RUN >/dev/null; traffic --new 2 --tag fault-oom; sleep 20
preview oom                                               # + FAIL resource_cost (gpu_oom_events)
L fault ok --run-dir $RUN >/dev/null; L fault candidate-down --run-dir $RUN >/dev/null; sleep 20
preview candidate-down                                    # + FAIL attribution (candidate backend_up 0)
tick fail                                                 # FAIL (control-down still in the window) → ROLLBACK
A=$(pending); ab approve-action $A --by owner-local --ref rollback >/dev/null
# D2 live: the route back to the control is restored while the control cannot serve → no recovery claim
docker stop ewallet-ab4-vllm-primary >/dev/null
L execute $A --run-dir $RUN > $RUN/execute-rollback.json
field 'd["execution"], d["readback"]["routing_verified"], d["readback"]["control_serving"]' < $RUN/execute-rollback.json
tick rollback-control-down                                # RECONCILE_REQUIRED: routing verified, serving not
L execute $A --run-dir $RUN || echo "refused: never the same mutation twice"
L reconcile $A --run-dir $RUN | tee $RUN/reconcile-2.json | field 'd["state"], d["outcome"]'         # still RECONCILE_REQUIRED, UNKNOWN
docker start ewallet-ab4-vllm-primary >/dev/null; wait_control
L reconcile $A --run-dir $RUN | tee $RUN/reconcile-3.json | field 'd["state"], d["outcome"]'         # ROLLED_BACK, VERIFIED
L readback --run-dir $RUN --experiment $KEY | field 'd["runtime"]["experiment"], d["runtime"]["model"]'
ab show $KEY | field 'd["state"], d["terminal_reason"], d["exposure"]'
. $KEYS; docker exec -e REDISCLI_AUTH=$REDIS_PASSWORD ewallet-ab4-redis redis-cli -n 1 --scan \
  --pattern "ewallet:ab:$KEY:unit:*" | wc -l                               # every assignment kept (no TTL)
```

## 8. Teardown and evidence — `LOCAL_EXECUTED`

```bash
L stack-down --run-dir $RUN | field 'd["containers_removed"]'
scripts/ab/pg_local.sh down
docker ps -a --filter label=ewallet.io/ab4=disposable -q | wc -l           # 0
docker network ls -q --filter name=ab4net | wc -l                          # 0
rm -f ~/.local/state/ewallet-ab4/roles.env $KEYS                           # its database and stack are gone
( cd $EV && find . -type f ! -name MANIFEST.sha256 -print0 | sort -z | xargs -0 sha256sum > MANIFEST.sha256 )
echo "evidence: $EV"
```

## 9. Verification suites (run when no rehearsal is active)

```text
scripts/ab/pg_local.sh test                                   # tests/abtest on PostgreSQL 17
uv run --locked --project infra/docker/llm-agent-tooling --group test python -m pytest -q -rs tests/abtest
EWALLET_TEST_PROMQL_DOCKER=1 $T -m pytest -q -rxX tests/abtest/test_llm_promql.py   # real Prometheus (promtool backfill)
uv run --locked --project infra/docker/g3-byo-coordinator python -m unittest tests.llm_agent.test_ab4_llm_ab tests.llm_agent.test_agent_ab
uv run --locked --project ai_platform/inference --group test python -m pytest -q tests/inference
```

Do not run `scripts/ab/pg_local.sh test` while a rehearsal is running: it gives the cluster-wide `ab_*` roles new
passwords, which logs the rehearsal out.

## 10. Clean-start rerun record

Acceptance run **2026-11-30 10:44:07–13:04:59 UTC**: sections 2–8 extracted verbatim from this file (`set -eo
pipefail`), exit 0; evidence `~/ewallet-evidence/ab4/runbook-20261130T104407Z/` (`MANIFEST.sha256`,
`clean-start-d4.log`, `clean-start-d4.sh`, ticks, previews, `execute-*.json`, `reconcile-{1,2,3}.json`, container
logs). Experiment `ab4-mech-sim.r1`, preregistered mechanics-only policy; source = `ff964af3` + the uncommitted
working tree.

| Step | Result |
|---|---|
| preparation, stack, policies, rollback drill | weights OK, prompt = approved v1, stack UP, drill PASSED |
| 8B experiment | HOLD, OFFLINE_EVAL, `MISSING_ARTIFACT` ×2 (`GKE_NOT_RUN`) |
| budget before offline / PREPARE | AVAILABLE 23 986 / AVAILABLE 3 015 (no wait) |
| offline | RECORDED, both arms' identity = policy, 24 cases |
| PREPARE → PREPARED; duplicate tick | FINALIZED; WAITING_ACTION (not recorded twice) |
| budget before CANARY_10 | real wait 2 950 s for the refill → AVAILABLE 24 000 |
| CANARY_10 | budget checked before each of 4 batches (23 986 → 7 108 left), PASS → SET_WEIGHTS AB_50 |
| AB_50 | wait 3 129 s for the refill; Coordinator restart; sticky candidate; PASS → SET_WEIGHTS VERIFY_100 |
| VERIFY_100 lease drill | INTERRUPTED → RECONCILE_REQUIRED (`claim lease … expired`) → reconcile VERIFY_100 VERIFIED |
| VERIFY_100 → pending | PASS → PROMOTION_PENDING_APPROVAL; AWAITING_APPROVAL twice (never promoted by default) |
| attribution | control 28 → `ewallet-fraud-llm-v1@primary`, candidate 17 → `ab4-protocol-sim`; 0 conversations with two variants |
| Prometheus down / collector down / recovered | HOLD `QUERY_ERROR` / HOLD `EMPTY` / PASS |
| **D1 live** — control vLLM stopped, 2 sticky control conversations | control `error_rate` 1.0, `backend_up` 0 → HOLD `CONTROL_UNHEALTHY` (attribution + operational), never PASS |
| **D3 live** — 30-request burst | 18 gateway-origin 429s (`reason=RateLimit`, log) → candidate `rate_limited_rate` 0.51, `error_rate` 0.0 → HOLD |
| backend 429 / 503 / 504 (sim faults) | counted in `error_rate` (0.054 after the backend 429), `rate_limited_rate` unchanged in count |
| wrong model / OOM / candidate down | + FAIL `VERSION_MISMATCH`, + FAIL `resource_cost`, + FAIL attribution (`backend_up` 0) |
| `tick fail` | FAIL (control still unhealthy in the window — reported, not suppressed) → ROLLBACK proposed |
| **D2 live** — ROLLBACK with the control stopped | REPORTED, `routing_verified` true, `control_serving` 503 `unavailable` → tick RECONCILE_REQUIRED |
| second execute / reconcile while down | refused (`never re-run it`) / RECONCILE_REQUIRED UNKNOWN |
| control restarted → reconcile | **ROLLED_BACK VERIFIED**; runtime experiment None, model `ewallet-fraud-llm`; state ROLLED_BACK HARD_FAIL |
| Redis | 79 assignment keys kept (no TTL) |
| teardown | 6 containers removed, 0 left, network removed, credentials deleted, logs kept |

Earlier attempts on the same day are kept as failure evidence, never as acceptance: `runbook-20261130T051350Z`
(stopped at the D1 gate), `…T055524Z` (helper `until_floor` ignored `evidence:EMPTY`), `…T070242Z` (lease drill
not deterministic; CANARY+AB_50 used 23 348 of 24 000 control tokens in one period), `…T082112Z` (complete;
final reconcile stayed UNKNOWN because a Docker address was reused — see section 11). Each has an
`ATTEMPT-*.md` note. r1/r2 (`dev-20261130/`) are invalid as acceptance evidence (control rate-limited).

## 11. Findings that the rehearsal surfaced

| Finding | Effect | Handling |
|---|---|---|
| A new Coordinator instance starts every window (each stage change restarts it), and an OTel histogram cannot be zero-initialised: `increase()` dropped everything a series held at its first scrape (latency was empty → HOLD) | real HOLD, would never PASS | `_window()` in [llm.py](../../../ops/abtest/llm.py): a series born in the window counts in full. Assumes each window has a fresh instance (true for a config rollout); after a Prometheus TSDB loss mid-window, re-born series of the same instance count in full |
| agentgateway answers a backend that exceeds its route timeout (160 s) with **504**, before the Coordinator's 190 s deadline | timeouts were counted as `unavailable` | 504 → `timeout` |
| A stopped backend made `gpu_oom_events` stale (HOLD) instead of `backend_up=0` (FAIL) | outage was a slow HOLD | backend metrics take the target's last scrape attempt (`up`) as observation time |
| 24 000 tokens/h per requested model (chart `localRateLimit`) | ~26 control intakes/h; a full run needs two budget hours | `budget_wait`; owner decides the GKE experiment budget |
| AB-2 evaluator: `max`/`min` rules read the candidate only; a failing control makes relative rules easier | a 100 %-rate-limited control **PASSed** CANARY_10 (r1); ROLLED_BACK finalized with the control still at 429 | **fixed** (owner-approved D1/D1b/D2/D3, [decision](../../workplans/edai2/AB4_CONTROL_HEALTH_DECISION.md)): rule scopes, control HOLD, serving-verified rollback; live in section 10 |
| The budget does not refill on the hour of the gateway's start (measured refill ≈ start + 64 min) | an offline run at 05:06:52 got 429 on every control case and was **recorded** | offline refuses any run with LLM call failures (`OFFLINE_INFRA_ERRORS`); `budget_wait` probes the gateway, BLOCKED after 65 min |
| Right after a stage change the Coordinator is a new process with no series: the gate reads `evidence:EMPTY`, not `INSUFFICIENT_SAMPLES` | `until_floor` sent no traffic, the run stopped | `until_floor` treats both as "no samples yet" |
| One control intake costs ~935 tokens (measured); CANARY_10 needs a random number of batches | one period nearly spent (23 348 / 24 000) | `budget_wait` before every batch, before AB_50 and before section 7 |
| `docker stop` frees a container's address; a container started meanwhile (the rollback's new Coordinator) takes it, the gateway keeps the old address | after the control restarted, the gateway still got "Connection refused": the D2 probe rightly refused ROLLED_BACK although `/health` was 200 | fixed addresses on `ab4net` (`llm_local.ADDRESSES`, as a Service keeps its ClusterIP) |
| `reconcile` prints only state and outcome | the serving checks of the final reconcile are only in PostgreSQL, which teardown removes | follow-up: print the readback (not changed after the acceptance run) |

## 12. Not proven by this rehearsal

Qwen3-8B itself (no image, revision pin, GPU or quota), any quality claim (the candidate is a simulator), the
GKE executor (AB-6), Coordinator replicas on GKE sharing Redis, Prometheus scraping of the GKE `vllm` job with an
`arm` label, a real OOM signal (`ewallet_llm_backend_oom_total` exists on the simulator only), owner identity for
approvals and the owner's gate numbers.

## 13. GKE readiness proposal — `GKE_NOT_RUN`, `OWNER_APPROVAL_REQUIRED`

Reuses the four separate P10 approvals of [C_C_APPROVAL_PACKAGES.md](C_C_APPROVAL_PACKAGES.md) and the
existing tools (`scripts/experiments/llm_ab.sh`, `build_vllm_gpu_image.sh`); nothing below has been run.

| # | Gate | What is missing | Proposal |
|---|---|---|---|
| 1 | Quota (P10.1) | `GPUS_ALL_REGIONS=0`: no L4 node can start | owner requests 1 in the console (likely after a billing upgrade) |
| 2 | Node (P10.2) | `create-gpu-pool` makes a `g2-standard-4` (≈ 3 CPU / 11.6 GiB allocatable); the 8B overlay requests 3 CPU / 20 GiB | a `g2-standard-8` (8 vCPU / 32 GiB) for the 8B run: a machine-type parameter on `llm_ab.sh` (default unchanged) — owner approves the script change |
| 3 | Image + revision (P10.3) | no 8B image, no pinned `Qwen/Qwen3-8B` commit | owner pins the revision; `build_vllm_gpu_image.sh` bakes it (~16 GiB bf16) into the CUDA vLLM image, Trivy-scanned through Jenkins; the digest replaces `vllmCandidate.image` and `REVISION_REQUIRED` |
| 4 | Telemetry | the chart's Prometheus job `vllm` has no `arm` label; `ewallet_llm_backend_oom_total` exists on the simulator only | a `llm-backends` job (`vllm-primary` → `control`, `vllm-candidate` → `candidate`) when `modelExperiments.enabled`; OOM from kube-state-metrics (candidate container restarts / `OOMKilled`) — owner chooses the signal; without it `gpu_oom_events` HOLDs |
| 5 | Token budget | 24 000 tokens/h per requested model ≈ 26 control intakes/h | a stated window (days at that rate) or a temporary experiment limit in the c7 overlay — owner decision |
| 6 | Control health | a failing control arm does not FAIL the gate | owner decision; AB-4 does not change the AB-2 rule contract |
| 7 | Executor | the local executor restarts a container | AB-6: ConfigMap + Coordinator `rollout restart`, Lease, journal on the cluster |
| 7b | GPU-hours usage | an `nvidia-l4` arm requires a `gpu_hours` budget, but `llm_queries` defines no `usage` query | a GPU-hours usage query (DCGM or node-pool uptime); until then every L4 stage HOLDs `MISSING_USAGE` (fail-safe) |
| 8 | Experiment (P10.4) | owner gate numbers, a quality bound set before the run | owner writes the numbers file; the run follows sections 5–7 with the real candidate |

GPU cost (separate from everything else; catalog figures, not billing): `g2-standard-4` + L4 is $0.5233/h Spot,
$0.8720/h on demand (asia-southeast1, catalog 2026-11-06, `llm_ab.sh preflight`). `g2-standard-8` + L4 is not
priced in the repository; scaling by the us-central1 list ratio (≈ 1.2×) gives an **estimate** of ≈ $0.63/h Spot,
≈ $1.05/h on demand, to confirm with `preflight` before approval. A 4 h run on Spot ≈ $2.5 plus the CPU node
(≈ $0.18/h) and image storage. The pool is deleted after the run (`llm_ab.sh cleanup`); a reclaimed Spot node
counts as a failed run. GKE stays asleep until the owner wakes it.
