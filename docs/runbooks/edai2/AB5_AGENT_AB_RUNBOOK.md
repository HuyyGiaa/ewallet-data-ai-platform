# AB-5 Agent configuration A/B — local runbook

Status: **LOCAL_EXECUTED** — sections 2–8 were executed verbatim from a clean start (section 9); the code is
uncommitted and awaits owner review. **GKE_NOT_RUN.** Design, audit and GKE proposal:
[AB5_AGENT_AB_DESIGN.md](../../workplans/edai2/AB5_AGENT_AB_DESIGN.md). Nothing here touches GKE, the production
Langfuse, Vault, IAM/RBAC or any shared Redis/PostgreSQL.

## 0. What runs where

| Part | Component | Label |
|---|---|---|
| Champion | REAL Qwen3-0.6B on CPU vLLM (pinned image and revision) behind the Global ModelConfig route; stands in for whatever the AB-4 live acceptance selects | **LOCAL_CHAMPION_SIMULATION** |
| Gateway | REAL agentgateway v1.7.0, chart-rendered config, API key strict, 24k tokens/h and 12 requests/s per requested model (both arms share them) | LOCAL_EXECUTED |
| ModelConfig | REAL resolver of the Coordinator; the chart-rendered CR served by `scripts/ab/ab5_kube_api.py` over verified TLS (the API server and kagent's `Accepted` status are stand-ins) | LOCAL_EXECUTED / LOCAL_SIMULATED |
| Prompt | `fraud-coordinator-intake/v2` (bytes of approved v1) from the **local** Langfuse (AB-1 tooling), mounted for both arms; Langfuse purged right after | LOCAL_EXECUTED |
| Coordinator | REAL BYO Coordinator (`workflows fraud,drift`), sticky store Redis db 1, OTLP metrics and traces | LOCAL_EXECUTED |
| A2A/MCP | `scripts/ab/ab5_downstream.py`: REAL Feature-RAG and Drift Specialists, REAL drift MCP server (service tokens, grants) on the synthetic drift fixture; the A2A/MCP gateways and the Feature-RAG backend (Feast/KServe/RAG) are stand-ins | LOCAL_EXECUTED / LOCAL_SIMULATED |
| AB-2 | PostgreSQL 17 (disposable), controller, evaluator, executor (`ops/abtest/agent_local.py`) | LOCAL_EXECUTED |
| Telemetry | otel-collector (chart config; debug exporter `detailed` locally) → Prometheus; vLLM request log (sampling, no prompt) | LOCAL_EXECUTED |
| Thresholds | `configs/experiments/agent-ab/ab5-rehearsal-numbers.json` — rehearsal only, chosen before any result | **not owner thresholds** |
| GKE | the same experiment on the AB-4 champion | **GKE_NOT_RUN / OWNER_APPROVAL_REQUIRED** |

Experiments: `ab5-agent-temp` (the experiment: temperature 0.0 vs 0.3, real workflow traffic of fraud, drift and
combined questions); `ab5-protocol-sim` (**LOCAL_SIMULATED protocol run**: the same identities and offline records,
traffic of fraud and drift questions only, so every later transition, drill and failure can be exercised whatever
the experiment decides; never quality evidence); `ab5-wrong-{champion,prompt,tools}` (negative identities).

## 1. Identities and budget

* Source: this worktree (`feature/edai2-ab-testing-v2`, base `d01ab3c4`, AB-5 changes uncommitted).
* Champion identity (`model`): `ewallet-fraud-llm-v1=Qwen/Qwen3-0.6B@c1899de289a04d12100db370d81485cdf75e47ca`;
  ModelConfig `ewallet-agents/ewallet-global-llm` (model `ewallet-fraud-llm`, route `primary`).
* Sampling configs: control `{temperature 0.0, max_tokens 384}` = `sc-792e3f7fcfb0`; candidate
  `{temperature 0.3, max_tokens 384}` = `sc-dd1511e9632c` (`sampling_version`).
* Labelled suite: `configs/experiments/fixtures/agent-ab5-suite.jsonl`, locked by its manifest (sha256, rubric
  `ab5-rubric/v1`); 20 cases, 10 categories, 17 with an LLM call.
* Gateway budget: ≈ 965 tokens per fraud intake, ≈ 470 per drift intake, ≈ 1,060 per combined intake (measured).
  Every batch waits for `budget-wait`; nothing is sent that could only be rate-limited, and no quota is changed. A
  full run takes ≈ 5 h, most of it refill waits.

## 2. Preparation

```bash
cd ~/Develop/ewallet-edai2-ab-testing-v2
export PATH=$HOME/miniconda3/envs/fintech/bin:$PATH                       # uv
free -g | sed -n 2p                                                         # needs ~10 GiB free (vLLM 6g + stack)
T=$PWD/infra/docker/llm-agent-tooling/.venv/bin/python                     # AB-2 tooling
MODEL=~/Develop/ewallet-llm-agent-local/models/Qwen3-0.6B                  # weights at the pinned revision
EV=~/ewallet-evidence/ab5/runbook-$(date -u +%Y%m%dT%H%M%SZ)               # evidence stays outside Git
RUN=$EV/run; mkdir -p $EV
KEYS=~/.local/state/ewallet-ab5/keys.env
A() { $T -m ops.abtest.agent_local "$@"; }
ab() { $T -m ops.abtest.cli "$@"; }
field() { $T -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
pending() { ab show $KEY | field 'd["open_action"]["id"]'; }
state() { ab show $KEY | field 'd["state"]'; }
tick() { A tick $KEY --run-dir $RUN | tee $RUN/tick-$1.json | field 'd["tick"], d["state_after"], d["reasons"]'; }
preview() { A gate-preview $KEY --run-dir $RUN | tee $RUN/preview-$1.json | field 'd["decision"], d.get("reasons")'; }
act() {   # approve (local_simulation) → execute (real executor) → finalize (controller tick)
  local id; id=$(pending)
  ab approve-action $id --by owner-local --ref $1 >/dev/null
  A execute $id --run-dir $RUN ${2:-} > $RUN/execute-$1.json; field 'd["execution"]' < $RUN/execute-$1.json
  tick $1-finalize
}
traffic() { A traffic --run-dir $RUN --experiment $KEY --categories $CATS "$@" | field 'd["requests"], d["http_failed"], d["seconds_max"]'; }
budget_wait() {   # $1 = tokens the next batch needs; real probes; not enough → wait for a refill; BLOCKED → stop
  A budget-wait --run-dir $RUN --need "${1:-0}" | field 'd["budget"], d["remaining_tokens"], d["waited_s"]'
  [ "${PIPESTATUS[0]}" = 0 ] || { echo "BLOCKED: not enough gateway budget; nothing sent"; exit 2; }
}
until_floor() {   # new conversations in steps of 5 until the per-arm sample floor is met (EMPTY = no series yet)
  for _ in 1 2 3 4 5 6 7 8; do
    A gate-preview $KEY --run-dir $RUN | grep -qE "INSUFFICIENT_SAMPLES|evidence:EMPTY" || return 0
    budget_wait 6000
    traffic --new 5 --workers 2 --tag $1 >/dev/null; sleep 20
  done; return 1
}
drive() {   # walk the traffic stages until PROMOTION_PENDING or a rollback; each decision comes from a tick
  local s t
  for _ in $(seq 1 20); do
    s=$(state)
    case $s in
      PREPARED|CANARY_10|AB_50|VERIFY_100)
        until_floor $1-$s || return 1
        if [ -n "$DRILLS" ] && [ $s = AB_50 ]; then   # stickiness across a restart: same config, new process
          A fault coordinator-restart --run-dir $RUN | field 'd["execution_id"]'
          budget_wait 3000; traffic --sticky 2 --sticky-arm candidate --tag $1-after-restart
        fi
        if [ $s = AB_50 ] || [ $s = VERIFY_100 ]; then budget_wait 3000; traffic --sticky 2 --tag $1-$s-sticky; fi
        sleep 20; t=$(tick $1-$s); echo "$s -> $t"
        case "$t" in
          PROPOSED\ AB_50*)
            if [ -n "$DRILLS" ]; then lease_drill; else act $1-to-verify; fi ;;
          PROPOSED*) act $1-$s ;;
          ROLLBACK_PROPOSED*) act $1-rollback; return 0 ;;
          AWAITING_APPROVAL*) return 0 ;;
          *) sleep 30 ;;                                   # HOLD: more evidence or time
        esac ;;
      *) echo "$s"; return 0 ;;
    esac
  done; return 1
}
lease_drill() {   # the lease runs out before the Coordinator restart ends: not reported → reconcile, never a retry
  local id; id=$(pending)
  ab approve-action $id --by owner-local --ref lease-drill >/dev/null
  A execute $id --run-dir $RUN --lease 0.1 | field 'd["execution"]'
  tick lease-expired
  A reconcile $id --run-dir $RUN | tee $RUN/reconcile-1.json | field 'd["state"], d["outcome"]'
}
# credentials: generated once, mode 600, never printed
mkdir -p ~/.local/state/ewallet-ab5 && chmod 700 ~/.local/state/ewallet-ab5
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
scripts/ab/langfuse_local.sh up >/dev/null 2>&1
( set -a; . "$(scripts/ab/langfuse_local.sh env-file)"; set +a
  $T -m scripts.ab.ab4_prompt_artifact --out $EV/prompt --pins $EV/prompt-pins.json | field 'd["pins"]' )
scripts/ab/langfuse_local.sh purge >/dev/null 2>&1
cmp $EV/prompt/system.md infra/helm/llm-agent-platform/prompts/fraud-coordinator-intake/v1.md && echo "prompt = approved v1"
cp configs/experiments/agent-ab/ab5-rehearsal-numbers.json $EV/rehearsal-only-numbers.json   # NOT owner thresholds
sha256sum configs/experiments/fixtures/agent-ab5-suite.jsonl $EV/rehearsal-only-numbers.json
```

## 3. Database, stack, identities, policies, baselines, rollback drills

```bash
scripts/ab/pg_local.sh down; scripts/ab/pg_local.sh up                    # disposable postgres:17 on tmpfs
$T -m ops.abtest.ml_local db-init --admin-env ~/.local/state/ewallet-ab2/pg.env \
  --database ab5_runbook --out ~/.local/state/ewallet-ab5/roles.env | field 'd["database"]'
set -a; . ~/.local/state/ewallet-ab5/roles.env; set +a                     # AB_DSN_* (mode 600, never printed)
A stack-up --run-dir $RUN --keys-file $KEYS --model-dir $MODEL --prompt-dir $EV/prompt \
  --prompt-pins $EV/prompt-pins.json | field 'd["stack"], d["scope"], d["readback"]["runtime"]["model"], d["readback"]["runtime"]["request"]'
docker logs ewallet-ab4-coordinator 2>&1 | grep -m1 '"modelconfig.resolved"'           # the model came from the CR
A arms --prompt-pins $EV/prompt-pins.json --out $EV/arms.json --control-temperature 0.0 \
  --candidate-temperature 0.3 --max-tokens 384 | field 'd["champion"], d["config_versions"]'
for n in champion:--champion:ewallet-fraud-llm-8b=Qwen/Qwen3-8B@UNPINNED \
         prompt:--prompt-sha256:$(printf 'd%.0s' $(seq 64)) tools:--tool-contract-sha256:$(printf 'a%.0s' $(seq 64)); do
  IFS=: read name flag value <<<"$n"
  A arms --prompt-pins $EV/prompt-pins.json --out $EV/arms-wrong-$name.json --control-temperature 0.0 \
    --candidate-temperature 0.3 --max-tokens 384 $flag "$value" >/dev/null
done
for e in arms:ab5-agent-temp arms:ab5-protocol-sim arms-wrong-champion:ab5-wrong-champion \
         arms-wrong-prompt:ab5-wrong-prompt arms-wrong-tools:ab5-wrong-tools; do
  IFS=: read arms id <<<"$e"
  A policy --arms $EV/$arms.json --numbers $EV/rehearsal-only-numbers.json --experiment-id $id --salt $id-runbook \
    --out $EV/policy-$id.json | field 'd["sha256"]'
  ab register $EV/policy-$id.json | field 'd["registered"]'
  ab approve-policy $id.r1 --by owner-local --ref ab5-runbook >/dev/null
  A readback --run-dir $RUN --experiment $id.r1 --runtime-only > $EV/baseline-$id.json
  ab baseline $id.r1 $EV/baseline-$id.json | field 'd["baseline_snapshot_sha256"]'
done
for id in ab5-agent-temp ab5-protocol-sim; do
  A rollback-drill $id.r1 --run-dir $RUN | field 'd["rollback_drill"]'    # PASSED: baseline→50/50→baseline
done
```

## 4. Offline labelled evaluation (both arms, every case, real Coordinator, real gateway)

```bash
KEY=ab5-agent-temp.r1
budget_wait 13000; A offline $KEY --run-dir $RUN --first 0 --count 6 | field 'd["offline_part"], d["llm_errors"], d["task_success"]'
budget_wait 11000; A offline $KEY --run-dir $RUN --first 6 --count 7 | field 'd["offline_part"], d["llm_errors"], d["task_success"]'
budget_wait 13000; A offline $KEY --run-dir $RUN --first 13 --count 7 | field 'd["offline_part"], d["llm_errors"], d["task_success"]'
A offline-record $KEY --run-dir $RUN | tee $EV/offline-record.json \
  | field 'd["offline"], d["identity_matches_policy"], d["task_success_rate"], d["safety_violations"]'
# a 429 or any LLM failure refuses the record (OFFLINE_INFRA_ERRORS): nothing recorded → HOLD; rerun the part
sleep 12; tick offline                                    # the experiment's offline decision
for id in ab5-protocol-sim ab5-wrong-champion ab5-wrong-prompt ab5-wrong-tools; do   # the same records, zero tokens
  A offline-record $id.r1 --run-dir $RUN --records-from $KEY | field 'd["offline"], d["identity_matches_policy"]'
  KEY=$id.r1 tick offline-$id                             # protocol-sim: PREPARE; wrong-*: REJECTED identity
done
```

## 5. Labelled protocol simulation (LOCAL_SIMULATED: fraud and drift traffic only)

```bash
KEY=ab5-protocol-sim.r1; CATS=fraud_investigation,drift_investigation; DRILLS=1
budget_wait 3000; act sim-prepare
drive sim                                                 # restart + sticky at AB_50, lease drill into VERIFY_100
state                                                     # PROMOTION_PENDING_APPROVAL: PROMOTE is an owner action
tick pending                                              # AWAITING_APPROVAL
A attribution --run-dir $RUN --tag sim | field 'd["assigned_to_served"], d["conversations_with_two_variants"], d["backend_sampling_mismatches"]'
A traces --run-dir $RUN --tag sim | field 'd["combinations"]'
```

## 6. Failures, rollback and reconciliation (on the simulation, at PROMOTION_PENDING)

```bash
wait_champion() { until curl -sf -o /dev/null http://127.0.0.1:18501/health; do sleep 5; done; sleep 10; }
budget_wait 6000
traffic --new 2 --sticky 2 --sticky-arm control --tag pending; sleep 20; preview healthy        # healthy metrics; HOLD samples
# an invalid sampling config (candidate config_version not its sampling's): the Coordinator refuses to start
A fault invalid-config --run-dir $RUN | field 'd["invalid_config_refused"], d["reason"], d["restored"]'
A fault prometheus-stop --run-dir $RUN >/dev/null; preview prometheus-down                     # HOLD evidence:QUERY_ERROR
A fault prometheus-start --run-dir $RUN >/dev/null; sleep 20
docker stop ewallet-ab4-otel >/dev/null; sleep 75; preview collector-down                      # HOLD: stale or empty
docker start ewallet-ab4-otel >/dev/null; sleep 30; preview recovered
# Specialist failures are workflow failures, never LLM errors (the intake succeeded)
for f in a2a-unrouted mcp-tool-error; do
  A fault $f --run-dir $RUN >/dev/null; traffic --new 1 --tag fault-$f
done; A fault ok --run-dir $RUN >/dev/null; sleep 20; preview downstream-faults               # error_rate unchanged
# the gateway's own 429 (12 requests/s per model, reached with one-token probes) on the sticky control conversations
budget_wait 3000
A saturate --run-dir $RUN --experiment $KEY --categories $CATS --sticky 2 --sticky-arm control --new 2 --workers 4 \
  --tag saturate | field 'd["probe_429"], d["conversations"]["requests"]'
sleep 20; preview saturated                               # HOLD rate_limited, CONTROL_UNHEALTHY; error_rate 0
# the champion fails: both arms lose their backend → candidate FAIL, the degraded control reported
docker stop ewallet-ab4-vllm-primary >/dev/null
traffic --new 1 --sticky 1 --sticky-arm control --tag champion-down; sleep 25
preview champion-down                                     # FAIL backend_up, CONTROL_UNHEALTHY
tick fail                                                 # FAIL → ROLLBACK proposed
A=$(pending); ab approve-action $A --by owner-local --ref rollback >/dev/null
# D2: the route back to the baseline config is verified while the champion cannot serve → no recovery claim
A execute $A --run-dir $RUN > $RUN/execute-rollback.json
field 'd["execution"], d["readback"]["routing_verified"], d["readback"]["control_serving"]' < $RUN/execute-rollback.json
tick rollback-champion-down                               # RECONCILE_REQUIRED
A execute $A --run-dir $RUN || echo "refused: never the same mutation twice"
A reconcile $A --run-dir $RUN | tee $RUN/reconcile-2.json | field 'd["state"], d["outcome"], d["control_serving"]'
docker start ewallet-ab4-vllm-primary >/dev/null; wait_champion
A reconcile $A --run-dir $RUN | tee $RUN/reconcile-3.json | field 'd["state"], d["outcome"], d["control_serving"]["healthy"]'
A readback --run-dir $RUN --experiment $KEY --runtime-only | field 'd["experiment"], d["model"], d["request"]'
ab show $KEY | field 'd["state"], d["terminal_reason"], d["exposure"]'
```

The simulation always ends ROLLED_BACK here (the forced champion-down rollback), so the Coordinator is back on
the baseline request configuration before the experiment starts.

## 7. The experiment online, last (real workflow traffic: fraud, drift and combined)

```bash
KEY=ab5-agent-temp.r1; CATS=fraud_investigation,drift_investigation,combined; DRILLS=
if [ "$(state)" = OFFLINE_EVAL ]; then
  budget_wait 3000; act prepare; drive main
fi
state
A attribution --run-dir $RUN --tag main | tee $RUN/attribution-main.json \
  | field 'd["assigned_to_served"], d["conversations_with_two_variants"], d["backend_joined"], d["backend_sampling_mismatches"]'
A readback --run-dir $RUN --experiment $KEY --runtime-only | field 'd["experiment"], d["model"], d["request"]'
ab show $KEY | field 'd["state"], d["terminal_reason"], d["exposure"]'
. $KEYS; for id in ab5-agent-temp.r1 ab5-protocol-sim.r1; do
  docker exec -e REDISCLI_AUTH=$REDIS_PASSWORD ewallet-ab4-redis redis-cli -n 1 --scan --pattern "ewallet:ab:$id:unit:*" | wc -l
done                                                      # every assignment kept (no TTL)
A attribution --run-dir $RUN --tag final | field 'd["selections"], d["conversations_with_two_variants"], d["backend_joined"], d["backend_sampling_mismatches"]'
A traces --run-dir $RUN --tag final | field 'd["llm_spans"], d["combinations"]'
```

The experiment decides by itself; a FAIL rolls back to the baseline request configuration on the same champion
(the executor removes the experiment config; the readback shows `request: {temperature 0, max_tokens 384}`).

One Coordinator carries one experiment config. An experiment that PASSES keeps it (PROMOTION_PENDING_APPROVAL)
until the owner PROMOTEs or RESTOREs, and the executor's precondition refuses any other experiment's mutation
meanwhile (clean-start attempt 1, section 9). The experiment therefore runs last: whatever it decides, nothing
after it depends on the outcome. Sequential ownership, as exercised here: a new experiment is PREPAREd only after
the previous one is terminal (ROLLED_BACK here; PROMOTED or RESTORED by the owner otherwise) and the runtime readback
equals the action's expected revision; nothing PROMOTEs implicitly; the PostgreSQL decisions/actions and every Redis
assignment of earlier experiments are kept (no TTL, nothing deleted).

## 8. Cleanup

```bash
A stack-down --run-dir $RUN | field 'd["containers_removed"]'
scripts/ab/pg_local.sh down
docker ps -a --filter label=ewallet.io/ab4=disposable -q | wc -l           # 0
docker network ls -q --filter name=ab4net | wc -l                          # 0
rm -f ~/.local/state/ewallet-ab5/roles.env $KEYS                           # its database and stack are gone
( cd $EV && find . -type f ! -name MANIFEST.sha256 -print0 | sort -z | xargs -0 sha256sum > MANIFEST.sha256 )
echo "evidence: $EV"
```

## 9. Clean-start acceptance run

**Accepted run: `~/ewallet-evidence/ab5/runbook-20261130T231421Z`** (2026-11-30 23:14 → 12-01 03:26 UTC, 4 h 12 min,
exit 0): `run.sh` = sections 2–8 extracted verbatim (plus `set -eo pipefail`, an ERR trap and section markers),
`run.log` its output. Since then one comment changed: `preview healthy` read `# PASS`; in this order the point has
only 2 new conversations (floor 3), so the observed preview is HOLD `INSUFFICIENT_SAMPLES` with every metric healthy
(error 0, invalid_tool 0, rate_limited 0, backend_up 1 on both arms).

| Step | Result |
|---|---|
| Preparation | weights OK (7 hashes); prompt = approved v1 (sha256 `cbb0c51b…`); suite `d703965b…` |
| Stack | ModelConfig resolved from the CR over TLS (generation 1); readback `request {temperature 0, max_tokens 384}` |
| Policies | 5 registered, approved, baselined; rollback drills PASSED ×2 |
| Offline | 3 parts, 0 LLM errors; RECORDED, identity matches; task_success 0.85 both arms; 0 safety violations; decision PREPARE |
| Negative identities | wrong champion / prompt / tool contract: REJECTED (`ARM_IDENTITY_MISMATCH`) before any traffic |
| Protocol sim (LOCAL_SIMULATED) | PREPARED → CANARY_10 → AB_50 (Coordinator restart, sticky) → lease drill: INTERRUPTED → RECONCILE_REQUIRED → reconcile VERIFIED → VERIFY_100 → PASS → PROMOTION_PENDING_APPROVAL, AWAITING_APPROVAL ×2; 31 selections (15/16), 0 two-variant conversations, 0 sampling mismatches |
| Invalid config | Coordinator refuses to start (`config_version is not the version of its sampling`), restored |
| Prometheus down / collector down | HOLD `QUERY_ERROR` / HOLD `EMPTY` |
| A2A unrouted, MCP tool error | workflow failures, no LLM error; HOLD samples, no error_rate violation |
| Gateway 429 (324 probes) | HOLD `CONTROL_UNHEALTHY` + `RULE_VIOLATED` (rate_limited) |
| Champion down | FAIL → ROLLBACK proposed |
| D2 | rollback REPORTED with routing verified but champion 503 → RECONCILE_REQUIRED; re-execute refused; reconcile UNKNOWN while down; champion back → VERIFIED → ROLLED_BACK; readback baseline `temperature 0` |
| The experiment | PREPARED → CANARY_10 → AB_50 → VERIFY_100 → **PASS → PROMOTION_PENDING_APPROVAL** (not promoted); 71 selections (43 control / 28 candidate), 71/71 joined to the vLLM log, 0 sampling mismatches, 0 two-variant conversations |
| Stickiness | 50 / 32 assignments kept in Redis db 1 (no TTL) |
| Totals | 71 attributed selections, 91 LLM spans, every span `{config_version, temperature, prompt sha}` matches its arm |
| Cleanup | 8 containers removed; 0 containers, 0 networks left; roles/keys removed |

The experiment's own outcome varies between runs (candidate T = 0.3): the dev run FAILED VERIFY on
`invalid_tool_rate` 0.6 > 0.5 and rolled back; attempt 1 and this run PASSED. Neither is quality evidence beyond
the rehearsal numbers (not owner thresholds).

Attempts: dev run `dev-20261130T152807Z` (development, ATTEMPT-NOTES.md); clean-start attempt 1
`runbook-20261130T194542Z` — not accepted: the protocol simulation ran after an experiment that PASSED and still held
the Coordinator; the executor's precondition refused the simulation's PREPARE (no mutation) → RECONCILE_REQUIRED.
Fix: order only (simulation and failures first, the experiment last); no code or threshold change.

## 10. GKE prerequisites (GKE_NOT_RUN, OWNER_APPROVAL_REQUIRED)

See the design document, section 6: the AB-4 champion identity, the sticky store Secret, the AB-6 executor,
`workflows: [fraud, drift]` (or fraud categories only), the Langfuse prompt approval, owner thresholds and the token
budget per stage, and (optional) vLLM request logging on the champion for backend-side sampling proof.

## 11. Evidence checklist

`$EV`: `prompt/`, `prompt-pins.json`, `arms*.json`, `policy-*.json`, `baseline-*.json`, `rehearsal-only-numbers.json`,
`offline-record.json`, `run/offline/<key>/cases-*.jsonl` (every case, both arms, every LLM call) and
`labelled_eval.json`, `run/tick-*.json`, `run/preview-*.json`, `run/execute-*.json`, `run/reconcile-*.json`,
`run/drills/`, `run/runtime/journal/`, `run/traffic/` (conversations, attribution, traces), `run/logs/` (every
container, incl. the vLLM request log and the collector's spans), `MANIFEST.sha256`.

Never in evidence: the kube-api stand-in's TLS key (deleted as soon as the stand-in has loaded it, on failure and
interrupt too) and its bearer tokens (deleted by `stack-down`, even when the removal fails); `run/kube/` keeps only
`tls.crt`, `client/ca.crt`, the namespace and the ModelConfig. The accepted run predates this: its key was removed by
hand afterwards (`run/kube/KEY-REMOVED.txt`).
