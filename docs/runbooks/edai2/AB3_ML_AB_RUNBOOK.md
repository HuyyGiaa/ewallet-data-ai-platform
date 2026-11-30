# AB-3 — Fraud detector v1 → v2 A/B, local rehearsal on real processes

Status: **implemented and rehearsed locally on real processes; not deployed.** Nothing on GKE, the production
MLflow registry/aliases, Jenkins or any shared Redis/PostgreSQL was touched. Every command below was executed as
written (section 9); the `bash` blocks of sections 2–8 are the rehearsal script, run top to bottom.

## 1. What runs, and who owns what

| Part | Source | Real or simulated locally |
|---|---|---|
| Model v1 (control) / v2 (candidate) | `ops.experiments.ml_ab_candidate` on snapshot `training-20261031-151638-ml2` (labelled, hash-checked against its GCS publication) | **real** training, real held-out test split |
| Registry + lineage | [ml_ab_register_local.py](../../../ops/experiments/ml_ab_register_local.py): a **local sqlite** MLflow only | real MLflow 3.17.1, local; production registry untouched |
| Predictors | `ai_platform.serving.fraud_model_server` (KServe 0.16, V2) | **real** processes |
| Fraud API + router | `ai_platform.inference.server`; sticky assignment in Redis (`SET NX`), cohort `new`/`sticky`, readback `GET /v1/runtime` | **real** process |
| Feast online | disposable Redis container `ewallet-ab3-redis` (db 0); assignments db 1 | real Feast, **fixture** feature values (traffic only, never quality) |
| Telemetry | Prometheus container `ewallet-ab3-prom` scraping the Fraud API and both predictors | **real** |
| Experiment state | AB-2 PostgreSQL 17 (`scripts/ab/pg_local.sh`), roles `ab_*` | real |
| Controller adapters | [ml.py](../../../ops/abtest/ml.py): `ML_QUERIES`, `HashedArtifactReader`, `MlPlanner` | real |
| Executor | [ml_local.py](../../../ops/abtest/ml_local.py) `LocalFraudRuntime`: precondition → config → restart stamped with `execution_id` → readback | **real** local stand-in for ConfigMap + `rollout restart` |
| Approvals | `ab_approver`, mode `local_simulation` | **simulated** owner identity |
| Gate numbers | `rehearsal-only-numbers.json` (section 3) | **rehearsal only — not owner thresholds** |

Rules the code enforces: a 0 % candidate never serves (rollback beats stickiness); a candidate request is counted
durably in Redis *before* the candidate is called; an assignment-store outage serves the control with cohort
`unknown`, which the evaluator refuses (HOLD); a version mismatch is its own error and its own counter
(`fraud_ab_version_mismatches_total`), and it FAILs the gate; PREPARE always redeploys the approved candidate;
The controller never plans PROMOTE (`MlPlanner` refuses it); PROMOTE and RESTORE are owner-requested
(`ml_local propose`) and owner-approved. Locally they are real: the local sqlite MLflow `champion` alias and the
local predictor/Fraud API processes (section 7a). On GKE they are not implemented (AB-6 executor).

Runtime document = Fraud API routing (`GET /v1/runtime`) + `champion`: the identity fields of what the
single-model path really serves (the version the `champion` alias points at, its run and dataset, the digest of
the model directory the champion predictor serves). Stage targets keep the baseline champion, so a moved alias
or a different model mid-experiment is drift, never VERIFIED.

Sticky store contract ([ab_router.py](../../../ai_platform/inference/ab_router.py) `RedisAssignmentStore`):
keys `ewallet:ab:<experiment key>:unit:<sha256(user_id)[:32]>` = `[arm, revision]` and
`ewallet:ab:<experiment key>:candidate_requests` + `…:exposure_epoch`; **no TTL** (an expiry would silently
re-assign a sticky user, and the records are the audit trail after a rollback); first assignment is one `SET NX`
(atomic across requests and replicas); a rollback never deletes keys; nothing in AB-3 calls `FLUSHDB`. Only the
PREPARED config of a new experiment (`"initialize_exposure": true`, refused unless the candidate is at 0 %)
creates the counter and the epoch; later stages only require them. A readback reports a count only while both
exist — after a history loss it is `null` (readback inconclusive → UNKNOWN → RECONCILE_REQUIRED, CLEANUP
blocked), also after a restart and after `INCR` re-created a counter. It counts candidate *attempts* (before
the call); successful candidate responses are the Prometheus `served_arm="candidate"` series. Locally the store is db 1 of the disposable Redis; on GKE db 1 of
the Feast Redis is **taken** (`canonical-verify`), see the AB-3 verification report.

## 2. One-time preparation

```bash
cd ~/Develop/ewallet-edai2-ab-testing-v2
export PATH=$HOME/miniconda3/envs/fintech/bin:$PATH            # uv
(cd ai_platform/serving && uv sync --locked) && (cd ai_platform/ml && uv sync --locked)
TP=$PWD/infra/docker/llm-agent-tooling/.venv/bin/python        # AB-2 tooling (psycopg2)
SP=$PWD/ai_platform/serving/.venv/bin/python                   # KServe + MLflow
IP=$PWD/ai_platform/inference/.venv/bin/python                 # Fraud API + Feast
SNAP=~/ewallet-evidence/mlops-campaign-20261031/ml2/local/dataset
EV=~/ewallet-evidence/ab3/runbook-$(date -u +%Y%m%dT%H%M%SZ)   # evidence stays outside Git
RUN=$EV/run; mkdir -p $EV
export MLFLOW_DISABLE_AGENT_HINT=1
ml() { $TP -m ops.abtest.ml_local "$@"; }
ab() { $TP -m ops.abtest.cli "$@"; }
field() { $TP -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
pending() { ab show $KEY | field 'd["open_action"]["id"]'; }
tick() { ml tick $KEY --run-dir $RUN | tee $RUN/tick-$1.json | field 'd["tick"], d["state_after"], d["reasons"]'; }
act() {   # approve (local_simulation) → execute (real executor) → finalize (controller tick)
  local id; id=$(pending)
  ab approve-action $id --by owner-local --ref $1 >/dev/null
  ml execute $id --run-dir $RUN > $RUN/execute-$1.json; field 'd["execution"], d["readback"]["runtime"]["revision"]' < $RUN/execute-$1.json
  tick $1-finalize
}
# the labelled snapshot copy must be byte-identical to its GCS publication
( cd $SNAP && sha256sum manifest.json split=*/part-00000.parquet ) | tee $EV/snapshot-sha256.txt
grep -c -e bb311b8235b484de -e 63a06811ac06fe19 -e 61bd839b3df30d8c -e c42ca0b182ee36f0 $EV/snapshot-sha256.txt   # 4
```

## 3. A — Model readiness: train, register, policy

```bash
ai_platform/ml/.venv/bin/python -m ops.experiments.ml_ab_candidate --snapshot $SNAP \
  --out $EV/offline/candidate-report.json --export-dir $EV/models > $EV/train.log 2>&1
field 'd["validation_winner"], d["test"]["control"]["metrics"]["pr_auc"], d["test"]["candidate"]["metrics"]["pr_auc"]' \
  < $EV/offline/candidate-report.json
$SP -m ops.experiments.ml_ab_register_local --models $EV/models --report $EV/offline/candidate-report.json \
  --snapshot $SNAP --dataset-ref training-20261031-151638-ml2 --tracking-uri sqlite:///$EV/mlflow/mlflow.db \
  --out $EV/registry.json 2>/dev/null | tail -1
```

The gate numbers below exist only to exercise the mechanics. They are **not** a proposal; the owner writes the
real file in the same shape.

```bash
cat > $EV/rehearsal-only-numbers.json <<'JSON'
{"stages": {
  "OFFLINE_EVAL": {"min_duration_s": 1, "deadline_s": 1800, "freshness_max_s": 1800, "min_independent_samples": 1000,
   "rules": [{"category": "offline_quality", "metric": "labelled_eval.pr_auc", "comparator": "delta_to_control_min", "bound": 0.0, "on_violation": "FAIL"},
             {"category": "offline_quality", "metric": "labelled_eval.recall", "comparator": "delta_to_control_min", "bound": 0.0, "on_violation": "FAIL"},
             {"category": "offline_quality", "metric": "labelled_eval.calibration_ece", "comparator": "max", "bound": 0.05, "on_violation": "FAIL"}]},
  "PREPARED": {"min_duration_s": 10, "deadline_s": 900, "freshness_max_s": 30, "min_independent_samples": 30,
   "rules": [{"category": "attribution", "metric": "arm_ready", "comparator": "min", "bound": 1, "on_violation": "FAIL", "scope": "all_arms"}]},
  "CANARY_10": {"min_duration_s": 10, "deadline_s": 900, "freshness_max_s": 30, "min_independent_samples": 30, "rules": [
   {"category": "attribution", "metric": "arm_ready", "comparator": "min", "bound": 1, "on_violation": "FAIL", "scope": "all_arms"},
   {"category": "fallback", "metric": "derived:fallback_rate", "comparator": "max", "bound": 0.05, "on_violation": "FAIL"},
   {"category": "operational", "metric": "error_rate", "comparator": "delta_to_control_max", "bound": 0.02, "on_violation": "FAIL"},
   {"category": "operational", "metric": "latency_p95_s", "comparator": "ratio_to_control_max", "bound": 3.0, "on_violation": "HOLD"},
   {"category": "operational", "metric": "error_rate", "comparator": "max", "bound": 0.02, "on_violation": "FAIL", "scope": "active_arms"},
   {"category": "operational", "metric": "latency_p95_s", "comparator": "max", "bound": 1.0, "on_violation": "HOLD", "scope": "active_arms"},
   {"category": "resource_cost", "metric": "cpu_cores", "comparator": "max", "bound": 2.0, "on_violation": "FAIL"}]},
  "AB_50": {"min_duration_s": 10, "deadline_s": 900, "freshness_max_s": 30, "min_independent_samples": 30, "rules": [
   {"category": "attribution", "metric": "arm_ready", "comparator": "min", "bound": 1, "on_violation": "FAIL", "scope": "all_arms"},
   {"category": "fallback", "metric": "derived:fallback_rate", "comparator": "max", "bound": 0.05, "on_violation": "FAIL"},
   {"category": "operational", "metric": "error_rate", "comparator": "delta_to_control_max", "bound": 0.02, "on_violation": "FAIL"},
   {"category": "operational", "metric": "latency_p95_s", "comparator": "ratio_to_control_max", "bound": 3.0, "on_violation": "HOLD"},
   {"category": "operational", "metric": "error_rate", "comparator": "max", "bound": 0.02, "on_violation": "FAIL", "scope": "active_arms"},
   {"category": "operational", "metric": "latency_p95_s", "comparator": "max", "bound": 1.0, "on_violation": "HOLD", "scope": "active_arms"},
   {"category": "resource_cost", "metric": "cpu_cores", "comparator": "max", "bound": 2.0, "on_violation": "FAIL"}]},
  "VERIFY_100": {"min_duration_s": 10, "deadline_s": 900, "freshness_max_s": 30, "min_independent_samples": 30, "rules": [
   {"category": "attribution", "metric": "arm_ready", "comparator": "min", "bound": 1, "on_violation": "FAIL", "scope": "all_arms"},
   {"category": "fallback", "metric": "derived:fallback_rate", "comparator": "max", "bound": 0.05, "on_violation": "FAIL"},
   {"category": "operational", "metric": "error_rate", "comparator": "max", "bound": 0.02, "on_violation": "FAIL", "scope": "active_arms"},
   {"category": "operational", "metric": "latency_p95_s", "comparator": "max", "bound": 1.0, "on_violation": "HOLD", "scope": "active_arms"},
   {"category": "resource_cost", "metric": "cpu_cores", "comparator": "max", "bound": 2.0, "on_violation": "FAIL"}]}},
 "budget": {"max_total_duration_s": 14400, "limits": {}}, "approval_deadline_s": 3600, "envelope": []}
JSON
```

VERIFY_100 uses absolute operational bounds: the control then serves only sticky users, so a
`delta_to_control` rule could stay without a control value and HOLD until the deadline.

Rule scopes (AB-4 control-health fix, D1): `error_rate` and `latency_p95_s` hold for **every arm serving
traffic** (`active_arms`) with the same rehearsal bounds VERIFY_100 already used (0.02, 1.0 s), so a degraded
control can no longer make the relative rules pass; `arm_ready` holds for both arms (`all_arms`: the control
must stay ready for a rollback); `cpu_cores` stays candidate-only. A relative rule now needs such a per-arm rule
on its metric. The AB-3 rehearsal evidence of 2026-11-29 was produced before scopes existed (candidate-only
semantics); it is kept unchanged.

## 4. Stack, database, baseline and the rollback drill

```bash
scripts/ab/pg_local.sh down; scripts/ab/pg_local.sh up                # disposable postgres:17 on tmpfs
ml db-init --admin-env ~/.local/state/ewallet-ab2/pg.env --database ab3_runbook \
  --out ~/.local/state/ewallet-ab2/ab3.roles.env | field 'd["database"]'
set -a; . ~/.local/state/ewallet-ab2/ab3.roles.env; set +a             # AB_DSN_* (mode 600, never printed)
ml stack-up --run-dir $RUN --models $EV/models --serving-python $SP --inference-python $IP --users 4000 \
  --mlflow-uri sqlite:///$EV/mlflow/mlflow.db \
  | field 'd["stack"], d["readback"]["execution_id"], d["readback"]["runtime"]'
KEY=ab3-ml-fraud.r1
ml policy --registry $EV/registry.json --numbers $EV/rehearsal-only-numbers.json --experiment-id ab3-ml-fraud \
  --salt ab3-runbook --created-by local-rehearsal --out $RUN/policy.json | field 'd["sha256"]'
ab register $RUN/policy.json | field 'd["registered"]'
ab approve-policy $KEY --by owner-local --ref ab3-runbook | field 'd["state"]'
ml readback --run-dir $RUN --experiment $KEY --runtime-only > $RUN/baseline.json      # the live single-model runtime
ab baseline $KEY $RUN/baseline.json | field 'd["baseline_snapshot_sha256"]'
ml rollback-drill $KEY --run-dir $RUN | field 'd["rollback_drill"]'                   # PASSED: baseline→50/50→baseline
```

The drill must run while the runtime still equals the baseline (before PREPARE). Without it the controller
refuses CANARY_10: `no traffic is exposed without a verified rollback execution path`.

## 5. B — Offline evaluation (labelled held-out test split, through KServe)

```bash
ml offline $KEY --run-dir $RUN --registry $EV/registry.json \
  | field 'd["offline"], d["rows"], d["identity_matches_policy"], d["metrics"]["pr_auc"]'     # ~4 min
tick offline                                                     # PASS → PREPARE proposed
```

The artifact (`labelled_eval.json`) holds PR-AUC, precision, recall, F1, Brier, ECE, FP and FN per arm, the row
count, the test-rows sha256 and the identities actually scored. It is recorded with its sha256 and re-hashed on
every tick. Without a recorded artifact, the gate HOLDs `MISSING_ARTIFACT` (section 8).

## 6. C — Traffic: PREPARED → CANARY_10 → AB_50 → VERIFY_100, with recovery F inside

```bash
act prepare; sleep 4
ml traffic --run-dir $RUN --new 60 --tag prepared | field 'd["assigned_arm"], d["failed"]'
ml probe --run-dir $RUN --count 12 >/dev/null; tick prepared                 # PASS → SET_WEIGHTS CANARY_10

act canary; sleep 4
ml traffic --run-dir $RUN --new 250 --tag canary-1 | field 'd["assigned_arm"]'
ml fault prometheus-stop --run-dir $RUN >/dev/null; tick canary-prometheus-down    # F3: HOLD, nothing moves
ml fault prometheus-start --run-dir $RUN >/dev/null; sleep 5                      # TSDB lost: counts restart
ml traffic --run-dir $RUN --new 350 --sticky 30 --tag canary-2 | field 'd["assigned_arm"], d["assignment_changes"]'
sleep 3; tick canary                                                          # PASS → SET_WEIGHTS AB_50

act ab50; sleep 4
ml traffic --run-dir $RUN --new 80 --sticky 80 --tag ab50-1 | field 'd["assignment_changes"]'
ml fault fraud-restart --run-dir $RUN | field 'd["execution_id"]'; sleep 4    # F2: kubelet-style restart
ml traffic --run-dir $RUN --new 80 --sticky 160 --tag ab50-2 | field 'd["assignment_changes"], d["failed"]'
sleep 3; tick ab50                                                            # PASS → SET_WEIGHTS VERIFY_100

A=$(pending); ab approve-action $A --by owner-local --ref verify >/dev/null
ml execute $A --run-dir $RUN --lease 2 | field 'd["execution"], d["detail"]'   # F1: lease runs out → not reported
tick verify-lease-expired                                                     # RECONCILE_REQUIRED
ml reconcile $A --run-dir $RUN | field 'd["state"], d["outcome"]'              # real readback → VERIFIED, VERIFY_100
sleep 4
ml traffic --run-dir $RUN --new 60 --sticky 200 --tag verify | field 'd["assigned_arm"], d["served_arm"]'
sleep 3; tick verify                                                          # PASS → PROMOTION_PENDING_APPROVAL
tick pending                                                                  # AWAITING_APPROVAL (owner only)
```

What to check: `assignment_changes` stays `{}` for every stage change and across the restart; at VERIFY_100 every
new user is assigned `candidate` while sticky control users stay on control; the lease-expired execute reports
`INTERRUPTED` and the reconcile resolves it from the live readback, never by retrying.

## 7. D + E — Safety fault and rollback

```bash
ml fault candidate-wrong-version --run-dir $RUN >/dev/null; sleep 2    # the candidate answers as version 3
ml traffic --run-dir $RUN --new 40 --sticky 20 --tag wrong-version | field 'd["served_arm"], d["fallback"], d["failed"]'
sleep 4; tick wrong-version                     # FAIL attribution:VERSION_MISMATCH + fallback → ROLLBACK proposed
act rollback                                     # → ROLLED_BACK (baseline single-model runtime, new stamp)
ml readback --run-dir $RUN --experiment $KEY | field 'd["runtime"], d["exposure"]'
ml traffic --run-dir $RUN --new 20 --sticky 200 --tag after-rollback | field 'd["model_version"], d["failed"]'
ab show $KEY | field 'd["state"], d["terminal_reason"], d["exposure"]'                # ROLLED_BACK HARD_FAIL EXPOSED
# the rollback kept the audit trail: every assignment key and the counter still exist, none has a TTL
docker exec ewallet-ab3-redis redis-cli -n 1 --scan --pattern "ewallet:ab:$KEY:unit:*" | wc -l
docker exec ewallet-ab3-redis redis-cli -n 1 ttl "ewallet:ab:$KEY:candidate_requests"   # -1
```

After a rollback the durable `candidate_requests` keeps its value and exposure stays `EXPOSED`: a rolled-back
candidate is removed by an owner action, never by `CLEANUP` (AB-2 rule).

## 7a. PROMOTE and RESTORE (owner-requested), on two more experiments

`to_pending` takes a new experiment of the same arms to PROMOTION_PENDING_APPROVAL. It reuses the first
experiment's offline artifact bytes, which bind the same arm identities and dataset. Then:
- r2 shows an unapproved execution refused, a digest mismatch NOT_APPLIED, an UNKNOWN promotion reconciled to
  PROMOTED_AND_VERIFIED, and the owner RESTORE;
- r3 shows a real registry write failure: a partial promotion → FAILED_APPLIED → ROLLBACK → ROLLED_BACK.

```bash
record_artifact() {   # $1 experiment key, $2 artifact file
$TP - "$2" "$1" <<'PY'
import hashlib, os, sys
from ops.abtest import cli, store
path = sys.argv[1]
store.record_artifact(cli.connect("controller", os.environ), sys.argv[2], kind="offline_eval", uri="file://" + path,
                      sha256=hashlib.sha256(open(path, "rb").read()).hexdigest(), produced_by="runbook-reuse",
                      detail={"name": "labelled_eval", "reused_from": "ab3-ml-fraud.r1"})
PY
}
to_pending() {   # $1 experiment id, $2 salt
  KEY=$1.r1
  ml policy --registry $EV/registry.json --numbers $EV/rehearsal-only-numbers.json --experiment-id $1 --salt $2 \
    --created-by local-rehearsal --out $RUN/policy-$1.json >/dev/null
  ab register $RUN/policy-$1.json >/dev/null; ab approve-policy $KEY --by owner-local --ref $1 >/dev/null
  ml readback --run-dir $RUN --experiment $KEY --runtime-only > $RUN/baseline-$1.json
  ab baseline $KEY $RUN/baseline-$1.json >/dev/null
  ml rollback-drill $KEY --run-dir $RUN | field 'd["rollback_drill"]'
  cp $RUN/offline/ab3-ml-fraud.r1/labelled_eval.json $RUN/$1-labelled_eval.json
  record_artifact $KEY $RUN/$1-labelled_eval.json; sleep 2; tick $1-offline
  act $1-prepare; sleep 4; ml traffic --run-dir $RUN --new 60 --tag $1-prepared >/dev/null
  ml probe --run-dir $RUN --count 12 >/dev/null; tick $1-prepared
  act $1-canary; sleep 4; ml traffic --run-dir $RUN --new 500 --sticky 30 --tag $1-canary >/dev/null; sleep 3; tick $1-canary
  act $1-ab50; sleep 4; ml traffic --run-dir $RUN --new 120 --sticky 120 --tag $1-ab50 >/dev/null; sleep 3; tick $1-ab50
  act $1-verify; sleep 4; ml traffic --run-dir $RUN --new 60 --sticky 150 --tag $1-verify >/dev/null; sleep 3
  tick $1-verify                                                    # → PROMOTION_PENDING_APPROVAL
}
alias_now() { $SP -m ops.experiments.ml_ab_alias_local --tracking-uri sqlite:///$EV/mlflow/mlflow.db get --alias champion; }
promote_request() { ml propose $KEY --run-dir $RUN --kind PROMOTE | field 'd["proposed"]'; }

to_pending ab3-ml-promote ab3-promote
A=$(promote_request)
if ml execute $A --run-dir $RUN 2>$RUN/promote-unapproved.err; then exit 1; fi     # refused: not approved
cat $RUN/promote-unapproved.err
ab approve-action $A --by owner-local --ref promote-digest >/dev/null
ml fault candidate-wrong-version --run-dir $RUN >/dev/null                 # the candidate slot serves another model
ml execute $A --run-dir $RUN | field 'd["execution"]'; tick promote-digest  # verify fails before any mutation
ab show $KEY | field 'd["state"], d["last_decision"]'                       # still PROMOTION_PENDING_APPROVAL
grep -h refused_candidate_identity $RUN/runtime/journal/*.jsonl | wc -l     # journal: refused, nothing mutated
ml fault candidate-restore --run-dir $RUN >/dev/null
A=$(promote_request); ab approve-action $A --by owner-local --ref promote >/dev/null
ml execute $A --run-dir $RUN --lease 2 | field 'd["execution"]'            # INTERRUPTED: outcome unknown
tick promote-lease-expired                                                 # RECONCILE_REQUIRED
ml reconcile $A --run-dir $RUN | field 'd["state"], d["outcome"]'           # PROMOTED_AND_VERIFIED VERIFIED
ml readback --run-dir $RUN --experiment $KEY | field 'd["runtime"]["versions"], d["served_version_probe"], d["runtime"]["champion"]["mlflow_version"]'
alias_now                                                                  # champion → 2
R=$(ml propose $KEY --run-dir $RUN --kind RESTORE | field 'd["proposed"]')
ab approve-action $R --by owner-local --ref restore >/dev/null
ml execute $R --run-dir $RUN | field 'd["execution"]'; tick restore
ab show $KEY | field 'd["state"]'                                          # RESTORED_AFTER_ACCEPTANCE
alias_now                                                                  # champion → 1

to_pending ab3-ml-partial ab3-partial
A=$(promote_request); ab approve-action $A --by owner-local --ref partial >/dev/null
ml fault mlflow-readonly --run-dir $RUN >/dev/null                         # the registry cannot be written
ml execute $A --run-dir $RUN | field 'd["execution"]'
grep -h '"alias_failed"' $RUN/runtime/journal/*.jsonl | wc -l               # journal: runtime switched, alias not
tick partial-finalize                                                      # FAILED_APPLIED → ROLLBACK_PENDING
ml fault mlflow-writable --run-dir $RUN >/dev/null
tick partial-rollback-proposal                                             # ROLLBACK proposed
act partial-rollback                                                       # → ROLLED_BACK
ml readback --run-dir $RUN --experiment $KEY | field 'd["runtime"]["versions"], d["served_version_probe"]'
alias_now                                                                  # champion → 1
```

## 8. Offline negatives: no evidence, tampered evidence

```bash
NEG=ab3-ml-negative.r1
ml policy --registry $EV/registry.json --numbers $EV/rehearsal-only-numbers.json --experiment-id ab3-ml-negative \
  --salt ab3-negative --created-by local-rehearsal --out $RUN/policy-negative.json >/dev/null
ab register $RUN/policy-negative.json >/dev/null; ab approve-policy $NEG --by owner-local --ref negative >/dev/null
sleep 2; KEY=$NEG tick negative-no-artifact                                      # HOLD MISSING_ARTIFACT (INCONCLUSIVE)
cp $RUN/offline/ab3-ml-fraud.r1/labelled_eval.json $RUN/negative-labelled_eval.json
$TP - $RUN/negative-labelled_eval.json $NEG <<'PY'
import hashlib, os, sys
from ops.abtest import cli, store
path = sys.argv[1]
store.record_artifact(cli.connect("controller", os.environ), sys.argv[2], kind="offline_eval", uri="file://" + path,
                      sha256=hashlib.sha256(open(path, "rb").read()).hexdigest(), produced_by="runbook-negative",
                      detail={"name": "labelled_eval"})
PY
sed -i 's/"rows": 5565/"rows": 5566/' $RUN/negative-labelled_eval.json             # bytes change after recording
KEY=$NEG tick negative-tampered                                    # FAIL ARTIFACT_INTEGRITY_MISMATCH → REJECTED
```

## 9. Teardown and evidence

```bash
ml stack-down --run-dir $RUN | field 'd["stack"], d["containers_removed"]'
scripts/ab/pg_local.sh down
docker ps -a --filter label=ewallet.io/ab3=disposable -q | wc -l                  # 0
rm -f ~/.local/state/ewallet-ab2/ab3.roles.env                                   # its database is gone
ls $RUN/traffic $RUN/logs; echo "evidence: $EV"
```

## 9a. Verification suites (run when no rehearsal is active)

```text
scripts/ab/pg_local.sh test                                   # tests/abtest on PostgreSQL 17 (PromQL tests skip)
docker run -d --rm --name ewallet-ab3-redis-test --label ewallet.io/ab3=disposable \
  -p 127.0.0.1:16399:6379 redis:7.4.2-alpine redis-server --save "" --appendonly no
EWALLET_TEST_AB_REDIS_URL=redis://127.0.0.1:16399/1 ai_platform/inference/.venv/bin/python -m pytest -q tests/inference
EWALLET_TEST_PROMQL_DOCKER=1 $TP -m pytest -q tests/abtest/test_ml_promql.py   # real Prometheus, backfilled fixture
docker rm -f ewallet-ab3-redis-test
```

`test_ab_redis_real.py`: concurrent first assignments (8 connections, conflicting plans) store one arm and one
creator; two "replicas" on 90/10 and 50/50 agree for the same user at the same time; assignments survive new
processes and 90/10 → 50/50 → VERIFY_100; rollback serves control and keeps every key (no TTL); a lost counter
reads back unknown; an unreachable Redis never reaches the candidate. `test_ml_promql.py`: two replicas and a
counter reset sum to the true count (±extrapolation); a series without a zero sample **loses its first value**
(an undercount — zero-initialised series reduce, but do not remove, restart loss: increments after the last
scrape before a crash are lost too); a stale `cohort="unknown"` series from before the window is ignored, one
inside the window HOLDs; p95 falls in the true sub-second bucket.

Do not run `scripts/ab/pg_local.sh test` while a rehearsal is running: the tests give the cluster-wide `ab_*`
roles new passwords, which logs the rehearsal out.

Evidence (outside Git): `$EV/models`, `$EV/mlflow`, `$EV/registry.json`, `$RUN/offline/*/labelled_eval.json`,
`$RUN/drills/*`, `$RUN/traffic/*.jsonl|summary.json`, `$RUN/execute-*.json`, `$RUN/tick-*.json`, `$RUN/logs/*`.

## 10. Not proven by this rehearsal

GKE (KServe InferenceService, ConfigMap + `rollout restart`, NetworkPolicy, Prometheus Operator scrape), more than
one real Fraud API pod (concurrency is shown against one real Redis with several connections, not pods), the
served KServe artifact identity (readback reports the Fraud API *configuration*; KServe 0.16 reports no
version in metadata, so only per-response `model_version` is enforced — the predictor image digest must be read
from the InferenceService on GKE), Redis persistence across a Redis restart (the local Redis is tmpfs), owner
identity for approvals, the owner's real gate numbers, PROMOTE/RESTORE on GKE (production MLflow alias, KServe
champion, the AB-6 executor, Lease and journal on the cluster), a production sticky-assignment store, and online
model quality (traffic uses fixture features).
