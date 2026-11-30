# AB-3 — GKE rehearsal readiness runbook (prepared, not run)

Status: **GKE_NOT_RUN.** The procedure for the first real GKE rehearsal of the fraud-detector A/B, once the
owner approves the wake, the images, the Redis placement, the gate numbers and the AB-6 executor. It reuses the
local procedure ([AB3_ML_AB_RUNBOOK.md](AB3_ML_AB_RUNBOOK.md)) and its tooling. Every command is labelled:

| Label | Meaning |
|---|---|
| `LOCAL_EXECUTED` | run in the local rehearsal exactly like this |
| `LOCAL_SIMULATED` | the same logic was run locally against a local stand-in (processes, sqlite MLflow) |
| `STATIC_VALIDATED` | rendered or parsed offline, never applied |
| `GKE_NOT_RUN` | needs the cluster; never run |
| `OWNER_APPROVAL_REQUIRED` | must not run without the owner's explicit approval |

## 0. Inputs, fixed before anything starts

| Input | Value / source | Label |
|---|---|---|
| Source SHA | the AB-3 commit the images are built from (`git rev-parse HEAD`) | `OWNER_APPROVAL_REQUIRED` (commit) |
| Dataset | `training-20261031-151638-ml2`, manifest sha256 `bb311b82…5fa0e` | `LOCAL_EXECUTED` (verified) |
| v1 | MLflow `fraud-detector` v1, run `fd639926…`, image `fraud-detector-predictor@sha256:cba90c22…` | source evidence |
| v2 | registered in **production** MLflow from the approved run; predictor image built with the model inside, pinned `@sha256` | `OWNER_APPROVAL_REQUIRED` |
| Fraud API image | built from the AB-3 SHA through Jenkins → handoff | `OWNER_APPROVAL_REQUIRED` |
| Gate numbers | the owner's policy file, written before results (calibration proposal: `GATE_POLICY_PROPOSAL.md` in the readiness evidence, outside Git) | `OWNER_APPROVAL_REQUIRED` |
| Champion alias | which production alias defines the champion (today `candidate → v1`, no `champion`) | `OWNER_APPROVAL_REQUIRED` |

## 1. Static preparation (no cluster)

```text
PYTHONPATH=$PWD ai_platform/inference/.venv/bin/python scripts/ab/gke_static_check.py \
  --policy <approved policy.json> --digests <digests.json> --out <evidence>/static      # STATIC_VALIDATED
helm template obs infra/helm/llm-agent-platform -f infra/helm/llm-agent-platform/values-gke-cpu.yaml \
  --set observabilityStack.mlPlatform.podDiscovery.enabled=true ... --show-only templates/observability-stack.yaml
                                                       # STATIC_VALIDATED (job fraud-api-pods, kubernetes-cadvisor)
```

`static-check.json` must be `deployable: true` (status `STATIC_VALIDATED`). `STATIC_VALIDATED_NOT_DEPLOYABLE` means a placeholder digest: never release from it.

## 2. Wake and cluster preflight

```text
python ops/gcp/cloud_lab.py status                                          # GKE_NOT_RUN
python ops/gcp/cloud_lab.py plan-wake --mode experiment --profile ab3-ml \
  --manifest <recovery-manifest>                                            # GKE_NOT_RUN (profile = proposal)
python ops/gcp/cloud_lab.py wake-experiment --profile ab3-ml --manifest <…> --nodes 3   # OWNER_APPROVAL_REQUIRED
kubectl --context <approved> auth whoami                                    # GKE_NOT_RUN (deploy_identity principal)
kubectl --context <approved> -n fraud-serving get isvc fraud-detector -o jsonpath='{.status.conditions}'  # GKE_NOT_RUN
kubectl --context <approved> -n fraud-serving get pod -l serving.kserve.io/inferenceservice=fraud-detector \
  -o jsonpath='{..imageID}'                       # GKE_NOT_RUN: must equal the policy control image_digest
```

## 3. Redis preflight (option A: Feast online DB, prefix `ewallet:ab:`)

```text
kubectl --context <approved> -n feature-store port-forward statefulset/redis 16379:6379     # OWNER_APPROVAL_REQUIRED
EWALLET_AB_ASSIGNMENT_REDIS_URL=feast-online EWALLET_REDIS_CONNECTION_STRING='127.0.0.1:16379,password=…' \
  python scripts/ab/redis_ab_prefix.py preflight --experiment <key> --projected-units 5000
                                          # LOCAL_EXECUTED against a local Redis; GKE_NOT_RUN (exit 0 required)
```

## 4. PostgreSQL (AB-2 state) and MLflow

```text
scripts/ab/pg_local.sh up                                                   # LOCAL_EXECUTED (workstation, loopback)
python -m ops.abtest.ml_local db-init --admin-env … --database ab3_gke --out …   # LOCAL_EXECUTED
kubectl … -n ml-platform port-forward svc/mlflow 15000:5000                 # GKE_NOT_RUN
# production alias / version reads use the MLflow client against 127.0.0.1:15000 (read-only until PROMOTE)
python -m ops.abtest.cli register <policy> ; approve-policy <key> --by <owner>   # LOCAL_EXECUTED; owner identity: OWNER_APPROVAL_REQUIRED
```

## 5. Monitoring

```text
helm upgrade … --set observabilityStack.mlPlatform.podDiscovery.enabled=true    # OWNER_APPROVAL_REQUIRED
helm upgrade … ewallet-serving --set metricsDiscovery.enabled=true              # OWNER_APPROVAL_REQUIRED
kubectl … -n ewallet-agents port-forward svc/prometheus 19090:9090          # GKE_NOT_RUN
# controller reader: ml_queries(fraud_api_job="fraud-api-pods", cpu="cadvisor")   # LOCAL_EXECUTED (backfilled TSDB)
```

Check: every `fraud_ab_*` series of the AB-3 experiment exists at 0 after PREPARE (zero-initialised), is
scraped by `fraud-api-pods` only, and the cAdvisor CPU series carry the predictor pod names.

## 6. Baseline, drill, offline

| Step | Command (local form) | Label |
|---|---|---|
| Baseline snapshot | readback of the live runtime (routing + champion) → `cli baseline` | `LOCAL_EXECUTED`; GKE readback = AB-6 |
| Rollback drill | `ml_local rollback-drill` equivalent through AB-6 | `LOCAL_EXECUTED`; GKE_NOT_RUN |
| Offline | `ml_local offline` against port-forwarded v1/v2 predictors, on the **owner's locked evaluation set** | `LOCAL_EXECUTED`; GKE_NOT_RUN |

## 7. Controller stages (each mutation by the AB-6 executor, each approval by the owner)

```text
tick → PREPARE proposed → approve-action (owner) → AB-6 execute → tick (finalize)       # LOCAL_EXECUTED with ml_local;
PREPARED window (probes) → tick → SET_WEIGHTS CANARY_10 → … AB_50 → … VERIFY_100        #   GKE: GKE_NOT_RUN,
→ PROMOTION_PENDING_APPROVAL                                                            #   OWNER_APPROVAL_REQUIRED per action
```

Traffic on GKE: the operator's driver (`ml_local traffic` form) against a port-forwarded Fraud API, with entities
that exist in the online store window (2026-05-31 22:00–24:00).

## 8. PROMOTE, RESTORE, rollback, reconciliation

| Step | Label |
|---|---|
| `propose --kind PROMOTE` (owner request) → owner approval → AB-6: verify v2 imageID and MLflow version/run/dataset = approved → Fraud API to the v2 Service + stamp → move the production champion alias last → readback → FINALIZE | `LOCAL_SIMULATED` (sqlite alias, local processes); `OWNER_APPROVAL_REQUIRED`; GKE_NOT_RUN |
| RESTORE (owner) | `LOCAL_SIMULATED`; GKE_NOT_RUN |
| ROLLBACK after any FAIL (controller-proposed, approved) | `LOCAL_EXECUTED`; GKE_NOT_RUN |
| UNKNOWN → `reconcile` from a read-only readback, never a retry | `LOCAL_EXECUTED`; GKE_NOT_RUN |

## 9. Cleanup and sleep

```text
python -m ops.abtest.cli show <key> > show.json                             # LOCAL_EXECUTED
python scripts/ab/redis_ab_prefix.py archive --experiment <key> --out <evidence>/redis-archive.json   # LOCAL_EXECUTED
python scripts/ab/redis_ab_prefix.py cleanup --experiment <key> --archive … --show show.json \
  --not-before <owner retention date>                    # LOCAL_EXECUTED; GKE: OWNER_APPROVAL_REQUIRED
kubectl … delete isvc fraud-detector-v2 (only via an approved CLEANUP/owner action)    # OWNER_APPROVAL_REQUIRED
python ops/gcp/cloud_lab.py sleep … ; python ops/gcp/cloud_lab.py verify --expect sleep   # OWNER_APPROVAL_REQUIRED
python ops/gcp/cloud_lab.py cost-status                                     # GKE_NOT_RUN (actual billing)
```

## 10. Evidence to collect

- Readbacks, ticks, the journal and the AB-2 `show` output.
- Prometheus query results with timestamps (JSON from `/api/v1/query`).
- `kubectl get -o yaml` of the ConfigMap, Deployment and isvc before and after, and pod imageIDs.
- The MLflow alias before and after.
- The Redis preflight, archive and cleanup JSON.
- The Cloud Lab wake and sleep manifests, and cost-status.

No formal screenshots are needed. Nothing above is VERIFIED on GKE until it has been run there.
