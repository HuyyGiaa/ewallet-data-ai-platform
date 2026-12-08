# ML-R1 runbook: canonical training, serving promotion, monitoring

Owner commands for the ML-R1 lifecycle. Design and results:
[ML_PIPELINE_SERVING.md](../../edai2/mlops/ML_PIPELINE_SERVING.md).

Conventions: run from the repository root; `uv` is
`~/miniconda3/envs/fintech/bin/uv`; every GKE command uses the DNS-endpoint
kubeconfig `~/.cache/ewallet-fs-cloud/kubeconfig` and the context
`gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev`.
Evidence goes to `~/ewallet-evidence/ml-r1/<campaign>/`.

```bash
export B=gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data
export AR=asia-southeast1-docker.pkg.dev/ewallet-data-ai-platform-hg26/ewallet-platform
export GSA=ewallet-training@ewallet-data-ai-platform-hg26.iam.gserviceaccount.com
export KUBE_CONTEXT=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
export KUBECONFIG=~/.cache/ewallet-fs-cloud/kubeconfig
```

## 1. Local acceptance (no cloud)

```bash
# Locked environments
for p in ai_platform/ml ai_platform/ml/pipelines ai_platform/ml/feast_prep ai_platform/serving ai_platform/inference; do
  (cd $p && uv sync --locked); done
(cd ai_platform/ml/pipelines && uv sync --locked --group local)   # docker SDK for kfp.local

# Focused tests (one environment each)
PYTHONPATH=. ai_platform/ml/feast_prep/.venv/bin/python -m unittest tests.unit.test_ml_r1_canonical_prep
PYTHONPATH=. ai_platform/ml/.venv/bin/python -m unittest tests.unit.test_ml_monitoring \
  tests.unit.test_kfp_runtime_contract tests.test_mlflow_tracking
PYTHONPATH=. ai_platform/ml/pipelines/.venv/bin/python -m unittest tests.unit.test_kfp_canonical_contract
python3 -m unittest tests.unit.test_serve_model_script

# Fixture, images, local MLflow, full pipeline through kfp.local
W=/tmp/ml-r1; mkdir -p $W/kfp-root
PYTHONPATH=. ai_platform/ml/feast_prep/.venv/bin/python tests/ml_r1_fixture.py $W/kfp-root/lake 300000
docker build -f infra/kubernetes/kfp/image/Dockerfile.feast -t ml-r1/feast-prep:local .
docker build -f infra/kubernetes/kfp/image/Dockerfile -t ml-r1/f9-runtime:local .
ai_platform/ml/.venv/bin/mlflow server --host 127.0.0.1 --port 5055 \
  --backend-store-uri sqlite:///$W/mlflow.db --artifacts-destination $W/artifacts --serve-artifacts &
F9_RUNTIME_IMAGE=ml-r1/f9-runtime:local F9_FEAST_IMAGE=ml-r1/feast-prep:local F9_MOUNT_CANONICAL_DATA=false \
PYTHONPATH=. ai_platform/ml/pipelines/.venv/bin/python ops/mlops/run_local_pipeline.py \
  --data-root $W/kfp-root/lake --pipeline-root $W/kfp-root --mlflow-tracking-uri http://127.0.0.1:5055
```

## 2. GCP campaign (only after owner approval)

### 2.1 Images and compiled pipeline

```bash
SHA=$(git rev-parse --short=12 HEAD)
docker build -f infra/kubernetes/kfp/image/Dockerfile.feast -t $AR/f9-feast-prep:ml-r1-$SHA .
docker build -f infra/kubernetes/kfp/image/Dockerfile -t $AR/f9-kfp-runtime:ml-r1-$SHA .
docker push $AR/f9-feast-prep:ml-r1-$SHA && docker push $AR/f9-kfp-runtime:ml-r1-$SHA
export F9_FEAST_IMAGE=$AR/f9-feast-prep@$(gcloud artifacts docker images describe $AR/f9-feast-prep:ml-r1-$SHA --format='value(image_summary.digest)')
export F9_RUNTIME_IMAGE=$AR/f9-kfp-runtime@$(gcloud artifacts docker images describe $AR/f9-kfp-runtime:ml-r1-$SHA --format='value(image_summary.digest)')
uv run --locked --project ai_platform/ml/pipelines python -m ai_platform.ml.pipelines.compile_pipeline \
  --runtime-image "$F9_RUNTIME_IMAGE" --feast-image "$F9_FEAST_IMAGE" \
  --output ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml
sha256sum ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml
# Pin: versions.env (F9_RUNTIME_IMAGE, F9_FEAST_IMAGE, KFP_PIPELINE_SHA256), scripts/mlops/lib/common.sh
# (EXPECTED_F9_RUNTIME_IMAGE, EXPECTED_F9_FEAST_IMAGE), compiled/README.md and the
# CANONICAL_GENERATED_IMAGE / CANONICAL_FEAST_IMAGE in tests/unit/test_kfp_canonical_contract.py.
# Skip 2.1 entirely when the pinned digests in versions.env are reused (the accepted 2026-12-05 run did).
```

### 2.2 IAM: three managed folders, the identity KFP pods use

KFP pods run as `kubeflow/pipeline-runner`, annotated with `$GSA`, so GCS sees
`$GSA`. Read-only, three prefixes, nothing at bucket or project level.

```bash
gcloud storage managed-folders create $B/lakehouse-v2/silver/transactions/
gcloud storage managed-folders create $B/lakehouse-v2/silver/fraud_labels/
for f in features silver/transactions silver/fraud_labels; do
  gcloud storage managed-folders add-iam-policy-binding $B/lakehouse-v2/$f/ \
    --member=serviceAccount:$GSA --role=roles/storage.objectViewer; done
# Rollback: the same loop with remove-iam-policy-binding.
```

### 2.3 Wake and apply

```bash
# Resize the existing pool (not wake-minimal, which scales other Deployments to 0)
gcloud container clusters resize ewallet-dev --node-pool cpu-pool --num-nodes 5 \
  --zone asia-southeast1-b --project ewallet-data-ai-platform-hg26 --quiet
kubectl --context $KUBE_CONTEXT apply -f infra/kubernetes/kfp/canonical-data.yaml
kubectl --context $KUBE_CONTEXT apply -f infra/kubernetes/kfp/mlflow-from-kfp-network-policy.yaml
# KFP's own pods (persistence agent, run drivers) must reach the KFP API: the agents'
# otel ingress policy otherwise blocks them (found in the 2026-12-05 campaign).
kubectl --context $KUBE_CONTEXT apply -f infra/kubernetes/kfp/kfp-components-to-api-network-policy.yaml
```

### 2.4 G-1: KFP on canonical data, MLflow `latest`

```bash
kubectl --context $KUBE_CONTEXT -n kubeflow port-forward svc/ml-pipeline-ui 8888:80 &
PYTHONPATH=. ai_platform/ml/pipelines/.venv/bin/python ops/mlops/submit_f9_run.py \
  --package ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml \
  --expected-package-sha256 <compiled sha256> --run-name ml-r1-g1-$SHA \
  --evidence ~/ewallet-evidence/ml-r1/<campaign>/g1/run.json \
  --param mlflow_tracking_uri=http://mlflow.ml-platform.svc.cluster.local:5000 \
  --param runtime_image=$F9_RUNTIME_IMAGE --param git_commit_sha=$(git rev-parse HEAD)
```

Check in MLflow: new `fraud-detector` version (= `models:/fraud-detector/latest`),
its tags, `reports/evaluation_gate.json`, `monitoring/baseline.json`;
`challenger` only if the gate passed; `production` unchanged.

### 2.5 G-2: bake, deploy to the acceptance slot, infer, roll back

```bash
kubectl --context $KUBE_CONTEXT -n ml-platform port-forward svc/mlflow 5000:5000 &
PYTHONPATH=. ai_platform/ml/.venv/bin/python ops/mlops/bake_serving_image.py \
  --tracking-uri http://127.0.0.1:5000 --model-name fraud-detector --version <G-1 version> \
  --image-repository $AR/fraud-detector-predictor --git-sha $(git rev-parse HEAD) \
  --context-dir /tmp/ml-r1-bake --evidence ~/ewallet-evidence/ml-r1/<campaign>/g2/bake.json --execute
export PATH=~/miniconda3/envs/fintech/bin:$PATH   # serve_model.sh predict calls uv
scripts/mlops/serve_model.sh plan $AR/fraud-detector-predictor@sha256:<digest> <version>
SERVE_APPROVED=yes scripts/mlops/serve_model.sh deploy $AR/fraud-detector-predictor@sha256:<digest> <version>
gcloud storage cp <G-1 training_set artifact>/split=test/part-00000.parquet /tmp/ml-r1-test.parquet
SERVE_APPROVED=yes scripts/mlops/serve_model.sh predict <version> /tmp/ml-r1-test.parquet
SERVE_APPROVED=yes scripts/mlops/serve_model.sh rollback     # restores the remembered state
SERVE_APPROVED=yes scripts/mlops/serve_model.sh status
```

### 2.6 B3: online parity (isolated Redis database)

```bash
kubectl --context $KUBE_CONTEXT -n ml-platform get secret feast-online-redis -o json | python3 -c '
import json, sys; s = json.load(sys.stdin)
print(json.dumps({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
  "metadata": {"name": "ml-r1-parity-redis", "namespace": "kubeflow"},
  "data": {"connection_string": s["data"]["connection_string"]}}))' | kubectl --context $KUBE_CONTEXT apply -f -
F9_FEAST_IMAGE=$F9_FEAST_IMAGE PARITY_REDIS_DB=13 PARITY_START=2026-05-31T23:00:00Z PARITY_END=2026-05-31T23:59:59Z \
  envsubst '${F9_FEAST_IMAGE} ${PARITY_REDIS_DB} ${PARITY_START} ${PARITY_END}' \
  < infra/kubernetes/kfp/online-parity-job.yaml.tmpl | kubectl --context $KUBE_CONTEXT apply -f -
kubectl --context $KUBE_CONTEXT -n kubeflow wait --for=condition=complete job/ml-r1-online-parity --timeout=1800s
kubectl --context $KUBE_CONTEXT -n kubeflow logs job/ml-r1-online-parity > ~/ewallet-evidence/ml-r1/<campaign>/b3/parity.log
```

### 2.7 G-3: monitoring → retraining (local Airflow, GKE KFP and MLflow)

Canonical data on the laptop: gcsfuse 4.0.0 (release .deb, sha256
`6745fb8d09466d7f091a60f3482fb2481de139bc3655dd11a39b628fd37e6256`), user ADC,
read-only: `gcsfuse -o ro --implicit-dirs --only-dir lakehouse-v2 <bucket> ~/mnt/ewallet-canonical`.
Without gcsfuse, a read-only local copy of the three prefixes (about 6 GB, `gcloud storage cp -r`,
then `chmod -R a-w`) reads the same data; delete it after the campaign.

```bash
export AIRFLOW_HOME=/tmp/ml-r1-airflow AIRFLOW__CORE__DAGS_FOLDER=/tmp/ml-r1-dags AIRFLOW__CORE__LOAD_EXAMPLES=false
export AIRFLOW_VAR_EWALLET_UV=~/miniconda3/envs/fintech/bin/uv
mkdir -p $AIRFLOW__CORE__DAGS_FOLDER && ln -sf $PWD/data_platform/orchestration/airflow/dags/model_monitoring.py $AIRFLOW__CORE__DAGS_FOLDER/
~/miniconda3/envs/airflow/bin/airflow db migrate
M=~/mnt/ewallet-canonical
CONF='{"features_root":"'$M'/features","transactions_root":"'$M'/silver/transactions",
 "labels_root":"'$M'/silver/fraud_labels","mlflow_tracking_uri":"http://127.0.0.1:5000",
 "kfp_host":"http://127.0.0.1:8888","kfp_package":"'$PWD'/ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml",
 "kfp_package_sha256":"<compiled sha256>","pipeline_runtime_image":"'$F9_RUNTIME_IMAGE'",
 "git_sha":"'$(git rev-parse HEAD)'","output_dir":"'$HOME'/ewallet-evidence/ml-r1/<campaign>/g3",
 "model_version":"<exact deployed version>","label_as_of":"<cut-off, not before window_end>",
 "deployed_identity_path":"<model_identity.json of the serving image or bake.json>",
 "retrain_validation_start":"<before test_start>","retrain_test_start":"<before label_as_of - 7 d>"'
# Test-period window: device_age_seconds PSI ~0.77 is reported as excluded_breach, not decisive (P3 M3)
~/miniconda3/envs/airflow/bin/airflow dags test model_monitoring --conf "$CONF,\"synthetic_amount_factor\":1.0}"
# Synthetic shift: BREACH is reported, retrain_blockers = [SYNTHETIC_SHIFT], trigger_retraining skipped
~/miniconda3/envs/airflow/bin/airflow dags test model_monitoring --conf "$CONF,\"synthetic_amount_factor\":3.0}"
```

Since P3 M3 (2026-12-07) the DAG needs `model_version` (no alias, no `latest`) and
`label_as_of`; without `deployed_identity_path` it fails closed unless
`require_deployed_identity` is false (local checks only). A version without
`monitoring/baseline.json` (production v1) is `BLOCKED: BASELINE_MISSING`.
Retraining is recommended only for a decisive BREACH with enough matured labels,
real data and split boundaries before maturity. Windows are reused only for the same
request and Delta versions, and the KFP run name carries a hash of every parameter.
The 2026-12-05 g3 windows have no `purpose` and are refused (`WINDOW_NOT_MONITORING`).

### 2.8 Cleanup and sleep

```bash
SERVE_APPROVED=yes scripts/mlops/serve_model.sh remove
kubectl --context $KUBE_CONTEXT -n kubeflow delete job ml-r1-online-parity secret ml-r1-parity-redis --ignore-not-found
kubectl --context $KUBE_CONTEXT -n feature-store delete networkpolicy redis-clients-ml-r1-parity --ignore-not-found
fusermount -u ~/mnt/ewallet-canonical    # or delete the read-only local copy
pgrep -a kubectl | grep port-forward     # stop leftover forwards by PID
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py plan-sleep      # must report SAFE_TO_SLEEP
CLOUD_LAB_APPROVED=yes ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py sleep --execute --confirm-cluster ewallet-dev
# verify needs --manifest; without a recorded manifest use status + cost-status (expect pool_vms [] and 0 nodes)
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py status
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py cost-status
```

The canonical PVs use `persistentVolumeReclaimPolicy: Retain` and read-only
mounts; canonical GCS data is never written or deleted. The PV/PVC objects and
the MLflow NetworkPolicy may stay for the next retraining run.

## 3. Evidence re-capture

Labels used from here on: `READ_ONLY`, `LOCAL`, `GCP_COST`, `K8S_MUTATION`,
`DATA_WRITE`, `OWNER_APPROVAL_REQUIRED`. Step states: `ACCEPTED` (ran on GKE and was
accepted), `READY_TO_RUN` (commands exist and were checked against the source),
`IMPLEMENTATION_PENDING` (no final command yet; do not improvise one).

### 3.1 What can be reused without a rerun

The accepted run is in `~/ewallet-evidence/ml-r1/gcp-20261205/` and its report is
`~/ewallet-evidence/ml-r1/integration/ML_R1_GCP_ACCEPTANCE_REPORT.md` (code at
`1dc89151`). Cite it as "ML-R1, 2026-12-05". It stays valid while the pipeline package
sha `172c31d5…`, the two image digests in `versions.env` and the canonical Delta
versions (all 0) are unchanged.

| Evidence | Source | Reuse when |
|---|---|---|
| KFP canonical run `811613b0…` SUCCEEDED, splits, winner | `g1/` | pipeline unchanged |
| MLflow v2 lineage tags, gate PASS vs dummy, `challenger=2` | `g1/`, report §5 | no new registration claimed |
| Slot deploy v2 → infer → rollback to v1 digest | `p5/01..08` | `serve_model.sh` unchanged |
| DB 13 isolated parity 620/0 | `p6/parity.log` | never as production parity |
| Monitoring breach → retrain `82f67ac6` → v3; repeat reused; train window OK | `g3/` | DAG unchanged |

Rerun only the part whose code or data changed. Screenshots of the 2026-12-05 UI were
not taken; the logs above are the evidence. Never present them as a new run.

### 3.2 Re-capture order (only what changed)

| Step | Section | Labels | Screenshot (suggested name) | PASS |
|---|---|---|---|---|
| Wake | 2.3 | `GCP_COST`, `OWNER_APPROVAL_REQUIRED` | none | 5 nodes Ready |
| KFP run | 2.4 | `K8S_MUTATION`, `DATA_WRITE` (MLflow) | `mlr1_01_kfp_run_graph.png` when all 9 steps are green | run SUCCEEDED |
| MLflow | 2.4 | `READ_ONLY` | `mlr1_02_mlflow_version_tags.png`, `mlr1_03_mlflow_aliases.png` | new version, `challenger` only on gate PASS, no `production` |
| Slot + rollback | 2.5 | `K8S_MUTATION`, `OWNER_APPROVAL_REQUIRED` | `mlr1_04_slot_ready.png`, `mlr1_05_predict_version.png`, `mlr1_06_rollback_version.png` | returned `model_version` equals the deployed one |
| Monitoring | 2.7 | `LOCAL` + `K8S_MUTATION` (KFP) | `mlr1_07_airflow_monitoring_grid.png`, `mlr1_08_kfp_retrain_run.png` | breach → one run; repeat reused; OK window skipped |
| Cleanup + sleep | 2.8 | `K8S_MUTATION`, `GCP_COST` | none | 0 nodes, no slot or Job left |

Evidence goes to `~/ewallet-evidence/ml-r1/<campaign>/`, then the owner copies the chosen
screenshots to `docs/evidence/edai2/screenshots/mlops/` (the folder holding the
historical `01_kfp_runs.png` … `08_mlflow_model_version_1.png`, which stay unchanged).

## 4. Production integration (Data → ML)

ML-R1 proved the lifecycle on the acceptance slot and an isolated Redis database. The
production path below is not yet integrated. Do not reuse ML-R1 results as evidence for it.

| Item | State | What exists today |
|---|---|---|
| Fraud API → canonical Redis → KServe | Feature lookup `ACCEPTED` on GKE DB 0 (P1 2026-12-05); KServe predict P3 | ML-R1 found none of the 80 sampled canonical entities on DB 0 (report §7). P1 bootstrapped the window 2026-05-31 22:00–24:00 additively (8,689 keys, compare PASS). The official Feature API then returned 31 features at feature time + 30 s and `stale_feature` now. The predict call needs the KServe predictor (P3). Live features need the Flink feature job (bootstrap blocked by sizing) or DP3 → Feature Writer (DP2 label gate blocked); see C_DATA_PLATFORM §0.6. See the [Feature Store runbook §7](FEATURE_STORE_RUNBOOK.md#7-production-online-store-and-fraud-api-integration) P1 final (2026-12-06): the Feature API reads registry `production-v1` and returned the streaming updates of live transactions and the DP3 correction from DB 0 (C_DATA_PLATFORM §0.6). P1 lifecycle accepted with known limitations: the streaming window features of the bootstrap window entities miss 2 events (fix `LOCAL_PASS`, not deployed) |
| Production model readiness | `READY_TO_RUN` (diagnosis only) | Production `fraud-detector` was Ready=False after the 2026-12-05 wake; never investigated |
| Monitoring of the deployed model | `ACCEPTED` (P3 GKE 2026-12-07, section 6.7) | The DAG takes an exact `model_version` and checks it against the bake record of the served image (`DEPLOYED_IDENTITY_MATCHES_REGISTRY` for RF v4) |
| Retraining from new data and labels | `READY_TO_RUN`, `OWNER_APPROVAL_REQUIRED` | Section 2.4 with new `label_as_of`, `validation_start`, `test_start` after a DATA incremental run |
| MLflow model and data lineage | `ACCEPTED` | Tags on every canonical version (report §5) |
| Registration and approval | `ACCEPTED` (registration), `OWNER_APPROVAL_REQUIRED` (approval) | The pipeline never sets `production` |
| Production deployment and readback | `IMPLEMENTATION_PENDING` | `serve_model.sh` deploys only the slot `fraud-detector-v2`; no repository command replaces the production predictor |
| Rollback | `ACCEPTED` for the slot; router rollback to BASELINE `ACCEPTED` with traffic readback (section 6.8); full Fraud API restore `READY_TO_RUN`, `NOT_RUN` | `serve_model.sh rollback`; `ml_ab.sh stage BASELINE`; `ml_ab.sh remove` with `PRE_AB_REVISION` |

### 4.1 Production readiness diagnosis (`READ_ONLY`)

```bash
kubectl --context $KUBE_CONTEXT -n fraud-serving get inferenceservice fraud-detector -o wide
kubectl --context $KUBE_CONTEXT -n fraud-serving describe inferenceservice fraud-detector | tail -30
kubectl --context $KUBE_CONTEXT -n fraud-serving get pods -l serving.kserve.io/inferenceservice=fraud-detector -o wide
kubectl --context $KUBE_CONTEXT -n fraud-serving get events --sort-by=.lastTimestamp | tail -20
```

Record the result before changing anything. A fix is a separate, owner-approved change.

### 4.2 Owner approval of a model (`OWNER_APPROVAL_REQUIRED`, `DATA_WRITE`)

Only the owner sets `production`, after reviewing the version's gate report and lineage
tags. The tracker refuses to set it, so this is a direct MLflow client call:

```bash
kubectl --context $KUBE_CONTEXT -n ml-platform port-forward svc/mlflow 5000:5000 &
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 ai_platform/ml/.venv/bin/python -c '
import sys; from mlflow import MlflowClient
c = MlflowClient(); print("before:", c.get_registered_model("fraud-detector").aliases)
c.set_registered_model_alias("fraud-detector", "production", sys.argv[1])
print("after:", c.get_registered_model("fraud-detector").aliases)' <version>
```

Rollback: the same call with the previous version, or `delete_registered_model_alias`
when there was none. Screenshot: `mlr1_09_mlflow_production_alias.png`. Setting the
alias does not change what KServe serves; serving changes only through a deployment.

## 5. Two-model A/B evidence (Random Forest CONTROL, HGB CANDIDATE)

Design: [ML_AB_DESIGN.md](../../edai2/mlops/ML_AB_DESIGN.md). The router, the split
mechanics and `scripts/experiments/ml_ab.sh` exist. The new experiment compares two
models from the same canonical 5 GB F9 run, with the same PIT dataset, feature contract
and temporal split. The legacy 100 GB v1/v2 arms are historical and must not be used.
Do not assume the candidate wins; record the result either way.

### 5.1 Blockers before any command can be final

| # | Gap | State |
|---|---|---|
| 1 | F9 trains all four candidates but registers only the winner. ML-R1's winner was `random_forest` (v2); `hist_gradient_boosting` has no registered version. Registering a named candidate from the same run needs a change to F9 | `LOCAL_IMPLEMENTED` (P4, 2026-12-07): F9 parameter `ab_pair=true` replaces only the last step with `runtime publish-ab-pair`, which registers both arms from the same run with their own baseline and lineage, no alias. The default run is unchanged. Full pipeline passed through `kfp.local` in both modes. Needs a new runtime image and a re-pinned compiled package (section 2.1). `ACCEPTED` on GKE 2026-12-07: v4 RF + v5 HGB from KFP run `90d5ecb6` (section 6.3) |
| 2 | `configs/experiments/ml-ab/*.json` hard-code legacy versions `1`/`2`, and the control arm points at the production predictor. New split files must name the two new versions and Services | `LOCAL_IMPLEMENTED`: `ml_ab.sh stage <STAGE> <ab_pair.json> <dir>` renders the router config from the pair evidence (`ml_ab_stage render`) and applies it. `ACCEPTED` on GKE for BASELINE and CANARY (section 6.8) |
| 3 | The control must also be served from the canonical model, not production v1. `ml_ab.sh` deploys only one candidate InferenceService | `LOCAL_IMPLEMENTED`: `ml_ab.sh deploy-arm rf|hgb` deploys `fraud-detector-rf` and `fraud-detector-hgb` beside the unchanged production `fraud-detector`. `ACCEPTED` on GKE (section 6.5) |
| 4 | `ml_ab.sh deploy` (C7) and `serve_model.sh` both use the InferenceService name `fraud-detector-v2`. Never run them at the same time. The P4 arms use their own names | rule |
| 5 | Conditional VERIFY100 (controller with gates) is not on `main` | `LOCAL_IMPLEMENTED` as an offline stage decision (`ml_ab_stage decide`); thresholds in `configs/mlops/ml-ab-rf-hgb-stage-policy.json` are `PROPOSED_REQUIRES_OWNER_REVIEW` and never advance a stage until approved. The 2026-12-07 campaign used a campaign-scoped APPROVED copy with identical numbers (section 6.8); the committed file stays PROPOSED. Closure: CANARY and AB both ADVANCE (section 6.11) |
| 6 | The Fraud API path depends on canonical Redis (section 4) | DB 0 bootstrap and feature lookup `ACCEPTED` on GKE (P1); Fraud API → Redis → KServe predict `ACCEPTED` on the canonical registry (closure, section 6.11); limitation: controlled latest-snapshot serving (F08) |

### 5.2 Capture plan, once the blockers are closed

Reuses the P8 flow in [C_C_APPROVAL_PACKAGES.md](C_C_APPROVAL_PACKAGES.md#p8-ml-ab).
Every step is `K8S_MUTATION` and `OWNER_APPROVAL_REQUIRED` unless marked.

| Evidence | Command family (existing) | Screenshot | PASS |
|---|---|---|---|
| Two MLflow versions, same run lineage | MLflow UI (`READ_ONLY`) | `mlab_01_mlflow_two_versions.png` | both carry the same training-set sha256 and split boundaries |
| Two predictors Ready | `kubectl -n fraud-serving get isvc` (`READ_ONLY`) | `mlab_02_two_predictors_ready.png` | both Ready, image digests match the bakes |
| Sticky routing | `ml_ab.sh traffic` | `mlab_03_sticky_routing.png` | no user changed arm across repeats |
| 90/10 canary | `ml_ab.sh split split-90-10`, then `traffic` | `mlab_04_split_90_10.png` | arm shares inside tolerance, 0 failed requests |
| 50/50 A/B | `ml_ab.sh split split-50-50`, then `traffic` | `mlab_05_split_50_50.png` | as above |
| Conditional VERIFY100 | `PENDING_IMPLEMENTATION` | `mlab_06_verify100.png` | only if the gate passes |
| Quality on a fixed labelled set | `python -m ops.experiments.ml_ab_evaluate` (`READ_ONLY`) | `mlab_07_quality.png` | report both arms; no winner assumed |
| Approved promotion | section 4.2 | `mlab_08_promotion.png` | owner decision recorded |
| Rollback and readback | `ml_ab.sh split rollback-100-0`, then `traffic` | `mlab_09_rollback.png` | 0 candidate requests |

Cleanup: `ml_ab.sh remove` (with `PRE_AB_REVISION` from `pre-ab-revision.txt`), then
`ml_ab.sh remove-arm rf` and `remove-arm hgb`. Evidence: `docs/evidence/edai2/ml_ab/gke_<timestamp>/`.
The local 2026-11-06 evidence in that folder stays as the historical local run.

### 5.3 P4 command sequence (RF control, HGB candidate)

```bash
# Verified command lines with real values: section 6.
# Training: one F9 run, both arms (2.4 with the re-pinned package)
... submit_f9_run.py ... --param ab_pair=true --param label_as_of=2026-05-31T23:59:59Z
# -> ab_pair.json: versions, run ids, test metrics of both arms (section 6.4 builds it from the
#    MLflow reports of the two versions)
# Bake each version (2.5 bake_serving_image.py --version <rf> / <hgb>), then
EXP_APPROVED=yes ARM_IMAGE=<rf digest> ARM_MODEL_VERSION=<rf> scripts/experiments/ml_ab.sh deploy-arm rf
EXP_APPROVED=yes ARM_IMAGE=<hgb digest> ARM_MODEL_VERSION=<hgb> scripts/experiments/ml_ab.sh deploy-arm hgb
# Per stage: apply, drive traffic, observe what answered, decide
E=<evidence>; EXP_APPROVED=yes scripts/experiments/ml_ab.sh stage CANARY ab_pair.json $E
EXP_APPROVED=yes scripts/experiments/ml_ab.sh traffic entities.jsonl $E/experiment-CANARY.json $E
uv run --project ai_platform/inference python -m ops.experiments.ml_ab_stage observe --pair ab_pair.json \
  --config $E/experiment-CANARY.json --requests $E/experiment-CANARY/requests.jsonl --output $E/observed-CANARY.json
uv run --project ai_platform/inference python -m ops.experiments.ml_ab_stage decide --stage CANARY \
  --policy configs/mlops/ml-ab-rf-hgb-stage-policy.json --observed $E/observed-CANARY.json
# ADVANCE -> next stage; HOLD -> stay; FAIL -> `stage ROLLBACK` (100/0 RF). Promotion is section 4.2 only.
```

An unapproved policy always returns `HOLD POLICY_NOT_APPROVED`. Quality comes from the
offline test metrics of both arms; routed synthetic traffic only gives health,
attribution and latency.

## 6. P3/P4 integrated lifecycle on GKE (verified 2026-12-07)

Two GKE windows on 2026-12-07: the first campaign (06:43–09:47Z, sections 6.1–6.10) and the ML closure
(10:56–11:42Z, section 6.11, evidence `~/ewallet-evidence/p3-p4/closure-20261207/`).

Every command below ran in the campaign of 2026-12-07 (code `ef0122e6` + pin `1fc3e6cf`) unless it is
marked `NOT_RUN`. Raw evidence: `~/ewallet-evidence/p3-p4/gke-integrated-20261207/` (`E` below), report
`$E/P3_P4_INTEGRATED_GKE_FINAL_REPORT.md`, ledger `$E/LEDGER.md`. Screenshots were not taken; see
[P3_P4_FINAL_EVIDENCE_CHECKLIST.md](P3_P4_FINAL_EVIDENCE_CHECKLIST.md).

| Step | Section | State |
|---|---|---|
| Wake (resize 0→5, Flink not resumed) | 6.1 | PASS |
| Canonical data + Feast registry | 6.2 | PASS (read-only) |
| F9 `ab_pair=true`, MLflow v4 RF / v5 HGB | 6.3 | PASS |
| Predictor images | 6.4 | PASS |
| KServe arms | 6.5 | PASS |
| Fraud API registry repoint | 6.6, 6.11 | BLOCKED in the first campaign; PASS in the closure (IAM granted, cutover verified) |
| Fraud API BASELINE + serving E2E + Delta oracle | 6.6, 6.11 | PASS (closure: on the canonical registry); limitation F08 latest-snapshot |
| Monitoring RF v4 | 6.7 | PASS, RETRAIN_HOLD |
| A/B CANARY | 6.8, 6.11 | first campaign HOLD (354 < 1,000); closure ADVANCE (1,062, six requests per user) |
| A/B AB 50/50 | 6.11 | closure ADVANCE → PROMOTION_PENDING_OWNER (5,544 ≥ 5,000) |
| VERIFY100 | — | NOT_RUN (disabled by policy) |
| Router rollback to BASELINE | 6.8, 6.11 | PASS (traffic readback, both campaigns) |
| Full Fraud API restore (`ml_ab.sh remove`) | 6.9 | NOT_RUN (available) |
| Safe sleep | 6.10 | PASS |

### 6.0 Prerequisites

- Worktree at `1fc3e6cf` or later on `feat/p3-p4-ml-lifecycle`; locked envs `ai_platform/{ml,ml/pipelines,ml/feast_prep,inference}/.venv`.
- `gcloud` ADC for the project; kubeconfig and context from the top of this runbook.
- Local Airflow at `~/miniconda3/envs/airflow/bin/airflow`; `uv` at `~/miniconda3/envs/fintech/bin/uv`.
- About 6 GB free for the read-only canonical copy (gcsfuse is not installed).
- Port-forwards (stop them by PID before sleep; never kill by a pattern that matches your own shell):

```bash
C=$KUBE_CONTEXT
kubectl --context $C -n kubeflow port-forward svc/ml-pipeline-ui 8888:80 &
kubectl --context $C -n ml-platform port-forward svc/mlflow 5000:5000 &
kubectl --context $C -n ml-platform port-forward svc/feature-api 18081:80 &
kubectl --context $C -n ml-platform port-forward svc/fraud-api 18080:80 &   # re-open after every Fraud API rollout
for p in $(pgrep -x kubectl); do tr '\0' ' ' </proc/$p/cmdline | grep -q port-forward && kill $p; done   # cleanup
```

### 6.1 Wake

`gcloud container clusters resize ewallet-dev --node-pool cpu-pool --num-nodes 5 --zone asia-southeast1-b --project ewallet-data-ai-platform-hg26 --quiet`
(06:43:20→06:44:28Z). Expected: 5 nodes Ready; P2 Deployments (cdc-connect, feature-writer, redpanda, Flink JM/TM)
start by themselves and are left alone; Flink `/jobs` = `[]`; Redis DB 0 `dbsize` 182071; 8 `ewallet-agents`/`kagent` pods stay
Pending (node affinity to another pool). Read-only checks:

```bash
kubectl --context $C -n ml-platform exec streaming-flink-jobmanager-0 -- sh -c 'curl -s localhost:8081/jobs'
kubectl --context $C -n feature-store exec redis-0 -- sh -c 'REDISCLI_AUTH="${REDIS_PASSWORD:-}" redis-cli -n 0 dbsize'
```

### 6.2 Canonical data and Feast registry

Delta at the run: silver.transactions v2, silver.fraud_labels v0, four feature tables v8 (bucket
`ewallet-data-ai-platform-hg26-rehearsal-5gb-data`, prefix `lakehouse-v2`). Feast image `f9-feast-prep@sha256:03513a3b…` is reused
(equivalence proven at Gate A: byte-identical prep output). Local read-only copy for monitoring and the oracle:
`gcloud storage cp -r` of `features/`, `silver/transactions/`, `silver/fraud_labels/` into `~/ewallet-canonical-ro`, then
`chmod -R a-w`; compare byte totals with `gcloud storage du -s`. Delete it after the Final Evidence Campaign.

### 6.3 F9 (one run, both arms)

```bash
PYTHONPATH=. ai_platform/ml/pipelines/.venv/bin/python ops/mlops/submit_f9_run.py \
  --package ai_platform/ml/pipelines/compiled/f9_canonical_pipeline.yaml \
  --expected-package-sha256 740381213240b22636f6d83071d6307d18ce2ba5a34d93d10110eaa464172eae \
  --run-name p3p4-ab-pair --timeout-seconds 5400 --evidence $E/03-f9/run.json \
  --param mlflow_tracking_uri=http://mlflow.ml-platform.svc.cluster.local:5000 \
  --param runtime_image=$AR/f9-kfp-runtime@sha256:45467ae0266e2bd2be74977e1f2826ec5b87552609976d310ce214170038defc \
  --param git_commit_sha=ef0122e67d32b09d926e1df054f02f124e472c9c \
  --param dataset_version=rehearsal-5gb-v1 --param label_as_of=2026-05-31T23:59:59Z --param ab_pair=true
```

Expected (observed): run `90d5ecb6-770c-49e2-8a64-cc3562b80222` SUCCEEDED in 17.5 min; MLflow `fraud-detector` v4
(`random_forest`, tag `ab_role=control`, run `5c18ce95…`) and v5 (`hist_gradient_boosting`, `candidate`, run `af56865e…`),
same `training_set_sha256` `97361969…`, 177,727 rows; aliases unchanged (`candidate=1`, `challenger=3`, no `production`).
Test metrics: RF PR-AUC 0.8179 / Recall@1%FPR 0.8065; HGB 0.8198 / 0.8141. Do not submit a second run for evidence: the run
name carries a parameter hash and the result is in KFP and MLflow.

### 6.4 Predictor images and `ab_pair.json`

```bash
for v in 4 5; do PYTHONPATH=. ai_platform/ml/.venv/bin/python ops/mlops/bake_serving_image.py \
  --tracking-uri http://127.0.0.1:5000 --model-name fraud-detector --version $v \
  --image-repository $AR/fraud-detector-predictor --git-sha $(git rev-parse HEAD) \
  --context-dir <scratch>/bake-v$v --evidence $E/06-images/bake-v$v.json --execute; done
```

Observed: v4 `fraud-detector-predictor@sha256:b7d1ee55…400f`, v5 `@sha256:bf71e124…b91e` (Cloud Build). `ab_pair.json`
(`$E/09-ab/ab_pair.json`) holds `status PASS`, `dataset_version`, and per arm `model_family`, `registered_model_version`, run id
and the test `pr_auc` / `recall_at_fpr_1pct` copied from each version's `reports/test_evaluation.json` in MLflow.

### 6.5 KServe arms

```bash
EXP_APPROVED=yes KUBE_CONTEXT=$C ARM_IMAGE=$AR/fraud-detector-predictor@sha256:b7d1ee555fe964dd83b434a57b975a28b095d9aebee906d31e906ff67e38400f \
  ARM_MODEL_VERSION=4 scripts/experiments/ml_ab.sh deploy-arm rf
EXP_APPROVED=yes KUBE_CONTEXT=$C ARM_IMAGE=$AR/fraud-detector-predictor@sha256:bf71e124bec498faa1bff034d1b9fadba4e273577aa332df68011b6b92afb91e \
  ARM_MODEL_VERSION=5 scripts/experiments/ml_ab.sh deploy-arm hgb
kubectl --context $C -n fraud-serving get isvc -o wide
```

Expected: both Ready within a minute, 0 restarts, running `imageID` = the digest. Check through a port-forward to
`svc/fraud-detector-{rf,hgb}-predictor`: `/v2/models/fraud-detector` lists 41 inputs; an infer response carries `model_version`
4 / 5; a request with another `feature_schema_sha256` returns HTTP 400. Observed parity on 500 test rows: max |diff| 0.0
(`$E/08-kserve/parity.json`, script `$E/10-serving-e2e/scripts/parity.py`).

### 6.6 Fraud API: registry, BASELINE cutover, serving E2E

**Registry (BLOCKED in the first campaign; granted and cut over in 6.11).** The renderer output is ready (`$E/05-fraud-api/fraud-api-canonical-registry.yaml`, keda mode,
same image, `MODEL_VERSION` unchanged; the diff is only the registry URI). It cannot be applied until:

```bash
gcloud storage managed-folders add-iam-policy-binding \
  gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/features/registries/rehearsal-5gb-v1/online/production-v1/ \
  --member=serviceAccount:ewallet-fraud-api@ewallet-data-ai-platform-hg26.iam.gserviceaccount.com \
  --role=roles/storage.objectViewer          # done in the closure campaign (6.11)
```

Applying that rendered Deployment removes the router volume; re-run `ml_ab.sh stage BASELINE` afterwards. Until then the
Fraud API reads the legacy file `gs://ewallet-data-ai-platform-hg26-data/features/registries/canonical-100gb-v1/online/online-20261031-163506/registry.db`,
whose serving content equals `production-v1`, over the same Secret `feast-online-redis` (DB 0).

**BASELINE (router ON, RF 100 / HGB 0).**

```bash
EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh stage BASELINE $E/09-ab/ab_pair.json $E/09-ab
```

Expected: `pre-ab-revision.txt` = previous revision (4), ConfigMap `fraud-api-ab`, rollout complete. Re-open the 18080 forward.

**Entity pool (F08: controlled latest-snapshot).** Redis keeps the latest row per entity, only for the last materialized window,
so test-split entities rarely fit (9 of 14,721). Use each user's latest transaction in that window:

```bash
PYTHONPATH=. ai_platform/ml/feast_prep/.venv/bin/python -m ops.experiments.fraud_entities build-window \
  --transactions ~/ewallet-canonical-ro/silver/transactions --start 2026-05-31T20:00:00Z --end 2026-06-01T00:00:00Z \
  --out $E/07-traffic-preflight/entities-final-window.jsonl                    # 13,486 entities
PYTHONPATH=. ai_platform/inference/.venv/bin/python -m ops.experiments.fraud_entities prepare --workers 12 \
  --entities $E/07-traffic-preflight/entities-final-window.jsonl --feature-api http://127.0.0.1:18081 \
  --out $E/07-traffic-preflight/entities-final-window-fitted.jsonl              # 1,852 fitted, ~7 min
```

**Serving E2E and Delta oracle.**

```bash
O="ops.experiments.serving_oracle"; D=$E/10-serving-e2e
PYTHONPATH=. ai_platform/inference/.venv/bin/python -m $O collect --entities $E/07-traffic-preflight/entities-final-window-fitted.jsonl \
  --limit 300 --out $D/served-and-online.jsonl
PYTHONPATH=. ai_platform/ml/feast_prep/.venv/bin/python -m $O delta-rows --collected $D/served-and-online.jsonl \
  --features-root ~/ewallet-canonical-ro/features --out $D/delta-oracle-rows.json
PYTHONPATH=. ai_platform/ml/.venv/bin/python -m $O compare --collected $D/served-and-online.jsonl --delta $D/delta-oracle-rows.json \
  --model-dir <bake-v4 context>/models/fraud/model --out $D/delta-oracle-result.json
```

Expected (observed): 300/300 HTTP 200, `model_version` 4, `served_arm` rf-control, no fallback; 0 online/Delta mismatches;
max |oracle − served| 0.0; `verdict PASS`. This proves the controlled snapshot path, not live scoring of new transactions.

### 6.7 Monitoring of the deployed version (local Airflow)

`$E/11-monitoring/run.sh <window_start> <window_end> <tag>` wraps section 2.7 with `model_version=4`,
`deployed_identity_path=$E/06-images/bake-v4.json`, `label_as_of=2026-05-31T23:59:59Z`, the local copy, and `kfp_host`
pointing at a closed port (`http://127.0.0.1:9`) so a recommendation cannot submit an unauthorized F9 run.

| Window | Observed | Decision |
|---|---|---|
| 2026-05-09T02:38:44Z..2026-05-24T23:59:59Z | 19,695 rows, labels all matured, score PSI 0.072, PR-AUC 0.8179 | `retrain=false` (`NO_DECISIVE_DRIFT_BREACH`, `RETRAIN_SPLIT_NOT_SET`) |
| 2026-05-25T00:00:00Z..2026-05-31T23:59:59Z | 8,523 rows, 0 matured labels, max PSI 0.078 | `retrain=false` (+ `SUPERVISED_NO_LABELS`) |

Both: `DEPLOYED_IDENTITY_MATCHES_REGISTRY`; the DAG ends with `trigger_retraining` skipped. Airflow state:
`$E/local-artifacts/airflow-home/airflow.db`.

### 6.8 A/B stages

Policy: the committed numbers with `status APPROVED` only in a campaign copy (`$E/09-ab/policy-campaign-approved.json`; the
approval reference is the owner's campaign prompt of 2026-12-07). Never edit numbers after seeing results.

```bash
I="PYTHONPATH=. ai_platform/inference/.venv/bin/python -m ops.experiments.ml_ab_stage"; A=$E/09-ab
EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh stage CANARY $A/ab_pair.json $A      # then re-open 18080
EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh traffic $E/07-traffic-preflight/entities-final-window-fitted.jsonl \
  $A/experiment-CANARY.json $A                                                                     # ~27 min, 3,704 requests
eval $I observe --pair $A/ab_pair.json --config $A/experiment-CANARY.json \
  --requests $A/experiment-CANARY/requests.jsonl --output $A/observed-CANARY.json
eval $I decide --stage CANARY --policy $A/policy-campaign-approved.json --observed $A/observed-CANARY.json
```

Observed: 0 failed, 0 fallback, 0 version leak, 0 non-sticky; split 90.44/9.56 (χ² 0.40); p95 control 0.543 s, candidate
0.539 s; candidate 354 requests → `HOLD CANDIDATE_SAMPLE_BELOW_FLOOR`. The fitted pool (1,852 users) is the ceiling: at 10 %
and 2 requests per user CANARY yields about 354 candidate requests; AB 50/50 would yield about 1,850 (< 5,000). Do not repeat
requests to inflate the count or lower floors. AB and VERIFY100: `NOT_RUN`.

Return to BASELINE with readback (PASS):

```bash
EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh stage BASELINE $A/ab_pair.json $A/final-baseline
# re-send the users HGB served in CANARY (canary-hgb-users.jsonl, 177 users)
EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh traffic $A/final-baseline/canary-hgb-users.jsonl \
  $A/final-baseline/experiment-BASELINE.json $A/final-baseline
```

Expected (observed): 354/354 rf-control, model version 4, 0 candidate requests. On a FAIL decision use `stage ROLLBACK`
(also 100/0) and the same readback.

### 6.9 Full restore (NOT_RUN, available)

`PRE_AB_REVISION=4 EXP_APPROVED=yes KUBE_CONTEXT=$C scripts/experiments/ml_ab.sh remove` (rollout undo to revision 4, delete
`fraud-api-ab`), then `ml_ab.sh remove-arm rf` and `remove-arm hgb`. Production `fraud-detector` v1 is never touched.

### 6.10 Safe sleep

```bash
export KUBECONFIG=~/.cache/ewallet-fs-cloud/kubeconfig
# no running KFP runs; Flink /jobs = []; Redis DB 0 dbsize unchanged; all port-forwards stopped
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py plan-sleep                    # SAFE_TO_SLEEP
CLOUD_LAB_APPROVED=yes ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py sleep --execute --confirm-cluster ewallet-dev
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py status                        # pool_vms []
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py cost-status                   # nodes 0
```

Observed: 09:42:42→09:46:55Z, 0 VMs, ≈ $0.21/h asleep. Plain sleep only; guarded flags need explicit owner approval.
The RF/HGB arms and the BASELINE router stay declared and come back with the next wake.

### 6.11 ML closure campaign (canonical registry, CANARY and AB)

Evidence `C=~/ewallet-evidence/p3-p4/closure-20261207` (report `ML_CLOSURE_FINAL_REPORT.md`, ledger `LEDGER.md`).
Verdict: `P3_CANONICAL_SERVING_ACCEPTED`, `P4_ML_AB_ACCEPTED`; champion HGB recommended to the owner, not promoted.

**Registry IAM (done 2026-12-07, owner-approved, folder-scoped).**

```bash
F=gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/features/registries/rehearsal-5gb-v1/online/production-v1/
gcloud storage managed-folders get-iam-policy $F --format=json          # before / after readback
gcloud storage managed-folders add-iam-policy-binding $F \
  --member=serviceAccount:ewallet-fraud-api@ewallet-data-ai-platform-hg26.iam.gserviceaccount.com --role=roles/storage.objectViewer
```

Expected: objectViewer members = feature-writer, ewallet-feature-api, ewallet-fraud-api. gcloud may answer HTTP 412 although
the binding was written; trust the readback, not the exit code. Rollback: `remove-iam-policy-binding` with the same arguments.

**Cutover.** `kubectl diff -f <gke-integrated-20261207>/05-fraud-api/fraud-api-canonical-registry.yaml` must show only the
`EWALLET_FEAST_REGISTRY` line (the router patch is not in last-applied, so `apply` keeps it); then `kubectl apply -f` the same file.
Proof from the pod: the log line `feast_registry_mirrored` with the `production-v1` URI and the GCS object generation
(`gcloud storage objects describe <F>registry.db --format="value(generation)"`).

**In-cluster runner (use when port-forwards drop).** The laptop link reset the API-server connection and a port-forward lost
71 of 200 probe requests (status 0); those would count as control errors. Traffic, re-fit and oracle collection therefore run from a
temporary pod (`infra/kubernetes/load-test/ml-ab-traffic-runner.yaml`, label `real-load-runner`, so the existing
`allow-real-load-runner-to-*` NetworkPolicies admit it; standard library only):

```bash
export EXP_APPROVED=yes KUBE_CONTEXT=$C_CTX   # the ewallet-dev context
scripts/experiments/ml_ab_incluster.sh up
scripts/experiments/ml_ab_incluster.sh refit <fitted pool>.jsonl $C/B1-refit/entities-refit.jsonl        # 1,852/1,852, identical
scripts/experiments/ml_ab_incluster.sh oracle-collect $C/B1-refit/entities-refit.jsonl 300 $C/B2-registry/served-and-online.jsonl
#   then serving_oracle delta-rows / compare locally (6.6)                                                 # PASS, max diff 0.0
scripts/experiments/ml_ab.sh stage CANARY ab_pair.json $C/B4-canary
TRAFFIC_REPEAT=6 TRAFFIC_WORKERS=4 scripts/experiments/ml_ab_incluster.sh traffic $C/B1-refit/entities-refit.jsonl \
  $C/B4-canary/experiment-CANARY.json $C/B4-canary                                                     # ~8 min
#   observe / decide as in 6.8 (policy-campaign-approved.json)                                           # ADVANCE -> AB
scripts/experiments/ml_ab.sh stage AB ab_pair.json $C/B5-ab   # then traffic, observe, decide            # ADVANCE -> PROMOTION_PENDING_OWNER
scripts/experiments/ml_ab.sh stage BASELINE ab_pair.json $C/B7-baseline
TRAFFIC_REPEAT=2 TRAFFIC_WORKERS=4 scripts/experiments/ml_ab_incluster.sh traffic $C/B7-baseline/ab-hgb-users.jsonl \
  $C/B7-baseline/experiment-BASELINE.json $C/B7-baseline                                               # 0 candidate requests
scripts/experiments/ml_ab_incluster.sh down                                                            # before sleep
```

Transfers are retried and checked by sha256; the run is detached in the pod with a start guard, so a reset exec stream neither loses
nor repeats it.

| Stage | Requests / users | Candidate requests (users) | Failed / fallback / leaks | p95 control / candidate | Decision |
|---|---|---|---|---|---|
| CANARY 90/10 | 11,112 / 1,852 | 1,062 (177) | 0 / 0 / 0 | 0.231 / 0.163 s | ADVANCE → AB |
| AB 50/50 | 11,112 / 1,852 | 5,544 (924) | 0 / 0 / 0 | 0.192 / 0.171 s | ADVANCE → PROMOTION_PENDING_OWNER |
| BASELINE readback | 1,848 / 924 | 0 | 0 / 0 / 0 | — | rollback verified |

The floor counts HTTP 200 requests assigned to the candidate (fallbacks included there but also counted as failures); there is no
distinct-user rule. Six requests per user is owner-authorized operational repetition: report users beside requests and claim no
independence or significance. Monitoring was not rerun (the cutover does not change batch re-scoring of canonical Delta); MLflow
aliases were read back inside the MLflow pod (`/api/2.0/mlflow/registered-models/get`) when the 5000 forward failed.

Final state at sleep (11:41:46Z): Fraud API rev 11 on `production-v1`, router BASELINE → RF v4; arms kept; aliases unchanged.

### 6.12 Troubleshooting (seen in this campaign)

| Symptom | Cause | Fix |
|---|---|---|
| `fraud_entities prepare` fits almost nothing (`missing_view`) | Redis holds only the final materialized window; test-split entities are absent | `build-window` on that window (6.6) |
| `views_too_far_apart` | the entity's views were written > 10 min apart | drop it; freshness is never relaxed |
| 18080 refuses connections after a stage | `stage`/rollout restart replaced the pod behind the port-forward | re-open the forward |
| A cleanup `kill` ends your own shell | `pgrep -f <port>` matched the shell's command line | select with `pgrep -x kubectl` and read `/proc/<pid>/cmdline` |
| MLflow pyfunc rejects int64 inputs locally | the signature is double; the V2 wire sends FP64 | cast as `serving_oracle compare` does |
| Fraud API registry change fails with 403 | GSA lacks objectViewer on `production-v1` | folder-scoped grant (6.11); never bypass |
| Port-forward `lost connection to pod`, requests with status 0 | laptop link resets to the API endpoint | in-cluster runner (6.11) |
| `kubectl exec` stream closed mid-run | same | `ml_ab_incluster.sh` retries short calls and keeps long runs detached |
| Monitoring would submit retraining | a decisive breach with eligible labels | keep `kfp_host` closed unless a new F9 run is authorized |
| A predictor pod is missing right after wake (ReplicaSet `FailedCreate`, `kserve-webhook-server-service` has no endpoints) | KServe's pod webhook starts after the predictor ReplicaSets | wait; the ReplicaSet retries (RF Ready ~12 min after resize on 2026-12-07) |
| A few status-0 requests (15 s timeouts) right after a router change | first requests during the Fraud API pod switchover | warm up with a few other users before a gated run (6.13); never count warm-up in the gate |

### 6.13 Production promotion and rollback (P5, verified on GKE 2026-12-07)

Owner-approved promotion of HGB v5. Evidence: `~/ewallet-evidence/ml-promotion/20261207/` (`ML_PROMOTION_FINAL_REPORT.md`).
Production serving is decided by the router ConfigMap, not by the alias (the model is in the image), so
`ops/mlops/promote_production.py` changes both, router first. It is not an A/B stage: VERIFY100 keeps RF as control and stays
disabled. The production config puts the champion **first** (router control: no silent fallback, readiness needs it) and
keeps RF v4 at weight 0 as the Ready rollback target.

```bash
E=~/ewallet-evidence/ml-promotion/<date> G=~/ewallet-evidence/p3-p4/gke-integrated-20261207
P="ai_platform/inference/.venv/bin/python -m ops.mlops.promote_production --state-dir $E/state \
   --champion-bake $G/06-images/bake-v5.json --standby-bake $G/06-images/bake-v4.json"
export KUBE_CONTEXT=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev EXP_APPROVED=yes
PYTHONPATH=. $P plan                                 # target config only, no cluster
PYTHONPATH=. $P status                               # live router, deployment, arms, aliases, classification
A="--approval-ref <owner approval>"; export PROMOTION_APPROVED=yes
PYTHONPATH=. $P snapshot $A --expect-router <closure>/B7-baseline/experiment-BASELINE.json   # once; never overwritten
PYTHONPATH=. $P route $A                             # identity checks, ConfigMap + rollout, readback
scripts/experiments/ml_ab_incluster.sh up
TRAFFIC_REPEAT=1 scripts/experiments/ml_ab_incluster.sh traffic <20 other users> $E/state/production-config.json $E/warmup
TRAFFIC_REPEAT=2 TRAFFIC_WORKERS=4 scripts/experiments/ml_ab_incluster.sh traffic <300 users> $E/state/production-config.json $E/gate
PYTHONPATH=. $P alias $A --requests $E/gate/production-config/requests.jsonl   # production=<champion> only if 100 % proven
PYTHONPATH=. $P rollback $A                          # router + production alias back to the snapshot
```

- `route` refuses when the MLflow run/version/lineage tags, the InferenceService image or the running imageID differ from the bake
  record, or when the live router/aliases match neither the snapshot nor the target. `alias` refuses until the router is on the
  target and every gated request was 200, assigned to and served by the champion at its version, without fallback.
- A failure inside `route` or `alias` restores the snapshot before exiting (seen: 4/600 timeouts → automatic rollback).
- Rollback restores the snapshot exactly: `production` is deleted when it did not exist (never `production=4`); `candidate` and
  `challenger` are never written. Repeating `route`/`alias` on a promoted state changes nothing.
- Monitoring after promotion: `11-monitoring/run.sh` with `model_version` 5 and `bake-v5.json`
  (`$E/monitoring-v5/run.sh`); `verify_identity` then also checks `production` = 5.

Result 2026-12-07: promotion 600/600 HGB v5 → oracle PASS → monitoring v5 RETRAIN_HOLD (post window WARNING, score PSI 0.105)
→ rollback drill 600/600 RF v4, aliases = snapshot → final promotion (one retry with warm-up) 600/600 HGB v5, `production=5`.
Final state: router `fraud-production` HGB 100 / RF 0, Fraud API rev 16. Limitation: the Deployment env still names the legacy v1
predictor (`EWALLET_MODEL_VERSION=1`); it is used only if the router ConfigMap is removed or the rollout is undone past rev 8 —
use `rollback`, never `ml_ab.sh remove`, to leave production.

### 6.14 Isolated RF/HGB A/B beside production, metric reconciliation, metrics replay

Production (`fraud-api`, ConfigMap `fraud-api-ab`, experiment `fraud-production`, HGB 100 / RF 0) is never written. The
experiment runs `fraud-api-exp` in `ml-platform` (same digest-pinned image as production, own router ConfigMap, own
experiment ID and salt, pods not selected by the production Service or KEDA); every object carries
`ewallet.io/temporary=ml-ab-isolated`. Prometheus scrapes it as `fraud-api-exp-pods` when the `llm-agent` values enable
`observabilityStack.mlPlatform.experimentApi` (and `kserveArms` for the RF/HGB predictors); the A/B dashboard is then shipped.

```bash
C=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev; X="EXP_APPROVED=yes KUBE_CONTEXT=$C"
P=ai_platform/inference/.venv/bin/python
# render the stage configs with a NEW experiment ID and salt (never fraud-production / p5-production-1)
$P -m ops.experiments.ml_ab_stage render --stage CANARY --pair $A/ab_pair.json --experiment-id <id> --salt <salt> \
  --control-url http://fraud-detector-rf-predictor.fraud-serving.svc.cluster.local \
  --candidate-url http://fraud-detector-hgb-predictor.fraud-serving.svc.cluster.local --output $A/experiment-CANARY.json
eval $X scripts/experiments/ml_ab_incluster.sh up
eval $X scripts/experiments/ml_ab_isolated.sh up $A/experiment-CANARY.json $A/canary   # check → apply; exit 3 if not isolated
# warm-up (separate directory, outside the window), wait 35 s for a scrape, then the stage window
eval $X FRAUD_URL=http://fraud-api-exp.ml-platform.svc.cluster.local/v1/fraud/predict TRAFFIC_REPEAT=6 \
  scripts/experiments/ml_ab_incluster.sh traffic <entities.jsonl> $A/experiment-CANARY.json $A/canary
KUBE_CONTEXT=$C $P -m ops.experiments.metrics_reconcile --requests $A/canary/experiment-CANARY/requests.jsonl \
  --experiment <id> --job fraud-api-exp-pods --start <window start> --end <window end> --out $A/canary/reconcile.json
# observe/decide as in 6.8; AB: ml_ab_isolated.sh stage $A/experiment-AB.json $A/ab50 (fresh pod: counters start at 0)
eval $X scripts/experiments/ml_ab_isolated.sh down $A/ab50 && eval $X scripts/experiments/ml_ab_incluster.sh down
```

`ml_ab_isolated.sh` fails when the production `fraud-api` generation changes during `up`/`stage`/`down`. `metrics_reconcile`
requires exact equality of the counter increase per (assigned arm, served arm, version, fallback, outcome) with the raw log, no
counter reset in the window, and server-side p95 not above the bucket holding the client p95. Requests are repeated per user
(6 per user on 1,852 users): counts are repetitions, not independent samples; no quality metric comes from this traffic.

Metrics after sleep: Prometheus keeps its TSDB in an emptyDir, so export it before `plan-sleep` and replay it locally:

```bash
KUBE_CONTEXT=$C scripts/observability/metrics_evidence.sh export $E/08-metrics-export   # cluster awake
scripts/observability/metrics_evidence.sh replay $E/08-metrics-export   # Grafana http://127.0.0.1:13000 (anonymous Viewer)
scripts/observability/metrics_evidence.sh stop
```

The replay serves the recorded samples only (no scrape job); set the Grafana time range to the recorded UTC windows. The
"in range" panels take the counter at the range end minus its value at the range start: start the range after the warm-up's
last scrape and end it about one minute after the last request (the last scrape lags up to 15 s).

## 7. Official documents that are out of date (owner review; not edited)

`docs/edai1/` and `docs/edai2/` are owner-verified documents and were not changed. After the Final Evidence Campaign the owner
may update:

| Document | Point |
|---|---|
| `docs/edai2/mlops/ML_PIPELINE_SERVING.md` §6 | still describes serving as production v1 (`cba90c22`); add the P3/P4 arms `fraud-detector-rf` v4 / `fraud-detector-hgb` v5, BASELINE router, the Delta-oracle E2E and the F08 latest-snapshot limitation |
| same, §6 | Fraud API registry: now `production-v1` (closure, IAM folder grant); before that the legacy file with equivalent content |
| same, §7 | monitoring now targets an exact deployed version (RF v4 results in 6.7) |
| same, §8 Limitations | "serving promotion uses the acceptance slot, without traffic splitting" is outdated: router stages exist; A/B reached AB ADVANCE → PROMOTION_PENDING_OWNER; HGB recommended, not promoted |
| `docs/edai2/mlops/ML_AB_DESIGN.md` | the RF/HGB canonical pair (v4/v5) replaces the legacy 100 GB arms; closure result CANARY + AB ADVANCE with six requests per user on 1,852 users (repetition, not independent samples); in-cluster traffic runner |
| Feature Store document (`docs/edai2/mlops/FEATURE_STORE.md`) | Redis latest-only, final window 2026-05-31 21:00–24:00 UTC (+P1/P2 updates) as the serving pool |

A text proposal for the serving document is kept at `$E/local-artifacts/serving-doc-proposed.diff`.
