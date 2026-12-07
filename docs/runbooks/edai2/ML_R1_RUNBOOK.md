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
| Monitoring of the deployed model | `IMPLEMENTATION_PENDING` | The DAG selects a model by alias (`latest`, `challenger`, `production`), not by the version or digest that is actually deployed |
| Retraining from new data and labels | `READY_TO_RUN`, `OWNER_APPROVAL_REQUIRED` | Section 2.4 with new `label_as_of`, `validation_start`, `test_start` after a DATA incremental run |
| MLflow model and data lineage | `ACCEPTED` | Tags on every canonical version (report §5) |
| Registration and approval | `ACCEPTED` (registration), `OWNER_APPROVAL_REQUIRED` (approval) | The pipeline never sets `production` |
| Production deployment and readback | `IMPLEMENTATION_PENDING` | `serve_model.sh` deploys only the slot `fraud-detector-v2`; no repository command replaces the production predictor |
| Rollback | `ACCEPTED` for the slot; `IMPLEMENTATION_PENDING` for production | `serve_model.sh rollback` |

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
| 1 | F9 trains all four candidates but registers only the winner. ML-R1's winner was `random_forest` (v2); `hist_gradient_boosting` has no registered version. Registering a named candidate from the same run needs a change to F9 | `LOCAL_IMPLEMENTED` (P4, 2026-12-07): F9 parameter `ab_pair=true` replaces only the last step with `runtime publish-ab-pair`, which registers both arms from the same run with their own baseline and lineage, no alias. The default run is unchanged. Full pipeline passed through `kfp.local` in both modes. Needs a new runtime image and a re-pinned compiled package (section 2.1) |
| 2 | `configs/experiments/ml-ab/*.json` hard-code legacy versions `1`/`2`, and the control arm points at the production predictor. New split files must name the two new versions and Services | `LOCAL_IMPLEMENTED`: `ml_ab.sh stage <STAGE> <ab_pair.json> <dir>` renders the router config from the pair evidence (`ml_ab_stage render`) and applies it |
| 3 | The control must also be served from the canonical model, not production v1. `ml_ab.sh` deploys only one candidate InferenceService | `LOCAL_IMPLEMENTED`: `ml_ab.sh deploy-arm rf|hgb` deploys `fraud-detector-rf` and `fraud-detector-hgb` beside the unchanged production `fraud-detector` |
| 4 | `ml_ab.sh deploy` (C7) and `serve_model.sh` both use the InferenceService name `fraud-detector-v2`. Never run them at the same time. The P4 arms use their own names | rule |
| 5 | Conditional VERIFY100 (controller with gates) is not on `main` | `LOCAL_IMPLEMENTED` as an offline stage decision (`ml_ab_stage decide`); thresholds in `configs/mlops/ml-ab-rf-hgb-stage-policy.json` are `PROPOSED_REQUIRES_OWNER_REVIEW` and never advance a stage until approved |
| 6 | The Fraud API path depends on canonical Redis (section 4) | DB 0 bootstrap and feature lookup `ACCEPTED` on GKE (P1); predict needs KServe (P3) |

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
# Training: one F9 run, both arms (2.4 with the re-pinned package)
... submit_f9_run.py ... --param ab_pair=true --param label_as_of=2026-05-31T23:59:59Z
# -> publish-ab-pair evidence (KFP artifact) = ab_pair.json: versions, run ids, test metrics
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
