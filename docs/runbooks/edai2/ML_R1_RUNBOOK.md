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
# Pin: versions.env (F9_RUNTIME_IMAGE, KFP_PIPELINE_SHA256), scripts/mlops/lib/common.sh,
# compiled/README.md and the CANONICAL_GENERATED_IMAGE in tests/unit/test_kfp_canonical_contract.py.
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
 "git_sha":"'$(git rev-parse HEAD)'","output_dir":"'$HOME'/ewallet-evidence/ml-r1/<campaign>/g3"'
~/miniconda3/envs/airflow/bin/airflow dags test model_monitoring --conf "$CONF,\"synthetic_amount_factor\":1.0}"  # no breach: skipped
~/miniconda3/envs/airflow/bin/airflow dags test model_monitoring --conf "$CONF,\"synthetic_amount_factor\":3.0}"  # breach: one KFP run
~/miniconda3/envs/airflow/bin/airflow dags test model_monitoring --conf "$CONF,\"synthetic_amount_factor\":3.0}"  # repeat: reused_existing_run
```

### 2.8 Cleanup and sleep

```bash
SERVE_APPROVED=yes scripts/mlops/serve_model.sh remove
kubectl --context $KUBE_CONTEXT -n kubeflow delete job ml-r1-online-parity secret ml-r1-parity-redis --ignore-not-found
kubectl --context $KUBE_CONTEXT -n feature-store delete networkpolicy redis-clients-ml-r1-parity --ignore-not-found
fusermount -u ~/mnt/ewallet-canonical
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py plan-sleep      # must report SAFE
CLOUD_LAB_APPROVED=yes ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py sleep --execute --confirm-cluster ewallet-dev
ai_platform/ml/.venv/bin/python ops/gcp/cloud_lab.py verify --expect sleep
```

The canonical PVs use `persistentVolumeReclaimPolicy: Retain` and read-only
mounts; canonical GCS data is never written or deleted. The PV/PVC objects and
the MLflow NetworkPolicy may stay for the next retraining run.
