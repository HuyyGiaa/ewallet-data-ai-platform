# Feature Store, Training Pipeline, Model Registry and Model Serving

This report describes the machine-learning path of the platform:

1. the historical features produced by the data platform are published to Feast;
2. a Kubeflow pipeline builds a point-in-time training set from the canonical
   Delta lakehouse through Feast, then trains and selects a fraud model;
3. MLflow records the model together with its data and code lineage, and an
   evaluation gate decides whether it becomes the `challenger`;
4. KServe serves the selected model from a digest-pinned image;
5. the Fraud API combines online features and the model into a prediction service;
6. a batch monitoring DAG measures drift and triggers the same pipeline on a breach.

## 1. Overview and motivation

Fraud features are aggregates over a customer's history: transaction counts and amounts over 1 h, 24 h, 7 d and 30 d windows, failure rates, device age, and so on.

Two properties matter more than raw speed:

- **Point-in-time correctness.** A training example may only see the features that existed *before* its transaction. Otherwise the model learns from the future, and its offline metrics are meaningless in production.
- **Lineage.** For any prediction it must be possible to state which model version, training snapshot, feature run, source commit and image produced it.

The design therefore links every boundary with immutable identifiers and digests, instead of mutable file names or `latest` image tags.

## 2. Architecture

```mermaid
flowchart LR
    DP3["(1) canonical Delta lakehouse<br/>4 feat_ tables + Silver transactions + labels"] -->|"(2) Feast definitions"| OFFLINE["Feast Offline Store (DuckDB over Delta)"]
    OFFLINE -->|"(3) materialize / materialize-incremental"| REDIS["Feast Online Store (Redis)"]
    OFFLINE -->|"(4) point-in-time training set (KFP artifact)"| KFP["Kubeflow Pipelines"]
    KFP -->|"(5) runs, metrics, model, lineage"| MLFLOW["MLflow tracking + registry"]
    MLFLOW -->|"(6) registered version"| BAKE["Serving image bake"]
    BAKE -->|"(7) digest-pinned predictor image"| KSERVE["KServe fraud-detector"]
    REDIS -->|"(8) online features"| API["Fraud API (FastAPI)"]
    API -->|"(9) V2 infer"| KSERVE
    MON["(10) model_monitoring DAG"] -->|"(11) only on PSI breach"| KFP
```

Training never reads from the online store, and serving never recomputes historical aggregates. The two paths share only the FeatureView definitions and the 41-input model contract:

- 31 historical features from Feast;
- 4 request fields;
- 6 features derived at request time.

## 3. Feature store

The Feature Store has its own document: [FEATURE_STORE.md](FEATURE_STORE.md).
The procedure is in the [Feature Store runbook](../../runbooks/edai2/FEATURE_STORE_RUNBOOK.md).
In brief:

- **Offline.** An immutable Parquet snapshot of the four DP3 Gold feature
  tables of the 5 GB dataset (`rehearsal-5gb-v1`). It holds 63,238,144 rows
  and 31 features in four FeatureViews (user 9, account 10, device 5,
  merchant 7), each row with a UTC microsecond `event_timestamp`. Training
  examples are joined to it point-in-time; labels are attached only after
  retrieval.
- **Online.** Redis, written through Feast. Each run claims its own database,
  isolated from production.
- **Batch.** The Airflow DAG `feast_incremental_materialization` loads one
  bounded window at a time through Kubernetes Jobs. It reads the result back
  from Redis and publishes the lineage to DataHub. On GKE: 8/8 tasks,
  `NEW_WINDOW` 18:00 → 23:00 UTC, 155 Online comparisons, 0 mismatches.
- **Streaming.** Flink computes the same 31 features from Redpanda. Separate
  writer Jobs persist every update to Offline Parquet and to Feast Online, and a
  validator compares both stores with a recomputation from the source events.
  On GKE: 26 entities, 203 comparisons, 0 mismatches, 26/26 point-in-time
  values verified.

## 4. Training pipeline (Kubeflow Pipelines)

The pipeline is defined in [`ai_platform/ml/pipelines/pipeline.py`](../../../ai_platform/ml/pipelines/pipeline.py); its step implementations are in [`runtime.py`](../../../ai_platform/ml/pipelines/runtime.py). It is compiled into a versioned package ([`compiled/`](../../../ai_platform/ml/pipelines/compiled)) and submitted to a standalone Kubeflow Pipelines 2.17.3 installation.

**Steps (ML-R1 canonical pipeline):**

1. **Build the training set** ([`training/canonical.py`](../../../ai_platform/ml/training/canonical.py), Feast image).
   Reads Silver transactions and fraud labels and retrieves the 31 historical
   features point-in-time with Feast 0.68 (DuckDB offline store over the
   canonical Delta tables). Labels are joined after retrieval, never passed to
   Feast. The output is a KFP `Dataset` artifact (Parquet per split plus a
   manifest of Delta versions, Feast registry fingerprint, schema and file
   checksums). Nothing is written back to the lakehouse.
2. **Split.** Verify that every row is on the right side of the chronological
   boundaries recorded in the manifest.
3. **Train** four candidates in parallel: a dummy baseline, logistic regression, random forest and histogram gradient boosting.
4. **Select** the winner by validation PR-AUC, then F1. The test set is not used.
5. **Evaluate** only the winner on the held-out test set.
6. **Publish** the winner, its metrics, its lineage and the evaluation gate to MLflow.
   With `ab_pair=true` (P4) this step is replaced: the random forest (control) and
   the histogram gradient boosting (candidate) from step 3 are evaluated on the
   same validation and test rows and registered as two versions, each with its own
   monitoring baseline and lineage. No alias is set; promotion stays an owner step.

| Choice | Value | Why |
|---|---|---|
| Sample | `pmod(xxhash64(event_timestamp_us), 100) = 0` (about 1 %, ~186k rows) | label-independent and identical to Spark's `xxhash64`, so it can be reproduced in SQL |
| Labels | known as of `2026-05-31T23:59:59Z`, transactions at least 7 days older | the labels have no timestamp: the 7-day maturity is measured from the transaction time (a proxy) |
| Split | validation from `2026-04-16 12:14:11Z`, test from `2026-05-09 02:38:44Z` | unchanged defaults; retraining may pass other boundaries |
| Images | Feast step: Python 3.11, Feast 0.68 ([`Dockerfile.feast`](../../../infra/kubernetes/kfp/image/Dockerfile.feast)); other steps: the unchanged Python 3.10 runtime | Feast 0.68 needs Python 3.11; the trained model keeps its MLflow/scikit-learn environment |
| Canonical data | three read-only GCS FUSE volumes ([`canonical-data.yaml`](../../../infra/kubernetes/kfp/canonical-data.yaml)), only on step 1 | the KFP service account reads exactly three managed folders |

Locally the whole pipeline runs with the same images through `kfp.local`
([`ops/mlops/run_local_pipeline.py`](../../../ops/mlops/run_local_pipeline.py)).

**Historical ML-1 run (snapshot pipeline).** Before ML-R1 the first step read
an exported Parquet training snapshot. Run `dc29f5cc-cc9e-49ae-b861-eacddd6269b5` (`f9-training-20261031-151638-ml2-r3`):

| Field | Value |
|---|---|
| Run time | 2026-10-31 17:25:35 – 17:32:39 UTC |
| Final state | `SUCCEEDED` |
| Training source | `5a7fa02f…` |
| Runtime image | `f9-kfp-runtime@sha256:34812d9d…` |

![KFP runs](../../evidence/edai2/screenshots/mlops/01_kfp_runs.png)

*Kubeflow Pipelines run list.*

![KFP run graph](../../evidence/edai2/screenshots/mlops/02_kfp_run_graph.png)

*Graph of run `dc29f5cc…`. Snapshot validation, split, four parallel candidates, selection, evaluation and publication all succeeded.*

![KFP run details](../../evidence/edai2/screenshots/mlops/03_kfp_run_details.png)

*Run details: inputs, state and duration.*

### Results

The random forest won the validation selection with **PR-AUC 0.802**. On the held-out test set it reached **PR-AUC 0.864**.

PR-AUC is used instead of accuracy because fraud labels are rare: a model that predicts "not fraud" for everything would have a high accuracy and be useless.

## 5. Experiment tracking and model registry (MLflow)

[`ai_platform/ml/tracking/mlflow_tracker.py`](../../../ai_platform/ml/tracking/mlflow_tracker.py) records one parent run per training execution and one child run per candidate.

**Every canonical run records** (as run parameters, as tags on the registered
version, and as the MLflow dataset input):

- the dataset version and the training-set checksum;
- the Delta versions of the four feature tables, Silver transactions and labels;
- the Feast registry fingerprint, `label_as_of` and the sample modulus;
- the Git commit and both image references (runtime and Feast).

The parent run also holds `reports/training_set_manifest.json`,
`reports/evaluation_gate.json` and `monitoring/baseline.json` (PSI reference
bins of the training split). The model and the data it was trained on are
therefore versioned together.

**Aliases.**

| Name | Set by | When |
|---|---|---|
| `latest` | MLflow (reserved name) | always the newest version: `models:/fraud-detector/latest` |
| `challenger` | the pipeline | only when the evaluation gate passes |
| `production` | the owner, by hand | after review; no pipeline can set it (the tracker refuses) |

**Evaluation gate.** On the same validation rows the new winner is compared
with the `production` model, or with the dummy baseline while no compatible
production model exists. PASS requires a strictly higher PR-AUC and a recall
at 1 % false-positive rate that is not lower. The decision and both sets of
metrics are logged to MLflow.

**Historical registration (ML-1).** The winner was registered as `fraud-detector` version 1, from parent run `fd639926e00d43ea9c111f29ad03fab1`, with the alias `candidate`. Promotion to a production alias is deliberately a separate, reviewed step.

![MLflow experiments](../../evidence/edai2/screenshots/mlops/04_mlflow_experiments.png)

*MLflow experiments.*

![MLflow runs](../../evidence/edai2/screenshots/mlops/05_mlflow_f9_runs.png)

*Runs of the training experiment (parent and candidate runs).*

![MLflow artifacts](../../evidence/edai2/screenshots/mlops/06_mlflow_run_artifacts.png)

*Artifacts of run `fd639926`: evaluation reports and the logged model.*

![Registered model](../../evidence/edai2/screenshots/mlops/07_mlflow_registered_models.png)

*Registered model `fraud-detector`.*

![Model version 1](../../evidence/edai2/screenshots/mlops/08_mlflow_model_version_1.png)

*Version 1, with its alias and its data-version and lineage tags.*

## 6. Model serving (KServe, model-inside-image)

[`ops/mlops/bake_serving_image.py`](../../../ops/mlops/bake_serving_image.py) builds the serving image:

1. resolves MLflow version 1;
2. downloads and validates the model;
3. bakes it into the predictor image `fraud-detector-predictor@sha256:cba90c22…`;
4. records the model-tree digest `1f1331c3…`.

The InferenceService ([`infra/kubernetes/fraud-serving/inferenceservice.yaml.tmpl`](../../../infra/kubernetes/fraud-serving/inferenceservice.yaml.tmpl)) references this image directly. It runs in KServe Standard mode with one private predictor replica, and **it downloads nothing at start-up**. This is the model-inside-image pattern: a pod always serves exactly the model in its image digest.

The Fraud API ([`ai_platform/inference/`](../../../ai_platform/inference)) serves each prediction in four steps:

1. reads the 31 online features from Feast;
2. adds the request fields and request-time derived features;
3. calls KServe with the V2 protocol;
4. returns the probability with the model version and the feature timestamp.

![KServe InferenceService ready](../../evidence/cloud/mlops-campaign-20261031/screenshots/07_kserve_inferenceservice_ready.png)

*The `fraud-detector` InferenceService is Ready.*

![Fraud API prediction](../../evidence/cloud/mlops-campaign-20261031/screenshots/11_fraud_api_prediction.png)

*A prediction through the Fraud API: HTTP 200, model version 1, with the feature timestamp.*

**Recorded N13 deployment state.** The preserved read-only command transcripts
are historical raw evidence, not screenshots and not a current cluster query:

- [KServe resources](../../evidence/edai2/screenshots/runtime/raw/05_kserve_isvc.txt):
  `fraud-detector` was `READY True`; predictor 1/1 Running, zero restarts,
  digest `cba90c22…`.
- [V2 readiness and metadata](../../evidence/edai2/screenshots/runtime/raw/06_kserve_v2_ready_metadata.txt):
  readiness HTTP 200, 41 inputs, outputs `fraud_probability` and
  `fraud_prediction`.
- [Prediction and correlated KServe log](../../evidence/edai2/screenshots/runtime/raw/07_fraud_api_predict_via_kserve.txt):
  request ID `n13-doc-20261104T093242Z`.

```text
InferenceService: fraud-detector READY=True
predictor: 1/1 Running, restarts=0
GET /v2/models/fraud-detector/ready -> HTTP 200
POST /v1/fraud/predict -> HTTP 200
fraud_probability: 0.0639895560144887
correlation_id: n13-doc-20261104T093242Z
```

*The recorded known transaction through the Fraud API showed:*

- *HTTP 200, `fraud_probability` 0.0639895560144887, equal to the value recorded when the model was first deployed;*
- *the KServe predictor log contains the same request ID (`n13-doc-20261104T093242Z`), which confirms that the request reached the model server.*

The genuine historical GKE and Fraud API captures above remain the primary
UI evidence for serving. The N13 transcript is supporting evidence only.

### N15 genuine live runtime captures

![KServe InferenceService live runtime](../../evidence/edai2/screenshots/runtime/05_kserve_inferenceservice_live.png)

*Live Ubuntu terminal capture: `fraud-detector` is Ready=True and its predictor Pod is 1/1 Running with zero restarts.*

![KServe V2 readiness and metadata](../../evidence/edai2/screenshots/runtime/06_kserve_v2_metadata_live.png)

*Live Ubuntu terminal capture: V2 readiness returns HTTP 200; model metadata reports 41 inputs and the `fraud_probability` and `fraud_prediction` outputs.*

![Fraud API prediction and correlated KServe log](../../evidence/edai2/screenshots/runtime/07_fraud_api_prediction_kserve_correlated_live.png)

*Live Ubuntu terminal capture: the Fraud API returns HTTP 200 with probability `0.0639895560144887`, and the predictor log contains the same correlation ID `n15-live-20261105T180757Z`. This proves the request reached KServe; it does not establish offline/online feature parity.*

### Owner-run promotion and rollback (ML-R1)

[`scripts/mlops/serve_model.sh`](../../../scripts/mlops/serve_model.sh) deploys a
baked, digest-pinned image into the acceptance slot `fraud-detector-v2`
(`inferenceservice-candidate.yaml.tmpl`). It remembers the previous image and
version, waits for Ready, and reads back the running image digest. `rollback`
restores the remembered image; `predict` sends one canonical row through
[`ops/mlops/predict_row.py`](../../../ops/mlops/predict_row.py), which reuses
the Fraud API's KServe client and fails if the response carries another model
version. The production `fraud-detector` and the Fraud API are not touched.

### Online parity (ML-R1)

[`ops/mlops/online_parity.py`](../../../ops/mlops/online_parity.py) compares
Redis with the canonical Delta tables for a deterministic entity sample:
values at the online timestamp, missing entities and stale rows. On GKE it
runs as one Job ([`online-parity-job.yaml.tmpl`](../../../infra/kubernetes/kfp/online-parity-job.yaml.tmpl)):
a read-only comparison of DB 0, then Feast materialization of one bounded
window into an isolated, empty database, its comparison, and emptying that
database. It refuses to write to DB 0.

## 7. Model monitoring and retraining (ML-R1)

The Airflow DAG [`model_monitoring`](../../../data_platform/orchestration/airflow/dags/model_monitoring.py)
(manual; a daily schedule is optional) has three tasks:

1. **prepare_window** rebuilds one bounded canonical window with the training
   preparation code (once per window);
2. **evaluate_window** scores it with the monitored model and computes the PSI
   of every numeric input and of the score against the model's training
   baseline (WARNING ≥ 0.1, BREACH ≥ 0.2), plus PR-AUC and recall at 1 % FPR
   when the window has both classes; the result is an MLflow run in
   `fraud-monitoring`;
3. **trigger_retraining** submits the same KFP pipeline only when the decision
   recommends it: a decisive BREACH (`device_age_seconds` is reported but never
   decisive), enough matured labels, real data and split boundaries before the
   maturity cut-off. The window's dataset version, `label_as_of`, maturity and
   sampling are passed to the pipeline; the run name carries a hash of every
   parameter, so a repeat follows the identical run and any other input gets a
   new one.

The monitored model is an exact `model_version`, checked against the deployed
`model_identity.json`; its own `monitoring/baseline.json` and training manifest
must match the window. Unlabeled live transactions stay in drift windows with a
null label; supervised metrics use matured labels only.

This is batch re-scoring of canonical data, not of live prediction traffic.
`synthetic_amount_factor` scales `amount` inside the evaluation only; a
synthetic breach never recommends retraining. Retraining registers a new
version and never moves `production`.

## 8. Limitations

- **Feature Store.** See [FEATURE_STORE.md §11](FEATURE_STORE.md#11-limitations-and-future-improvements).
- **Label maturity.** Labels have no timestamp, so maturity is a proxy:
  7 days after the transaction, as of a fixed date.
- **Monitoring.** Batch windows of canonical data only; there is no
  prediction log yet. Thresholds are initial values, not tuned.
- **Promotion.** `production` is set by the owner; serving promotion uses the
  acceptance slot, without traffic splitting.
