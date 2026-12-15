# Training Pipeline, Model Registry, Serving and Monitoring

**Scope.** This report covers how the fraud model is built, recorded, served and
watched:

- the canonical training set and its lineage;
- the Kubeflow Pipelines run F9 that trained the current models;
- the MLflow registry and its aliases;
- serving through KServe and the Fraud API;
- batch monitoring with PSI and the retraining decision;
- the production scoring acceptance of 2026-12-08, with its latency and
  observability findings, and the correction of those findings the same
  evening.

Features come from the Feature Store ([FEATURE_STORE.md](FEATURE_STORE.md)). The
A/B experiment between the two models and the promotion of HGB v5 are in
[ML_AB_DESIGN.md](ML_AB_DESIGN.md).

**Evidence classes.** The report separates four classes of evidence:

- **Historical acceptance runs** (ML-1 on 2026-10-31, ML-R1 on 2026-12-05, F9
  and P4/P5 on 2026-12-07).
- **The 2026-12-08 production observation.** It covers the registry,
  deployments and Grafana/Prometheus, plus 600 scoring requests through the
  unchanged production route.
- **The 2026-12-08 evening observability correction** (18:50–19:45Z). The
  defects of §7.2 were fixed, the Fraud API and Feature API were rolled to a
  telemetry-only image, and 500 verification requests confirmed the dashboards
  against the request logs. Its serving results are reported in
  [OBSERVABILITY.md §2](../observability/OBSERVABILITY.md#2-ml-serving-metrics-fraud-api-feature-api-kserve)
  and its isolated A/B run in
  [ML_AB_DESIGN.md §6.6](ML_AB_DESIGN.md#66-isolated-rfhgb-ab-on-gke-2026-12-08).
- **Gaps** (§8).

The 2026-12-08 run is a **serving acceptance**: correct model, correct routing,
no errors. It is not a load or stress benchmark, and its latency numbers describe
one low-rate run.

Step-by-step operation is in [ML_R1_RUNBOOK.md](../../runbooks/edai2/ML_R1_RUNBOOK.md).

## Contents

1. [Architecture](#1-architecture)
2. [Implementation](#2-implementation)
3. [Lifecycle and orchestration](#3-lifecycle-and-orchestration)
4. [Validation methodology](#4-validation-methodology)
5. [Experimental setup](#5-experimental-setup)
6. [Results and analysis](#6-results-and-analysis)
7. [Observability](#7-observability)
8. [Known limitations](#8-known-limitations)
9. [Evidence index and references](#9-evidence-index-and-references)

---

## 1. Architecture

```mermaid
flowchart LR
    DP3["(1) canonical Delta lakehouse<br/>4 feat_ tables + Silver transactions + labels"] -->|"(2) Feast definitions"| OFFLINE["Feast Offline Store (DuckDB over Delta)"]
    DP3 -->|"(3a) online_parity bootstrap<br/>(one-off, 2026-12-05, 8,689 keys)"| REDIS["Feast Online Store<br/>Redis DB 0"]
    FW["Feature Writer<br/>(streaming)"] -->|"(3b) Feast push:<br/>in-place entity updates"| REDIS
    DP3 -->|"(3c) Airflow DAG<br/>feast_incremental_materialization"| RVER["Redis verification DBs 2–7"]
    OFFLINE -->|"(4) point-in-time training set (KFP artifact)"| KFP["Kubeflow Pipelines"]
    KFP -->|"(5) runs, metrics, model, lineage"| MLFLOW["MLflow tracking + registry"]
    MLFLOW -->|"(6) registered version"| BAKE["Serving image bake"]
    BAKE -->|"(7) digest-pinned predictor images"| KSERVE["KServe predictors<br/>fraud-detector-hgb (v5), fraud-detector-rf (v4)"]
    REDIS -->|"(8) online features"| API["Fraud API (FastAPI)<br/>router"]
    API -->|"(9) V2 infer"| KSERVE
    MON["(10) model_monitoring DAG"] -->|"(11) only when no retrain<br/>blocker remains (§3.5)"| KFP
```

*Figure ML-A — ML path as implemented on 2026-12-08, drawn for this report.
Notes:*

- *Canonical Delta is the source of offline Feast retrieval and of training
  (edges 2 and 4).*
- *Production Redis DB 0 is loaded in two ways. Edge (3a) is the one-off
  canonical bootstrap, which added 8,689 keys to 173,382 pre-existing keys
  (182,071). Edge (3b) is the Feature Writer's in-place updates of existing
  entity hashes; the count stayed at 182,071.*
- *Edge (3c): the Airflow DAG `feast_incremental_materialization` materializes
  the canonical Delta tables in bounded windows into isolated verification
  databases, with DataHub lineage (FS-01, accepted 2026-12-08). It refuses
  production DB 0. See
  [FEATURE_STORE.md §3.1](FEATURE_STORE.md#31-batch-materialization-dag-canonical-delta-fs-01).*

*The same paths, with the Writer's Delta write and the correction path, are
drawn in
[FEATURE_STORE.md Figure A](FEATURE_STORE.md#12-data-flow); the DB 0 key
history is in
[§3.2](FEATURE_STORE.md#32-production-online-store-provenance-of-the-db-0-keys).
Edge (7): since P3 there are two predictor InferenceServices, and the Fraud API
router selects between them (§2.4). Edge (11): retraining can move at most the
`challenger` alias; production promotion is a separate owner step.*

Training never reads the Online Store, and serving never recomputes historical
aggregates. The two paths share only the FeatureView definitions and the
41-input model contract:

- 31 historical features;
- 4 request fields;
- 6 request-time derived features.

Every boundary is linked by immutable identifiers: Delta versions, the
training-set SHA-256, the registry fingerprint, the git commit, image digests
and MLflow run IDs.

## 2. Implementation

### 2.1 Canonical training set

[`training/canonical.py`](../../../ai_platform/ml/training/canonical.py) builds
the training set in the Feast image (Python 3.11, Feast 0.68):

1. Reads Silver transactions and fraud labels from the canonical lakehouse.
2. Samples the transactions with
   `pmod(xxhash64(event_timestamp_us), 100) = 0`. This keeps about 1 % of
   transactions, independent of the label and reproducible in Spark SQL.
3. Keeps labels known as of `label_as_of` = 2026-05-31T23:59:59Z, for
   transactions at least 7 days older. Labels carry no assignment time, so
   7-day maturity from the transaction time is a proxy.
4. Retrieves the 31 features point-in-time through the DuckDB offline store over
   the canonical Delta tables. Labels are joined after retrieval and never passed
   to Feast.
5. Splits chronologically at fixed boundaries: validation from
   2026-04-16T12:14:11Z, test from 2026-05-09T02:38:44Z.

The output is a KFP `Dataset` artifact: Parquet per split plus a manifest. The
manifest records the Delta versions, the Feast registry fingerprint, the schema
and the file checksums. Nothing is written back to the lakehouse.

### 2.2 Pipeline (Kubeflow Pipelines)

[`pipeline.py`](../../../ai_platform/ml/pipelines/pipeline.py) (steps in
[`runtime.py`](../../../ai_platform/ml/pipelines/runtime.py)) is compiled into a
versioned package and runs on a standalone Kubeflow Pipelines 2.17.3
installation:

1. **Build the training set** (§2.1). Three read-only GCS FUSE volumes
   ([`canonical-data.yaml`](../../../infra/kubernetes/kfp/canonical-data.yaml))
   are mounted on this step only.
2. **Validate the split** against the manifest boundaries.
3. **Train four candidates in parallel:** a dummy baseline, logistic
   regression, random forest (RF) and histogram gradient boosting (HGB).
4. **Select** by validation PR-AUC, then F1. The test set is not used here.
5. **Evaluate** the winner on the held-out test set.
6. **Publish** the result to MLflow. With `ab_pair=true` this step is replaced
   by `publish-ab-pair`: RF (control) and HGB (candidate) are evaluated on the
   same rows and registered as two versions. Each version gets its own
   monitoring baseline and lineage tags, and no alias is set.

### 2.3 MLflow tracking and registry

[`mlflow_tracker.py`](../../../ai_platform/ml/tracking/mlflow_tracker.py)
records one parent run and one child run per candidate. Every registered version
carries the following lineage tags (Figure ML-4):

| Tag | Value |
|---|---|
| Dataset | `dataset_version` |
| Training set | `training_set_sha256` |
| Delta versions | `feature_table_versions`, `silver_transactions_version`, `silver_fraud_labels_version` |
| Feast | `feast_registry_sha256` |
| Labels and sampling | `label_as_of`, `sample_modulus` |
| Code and images | `git_commit_sha`, `runtime_image`, `feast_image` |
| A/B pair (pair runs only) | `ab_role`, `model_family`, `ab_pair_run_id` |

The parent run stores `reports/training_set_manifest.json`,
`reports/evaluation_gate.json` and `monitoring/baseline.json`. The last of these
holds the PSI reference bins of the training split.

| Alias | Set by | Rule |
|---|---|---|
| `challenger` | Pipeline | Only when the evaluation gate passes: strictly higher validation PR-AUC and Recall@1%FPR not lower than the reference |
| `production` | Owner | Only through [`promote_production.py`](../../../ops/mlops/promote_production.py) after verified traffic; the tracker refuses to set it |
| `candidate` | Legacy | Version 1 (ML-1, dataset `canonical-100gb-v1`); kept as history |

### 2.4 Serving: KServe and the Fraud API

**Model inside the image.**
[`bake_serving_image.py`](../../../ops/mlops/bake_serving_image.py) resolves an
exact MLflow version, validates the model and bakes it into a predictor image.
It records the model-tree digest and the run ID in `model_identity.json`. The
InferenceServices reference that image by digest and download nothing at
start-up, so a pod always serves exactly the model in its image.

| InferenceService (`fraud-serving`) | Model | Image digest |
|---|---|---|
| `fraud-detector-hgb` | v5, HGB, run `af56865e…` | `bf71e124…` |
| `fraud-detector-rf` | v4, RF, run `5c18ce95…` | `b7d1ee55…` |
| `fraud-detector` (legacy) | v1 | `cba90c22…`; not in the production route |

**Fraud API.** The Fraud API ([`server.py`](../../../ai_platform/inference/server.py),
image `fraud-api@sha256:6a69e413…` since 2026-12-08 18:54Z, revision 17; the
earlier `dbaf8b70…`, revision 16, differs only in telemetry and is the rollback
target) serves `POST /v1/fraud/predict` in four
steps:

1. Reads the 31 online features from Feast and Redis with the `production-v1`
   registry.
2. Adds the request fields and derived features.
3. Calls the predictor that the router selects, using the KServe V2 protocol.
4. Returns the probability with `served_arm`, `model_version` and the feature
   timestamp.

The router ([`ab_router.py`](../../../ai_platform/inference/ab_router.py)) reads
the ConfigMap `fraud-api-ab`. In production it holds the experiment
`fraud-production`: arm `hgb-champion` (v5) at weight 100 and arm `rf-standby`
(v4) at weight 0, Ready as the rollback target. The router is described in
[ML_AB_DESIGN.md §2](ML_AB_DESIGN.md#2-implementation).

### 2.5 Batch monitoring

[`model_monitoring`](../../../data_platform/orchestration/airflow/dags/model_monitoring.py)
is an Airflow DAG, manual by default, with three tasks:

1. **`prepare_window`** rebuilds one bounded canonical window with the training
   preparation code. Live transactions without labels stay in the window with a
   null label.
2. **`evaluate_window`**
   ([`monitoring/run.py`](../../../ai_platform/ml/monitoring/run.py)) re-scores
   the window with an exact registered version. Aliases and `latest` are refused.
   It checks the deployed `model_identity.json` against MLflow and the
   `production` alias, and computes:
   - PSI of every input and of the score against that model's own training
     baseline ([`drift.py`](../../../ai_platform/ml/monitoring/drift.py):
     WARNING ≥ 0.1, BREACH ≥ 0.2; `device_age_seconds` is reported but not
     decisive);
   - PR-AUC and Recall@1%FPR, but only with at least 1,000 matured labelled rows
     and 30 positives.
3. **`trigger_retraining`** submits the same F9 pipeline only when all of these
   hold:
   - a decisive BREACH;
   - a supervised evaluation;
   - real, not synthetic, data;
   - explicit split boundaries.

   Retraining registers a new version and never moves `production`.

This is batch re-scoring of canonical data, not monitoring of live prediction
traffic. The platform has no prediction log.

## 3. Lifecycle and orchestration

### 3.1 F9 training run of record

Run `90d5ecb6-770c-49e2-8a64-cc3562b80222` (`p3p4-ab-pair-166c146069c1`) in
experiment `f9-fraud-canonical` trained both production arms:

| Field | Value |
|---|---|
| Time | 2026-12-07 06:56:02Z to 07:11:57Z (15 min 55 s), `SUCCEEDED` |
| Parameters | `ab_pair=true`, `dataset_version=rehearsal-5gb-v1`, `label_as_of=2026-05-31T23:59:59Z`, git `ef0122e6` |
| Images | runtime `f9-kfp-runtime@sha256:45467ae0…`, Feast step `f9-feast-prep@sha256:03513a3b…` |
| Training set | 177,727 rows: train 129,947 (2,448 fraud), validation 28,085 (606), test 19,695 (398). The lineage field `training_set_sha256` (`97361969…`, in the image bake records) equals the manifest's `files_sha256` entry for `split=train/part-00000.parquet`; it identifies the train-split file, not the whole set ([manifest](../../evidence/edai2/mlops/final-20261208/raw/f9-training_set_manifest.json)) |
| Canonical versions | Silver transactions v2, fraud labels v0, all four feature tables v8; Feast registry `4e587533…` |
| MLflow | Pair parent run `a12488a9…`; v4 run `5c18ce95…` (`ab-control-random_forest`); v5 run `af56865e…` (`ab-candidate-hist_gradient_boosting`) |

![F9 pipeline graph](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-01_Kubeflow_F9_Pipeline_Graph.png)

*Figure ML-1 — KFP graph of run `90d5ecb6…`. All steps succeeded, including the
`ab_pair` condition branch. The Argo workflow object had been garbage-collected;
the graph comes from the pipeline spec and MLMD. Owner capture, 2026-12-08
(CP2).*

![F9 run details](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-02_Kubeflow_F9_Run_Details_Parameters.png)

*Figure ML-2 — Run details and input parameters of `90d5ecb6…`. Owner capture,
2026-12-08 (CP2).*

### 3.2 Model versions

| Version | Origin | Created | Alias on 2026-12-08 |
|---|---|---|---|
| 1 | ML-1, dataset `canonical-100gb-v1`, run `fd639926…` | 2026-10-31 | `candidate` (legacy) |
| 2 | ML-R1, RF, `rehearsal-5gb-v1`, feature tables v0 | 2026-12-05 | — |
| 3 | ML-R1, `rehearsal-5gb-v1`, feature tables v0 | 2026-12-05 | `challenger` |
| 4 | F9 pair, RF control | 2026-12-07 | — (standby arm) |
| 5 | F9 pair, HGB candidate | 2026-12-07 | `production` |

![RF vs HGB comparison](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-05_MLflow_RF_vs_HGB_Comparison.png)

*Figure ML-3 — MLflow comparison of the two F9 pair runs: `af56865e…` (HGB) and
`5c18ce95…` (RF). Each run's validation PR-AUC, test PR-AUC and test
Recall@1%FPR are in the parallel-coordinates plot. Owner capture, 2026-12-08
(CP2).*

![Registered versions](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-04_MLflow_Model_Registry_All_Versions.png)

*Figure ML-4 — Registered versions 1–4 of `fraud-detector`, with their lineage
tags: `challenger` on v3, `candidate` on v1 (`canonical-100gb-v1`), and v4 tagged
`ab_role: control`. Owner capture, 2026-12-08 (CP2).*

![Production version](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-03_MLflow_Model_Registry_Production.png)

*Figure ML-5 — Version 5 with alias `@production` and its lineage tags. Owner
capture, 2026-12-08 (CP2).*

### 3.3 From registration to production

HGB v5 reached production through three stages:

1. **A/B experiment (P4).** RF v4 was control and HGB v5 candidate.
2. **Owner-approved promotion (P5)** on 2026-12-07.
3. **Router change and alias.** The router now sends 100 % to `hgb-champion` and
   the alias reads `production=5`.

Full detail is in [ML_AB_DESIGN.md](ML_AB_DESIGN.md). The serving state was read
back on 2026-12-08 (Figures ML-6, ML-7).

![KServe model servers](../../evidence/edai2/mlops/final-20261208/screenshots/CP1-02_GKE_KServe_Model_Servers.png)

*Figure ML-6 — GKE Object Browser, namespace `fraud-serving`: InferenceServices
`fraud-detector`, `fraud-detector-hgb` and `fraud-detector-rf`. Owner capture,
2026-12-08 (CP1).*

![Promotion status](../../evidence/edai2/mlops/final-20261208/screenshots/CP1-05_Production_Promotion_Status.sanitized.png)

*Figure ML-7 — `promote_production status` at 15:55:33 local time (08:55:33Z),
after both predictors and the Fraud API reported Ready:*

- *`PROMOTED`;*
- *aliases candidate=1, challenger=3, production=5;*
- *router `fraud-production` with `hgb-champion` 100 (v5) and `rf-standby` 0 (v4);*
- *both arms Ready with 0 restarts, image digests `bf71e124bec4` and
  `b7d1ee555fe9`;*
- *Fraud API revision 16, 1 ready.*

*Sanitized publication copy: the terminal prompt lines (user, host, local path)
were cropped. Original: owner capture CP1-05, SHA-256 `c6ea1cf9…62e3`.*

### 3.4 Monitoring runs and the retraining decision

Experiment `fraud-monitoring` (ID 2) holds seven runs (Figure ML-8). The table
below was read from the MLflow API on 2026-12-08:

| Run | Model | Window start | Score PSI | Decision | Note |
|---|---|---|---:|---|---|
| `2373e2cf` | v5 | 2026-05-25T00:00:00Z (post-training week) | **0.10472** | **WARNING, retrain=false** | 8,523 rows, 0 labelled (P5, 2026-12-07) |
| `d6242a93` | v5 | 2026-05-09T02:38:44Z (test window) | 0.0809 | OK | PR-AUC 0.8198, Recall@1%FPR 0.8141 (P5) |
| `61c2aac6` | v4 | 2026-05-25T00:00:00Z | 0.0777 | OK | P3, 2026-12-07; no matured labels, so RETRAIN_HOLD |
| `975b9ef9` | v4 | 2026-05-09T02:38:44Z | 0.0718 | OK | P3; PR-AUC 0.8179 |
| `dbc64595` | v3 | 2026-03-01T00:00:00Z | 0.0795 | OK | ML-R1, 2026-12-05 |
| `ba75e1be` | v3 | 2026-05-09T02:38:44Z | 1.9024 | BREACH | ML-R1 run 2, `synthetic_shift=true`; `retrain=true` under the ML-R1 policy, resubmission reused KFP `82f67ac6` |
| `e5eb9d5e` | v2 | 2026-05-09T02:38:44Z | 0.0718 (max PSI 0.772, `device_age_seconds`) | BREACH | ML-R1 run 1, 2026-12-05; submitted KFP `82f67ac6`, which produced v3 (`challenger`) |

The BREACH runs belong to ML-R1 versions 2 and 3 and predate the current models
and the current policy. Under the ML-R1 policy `device_age_seconds` was
decisive and a synthetic shift was not a blocker, so both runs returned
`retrain=true`. Under the current policy (commit `ef0122e6`, 2026-12-07) neither
would: `device_age_seconds` is excluded and `SYNTHETIC_SHIFT` is a blocker. They
do not concern v4 or v5. Source: ML-R1 Airflow logs
`ml-r1/gcp-20261205/g3/dag-1-no-breach.log` (`reused_existing_run: false`) and
`dag-2-synthetic-breach-repeat.log` (`reused_existing_run: true`), described in
`docs/runbooks/edai2/ML_R1_RUNBOOK.md` §3.1 (outside this evidence set).

**Why WARNING and not retraining.** The decision file of run `2373e2cf`
([`monitoring-2373e2cf-decision.json`](../../evidence/edai2/mlops/final-20261208/raw/monitoring-2373e2cf-decision.json))
records:

- **Drift.** The highest decisive PSI is the score, at 0.10472. That is at or
  above the WARNING threshold 0.1 and below the BREACH threshold 0.2.
  `device_age_seconds` reached 0.942, but it is excluded from the decision by
  design: device age grows with calendar time for every device. Every other
  input is below 0.08.
- **Labels.** `label_as_of` 2026-05-31T23:59:59Z with 7-day maturity means labels
  are matured only until 2026-05-24T23:59:59Z. All 8,523 window rows are
  `immature_label_withheld`, so the supervised status is `NO_LABELS`.
- **Blockers.** `retrain_blockers` lists:
  - `NO_DECISIVE_DRIFT_BREACH`;
  - `RETRAIN_SPLIT_NOT_SET`;
  - `SUPERVISED_NO_LABELS`.

  With any blocker, `retrain` is false and `trigger_retraining` is skipped.
- **Identity.** `DEPLOYED_IDENTITY_MATCHES_REGISTRY` (v5, run `af56865e…`,
  `production_alias_version` 5), `synthetic_shift` false.

The correct operational reading is **RETRAIN_HOLD**. The score distribution in
the last week has moved enough to watch, but there is neither a decisive breach
nor any matured label to show a quality drop. A retrain on this window would
have no supervised target.

![Monitoring runs](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-06_MLflow_Monitoring_Runs.png)

*Figure ML-8 — `fraud-monitoring` runs with `score_psi`, `decision` and
`retrain`. The top row is `2373e2cf` (WARNING, false), the second is `d6242a93`
(OK). Relative times are as of 2026-12-08. Owner capture (CP2).*

![Retrain hold](../../evidence/edai2/mlops/final-20261208/screenshots/CP2-07_MLflow_Monitoring_Retrain_Hold.sanitized.png)

*Figure ML-9 — Run `2373e2cf79e04c6cb38a727c42593eb5`:*

- *metrics `score_psi` = `max_psi` = 0.10472, `rows` 8,523, `labeled_rows` 0;*
- *tags `decision: WARNING`, `retrain: false`, `model_version: 5`,
  `synthetic_shift: false`;*
- *source `run.py` at commit `0d732d2`.*

*Sanitized publication copy: the value of the "Created by" field (an OS user
name) was masked. Original: owner capture CP2-07, SHA-256 `03b7979a…3e4c`.*

The Airflow grid of the `model_monitoring` DagRun is not part of the accepted
evidence. Its owner screenshot is **PENDING**; the preserved Airflow database is
`ml-promotion/20261207/airflow-model-monitoring-p5-preserved-20261208.db`.

### 3.5 Monitoring-to-retraining lifecycle and what was exercised

The chain has six steps:

1. **Window.** `prepare_window` builds one bounded canonical window. Labels
   newer than `matured_until` (`label_as_of` minus the maturity days) are
   withheld.
2. **Evaluation.** `evaluate_window` scores the window with one exact
   registered version. It computes PSI and, if there are enough matured labels,
   PR-AUC and Recall@1%FPR. Every run is logged to MLflow `fraud-monitoring`.
3. **Policy decision.** [`run.py`](../../../ai_platform/ml/monitoring/run.py)
   collects blockers:

   | Blocker | Condition |
   |---|---|
   | `NO_DECISIVE_DRIFT_BREACH` | drift status is not BREACH (`device_age_seconds` excluded) |
   | `SYNTHETIC_SHIFT` | the window was shifted synthetically |
   | `SUPERVISED_<status>` | the supervised evaluation did not complete, e.g. `NO_LABELS` (fewer than 1,000 matured rows or 30 positives) |
   | `RETRAIN_SPLIT_NOT_SET` | the retraining split dates (`retrain_validation_start`, `retrain_test_start`) are missing or unparsable |
   | `RETRAIN_SPLIT_NOT_BEFORE_MATURITY` | the split dates are not ordered before `matured_until` |

   `retrain` is true only when no blocker remains.
4. **Conditional retraining.** `trigger_retraining` exits with code 99 when
   `retrain` is not true, and the DAG marks the task *skipped*
   (`skip_on_exit_code`). Otherwise it submits the F9 pipeline to KFP. A
   resubmission with the same parameters reuses the existing run
   (`reused_existing_run`).
5. **KFP and MLflow.** The pipeline trains, registers a new version and applies
   the challenger gate. It can move at most the `challenger` alias. The
   retraining request records `promotion: NONE (new version is a candidate;
   promotion is an owner step)`.
6. **Promotion.** Production changes only through an owner-run A/B experiment
   and `promote_production` ([ML_AB_DESIGN.md](ML_AB_DESIGN.md)).

**Monitoring never promotes a model to production, and it triggers retraining
only when every blocker clears.** The DAG is manual (`schedule=None`) and runs
on local Airflow; KFP and MLflow run on GKE.

| Lifecycle part | Implemented | Executed | Where / when |
|---|---|---|---|
| Window, evaluation, MLflow logging | yes | yes | P3 and P5, 2026-12-07 (runs `975b9ef9`, `61c2aac6`, `d6242a93`, `2373e2cf`); local Airflow, GKE MLflow |
| Current policy, hold branch (`retrain=false`, task skipped) | yes | yes | `2373e2cf`, three blockers (§3.4) |
| Current policy, retrain branch to KFP to MLflow | yes; unit tests in `tests/unit/test_ml_m3_monitoring_contract.py` | **not exercised on GKE** | no real window under the current policy has cleared every blocker |
| Retrain branch to KFP to MLflow to challenger gate | yes | yes, **older ML-R1 policy only** | 2026-12-05: `e5eb9d5e` to KFP `82f67ac6` to v3, gate PASS vs dummy, `challenger=3`; the repeat reused the run |
| Automatic production promotion | **no, by design** | — | production changes only through `promote_production` |

The retrain branch has run end to end on GKE once, under a policy that has
since been tightened (`ef0122e6`). Under the current policy it is implemented
and unit-tested, but not exercised on GKE (ML-L9).

## 4. Validation methodology

| Claim | Method | Reference |
|---|---|---|
| Training set is point-in-time correct | Feast DuckDB PIT join, already validated against an independent Delta lookup (G-FEAST-1) | [FEATURE_STORE.md §6.1](FEATURE_STORE.md#61-canonical-offline-retrieval-on-gke-g-feast-1) |
| Split is chronological | Pipeline step 2 checks every row against the manifest boundaries | Manifest |
| Model quality | Validation selection, then one held-out test evaluation: PR-AUC and Recall@1%FPR | Labels as of `label_as_of` |
| Deployed model = registered model | Bake record = MLflow run and tags = InferenceService image = running imageID | `promote_production route` checks; `model_identity.json` |
| Served value = offline value | Delta oracle: score 100 entities offline from canonical Delta and compare with the served score | [ML_AB_DESIGN.md §6](ML_AB_DESIGN.md#6-results-and-analysis) |
| Production route serves v5 only | Per-request log: assigned arm, served arm, `model_version`, fallback, HTTP status | Gate in `ml_ab_traffic` / `promote_production` |
| Request accounting | Prometheus counter snapshots before and after each traffic window, gate-only count by `@` difference | `09-counters-*.json` |
| Latency | Client timing per request; server `http_server_request_duration_seconds` (seconds buckets) | §7 |

Online traffic has no labels, so it is never used as evidence of model quality.

## 5. Experimental setup

### 5.1 Production scoring acceptance (2026-12-08, Option C)

- **Cluster.** GKE `ewallet-dev`, 5 × e2-standard-4; the resize from 0 to 5
  started at 08:51:08Z ([sleep receipt](../../evidence/edai2/mlops/final-20261208/raw/15-sleep-SLEEP_RECEIPT.md)).
  Both arms and the Fraud API were Ready before the first read. The node and
  pod readiness polls are not part of the evidence set.
- **Production state, read before traffic and unchanged throughout:**
  - router `fraud-production` (`hgb-champion` 100 v5 / `rf-standby` 0 v4);
  - aliases candidate=1, challenger=3, production=5;
  - Fraud API revision 16 (`dbaf8b70…`; replaced by revision 17 at 18:54Z, after this run);
  - Redis DB 0 182,071 keys; Flink job list empty.
- **Client.** A temporary in-cluster runner pod `ml-ab-traffic-runner`
  ([`ml_ab_incluster.sh`](../../../scripts/experiments/ml_ab_incluster.sh)). It
  is stdlib only, uses the existing `real-load-runner` NetworkPolicies, and was
  deleted before sleep. Traffic from the laptop was ruled out because a
  port-forward probe on 2026-12-07 lost 71/200 requests to transport resets.
- **Entities.** Canonical entities whose latest Redis rows lie in the final
  window of the dataset (2026-05-31). This is the F08 latest-snapshot
  limitation.
- **Plan.** Every window was bracketed by counter snapshots, and no request was
  retried:
  1. warm-up: 20 users × 1 request;
  2. gate: 300 users × 2 requests = 600;
  3. separately, the read-only Feature API run described in
     [FEATURE_STORE.md §6.3](FEATURE_STORE.md#63-production-online-state-and-the-2026-12-08-feature-api-run).
- **No changes.** Routing, aliases, deployments and dashboards were not changed.

### 5.2 Historical serving runs

| Run | Date | What it showed |
|---|---|---|
| ML-1 KServe deployment | 2026-10-31 | `fraud-detector` v1 Ready, Fraud API prediction with model version 1 |
| N13/N15 runtime captures | 2026-11-04/05 | V2 readiness, 41 inputs; Fraud API request reached KServe (correlated request ID) |
| P3 cutover | 2026-12-07 | 300 entities: 300/300 HTTP 200, RF v4, 0 Redis/Delta mismatches, oracle score = served score |
| P5 C3 / C6 retry | 2026-12-07 | 600/600 HGB v5 each; client p95 0.219 s / 0.220 s |

## 6. Results and analysis

### 6.1 Model quality (F9 pair, held-out test)

| Metric | RF v4 (control) | HGB v5 (candidate) | HGB − RF |
|---|---:|---:|---:|
| Validation PR-AUC | 0.8316 | 0.8259 | −0.0057 |
| Validation Recall@1%FPR | 0.8102 | 0.8185 | +0.0083 |
| Test PR-AUC | 0.8179 | 0.8198 | +0.0019 |
| Test Recall@1%FPR | 0.8065 | 0.8141 | +0.0075 |
| Decision threshold | 0.6845 | 0.9754 | — |

On 398 test frauds, Recall@1%FPR 0.8141 against 0.8065 is 324 against 321 cases
detected. The difference is three cases. HGB is not worse than RF on either test
metric, within the non-inferiority limits of the A/B policy (PR-AUC −0.01,
recall −0.02). It is **not** a significant improvement. RF had the higher
validation PR-AUC, which is why plain winner selection would have chosen RF; the
pair mode keeps both for the A/B decision.

PR-AUC is used rather than accuracy because frauds are about 2 % of
the training set (3,452 of 177,727 rows). Accuracy would reward predicting "not fraud" for
everything.

### 6.2 Production scoring acceptance (2026-12-08)

| Window (UTC) | Requests | Users | HTTP 200 | Served | Fallback / version leak / non-sticky | Client p50 / p95 |
|---|---:|---:|---:|---|---|---|
| Warm-up 09:29:58–09:30:31 | 20 | 20 | 20 | `hgb-champion` v5 × 20 | 0 / 0 / 0 | 0.056 / 0.069 s |
| **Gate 09:30:41–09:31:47** | **600** | **300** | **600** | **`hgb-champion` v5 × 600; `rf-standby` 0** | **0 / 0 / 0** | **0.059 / 0.074 s** |

Assignment check over the 300 gate users: 100.0 % `hgb-champion`, χ² 0.0
(critical value 10.828).

**Counter accounting** (`fraud_ab_requests_total{experiment="fraud-production",
served_arm="hgb-champion", model_version="5", fallback="false",
outcome="success"}`):

| Snapshot | Time | Value |
|---|---|---:|
| Before warm-up | 09:29:43Z | no series |
| After warm-up | 09:30:35Z | 20 |
| After gate | 09:31:56Z | 620 |
| After Feature API run | 09:35:59Z | 620 |

The gate contributed 620 − 20 = **600** requests, the same as the client log.
`fraud_ab_candidate_failures_total` had no series, and `fraud_inference_requests_total`
moved identically (20 to 620).

After the gate the status was still `PROMOTED`, production=5 and revision 16. The
same was true after the Feature API run and at sleep (10:00:32Z).

![Scoring summary](../../evidence/edai2/mlops/final-20261208/screenshots/CP4-06_Production_Scoring_Summary.sanitized.png)

*Figure ML-10 — `jq` over the run's `11-gate/production-config/summary.json` and
`12-status-after-gate.json` (`$E` = the 2026-12-08 GKE evidence directory):*

- *600 requests, 300 users, 0 failed, 0 fallbacks, 0 version leaks;*
- *`hgb-champion` 100.0 %;*
- *`PROMOTED`, production=5, revision 16.*

*Sanitized publication copy: the prompt lines (user, host, local path) were
cropped. Original: owner capture CP4-06, SHA-256 `803f4614…3e53`.*

![600 successful requests](../../evidence/edai2/mlops/final-20261208/screenshots/CP4-04_Grafana_600_Successful_Requests.png)

*Figure ML-11 — Grafana Explore, gate-only count. The query takes the difference
between two instants: `sum by (…) (fraud_ab_requests_total{job="fraud-api-pods"}
@ 1796722316)` minus the same expression `@ 1796722235` (09:31:56Z minus
09:30:35Z). It returns one series, `fraud-production / hgb-champion / 5 /
fallback=false / success`, with value **600**. Owner capture, 2026-12-08 (CP4).*

**Analysis.** The run accepts the serving path end to end: the router, the v5
predictor, Feast reads on DB 0 and response attribution. It does not reproduce
the historical 90/10 or 50/50 splits; see
[ML_AB_DESIGN.md §6.5](ML_AB_DESIGN.md#65-2026-12-08-production-scoring-acceptance-not-an-ab-rerun).
At about 9 requests per second, from one client, for about one minute, it says
nothing about capacity, saturation or autoscaling.

### 6.3 Latency and its attribution

| Measure (gate window) | Value | Source |
|---|---:|---|
| Client p50 / p95 | 0.059 / 0.074 s | Runner log, 600 requests |
| Server `/v1/fraud/predict` p95 | 0.0740 s | `histogram_quantile(0.95, …http_server_request_duration_seconds_bucket{job="fraud-api-pods", http_route="/v1/fraud/predict"}[1m])` |
| Mean model call (`fraud_ab_model_latency_seconds`, sum/count) | 0.029 s | Fraud API |
| Mean KServe infer (`backend_client_latency_seconds`, kserve) | 0.029 s | Fraud API |
| Mean Feast `get_features` (`backend_client_latency_seconds`, feast-online) | 0.0076 s | Fraud API |

The client and server p95 agree within 1 ms, so the in-cluster network adds
little. Of a typical request, about 0.029 s is the predictor call and about
0.008 s is the Redis/Feast read. The rest is request handling, feature assembly
and response. Means are used for the stages because, in this run, their
histograms had wrong buckets (OD-1). Sum and count are unaffected by buckets, so
the means are valid. After the OD-1 correction the percentiles are available:
on the 2026-12-08 evening verification traffic, KServe `infer` p95 was 0.049 s
and Feast `get_features` p95 0.0096 s, with a request p95 of 0.074 s
([OBSERVABILITY.md §2.2](../observability/OBSERVABILITY.md#22-corrections-accepted-on-gke-2026-12-08)).

The P5 gates of 2026-12-07 measured a client p95 of 0.219 s, and the P4 stages
0.16–0.23 s. Those runs started shortly after a Fraud API rollout; the
2026-12-08 run started about 35 minutes after wake. Each figure comes from one
run whose conditions were not controlled, so no trend or improvement is claimed.

![Predict p95](../../evidence/edai2/mlops/final-20261208/screenshots/CP4-05_Grafana_Fraud_API_Predict_p95.png)

*Figure ML-13 — Grafana Explore, server p95 of `/v1/fraud/predict` from the
seconds-bucket HTTP histogram: 0.0738–0.0746 s over the gate window. Owner
capture, 2026-12-08 (CP4).*

## 7. Observability

### 7.1 What is collected

- **Fraud API (OpenTelemetry to Prometheus):**
  - HTTP server metrics per route;
  - router counters (`fraud_ab_requests_total`, `fraud_ab_candidate_failures_total`,
    `fraud_ab_positive_predictions_total`);
  - stage and backend histograms
    ([`ab_telemetry.py`](../../../ai_platform/inference/ab_telemetry.py),
    [`observability.py`](../../../ai_platform/inference/observability.py)).
- **Kubernetes:** cAdvisor and kubelet for CPU and memory.
- **Grafana:** on 2026-12-08 at the time of this run, nine E-Wallet dashboards
  in the provisioned folder (dashboard list in
  [ML_AB_DESIGN.md](ML_AB_DESIGN.md#7-observability-and-telemetry)). The A/B
  dashboard was added with the experiment API values the same evening.
- **Since the evening correction:** per-pod jobs for the Fraud API and Feature
  API, per-InferenceService jobs for RF v4 and HGB v5, and a two-column ML
  Platform dashboard
  ([OBSERVABILITY.md §2.1](../observability/OBSERVABILITY.md#21-instrumentation-and-collection)).

Prometheus keeps 24 h in pod-local storage, so the series of 2026-12-07 no longer
exist. Series needed as evidence are exported before the cluster sleeps and
replayed locally
([OBSERVABILITY.md §2.5](../observability/OBSERVABILITY.md#25-retention-and-replay)).

![Prometheus application targets](../../evidence/edai2/mlops/final-20261208/screenshots/CP3-01_Prometheus_Application_Targets.png)

*Figure ML-14 — Prometheus target health on 2026-12-08: `feature-api-pods`,
`fraud-api`, `fraud-api-pods`, `kserve-fraud-detector` and
`kubernetes-cadvisor` (5/5) are UP. `kserve-fraud-detector` scrapes the legacy
predictor only (OD-6). Owner capture (CP3).*

### 7.2 Observability defects (recorded 2026-12-08) and their correction

The owner accepted the 2026-12-08 dashboards as functional evidence only, **not
as benchmarks**. Six defects explain every misleading panel:

| ID | Defect | Effect | Correct reading |
|---|---|---|---|
| OD-1 | OpenTelemetry default histogram boundaries (0, 5, 10, 25, … , designed for milliseconds) on histograms recorded in seconds: `fraud_ab_model_latency_seconds`, `fraud_inference_stage_latency_seconds`, `backend_client_latency_seconds`, `feast_feature_freshness_seconds` | Every observation (~0.03 s) falls into the first bucket (0, 5]. `histogram_quantile(0.95)` interpolates to 0.95 × 5 = **4.75 s**, which is an artefact | Use `http_server_request_duration_seconds` (p95 0.074 s) or sum/count means |
| OD-2 | The ML Platform dashboard queries `ewallet_backend_client_*` and `ewallet_feast_feature_freshness_seconds`; the code exports unprefixed names | Three empty panels | Query the unprefixed names |
| OD-3 | `sum(increase(fraud_inference_requests_total{job="fraud-api"}[$__range]))` extrapolates to the window edges; the Fraud API pod is also scraped by two jobs (`fraud-api`, `fraud-api-pods`) | "Total requests" reads **654.52 ≈ 655** for a raw counter of 620 | Instant difference on one job (Figure ML-11): gate = **600**; session = 620 (20 warm-up + 600) |
| OD-4 | `feature_api_requests_total` is recorded only on `/v1/features/lookup` | Feature API panels are empty for the internal endpoint | Use HTTP server metrics by route |
| OD-5 | `ab-experiments.json` is rendered only when Helm `modelExperiments.enabled` (false) | No A/B dashboard is deployed | See [ML_AB_DESIGN.md §7](ML_AB_DESIGN.md#7-observability-and-telemetry) |
| OD-6 | The `kserve-fraud-detector` scrape job targets the legacy v1 predictor | No predictor-side metrics for `fraud-detector-rf` / `-hgb` | Fraud API client-side backend metrics |

The p95 of about 4.75 s and the count of 655 are therefore **not results**. The
results are those in §6.2 and §6.3.

**Correction (2026-12-08, 18:50–19:45Z).** All six defects were corrected and
verified on GKE the same evening: second-scale buckets (OD-1), API series in the
panels (OD-2), one per-pod job and exact range counts (OD-3), the Feature API
counters kept as designed and verified (OD-4), the A/B dashboard deployed
(OD-5), and per-InferenceService predictor jobs (OD-6). The verification sent
500 requests and the ML Platform dashboard showed 500, with 0 failures. The
changes, the verification and Figure OBS-1 are in
[OBSERVABILITY.md §2.2–2.4](../observability/OBSERVABILITY.md#22-corrections-accepted-on-gke-2026-12-08).
Figures ML-11 to ML-14 remain the record of the morning run, before the
correction.

![Serving dashboard](../../evidence/edai2/mlops/final-20261208/screenshots/CP4-01_Grafana_Serving_Request_Rate.png)

*Figure ML-12 — "E-Wallet Serving Load and Autoscaling", 2026-12-08 16:30:30–16:32:30
local time (09:30:30–09:32:30Z):*

- *"Fraud API request rate" peaks at about 13 req/s during the gate;*
- *"Fraud API p95", "Feast backend p95" and "KServe inference p95" sit flat at
  4.75 s: the OD-1 artefact, not a latency;*
- *the Feature API panels show No data (OD-4).*

*Owner capture (CP4); shown to document the defects, not as a benchmark. The
corrected dashboard is Figure OBS-1 in
[OBSERVABILITY.md §2.3](../observability/OBSERVABILITY.md#23-verification-traffic).*

## 8. Known limitations

The Type column says whether closing an item needs new code or deployment
(**implementation**), only a new run or capture (**evidence**), or both.

| # | Limitation | Type |
|---|---|---|
| ML-L1 | **Serving acceptance, not a benchmark.** 600 requests at about 9 req/s from one client; no load, stress, soak or autoscaling result is claimed | Evidence |
| ML-L2 | **Latest-snapshot serving (F08).** Redis holds the latest row per entity, and traffic used entities whose latest rows are from the end of the dataset. Live asynchronous scoring of new transactions was not demonstrated, so the 2026-12-08 run is reproducible only against that snapshot | Implementation |
| ML-L3 | **Observability defects OD-1 to OD-6** (§7.2): corrected and verified on GKE on 2026-12-08 ([OBSERVABILITY.md §2.2](../observability/OBSERVABILITY.md#22-corrections-accepted-on-gke-2026-12-08)). Remaining: the agent and MCP tool images still use default histogram buckets for their `ewallet_backend_client_*` series | Closed for the ML serving path |
| ML-L4 | **Monitoring is batch re-scoring** of canonical windows. There is no prediction log; thresholds are initial values; the latest window has no matured labels | Implementation |
| ML-L5 | **Label maturity is a proxy:** 7 days after the transaction, as of a fixed date | Implementation |
| ML-L6 | **Small quality difference.** HGB v5 vs RF v4 is three detected frauds on one test split and one seed | Evidence |
| ML-L7 | **Dormant legacy environment.** The Fraud API Deployment still names the legacy predictor (`EWALLET_KSERVE_BASE_URL=fraud-detector-predictor`, `EWALLET_MODEL_VERSION=1`). It is inert while the router ConfigMap is mounted. `promote_production rollback` is a deliberate demotion to RF v4 that deletes the `production` alias, not a recovery of HGB v5; see [ML_AB_DESIGN.md §3.2](ML_AB_DESIGN.md#32-executed-rollbacks-and-recovery-of-the-current-production-state) | Implementation |
| ML-L8 | **Router changes restart the Fraud API.** The first requests after a rollout can time out (seen in P5 attempt 1). `ml_ab.sh stage` changes the production router; A/B stages are now run on the isolated experiment API, which restarts only its own pod ([ML_AB_DESIGN.md §2.5](ML_AB_DESIGN.md#25-isolation)) | Implementation (production router changes) |
| ML-L9 | **Retrain branch not exercised under the current policy.** It ran on GKE only under the older ML-R1 policy (§3.5) | Evidence |
| ML-L10 | **Airflow `model_monitoring` grid screenshot PENDING**; the evidence is the MLflow run and the decision file | Evidence |
| ML-L11 | **Prometheus retention is 24 h** in pod-local storage; historical series are not kept on the cluster. Evidence series are exported before sleep and replayed locally ([OBSERVABILITY.md §2.5](../observability/OBSERVABILITY.md#25-retention-and-replay)); the 2026-12-07 series were lost before this existed | Implementation (durable storage not added) |
| ML-L12 | **Feature freshness depends on a partially accepted streaming lifecycle.** The P1 bootstrap watermark fix has not run on GKE, and Feature Writer failure and recovery are proven locally only. The canonical materialization DAG (FS-01) loads verification databases only; production DB 0 is still loaded by the one-off bootstrap and the Feature Writer. See [FEATURE_STORE.md §8](FEATURE_STORE.md#8-known-limitations) | Implementation and evidence |

## 9. Evidence index and references

### 9.1 Published evidence (this report)

Directory
[`mlops/final-20261208/`](../../evidence/edai2/mlops/final-20261208/SHA256SUMS)
holds 26 files, verified by `sha256sum -c SHA256SUMS`. All screenshots are owner
captures from 2026-12-08, accepted at checkpoints CP1–CP4. Unless marked
sanitized, they are byte-identical copies.

| File | Figure | Note |
|---|---|---|
| `screenshots/CP2-01_Kubeflow_F9_Pipeline_Graph.png` | ML-1 | |
| `screenshots/CP2-02_Kubeflow_F9_Run_Details_Parameters.png` | ML-2 | |
| `screenshots/CP2-05_MLflow_RF_vs_HGB_Comparison.png` | ML-3 | |
| `screenshots/CP2-04_MLflow_Model_Registry_All_Versions.png` | ML-4 | |
| `screenshots/CP2-03_MLflow_Model_Registry_Production.png` | ML-5 | |
| `screenshots/CP1-02_GKE_KServe_Model_Servers.png` | ML-6 | |
| `screenshots/CP1-05_Production_Promotion_Status.sanitized.png` | ML-7 | Crop of rows 198–1598 of the original (`c6ea1cf9…62e3`) |
| `screenshots/CP2-06_MLflow_Monitoring_Runs.png` | ML-8 | |
| `screenshots/CP2-07_MLflow_Monitoring_Retrain_Hold.sanitized.png` | ML-9 | "Created by" value masked; original `03b7979a…3e4c` |
| `screenshots/CP4-06_Production_Scoring_Summary.sanitized.png` | ML-10 | Crop of rows 95–333 of the original (`803f4614…3e53`) |
| `screenshots/CP4-04_Grafana_600_Successful_Requests.png` | ML-11 | |
| `screenshots/CP4-01_Grafana_Serving_Request_Rate.png` | ML-12 | |
| `screenshots/CP4-05_Grafana_Fraud_API_Predict_p95.png` | ML-13 | |
| `screenshots/CP3-01_Prometheus_Application_Targets.png` | ML-14 | |
| `raw/05-kfp-run-90d5ecb6.json` | §3.1 | KFP API record of the F9 run |
| `raw/06-mlflow-v4.json`, `raw/06-mlflow-v5.json` | §3.2 | MLflow version records with lineage tags |
| `raw/monitoring-2373e2cf-decision.json` | §3.4 | Monitoring decision (WARNING, retrain false) |
| `raw/10-warmup-summary.json`, `raw/11-gate-summary.json` | §6.2 | Runner summaries |
| `raw/09-counters-0-before-warmup.json` … `09-counters-2-after-gate.json` | §6.2 | Counter snapshots |
| `raw/12-status-after-gate.json` | §6.2 | `promote_production status` after the gate |
| `raw/15-sleep-SLEEP_RECEIPT.md` | §5.1 | Final readback and sleep |
| `raw/f9-training_set_manifest.json` | §3.1 | F9 training-set manifest: rows, per-split counts and `files_sha256`; copy of `p3-p4/gke-integrated-20261207/04-mlflow/v5-reports_training_set_manifest.json` |

The 2026-12-08 evening correction and the isolated A/B run are published in
[`mlops/od-ml-ab-20261209/`](../../evidence/edai2/mlops/od-ml-ab-20261209/SHA256SUMS),
indexed in [ML_AB_DESIGN.md §9.1](ML_AB_DESIGN.md#91-published-evidence-this-report);
its ML Platform capture is Figure OBS-1 of
[OBSERVABILITY.md](../observability/OBSERVABILITY.md#23-verification-traffic).

The owner screenshots that were accepted but not selected (CP1-01 nodes, CP1-04
Fraud API Deployment, CP3-02 infrastructure targets, CP4-02 serving resources)
are kept in the campaign evidence only. They duplicate facts already shown.

### 9.2 Historical evidence in the repository

- **ML-1 (2026-10-31).** KFP run `dc29f5cc-cc9e-49ae-b861-eacddd6269b5`;
  validation PR-AUC 0.802, test 0.864 on the legacy 100 GB snapshot. Figures:
  - [runs](../../evidence/edai2/screenshots/mlops/01_kfp_runs.png);
  - [graph](../../evidence/edai2/screenshots/mlops/02_kfp_run_graph.png);
  - [details](../../evidence/edai2/screenshots/mlops/03_kfp_run_details.png);
  - [MLflow v1](../../evidence/edai2/screenshots/mlops/08_mlflow_model_version_1.png).
- **Serving (2026-10-31).**
  [InferenceService Ready](../../evidence/cloud/mlops-campaign-20261031/screenshots/07_kserve_inferenceservice_ready.png)
  and [Fraud API prediction](../../evidence/cloud/mlops-campaign-20261031/screenshots/11_fraud_api_prediction.png).
- **N13/N15 runtime (2026-11-04/05).**
  [KServe live](../../evidence/edai2/screenshots/runtime/05_kserve_inferenceservice_live.png),
  [V2 metadata](../../evidence/edai2/screenshots/runtime/06_kserve_v2_metadata_live.png),
  [prediction with correlated log](../../evidence/edai2/screenshots/runtime/07_fraud_api_prediction_kserve_correlated_live.png).

### 9.3 Campaign evidence outside the repository

These paths are on the operator workstation, under `~/ewallet-evidence/`:

| Topic | Path |
|---|---|
| F9, P3 serving, first P4 attempt | `p3-p4/gke-integrated-20261207/P3_P4_INTEGRATED_GKE_FINAL_REPORT.md` |
| Registry cutover, P4 stages | `p3-p4/closure-20261207/ML_CLOSURE_FINAL_REPORT.md` |
| P5 promotion, monitoring v5 | `ml-promotion/20261207/ML_PROMOTION_FINAL_REPORT.md`, `monitoring-v5/` |
| 2026-12-08 run | `final-evidence/20261208/gke/LEDGER.md` (+ `SHA256SUMS`, 73 files) |
| Defect fix plan | `final-evidence/20261208/OBSERVABILITY_FIX_AND_AB_RERUN_PLAN.md` |
| Defect correction and isolated A/B | `od-ml-ab-20261208T181507Z/FINAL_ACCEPTANCE_SUMMARY.md` |

### 9.4 Source

[`pipeline.py`](../../../ai_platform/ml/pipelines/pipeline.py) ·
[`canonical.py`](../../../ai_platform/ml/training/canonical.py) ·
[`mlflow_tracker.py`](../../../ai_platform/ml/tracking/mlflow_tracker.py) ·
[`bake_serving_image.py`](../../../ops/mlops/bake_serving_image.py) ·
[`server.py`](../../../ai_platform/inference/server.py) ·
[`ab_router.py`](../../../ai_platform/inference/ab_router.py) ·
[`monitoring/run.py`](../../../ai_platform/ml/monitoring/run.py) ·
[`drift.py`](../../../ai_platform/ml/monitoring/drift.py) ·
[`model_monitoring.py`](../../../data_platform/orchestration/airflow/dags/model_monitoring.py) ·
[`promote_production.py`](../../../ops/mlops/promote_production.py)
