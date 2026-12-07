# ML Platform — handoff for the architecture-diagram phase (state at 2026-12-07, after P5 promotion)

Source of truth for the components and flows to draw. Verified results: [ML_R1_RUNBOOK.md §6](ML_R1_RUNBOOK.md#6-p3p4-integrated-lifecycle-on-gke-verified-2026-12-07).
Only verified behaviour is listed; limits are marked.

## 1. Components (GKE `ewallet-dev`, asleep between campaigns)

| Layer | Component | Namespace / location | Identity |
|---|---|---|---|
| Canonical data | Delta lakehouse `lakehouse-v2` (silver.transactions v2, silver.fraud_labels v0, 4 feature tables v8) | GCS `ewallet-data-ai-platform-hg26-rehearsal-5gb-data` | managed folders, read-only to ML |
| Feature registry | Feast registry `rehearsal-5gb-v1/online/production-v1/registry.db` (project `ewallet_fraud_online`, 4 feature views, 31 features) | same bucket, managed folder | objectViewer: feature-writer, ewallet-feature-api, ewallet-fraud-api |
| Online store | Redis `feature-store/redis-0`, DB 0, latest row per entity | feature-store | Secret `feast-online-redis` |
| Training | KFP 2.17.3 pipeline F9 (`ab_pair` branch), runtime image `f9-kfp-runtime@45467ae0`, Feast prep image `f9-feast-prep@03513a3b` | kubeflow | GSA `ewallet-training` |
| Registry / tracking | MLflow `fraud-detector` v5 HGB (production), v4 RF (standby); aliases candidate=1, challenger=3, production=5 | ml-platform | — |
| Serving | KServe `fraud-detector-rf` (v4), `fraud-detector-hgb` (v5), production `fraud-detector` (v1); model-inside-image, V2 protocol | fraud-serving | — |
| API | Fraud API (Feast online read → assembler 41 inputs → router → KServe); Feature API (lookup) | ml-platform | KSA `fraud-api` → GSA `ewallet-fraud-api` (Workload Identity) |
| Router | sticky `ABRouter`, ConfigMap `fraud-api-ab`; production config `fraud-production`: HGB v5 first (control, 100), RF v4 standby (0); A/B config `ml-ab-rf-hgb` (salt `p4-rf-hgb-1`) used for CANARY/AB | ml-platform | — |
| Monitoring | Airflow DAG `model_monitoring` (local), MLflow experiment `fraud-monitoring` | laptop + MLflow | — |
| Experiment / release tooling | `ml_ab.sh` (deploy-arm, stage), `ml_ab_stage` (render/observe/decide), `ml_ab_incluster.sh` runner pod (temporary), `ops/mlops/promote_production.py` (snapshot/route/alias/rollback) | repo / ml-platform | — |

## 2. Flows to draw

1. **Training:** canonical Delta → Feast prep (PIT training set, sha `97361969…`) → train RF + HGB → evaluate → `publish-ab-pair` → MLflow v4 / v5 (no alias).
2. **Build:** MLflow version → `bake_serving_image.py` (Cloud Build) → Artifact Registry digest → `ml_ab.sh deploy-arm` → InferenceService.
3. **Online serving:** client → Fraud API → Feast (registry production-v1) → Redis DB 0 → 41-input vector → router → `fraud-detector-rf` (BASELINE) / `-hgb` → response with `model_version` and experiment attribution.
4. **A/B control loop:** `ab_pair.json` + policy → `stage <STAGE>` (ConfigMap + rollout) → traffic → `observe` (served attribution) → `decide` (ADVANCE / HOLD / FAIL → ROLLBACK) → owner promotion with `promote_production` (router first, verified traffic, then alias `production`; rollback to the snapshot).
5. **Monitoring:** canonical window → re-score exact deployed version (identity check against the bake record) → PSI + labelled metrics → retrain decision (→ same F9 only if authorized).
6. **Verification:** `serving_oracle` (Fraud API scores vs Delta point-in-time re-scoring).

## 3. Verified state and limits to show on diagrams

| Item | State |
|---|---|
| Canonical serving | ACCEPTED (registry production-v1, oracle PASS) |
| A/B | CANARY + AB ADVANCE → PROMOTION_PENDING_OWNER; VERIFY100 disabled (not used) |
| Promotion (P5) | owner-approved; HGB v5 promoted, rollback drill to RF v4 verified, re-promoted; `production=5` |
| Current routing | `fraud-production`: 100 % HGB v5, RF v4 standby 0 % (Ready); Fraud API rev 16 |
| Monitoring | HGB v5: identity matches (alias 5), test window OK, post window WARNING (score PSI 0.105 < breach 0.2) → RETRAIN_HOLD |
| Legacy path | Deployment env still names production v1 (`fraud-detector`); used only if the router ConfigMap is removed |
| F08 limit | controlled latest-snapshot serving: Redis holds the final materialized window (2026-05-31 21:00–24:00 UTC) + P1/P2 updates; live asynchronous scoring of new transactions not demonstrated |
| Streaming (P2) | Flink jobs stopped (savepointed); not part of the ML campaigns |
| Traffic repetition | floors met with 6 requests per user on 1,852 users; not independent samples |
