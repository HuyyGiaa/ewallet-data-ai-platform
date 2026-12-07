# P3/P4 Final Evidence Campaign — checklist

Purpose: the owner captures screenshots of the P3/P4 integrated campaign of 2026-12-07 and reviews them before
`docs/edai1/` and `docs/edai2/` are updated. Commands and their verified results are in
[ML_R1_RUNBOOK.md §6](ML_R1_RUNBOOK.md#6-p3p4-integrated-lifecycle-on-gke-verified-2026-12-07); points to update in the
official documents are in §7 of that runbook.

Raw evidence roots: `E=~/ewallet-evidence/p3-p4/gke-integrated-20261207` (first campaign, report `P3_P4_INTEGRATED_GKE_FINAL_REPORT.md`)
and `C=~/ewallet-evidence/p3-p4/closure-20261207` (ML closure, report `ML_CLOSURE_FINAL_REPORT.md`); each has a `LEDGER.md`. Suggested screenshot folder: `$E/screenshots/`. Once reviewed, the owner may copy selected images to
`docs/evidence/edai2/screenshots/mlops/` under new names. Do not overwrite or delete existing images there.

Rules:
- Every screenshot starts as `PENDING_SCREENSHOT`. Only the owner sets `SCREENSHOT_VERIFIED`, after checking the image
  against the identifiers in the same row.
- Never reuse an image from another run. Never edit an image. A file shown in a terminal (`cat`, `jq`) is labelled as a
  readback of the recorded evidence, not as a new run.
- Do not rerun F9, DP1–DP3 or the A/B traffic for screenshots: the evidence is complete for those steps.

## 1. Identifiers to check on every screen

| Item | Value |
|---|---|
| Code | `ef0122e67d32b09d926e1df054f02f124e472c9c` (implementation), `1fc3e6cf271d3be374c30fa7a32ebb6d8c64a3d1` (pin) |
| Compiled F9 package sha256 | `740381213240b22636f6d83071d6307d18ce2ba5a34d93d10110eaa464172eae` |
| KFP run | `90d5ecb6-770c-49e2-8a64-cc3562b80222`, name `p3p4-ab-pair-166c146069c1` |
| MLflow | `fraud-detector` v4 (RF, control, run `5c18ce9585414e2695459517be5d2b63`), v5 (HGB, candidate, run `af56865e79824e219750e211f38261e0`), pair run `a12488a933c942538ac47b1306ff8acb`; aliases `candidate=1`, `challenger=3`, no `production` |
| Training set sha256 | `973619697fcc139d8fedb0b6ee06f9dc4871f3d1bd61bf048aa0fcc2623c517d` (177,727 rows) |
| RF image | `fraud-detector-predictor@sha256:b7d1ee555fe964dd83b434a57b975a28b095d9aebee906d31e906ff67e38400f` |
| HGB image | `fraud-detector-predictor@sha256:bf71e124bec498faa1bff034d1b9fadba4e273577aa332df68011b6b92afb91e` |
| InferenceServices (ns `fraud-serving`) | `fraud-detector-rf`, `fraud-detector-hgb`; production `fraud-detector` (v1) unchanged |
| Fraud API (ns `ml-platform`) | Deployment `fraud-api`, image `fraud-api@sha256:dbaf8b70…`, revision 7 at sleep, router ConfigMap `fraud-api-ab` at BASELINE (rf-control 100 / hgb-candidate 0); pre-AB revision 4 |
| Monitoring | MLflow experiment `fraud-monitoring`, test-window run `975b9ef97a274f17b05b0059ea022370` |

## 2. Checklist

Columns: **Run?** = `READBACK` (open existing results, no rerun), `LIVE_READ` (needs the cluster awake, read-only),
`RERUN` (executes something again).

| # | Item | Existing raw evidence | Screen / UI | Screenshot (suggested name) | Run? | Expected result / acceptance | Status |
|---|---|---|---|---|---|---|---|
| 1 | Source identity | Gate reports `~/ewallet-evidence/p3-p4/gke-prep-20261207/GATE_A_READINESS.md`; `$E/00-preflight/` | terminal: `git log -2 --format='%H %s'` on the branch | `p3p4_01_git_identity.png` | READBACK | HEAD shows `1fc3e6cf` above `ef0122e6` | PENDING_SCREENSHOT |
| 2 | Wake state | `$E/01-wake/` (nodes, p2-readonly, not-running) | terminal readback | `p3p4_02_wake_readback.png` | READBACK | 5 nodes; Flink `[]`; Redis 182071 | PENDING_SCREENSHOT |
| 3 | F9 run graph | `$E/03-f9/run.json`, `submit.log` | KFP UI → Runs → `p3p4-ab-pair-166c146069c1` → graph | `p3p4_03_kfp_run_graph.png` | LIVE_READ | all steps green, `ab-pair` branch taken, `publish-ab-pair-to-mlflow` executed, `winner-only` skipped | PENDING_SCREENSHOT |
| 4 | F9 run parameters | `$E/03-f9/run.json` | KFP UI → run details → parameters | `p3p4_04_kfp_run_params.png` | LIVE_READ | `ab_pair=true`, `dataset_version=rehearsal-5gb-v1`, `label_as_of=2026-05-31T23:59:59Z`, runtime digest `45467ae0…` | PENDING_SCREENSHOT |
| 5 | MLflow two versions | `$E/04-mlflow/registry-after.txt` | MLflow UI → Models → `fraud-detector` | `p3p4_05_mlflow_versions.png` | LIVE_READ | v4 and v5 listed; aliases candidate=1, challenger=3 only | PENDING_SCREENSHOT |
| 6 | MLflow lineage tags v4 / v5 | `$E/06-images/bake-v4.json`, `bake-v5.json` (tags) | MLflow UI → version 4, version 5 → tags | `p3p4_06_mlflow_v4_tags.png`, `p3p4_07_mlflow_v5_tags.png` | LIVE_READ | same `training_set_sha256`, `ab_pair_run_id` `a12488a9…`, `ab_role` control / candidate | PENDING_SCREENSHOT |
| 7 | Test metrics both arms | `$E/04-mlflow/v4-reports_test_evaluation.json`, `v5-…`, `independent-metrics.json` | MLflow UI → runs `5c18ce95…`, `af56865e…` → metrics, or terminal readback | `p3p4_08_test_metrics.png` | LIVE_READ or READBACK | RF 0.8179 / 0.8065; HGB 0.8198 / 0.8141 | PENDING_SCREENSHOT |
| 8 | Independent reproduction | `$E/04-mlflow/independent-metrics.json`, `$E/local-artifacts/ts-local/` | terminal readback | `p3p4_09_independent_repro.png` | READBACK | same metrics; splits byte-identical | PENDING_SCREENSHOT |
| 9 | Predictor images | `$E/06-images/bake-v*.json`, logs | Artifact Registry console → `fraud-detector-predictor` tags `git-1fc3e6cf271d-mv4` / `-mv5` | `p3p4_10_artifact_registry.png` | LIVE_READ (no cluster needed) | digests `b7d1ee55…`, `bf71e124…` | PENDING_SCREENSHOT |
| 10 | KServe arms Ready | `$E/08-kserve/isvc-status.txt`, `$E/12-final-state/kserve.txt` | terminal: `kubectl -n fraud-serving get isvc -o wide` + pods with `imageID` | `p3p4_11_kserve_ready.png` | LIVE_READ | three ISVC Ready; arm digests equal the bakes; 0 restarts | PENDING_SCREENSHOT |
| 11 | V2 metadata + version + rejection | `$E/08-kserve/parity.json` | terminal through a port-forward to each predictor | `p3p4_12_kserve_v2_checks.png` | LIVE_READ | 41 inputs; `model_version` 4 / 5; wrong schema → 400 | PENDING_SCREENSHOT |
| 12 | Fraud API registry state | first: `$E/05-fraud-api/`; closure: `$C/A2-iam/`, `$C/B2-registry/` (diff, live-after, startup log, registry-object) | terminal: deployment env `EWALLET_FEAST_REGISTRY` + `feast_registry_mirrored` log line | `p3p4_13_fraud_api_registry.png` | LIVE_READ (or READBACK of `$C/B2-registry/live-after.txt`) | `production-v1` URI; log generation `1796502068358937` = GCS object | PENDING_SCREENSHOT |
| 13 | Router BASELINE | `$E/09-ab/experiment-BASELINE.json`, `final-baseline/`, `$E/12-final-state/fraud-api.txt` | terminal: ConfigMap `fraud-api-ab` + `rollout history` | `p3p4_14_router_baseline.png` | LIVE_READ | rf-control 100 / hgb-candidate 0 | PENDING_SCREENSHOT |
| 14 | One live prediction | `$E/10-serving-e2e/served-and-online.jsonl` (300 recorded) | terminal: one fitted entity → `POST /v1/fraud/predict` | `p3p4_15_fraud_api_predict.png` | RERUN (one request, read-only scoring) | HTTP 200, `model_version` 4, `served_arm` rf-control, `fallback` false | PENDING_SCREENSHOT |
| 15 | Delta oracle | first: `$E/10-serving-e2e/delta-oracle-result.json`; closure (canonical registry): `$C/B2-registry/delta-oracle-result.json` | terminal readback | `p3p4_16_delta_oracle.png` | READBACK | 300 entities, 0 mismatches, max diff 0.0, PASS | PENDING_SCREENSHOT |
| 16 | Monitoring DAG | `$E/11-monitoring/` (logs, decision.json), `$E/local-artifacts/airflow-home/airflow.db` | local Airflow UI from the saved DB (no cluster) → `model_monitoring` grid | `p3p4_17_airflow_grid.png` | READBACK | 2 runs; prepare + evaluate success; `trigger_retraining` skipped | PENDING_SCREENSHOT |
| 17 | Monitoring run in MLflow | `decision.json` (`mlflow_run_id`) | MLflow UI → `fraud-monitoring` → run `975b9ef9…` | `p3p4_18_mlflow_monitoring_run.png` | LIVE_READ | model_version 4, score PSI 0.072, status OK | PENDING_SCREENSHOT |
| 18 | A/B CANARY decision | first (HOLD): `$E/09-ab/…CANARY…`; closure (ADVANCE): `$C/B4-canary/experiment-CANARY/summary.json`, `observed-CANARY.json`, `decision-CANARY.json`, `candidate-served-check.txt` | terminal readback | `p3p4_19_ab_canary.png` | READBACK | closure: 11,112 req / 1,852 users, candidate 1,062 (177 users), 0 failed/fallback, split 90.44/9.56 → `ADVANCE` | PENDING_SCREENSHOT |
| 19 | Rollback readback | first: `$E/09-ab/final-baseline/`; closure: `$C/B7-baseline/experiment-BASELINE/summary.json`, `ab-hgb-users.jsonl` | terminal readback | `p3p4_20_rollback_readback.png` | READBACK | closure: 1,848/1,848 rf-control v4 for the 924 former HGB users, 0 candidate | PENDING_SCREENSHOT |
| 20 | Registry IAM + repoint | `$C/A2-iam/` (policy before/after/readback2, diff, testPermissions), `$C/B2-registry/` | terminal readback of the policy JSON | `p3p4_21_registry_repoint.png` | READBACK | ewallet-fraud-api added as objectViewer on the folder only | PENDING_SCREENSHOT |
| 21 | Sleep receipt | `$E/13-sleep/` (plan-sleep, status, cost-status, SLEEP_RECEIPT.md) | terminal readback, then a fresh `cloud_lab.py status` after the final sleep | `p3p4_22_sleep.png` | READBACK + LIVE_READ at the end | `SAFE_TO_SLEEP`; `pool_vms []` | PENDING_SCREENSHOT |
| 22 | A/B AB 50/50 decision (closure) | `$C/B5-ab/experiment-AB/summary.json`, `observed-AB.json`, `decision-AB.json`, `candidate-served-check.txt` | terminal readback | `p3p4_23_ab_50_50.png` | READBACK | 11,112 req / 1,852 users, candidate 5,544 (924), 0 failed/fallback, split 50.11/49.89 → `ADVANCE` → `PROMOTION_PENDING_OWNER` | PENDING_SCREENSHOT |
| 23 | Closure sleep receipt | `$C/B9-final/` | terminal readback | `p3p4_24_closure_sleep.png` | READBACK | SAFE_TO_SLEEP; `pool_vms []` at 11:41:46Z | PENDING_SCREENSHOT |
| — | VERIFY100, champion promotion | none | — | — | NOT_RUN | disabled by policy / owner decision; do not capture | NOT_RUN |

## 3. Order (shortest awake time)

1. **Cluster asleep** (no GKE cost): rows 1, 2, 8, 9, 15, 16, 18, 19 and the readback half of 21. For row 16:
   `AIRFLOW_HOME=<copy of $E/local-artifacts/airflow-home> ~/miniconda3/envs/airflow/bin/airflow api-server` (work on a copy; the
   saved DB is evidence).
2. **Decide on row 20** before waking (IAM is an owner action).
3. **Wake** (runbook §6.1; at most 5 nodes; Flink is not resumed). Wait for `fraud-detector-rf`, `-hgb` and `fraud-api` Ready.
4. Open the four port-forwards (runbook §6.0). Capture rows 3–7, 10–14, 17 in one sitting (about 30–45 min).
5. Row 20 only if IAM was granted.
6. **Sleep** (runbook §6.10): stop the forwards, `plan-sleep` = `SAFE_TO_SLEEP`, sleep, `status` → row 21.

Estimated cost: about $1.1/h while awake; a 1-hour window ≈ $1.2.

## 4. Prerequisites

- Worktree `~/Develop/ewallet-data-ai-platform-p3-p4` on `feat/p3-p4-ml-lifecycle`; envs as in runbook §6.0.
- Row 14 needs a fitted entity: `$E/07-traffic-preflight/entities-final-window-fitted.jsonl` (the fit stays valid while Redis DB 0
  is unchanged; if a request returns `stale_feature`/`missing_feature`, re-run `fraud_entities prepare` for a few entities).
- Row 16 and any oracle rerun need `~/ewallet-canonical-ro` (read-only copy, delete after this campaign).

## 5. Rollback and safe-sleep conditions

- Any unexpected change on screen (alias moved, router weight ≠ 100/0, a predictor not Ready): stop capturing, record it, and
  restore with `ml_ab.sh stage BASELINE` (readback as in runbook §6.8) before sleeping.
- Full restore to the pre-campaign Fraud API only on owner decision: runbook §6.9.
- Sleep only after `plan-sleep` = `SAFE_TO_SLEEP`, no running KFP run, Flink `/jobs` `[]`, Redis DB 0 `dbsize` unchanged, and all
  port-forwards stopped. Plain sleep only.

## 6. Closure campaign capture order (one GKE window)

Plan for the final ML closure window (see ML_R1_RUNBOOK §6 and the closure ledger). Row numbers refer to section 2. The owner
captures; Claude records time, IDs and the matching raw evidence for each image.

| When | Rows | Needs | Notes |
|---|---|---|---|
| Before wake (now) | 1, 2, 8, 9, 15, 16, 18, 19 (as historical 2026-12-07 readbacks) | nothing on GKE | label 18/19 as the first campaign's CANARY HOLD, not the closure run |
| Right after wake | 10, 11 | arms Ready | KServe RF/HGB Ready, digests, V2 checks |
| After registry cutover | 12, 14, 20 | Fraud API on `production-v1` | env shows the canonical registry; one live prediction; oracle PASS |
| Any time while awake | 3, 4, 5, 6, 7, 17 | KFP and MLflow port-forwards | KFP run `90d5ecb6`, MLflow v4/v5, monitoring run `975b9ef9…` |
| During BASELINE | 13 | router 100/0 | ConfigMap + rollout history |
| After CANARY decide | new: CANARY summary + decision | `experiment-CANARY` of the closure run | requests, users, split, p95, decision |
| After AB decide (only if CANARY ADVANCE) | new: AB summary + decision | `experiment-AB` | same fields |
| After final BASELINE readback | 19 (closure run) | readback summary | 0 candidate requests |
| After sleep | 21 | `cloud_lab.py status` | `pool_vms []` |

Everything stays `PENDING_SCREENSHOT` until the owner verifies the image.

## 7. Status after the ML closure (2026-12-07)

The closure window ran without waiting for screenshots (owner decision), so no image was captured. Every row is still
`PENDING_SCREENSHOT`. Rows that can be captured with GKE asleep: 1, 2, 8, 9, 12 (readback), 15, 16, 18, 19, 20, 22, 23.
Rows that need a live UI and therefore a future wake (about 1 h, ≈ $1.2): 3–7 (KFP, MLflow UI), 10, 11 (KServe live), 13, 14 (live
prediction), 17 (MLflow monitoring run), 21 (live status). Nothing needs a rerun of F9, DP1–DP3 or A/B traffic.
