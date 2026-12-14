# Data Platform Runbook (C1, C2, C3)

This runbook takes the owner from a reviewed branch to cloud evidence for the Feature Store batch
and streaming paths and the EDAI-1 DP2 Gold, schema and Spark UI work. Ownership rules and findings
are in the archived [integration contract](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai2/platform/C_DATA_PLATFORM_INTEGRATION.md).

Every section marks commands **READ-ONLY** or **MUTATING**. Run nothing marked MUTATING until the
matching experiment in [section 7](#7-cloud-approval-package) is approved. A step's result counts
as evidence only when it ran against the real component named in that step.

> **Superseded (Feature Store).** Sections 2 and 3 below preserve the earlier
> C1/C2 campaign record; their seven-task, accepted-event-only commands must not
> be executed for new evidence. Use the [Feature Store runbook](FEATURE_STORE_RUNBOOK.md),
> which covers the eight-task DAG with DataHub, the Redis target and capacity
> checks, the create-only Offline Parquet writer and the genuine Feast historical
> query. Do not create or delete Redis Secrets or flush DB 1 from this
> historical procedure. Section 3.1 (local rehearsal) is still the way to run
> the streaming stack locally.

> **Canonical 5 GB lakehouse (DATA-R1).** Section 0 is the current procedure for the
> stable `lakehouse-v2` root and the Data → ML integration. Sections 1–7 are the earlier
> C1–C3 record on the 100 GB run-scoped layout. Keep them for history; do not use them
> for new evidence.

## 0. Canonical lakehouse-v2 and Data → ML integration

Labels: `READ_ONLY`, `LOCAL`, `GCP_COST`, `K8S_MUTATION`, `DATA_WRITE`,
`OWNER_APPROVAL_REQUIRED`. Step states: `ACCEPTED` (ran on GCP and was accepted),
`READY_TO_RUN` (commands checked against the source), `IMPLEMENTATION_PENDING` (no final
command yet).

Accepted reports, all outside the repository:

| Report | Path under `~/ewallet-evidence/data-r1/` |
|---|---|
| A1 smoke | `m1/gcp-acceptance/a1/A1_DATAPROC_ACCEPTANCE_REPORT.md` |
| A2 full DP1–DP3 | `m1/gcp-acceptance/a2/A2_GCP_ACCEPTANCE_REPORT.md` |
| A3 incremental, CDC, Feature Writer, 260 rules | `integrated-gcp-acceptance/ir-20261204T072401Z/DATA_R1_INTEGRATED_GCP_ACCEPTANCE_REPORT.md` |
| B2, A4 | `final-closure/DATA_R1_FINAL_CLOSURE_REPORT.md`, `final-acceptance/DATA_R1_FINAL_ACCEPTANCE_REPORT.md` |
| G-FEAST-1 on GKE, lifecycle closed | `final-iam/DATA_R1_LIFECYCLE_CLOSURE_REPORT.md` |

### 0.1 Status

| Capability | State | Evidence or gap |
|---|---|---|
| Canonical 5 GB source `source/rehearsal-5gb-v1` | `ACCEPTED` | Manifest sha256 `ac2dfb0e…`. Never regenerate it for evidence |
| DP1–DP3 full load into `lakehouse-v2` | `ACCEPTED` | A2: DP1 9/9, DP2 131/131, DP3 53/53; every table at Delta v0; 28.06 GB |
| DP1–DP3 incremental, no-op and replay | `ACCEPTED` on a shallow-clone root | A3 on `lakehouse-v2-a3-acceptance-ir20261204`; DP2 135/135, DP3 32/32 |
| DP2 incremental with live CDC transactions on `lakehouse-v2` | `ACCEPTED` on GKE (P1 final 2026-12-06) | Owner rule: live transactions (Bronze `_cdc_version`) may enter Silver without a fraud label; historical full-mode coverage stays strict; unlabelled rows are never set to `label=0`. `lh-dp2-inc-20261206-f0`: `unlabelled_live_transactions`=3 (observed), historical missing 0, duplicates 0; Silver `transactions` v2 |
| 260 validation rules | `ACCEPTED` as the union of the full and incremental runs | Integrated report §H. Do not rerun them for screenshots |
| Airflow `lakehouse_incremental` (local, manual, dry run by default) | `READY_TO_RUN` | The A1–A3 campaigns ran through the CLI, not through this DAG |
| CDC Postgres → Debezium → Redpanda → Flink | `ACCEPTED` locally and on GKE (P1 2026-12-05, §0.6) | Parity 3,859/3,859, update/delete and savepoint restore verified. P1: `cdc-source.yaml.tmpl` (dedicated PostgreSQL, Debezium with stored offsets, `snapshot.mode=no_data`) and `streaming-runtime.yaml.tmpl` (§0.6) |
| Flink → Bronze landing (delta-flink, protocol 1,2) | `ACCEPTED` | B2: DP1 read the landed files, LSN-resolved rows equal Postgres. Since P1, Bronze also keeps `_cdc_source_ts_ms`, `_kafka_partition` and `_kafka_offset` of the first delivery. Owner decision (P1): CDC landing → DP1 → canonical Bronze is the approved path; there is no direct Flink → `bronze/transactions` writer (delta-flink writes only protocol (1,2), Bronze is (1,4)/(3,7)). The Flink image now carries the B2 jar set (18 jars, incl. Guava and Jackson) plus the shaded GCS connector. P1 local chain (`cdc-source` settings, image jar set, `file://` landing): 4 source changes (c, c, u, c) landed once each, LSN-ordered, across a PostgreSQL + Connect restart. Local `file://` runs submit as the `flink` user (`docker exec -u flink`), or the TaskManager cannot write the root-created table directory |
| Single dual-sink Feature Writer | `ACCEPTED` on GKE DB 0 (P1 final, §0.6) | Failure injection and recovery converge (integrated report §G). It only inserts absent `(entity, event_timestamp)` keys, mirrors the stored row to Redis, and mirrors DP3 corrections (next row). One replica. Production binding: canonical 5 GB on DB 0, registry `production-v1`. On GKE it mirrored the DP3 v2 correction and the streaming updates of live transactions to Delta and DB 0 |
| Offline/Online reconciliation | `ACCEPTED` locally and on GKE (P1 final: DP3 correction → Writer → DB 0 → Feature API) | DP3 is the only writer that corrects an existing key (MERGE), and it collapses a raced duplicate of a key it recomputes; it never touches keys it does not recompute. A Delta commit conflict with a streaming append (delta-rs appends are not blind) is retried up to 3 times, then the stage fails closed. **DP3 → Redis:** the Feature Writer reads the Change Data Feed of DP3's commits and writes each touched entity's current canonical latest row with Feast `skip_dedup`, so a same-timestamp correction reaches Redis without a new event (P1 local run: Spark DP3 correction 0→1 reached Redis and the Fraud API; parity 62/0) |
| Recovery from Kafka offsets and Flink checkpoints | `ACCEPTED` locally and on GKE/GCS (P1: HA restore after JobManager + TaskManager loss, savepoint resume after sleep) | Crash restore (`BLOCK_A_RESTART_MODE=crash`, SIGKILL of JobManager and TaskManager, resubmit from the latest `chk-N`): `optimized` profile restored from chk-7, offline/online 196/196, PIT 25/25 PASS. The `baseline` profile (120 s checkpoints) failed validation: a replayed `late_accepted` event was relabelled (see §0.6). GCS checkpoints and Kubernetes HA are in `streaming-runtime.yaml.tmpl` (§0.6) |
| Feast 0.68 Offline on GKE | `ACCEPTED` | G-FEAST-1: 31 features, 0 mismatches |

### 0.2 Run DP1–DP3 (`GCP_COST`, `DATA_WRITE`, `OWNER_APPROVAL_REQUIRED`)

Run from a clean checkout of the reviewed commit. Without `--execute`, the command prints
the `gcloud dataproc batches submit` line and changes nothing (`READ_ONLY`).

```bash
export B=gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data
LT="$HOME/miniconda3/envs/fintech/bin/python -m ops.gcp.lakehouse_task --target dataproc \
  --dataset-version rehearsal-5gb-v1 --git-sha $(git rev-parse HEAD) \
  --lakehouse-root $B/lakehouse-v2"
# Gate before EVERY executed batch: no active batch, GKE cpu-pool at 0 (the vCPU quota is 32)
gcloud dataproc batches list --region=asia-southeast1 --filter="state=RUNNING OR state=PENDING" --format="value(name)"
$LT --stage dp1 --mode incremental --run-id lh-dp1-inc-<yyyymmdd>            # dry run
$LT --stage dp1 --mode incremental --run-id lh-dp1-inc-<yyyymmdd> --ttl 1h --execute
$LT --stage dp2 --mode incremental --run-id lh-dp2-inc-<yyyymmdd> --ttl 2h --execute
$LT --stage dp3 --mode incremental --run-id lh-dp3-inc-<yyyymmdd> --ttl 1h --execute
```

- DataHub is optional. Processing never needs a GMS URL. `--datahub-gms-url` (or
  `DATAHUB_GMS_URL`) is passed only when a real, reachable GMS exists; without it the
  metadata publishers (`publish_assertions`, `create_lineage`) refuse with "DataHub metadata
  publishing is disabled" and the run reports DataHub as `DISABLED`. The A2 placeholder
  `http://datahub-gms.invalid:8080` is retired; never pass a fake endpoint.
- `lakehouse_task` raises unless the batch is `SUCCEEDED`. Chain the stages with `&&` and
  never retry automatically.
- A finished batch releases its vCPUs and disks a few seconds after `SUCCEEDED`. A stage
  submitted at once is rejected at validation (`Insufficient 'CPUS_ALL_REGIONS' quota`)
  before it starts, so it writes nothing. Between stages, wait until
  `gcloud compute project-info describe --format=json` shows `CPUS_ALL_REGIONS` usage 0
  (P1 campaign 2026-12-05: DP2 was rejected 10 s after DP1, then ran on a new run id). A failed stage records no progress, and a rerun is a new owner decision.
- An incremental run with nothing new skips inside the batch. That is a valid no-op, not new evidence.
- `--mode full` refuses to replace existing tables unless `--overwrite-existing` is set,
  which needs its own approval. Never VACUUM `lakehouse-v2` or a shallow-clone root.
- Measured cost: A2 full was 28.2 DCU-h; A3 DP2 incremental was 15–23 DCU-h. Use these figures for estimates.

Through Airflow (`LOCAL` control plane, the same batches): trigger
`lakehouse_incremental` with `execute=false` first, then the same parameters with
`execute=true`. The DAG has `retries=0` and `max_active_runs=1`.

### 0.3 Read-only verification (`READ_ONLY`)

```bash
for t in bronze/transactions silver/transactions silver/fraud_labels features/feat_user_behavior; do
  echo "$t: $(gcloud storage ls "$B/lakehouse-v2/$t/_delta_log/*.json" | tail -1)"; done
gcloud dataproc batches describe <run-id> --region=asia-southeast1 --format='value(state,runtimeInfo.approximateUsage)'
```

**PASS:** the batch is `SUCCEEDED`, its gate lines are all PASS in the driver output, and
the Delta log has a new version only where the stage reported changes.

### 0.4 After a GKE wake (`READ_ONLY`, except the resize)

Wake by resizing the existing pool, as in
[ML_R1_RUNBOOK.md §2.3](ML_R1_RUNBOOK.md#23-wake-and-apply) (`GCP_COST`,
`OWNER_APPROVAL_REQUIRED`). Then check:

```bash
kubectl --context "$KUBE_CONTEXT" get nodes
kubectl --context "$KUBE_CONTEXT" -n feature-store rollout status statefulset/redis --timeout=600s
kubectl --context "$KUBE_CONTEXT" -n kubeflow get pv,pvc | grep ml-canonical          # Bound, Retain
kubectl --context "$KUBE_CONTEXT" -n kubeflow get networkpolicy allow-kfp-components-to-ml-pipeline allow-kfp-runs-to-mlflow
kubectl --context "$KUBE_CONTEXT" -n ml-platform get serviceaccount feast-offline-reader
kubectl --context "$KUBE_CONTEXT" -n fraud-serving get inferenceservice
```

Right after a wake, `logs` and `exec` can fail with "No agent available" for a few minutes.

### 0.5 Evidence checkpoints

| Checkpoint | Capture | Suggested name |
|---|---|---|
| Batch submitted and SUCCEEDED | Dataproc console batch page with the run id | `data_01_dataproc_<stage>.png` |
| Gates | driver output tail with the gate summary | `data_02_gates_<stage>.png` |
| Delta version | `_delta_log` listing from 0.3 | `data_03_delta_versions.png` |
| Airflow | `lakehouse_incremental` Grid with three green tasks | `data_04_airflow_grid.png` |

Raw output goes to `~/ewallet-evidence/data-r1/<campaign>/`. Accepted A1–A3 and
G-FEAST-1 evidence is reused as is and cited by campaign. Only a changed stage needs a new run.

### 0.6 P1 streaming runtime on GKE (`DEPLOYED_ON_OFFICIAL_GKE_WORKLOADS`, `PRODUCTION_DEPLOYMENT_SLEEPING`)

All workloads are in `ml-platform`. P1 GCP campaign 2026-12-05 (raw evidence
`~/ewallet-evidence/p1/gcp-20261205T124023Z/`, images from source snapshot
`16572b49…`, Cloud Build `140831f8`):

| Step | Result on GKE |
|---|---|
| Redpanda, topics, Flink session cluster with Kubernetes HA on GCS | PASS |
| PostgreSQL 16 + Debezium → `raw` → CDC landing job → `bronze/transactions_cdc` | PASS: 2 inserts, then +1 insert and 1 correction (`u`), each landed exactly once |
| DP1 incremental (landing → `bronze/transactions`) | PASS: 2 rows appended, 0 duplicates |
| DP2 incremental | **BLOCKED** by gate `fraud_labels.complete_transaction_coverage`: live CDC transactions have no fraud label yet. DP2 had merged the 2 rows into `silver/transactions` (v1) before the gate failed; no progress was recorded, and every later DP2 incremental fails the same way until the owner decides the label rule |
| DP3 → Feature Writer → Redis mirror of new events and corrections | not reached (needs DP2) |
| Redis bootstrap: rehearsal on DB 13, then additive on DB 0 | PASS: 8,689 keys each, compare 0 mismatches; DB 0 173,382 → 182,071, no key overwritten |
| Official Feature API lookup on DB 0 | PASS: HTTP 200, 31 features at feature time + 30 s; 424 `stale_feature` at the current time |
| Feature Writer | deployed under `rehearsal-stream`; refuses DB 0 by binding (below); baseline recorded and restart resumed from it |
| Planned sleep → wake continuity check, landing resume from savepoint | PASS: no gap, slot `reserved` |
| Controlled recovery (JobManager + TaskManager pods, PostgreSQL, Redpanda, Debezium) | PASS: HA restored the same job from its latest checkpoint |
| Flink feature-state job | not deployed: bootstrap does not fit (sizing below) |

**P1 status: `P1_LIFECYCLE_ACCEPTED_WITH_KNOWN_LIMITATIONS`** (owner decision 2026-12-06;
technical verdict `P1_PARTIAL`, not `P1_GCP_PASS`). No further GCP campaign is planned for the
bootstrap defect in this phase.

**P1 final campaign 2026-12-06** (raw evidence `~/ewallet-evidence/p1/final-20261205T185428Z/`,
images by digest from source snapshots `d0125447…` and `40d9276f…`, Cloud Builds `2e2af619`
and `5fab0c3f`):

| Step | Result on GKE |
|---|---|
| DP1–DP3 incremental `lh-dp{1,2,3}-inc-20261206-f0` | PASS (DP2 live-label rule above; DP3 32/32) |
| Production binding: canonical 5 GB on DB 0, registry `production-v1`, Feature API Helm rev 4 | PASS: key check 8,689 canonical keys, 0 collisions, 173,378 other keys untouched; no FLUSH |
| DP3 correction → Feature Writer → DB 0 → Feature API | PASS: tx `71f9e60d` → `failed`, `user_failed_rate_24h` 0.5 |
| Compact bootstrap feeder | PASS: 3 window events + 5,634,702 seeds in 563 s (after the two fixes below) |
| Flink `FIRST_DEPLOY_BOOTSTRAP` | completed (`BOOTSTRAP_COMPLETE`, lag 0), savepoint `savepoint-70778d-48787701d350` (state 261 MB, savepoint 533 MB); **defect**: 2 of 3 window events dropped (next paragraph) |
| `NORMAL_STREAMING` (p2) → Writer → Delta + DB 0 → Feature API | PASS for live transactions A, B, C: 31 features, values equal to the Flink output |
| Feature-state recovery (JobManager + TaskManager pods deleted) | PASS: HA restored chk-661 / chk-996; B's timer fired after the restore; C consistent with A and B |
| Planned sleep | PASS: lag 0 on all groups, savepoints `savepoint-4ce065-529ce948b63f` (features) and `savepoint-993918-3e6f877224cf` (landing), plain resize to 0 |

**Known limitation: bootstrap watermark defect (fix `LOCAL_PASS`, not deployed on GKE).** The source timestamp
assigner gave in-snapshot CDC records (LSN ≤ barrier, dropped later by the parser) their
event time, so tx3's CDC record moved the bootstrap watermark past the older BOOTSTRAP
window events tx1/tx2; they were routed `TOO_LATE` and silently dropped. Affected: the
24 h/30 d window features of the one user/account/device/merchant of the 3 window events
(seeds and anchors are correct). Fix: in `FIRST_DEPLOY_BOOTSTRAP` the assigner ignores CDC
envelopes (`job.py`, test `test_bootstrap_assigner_ignores_cdc_event_time`). The fix
changes only how a new bootstrap assigns timestamps: deploying the fixed image does not repair
the existing feature state, because NORMAL_STREAMING restores the window state from the
current checkpoints and savepoints as it is. The live
feature state stays affected until a new cutover (DP1/DP2 incremental so Silver holds the
live rows, new T0 and barrier, feeder and bootstrap with the fixed image; the old feeder
records cannot be re-consumed because later CDC is on the raw topic). Without it the 24 h
windows recover after 24 h and the 30 d counts after 30 days.

**Memory.** The JobManager (1280 Mi) was OOMKilled while a PyFlink `flink run -py` client
ran inside it next to a running job; HA restored the job. Submit with
`kubectl exec ... -- env JVM_ARGS="-Xmx256m -XX:MaxMetaspaceSize=192m" flink run ...`.

The GKE cluster sleeps at 0 nodes. The PVCs, Redis DB 0 and the Delta tables are kept. To
resume after a wake: run the continuity check below, then resubmit landing with
`-s .../savepoints/cdc-landing/savepoint-993918-3e6f877224cf` and the feature job
(`NORMAL_STREAMING`) with `--savepoint-path .../savepoints/features/savepoint-4ce065-529ce948b63f`;
never a second bootstrap feeder run.

| Manifest (`infra/kubernetes/streaming-block-a/`) | Workload | Durable state |
|---|---|---|
| `cdc-source.yaml.tmpl` + `cdc-role.sh` | `cdc-postgres` (PostgreSQL 16, logical WAL), `cdc-connect` (Debezium 2.6.2) | PVC 10 Gi; slot `ewallet_slot` with WAL capped at 2 GB; connector offsets in Redpanda |
| `streaming-runtime.yaml.tmpl` | `streaming-redpanda`, topic Job, Flink session cluster (`streaming-flink-*`) | PVC 20 Gi; Flink checkpoints, savepoints and HA metadata under `gs://<bucket>/streaming-state/flink/` |
| `feature-writer.yaml.tmpl` | `feature-writer`, exactly 1 replica | Kafka offsets; Delta app transactions in the feature tables |
| `online-bootstrap-job.yaml.tmpl` | one-shot Redis bootstrap (`online_parity`, Feast 0.68), modes `rehearsal` and `keep` | rollback manifest printed in the Job log |

**IAM (Workload Identity, direct KSA principals, no GSA or key; folder-scoped).** Every
grant is `roles/storage.objectUser` on a managed folder of the rehearsal bucket unless noted:

| KSA (`ml-platform`) | Managed folder | Why |
|---|---|---|
| `flink-streaming` | `streaming-state/` | HA metadata, checkpoints, savepoints |
| `flink-streaming` | `lakehouse-v2/bronze/transactions_cdc/` | landing Delta table |
| `flink-streaming` | `.inprogress/<bucket>/streaming-state/` and `.inprogress/<bucket>/lakehouse-v2/bronze/transactions_cdc/` | Flink's `gs://` recoverable writer stages checkpoint files and Delta data files under `.inprogress/<bucket>/<path>` at the bucket root; without these, checkpoints fail with 403 on `create` |
| `flink-streaming` | `lakehouse-v2/silver/transactions/`, `lakehouse-v2/silver/devices/`, `lakehouse-v2/bronze/transactions/`, `lakehouse-v2/_control/progress/` (`objectViewer`) | feature-state bootstrap feeder (`feature-bootstrap-job.yaml.tmpl`): pinned Silver, CDC barrier, DP2/DP3 versions; read-only |
| `feature-writer` | `lakehouse-v2/features/` | feature tables (existing grant) |
| `feature-writer` | `features/registries/rehearsal-5gb-v1/online/production-v1/` (`objectViewer`) | read-only production Feast registry (also granted to the GSA `ewallet-feature-api`) |
| `feast-offline-reader` | `lakehouse-v2/features/` (`objectViewer`, existing) | bootstrap Job reads the Offline features |

A folder-scoped principal cannot read the bucket-root objects the GCS connector checks
for name conflicts, so both connectors run with `fs.gs.create.items.conflict.check.enable=false`
(Flink properties and the image's `core-site.xml`), and GCS FUSE volumes need
`enable-sidecar-bucket-access-check=false` plus `skipCSIBucketAccessCheck: "true"`.

**Redpanda cluster config.** The image's default `redpanda.yaml` bootstraps dev-container
defaults (`auto_create_topics_enabled=true`, `write_caching_default=true`). The topic Job
sets both to `false` through the admin API (port 9644, reachable only from the Job) and
creates every topic, including Debezium's heartbeat topic `__debezium-heartbeat.ewallet`:
with auto-create off, a missing heartbeat topic blocks the connector's producer and every
table change behind it. Readback: `rpk cluster config get auto_create_topics_enabled`.

**Online Store binding: canonical 5 GB is the production dataset.** Owner decision
(2026-12-06): `rehearsal-5gb-v1` is the only production dataset. `canonical-online`
(DB 0, Secret `feast-online-redis`, `EXECUTION_POLICY=production`) admits only it
(`PRODUCTION_DATASET` in `ai_platform/features/feast/materialization_plan.py`); the legacy
100 GB dataset is refused there, and its GCS data is kept, never deleted. Redis DB 0, the
Feature Writer and the Feature API all read the production registry
`gs://<5 GB bucket>/features/registries/rehearsal-5gb-v1/online/production-v1/registry.db`
(created with `feast_online_job.sh <run-id> --execute -- apply`; the Feature Writer and the
`ewallet-feature-api` identity get `objectViewer` on that managed folder only). DB 0 is not
flushed and the 8,689-key bootstrap is not repeated. Before the writer starts, run the
read-only key check `online-bootstrap-job.yaml.tmpl` with `BOOTSTRAP_MODE=check`
(`online_parity legacy-check`): it decodes every `*ewallet_fraud_online` key and reports
how many belong to canonical 5 GB entities, how many were added by the recorded bootstrap
(rollback manifest), and how many belong to other entities. Keys of other entities are
left untouched; a check that would need to overwrite keys whose owner is unknown stops
and reports their counts. `rehearsal-stream` (DBs 8–15) stays for isolated rehearsals.

The approved ingestion path is **CDC landing → DP1 → canonical Bronze**. DP1 stays the only
writer of `bronze/transactions`; `bronze/transactions_cdc` is a durable handoff.

**Order.** Secret `cdc-postgres` and ConfigMap `cdc-postgres-init` (commands in the
manifest header) → `streaming-runtime` (wait for the topic Job) → `cdc-source` and the
`cdc-connector-register` Job → record `SELECT confirmed_flush_lsn FROM pg_replication_slots`
as the CDC barrier (the table is empty, so nothing precedes the slot) → Flink jobs →
Redis bootstrap ([Feature Store runbook §7.2](FEATURE_STORE_RUNBOOK.md#72-canonical-bootstrap-redis-write),
`online-bootstrap-job.yaml.tmpl`: `rehearsal` on an empty database first, then `keep`)
→ `feature-writer`. Submit the Flink jobs from inside the JobManager pod (port 8081
admits no network peer). A job that failed (restart attempts exhausted) is not restarted by
HA: resubmit it with `-s <latest completed checkpoint>` (checkpoints are retained), not
from scratch with `earliest-offset`, which lands every change again (DP1 dedups by LSN,
but the landing table grows):

```bash
JM="kubectl --context $KUBE_CONTEXT -n ml-platform exec deploy/streaming-flink-jobmanager --"
S=gs://<bucket>/streaming-state/flink
$JM flink run -d -py /opt/ewallet/data_platform/streaming/flink/cdc_landing_job.py \
  --bootstrap-servers "$BROKER" --landing-path gs://<bucket>/lakehouse-v2/bronze/transactions_cdc \
  --starting-offsets earliest-offset --checkpoint-storage $S/checkpoints/cdc-landing
# Feature state (once, at first deployment): the feeder Job publishes the bootstrap events,
# the job consumes them, stop with a savepoint after BOOTSTRAP_COMPLETE, then
# NORMAL_STREAMING from that savepoint. A restart restores the savepoint or the latest
# checkpoint; it never reruns the feeder. Profile optimized-shared = parallelism 2 next to
# the landing job's 2 slots.
P=/opt/ewallet/configs/streaming/flink-optimized-shared.yaml
envsubst '${SINKS_IMAGE} ${BROKER} ${BUCKET} ${DATASET_VERSION} ${SOURCE_RUN_ID} ${SILVER_VERSION_TRANSACTIONS} ${SILVER_VERSION_DEVICES} ${CDC_BARRIER_LSN}' \
  < infra/kubernetes/streaming-block-a/feature-bootstrap-job.yaml.tmpl | kubectl apply -f -
# Job log: cutover JSON (t0, cdc_barrier_lsn) and summary JSON (counts, elapsed_seconds)
$JM flink run -d -py /opt/ewallet/data_platform/streaming/flink/job.py --mode FIRST_DEPLOY_BOOTSTRAP \
  --profile-config $P --bootstrap-servers "$BROKER" --checkpoint-storage $S/checkpoints/features \
  --silver-root gs://<bucket>/lakehouse-v2/silver --source-run-id <DP2 run id> --dataset-version rehearsal-5gb-v1 \
  --silver-manifest-uri gs://<bucket>/streaming-state/bootstrap/<DP2 run id>/bootstrap_manifest.json \
  --cutover <t0> --cdc-barrier-lsn <barrier>
$JM flink stop -p $S/savepoints/features <job id>      # after BOOTSTRAP_COMPLETE
$JM flink run -d -py /opt/ewallet/data_platform/streaming/flink/job.py --mode NORMAL_STREAMING \
  --profile-config $P --bootstrap-servers "$BROKER" --savepoint-path <bootstrap savepoint> \
  --cdc-barrier-lsn <barrier> --checkpoint-storage $S/checkpoints/features
```

**Feature-state bootstrap (compact, exact).** The 31 features keep their definitions; the
longest window is 30 days. The bootstrap is pinned to the Silver snapshot of the last
recorded DP2 run (`bootstrap_manifest.json`, written from the DP2 progress row) and does
not replay history older than needed:

- `T0` = latest Silver transaction timestamp + 1 µs (event time from Silver, never the
  wall clock). Replayed as `BOOTSTRAP` events: only the window `[T0 − 30 d 10 min, T0)`.
- State older than the window is carried as seeds, not replayed: one `BOOTSTRAP_SEED` per
  device (`first_seen_at`, for `device_age_seconds`) and one per account (its last
  transaction before the window, for `account_seconds_since_last_tx`). Account anchors
  are aggregated in Arrow batches.
- CDC barrier = the largest `_cdc_version` in `bronze/transactions` at the DP2 source
  version (derived, not typed; a different `--cdc-barrier-lsn` is refused). CDC changes
  at or below it are in the snapshot and are skipped, also while bootstrapping; later
  changes are LIVE. So the cutover has no gap and no double count.

Once Silver contains the live CDC rows, `T0` is recent and the window holds only those
rows; the run is dominated by the seeds. P1 final campaign on GKE (Silver v2, T0
2026-12-05T14:56:12.904908Z): 3 window events, 2,662,449 device seeds and 2,972,253
account seeds (5.63 M records). The feeder (`feature-bootstrap-job.yaml.tmpl`, 8 Gi; 4 Gi
was OOMKilled) loads and publishes them in about 10 minutes. The Flink job consumes them
CPU-bound in PyFlink: about 290 records/s at parallelism 2 on the 2-CPU TaskManager, and
about 400–480/s at parallelism 4 (`flink-optimized.yaml`) with the TaskManager CPU limit
raised to 3800m and the landing job stopped with a savepoint for the duration. At
parallelism 4 the TaskManager memory must be raised as well (6 Gi, request = limit): with
the default 3 Gi limit (`taskmanager.memory.process.size` 3072m, no headroom for the PyFlink
workers) the TaskManager was OOMKilled about every 40 minutes, and after 3 restarts the job
failed. Recovery is `flink run -s <latest retained checkpoint>` with the same bootstrap
arguments (checkpoints are retained on failure); never a new feeder run. Keyed state
rescales through a savepoint: the bootstrap may be stopped with a savepoint and resumed at
another parallelism (`flink run -s <savepoint>` with the same bootstrap arguments), and
`NORMAL_STREAMING` restores the bootstrap savepoint at parallelism 2 (validated locally
2 → 4 → 2). The feeder is never rerun once it has published: its records stay on the raw
topic (retention 168 h), and a second publication would double-count window events. The
previous design (replay of 3,939,919 transactions, about 72 tx/s) extrapolated to about
15 h and was not run (`~/ewallet-evidence/p1/sizing/`).
**Stop rule:** if the measured run would exceed the approved capacity or budget, stop
and report; do not start Flink from `earliest` or `latest` without the bootstrap state.

New source transactions for a check come from
`python -m data_platform.streaming.generator.canonical_cdc new --silver-uri <root>/silver/transactions`.
It reuses the user, account, device and merchant of the newest canonical payment and prints
the INSERTs. `... fail --transaction-id <id>` prints a source correction (status `failed`).

**Unplanned restart.** A JobManager or TaskManager Pod loss is recovered by Flink
Kubernetes HA from the latest completed checkpoint, with the Kafka offsets stored in it.
Consumer-group offsets never restore Flink state. Events after that checkpoint are
replayed. Watermarks are not checkpointed, so a replayed event can be classified more
leniently than the first time. Local evidence: with the `baseline` profile (120 s
checkpoints) a `late_accepted` event was relabelled after a crash restore and the run
failed validation; with the `optimized` profile (30 s) the crash restore passed. Use
`optimized` on GKE. DP3 owns the reconciliation of late events.

**Planned GKE sleep.** Stop source writes, let every consumer drain, then stop both jobs
with a savepoint. Stop-with-savepoint also commits the savepoint's Kafka offsets to the
job's consumer group, which the restore check below reads:

```bash
$JM flink list -r
$JM flink stop --savepointPath $S/savepoints/<job> <job-id>     # each job; record the path
RPK="kubectl -n ml-platform exec streaming-redpanda-0 -- rpk"
for g in ewallet-block-a-flink-v1 ewallet-cdc-landing-v1 ewallet-feature-writer-v1; do $RPK group describe $g; done
# every LAG must be 0; record the offsets, the savepoint paths and the time, then plan-sleep / sleep
```

PostgreSQL and Redpanda keep their PVCs across the resize to zero. Debezium resumes from its
stored offset. With `snapshot.mode=no_data` it never re-reads the table.

**Restore continuity check (before any resubmit from a savepoint or checkpoint).** A
savepoint stores Kafka offsets, not the records. Retention is time-based (raw 168 h, retry
and online 72 h, accepted/late 720 h), so the records still have to be there. Nothing
produces while the cluster sleeps. So a system drained to lag 0 before sleep has no gap,
however long it slept. Any record left unconsumed must be read before its topic's
retention expires. **Recovery limit:** an unconsumed record survives at most 168 h on
`raw` and 72 h on `retry`/`online`, counted from when it was written, not from the sleep.
Check every group before resubmitting:

```bash
for g in ewallet-block-a-flink-v1 ewallet-cdc-landing-v1 ewallet-feature-writer-v1; do $RPK group describe $g; done
$RPK topic describe -p ewallet.transactions.raw.v1 ewallet.transactions.retry.v1 ewallet.features.online.v1
$RPK topic describe -c ewallet.transactions.raw.v1 | grep -E 'retention.ms|cleanup.policy'   # effective values
$RPK topic describe -c _ewallet-cdc-connect-offsets | grep cleanup.policy                     # must be compact
kubectl -n ml-platform exec cdc-postgres-0 -- psql -U postgres -d ewallet -Atc \
  "SELECT slot_name, active, wal_status, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots"
```

- **Continuous:** for every partition, the group's committed offset is ≥ the
  partition's `LOG-START-OFFSET`.
- **Gap:** a committed offset is below `LOG-START-OFFSET`. Records `[committed,
  log-start)` are gone.
  - Do not resubmit. Flink's Kafka source would fall back to its reset strategy
    (`LATEST` for the feature job) and skip them silently.
  - Report each group, partition and interval.
  - Recover only through the approved path:
    - **Feature job gap, landing group continuous:** the landing table holds the records.
      Run DP1/DP2 incremental, then a new `FIRST_DEPLOY_BOOTSTRAP` from the new Silver
      version.
    - **Landing gap:** stop and take it to the owner. The changes are only in PostgreSQL,
      and re-reading them needs a Debezium snapshot outside this runbook.
- **Slot:** `wal_status` = `lost` means Debezium cannot resume. Stop: same owner decision.
  `reserved`/`extended` is fine.
- **Debezium offsets:** `_ewallet-cdc-connect-offsets` must be `compact`; a `delete`
  policy is a stop.

Never "fix" a gap by resetting a group to earliest/latest, and never report a restore as
gap-free without this check.

**Rollback.** Two different cases. A same-digest redeploy is a restart test, not a rollback.
- **`FIRST_DEPLOYMENT_RECOVERY`** (no earlier approved version exists; this is P1's
  first GKE release of every workload below):
  1. Before deploying, record the pre-deployment state: workload list in
     `ml-platform`, Redis `DBSIZE`/`INFO memory`, Delta versions of the touched tables,
     the IAM policy of the touched folders.
  2. If the new release fails: scale the new workload to 0, or delete its Deployment or
     Job. Keep the StatefulSet PVCs, the Redpanda topics, the Delta tables, the Redis
     keys, and the Flink savepoints and checkpoints.
  3. Redis keys added by a bootstrap are removed only through its rollback manifest
     ([Feature Store §7.3](FEATURE_STORE_RUNBOOK.md)).
  4. The previous operating state is "workload absent". There is no image to roll back to.
- **Release rollback** (a previously approved digest and config exist):
  - **Feature Writer:** re-render with the recorded previous digest and args. Offsets
    and Delta app transactions make the replay idempotent. Then read back the consumer
    group offsets and the `<group>/online-corrections` transaction.
  - **Flink:** stop with a savepoint, run the continuity check, then resubmit the
    previous image from that savepoint. Only when the operator uids and state names
    are unchanged (`block-a-managed-feature-state-v1`, `-us` state). Otherwise there
    is no compatible target: do a new bootstrap, and never point an old image at
    incompatible state.
  - **Debezium:** re-PUT the recorded previous connector config. The offsets and the
    slot are kept.

**Data rollback.** Never `RESTORE` a canonical Delta table as a whole: it would drop
legitimate later commits. A wrong landing batch is undone by DP1 replay rules
(LSN-ordered, idempotent). A wrong feature row is corrected by DP3 (MERGE or exact key
delete), which the Feature Writer mirrors to Redis. A destructive Delta action needs
separate approval.

## 1. Shared setup

**READ-ONLY.** Run from the repository root on the reviewed `main` commit.

```bash
export PATH="$HOME/miniconda3/envs/fintech/bin:$PATH"
export PROJECT=ewallet-data-ai-platform-hg26
export BUCKET=${PROJECT}-data
export KUBE_CONTEXT=gke_${PROJECT}_asia-southeast1-b_ewallet-dev
export SOURCE_SHA=$(git rev-parse HEAD)
gcloud config get-value project          # expect ewallet-data-ai-platform-hg26
export KUBECONFIG=$(mktemp)               # keep this credential out of your default kubeconfig
gcloud container clusters get-credentials ewallet-dev --zone asia-southeast1-b --project "$PROJECT" \
  --dns-endpoint
```

Access goes through the cluster's DNS endpoint with IAM authentication, so this machine's address
does not need to be on the control plane's authorized list.

Once the cluster is reachable, confirm its state. **READ-ONLY.**

```bash
kubectl --context "$KUBE_CONTEXT" get nodes
kubectl --context "$KUBE_CONTEXT" -n feature-store get statefulset,svc
kubectl --context "$KUBE_CONTEXT" -n ml-platform get serviceaccount training
kubectl --context "$KUBE_CONTEXT" -n ml-platform get secret feast-online-redis -o name
kubectl --context "$KUBE_CONTEXT" -n ml-platform get resourcequota,limitrange,networkpolicy
scripts/mlops/cluster_capacity.sh
```

**Stop if** the `feast-online-redis` Secret is missing, a quota leaves less than 2 CPU and 8 GiB, or
a NetworkPolicy would block traffic inside `ml-platform`.

Prepare the local environments. **Local only.**

```bash
uv sync --locked --project ai_platform/features/feast
uv sync --locked --project infra/docker/streaming-sinks
```

## 2. C1: Airflow incremental materialization

### 2.1 Why this run uses a separate registry

The live registry already reaches `2026-06-01T00:00:00Z`, past the snapshot's last event at
`2026-05-31T23:59:58.617Z`, so it has no new window. A new registry on a separate Redis database
gives a real incremental window. Live Redis keys and the live registry are not touched.

| Variable | Value |
|---|---|
| Snapshot | `canonical-training-v1-20261028-101106-recovered` |
| Feature run | `ab-20261025134342-optimized-feat-r261026025955` |
| New registry id | `online-c1-20261107` (choose a new id for each attempt) |
| Redis Secret | `feast-online-redis-verify` (selects `db=1`) |
| Base window | `2026-05-31T21:00:00Z` to `22:00:00Z` |
| Airflow target | `2026-05-31T23:00:00Z`, loading `22:00` to `23:00` |

```bash
export DATASET=canonical-100gb-v1
export FEATURE_RUN=ab-20261025134342-optimized-feat-r261026025955
export SNAPSHOT=canonical-training-v1-20261028-101106-recovered
export REGISTRY_ID=online-c1-20261107
export FEAST_OFFLINE_DATA_ROOT=gs://$BUCKET/features/offline/snapshots/$DATASET/$FEATURE_RUN/$SNAPSHOT
export ONLINE_REGISTRY_URI=gs://$BUCKET/features/registries/$DATASET/online/$REGISTRY_ID/registry.db
export FEAST_REDIS_SECRET=feast-online-redis-verify
export FEAST_ONLINE_IMAGE=<digest from E1>
```

### 2.2 Prepare

**MUTATING (E1).** Build the operator image, create the Secret without printing it, and load the
base window.

```bash
docker build -f ai_platform/inference/Dockerfile \
  -t asia-southeast1-docker.pkg.dev/$PROJECT/ewallet-platform/fraud-api:c1-$SOURCE_SHA .
docker push asia-southeast1-docker.pkg.dev/$PROJECT/ewallet-platform/fraud-api:c1-$SOURCE_SHA

kubectl --context "$KUBE_CONTEXT" -n ml-platform get secret feast-online-redis \
    -o jsonpath='{.data.connection_string}' | base64 -d | sed 's/$/,db=1/' \
  | kubectl --context "$KUBE_CONTEXT" -n ml-platform create secret generic feast-online-redis-verify \
    --from-file=connection_string=/dev/stdin

scripts/mlops/feast_online_job.sh c1-apply-20261107 --execute -- apply
scripts/mlops/feast_online_job.sh c1-base-20261107 --execute -- \
  materialize --start 2026-05-31T21:00:00+00:00 --end 2026-05-31T22:00:00+00:00
```

**Expected:** the last line of each command is JSON, and the second reports four views.

### 2.3 Run through Airflow

**Local control plane.** Start Airflow and confirm the DAG. **READ-ONLY.**

```bash
scripts/start_airflow_local.sh
~/miniconda3/envs/airflow/bin/airflow dags list | grep feast_incremental_materialization
~/miniconda3/envs/airflow/bin/airflow dags list-import-errors
```

Write the shared run configuration, then a dry run. It renders Job manifests and prints the
approval token for this window. It starts no Job. **READ-ONLY.**

```bash
cat >/tmp/c1.json <<EOF
{"feature_run_id":"$FEATURE_RUN","feast_snapshot_id":"$SNAPSHOT","online_registry_id":"$REGISTRY_ID",
 "target_end":"2026-05-31T23:00:00Z","feast_online_image":"$FEAST_ONLINE_IMAGE",
 "feast_redis_secret":"feast-online-redis-verify","git_sha":"$SOURCE_SHA"}
EOF
~/miniconda3/envs/airflow/bin/airflow dags unpause feast_incremental_materialization
~/miniconda3/envs/airflow/bin/airflow dags trigger feast_incremental_materialization \
  --conf "$(cat /tmp/c1.json)"
```

Read `approval_token_for_this_window` from
`~/ewallet-evidence/c1-feast-incremental/<run id>/01-config.json`.

**MUTATING (E1).** Execute. The token works only for this exact window.

```bash
python3 - <<'PY' >/tmp/c1-exec.json
import json
value = json.load(open("/tmp/c1.json"))
value.update(mode="execute", approval="approve-<window id from the dry run>")
print(json.dumps(value))
PY
~/miniconda3/envs/airflow/bin/airflow dags trigger feast_incremental_materialization \
  --conf "$(cat /tmp/c1-exec.json)"
```

Trigger the same configuration again to prove idempotence. **Expected:** `outcome` is `COMPLETED`
and no `feast-inc-*` Job is created.

### 2.4 PASS and FAIL

| Check | PASS |
|---|---|
| `07-provenance.json` | `outcome` is `NEW_WINDOW` on the first run, `COMPLETED` on the repeat |
| `04-materialize.json` | `status` is `PASS` and four views ran from `22:00` to `23:00` |
| `05-completion.json` | every `materialized_end` is at least `23:00` |
| `06-readback.json` | `summary.comparisons` above 0 and `mismatch_count` 0 |
| Airflow | all seven tasks green in Grid and Graph |

### 2.5 Troubleshooting

| Symptom | Meaning | Action |
|---|---|---|
| `was never materialized` | No base window | Run the base window in 2.2 |
| `after the snapshot's last event` | Target too late | Choose a target inside the snapshot |
| `exceeds max_window` | Window above the limit | Use a smaller window or raise `max_window_hours` |
| `C1_APPROVAL` error | Token from another window | Repeat the dry run |
| `belongs to a different request` | Run id reused with new values | Trigger a new run |
| `Python module is not in the Airflow allowlist` | Old checkout in Airflow | Restart Airflow on this branch |
| Job `Failed` | Operator error | `kubectl -n ml-platform logs job/<name>`, then retry; the next attempt is created |
| `readback` fails on timestamps | Rows outside the window | Keep the artifact and do not rerun; it is a real finding |

### 2.6 Cleanup and rollback

Materialization writes only to `db=1` and the new registry. **MUTATING.**

```bash
kubectl --context "$KUBE_CONTEXT" -n feature-store exec statefulset/redis -- \
  sh -c 'redis-cli -a "$REDIS_PASSWORD" -n 1 --no-auth-warning DBSIZE'
# Confirm that the number above is the verification database, then:
kubectl --context "$KUBE_CONTEXT" -n feature-store exec statefulset/redis -- \
  sh -c 'redis-cli -a "$REDIS_PASSWORD" -n 1 --no-auth-warning FLUSHDB'
kubectl --context "$KUBE_CONTEXT" -n ml-platform delete secret feast-online-redis-verify
```

Never run `FLUSHDB` without `-n 1`. Database 0 serves the Fraud API. Jobs expire after 24 hours.
Keep the registry object as evidence.

### 2.7 Evidence

Copy `~/ewallet-evidence/c1-feast-incremental/<run id>/` to
`docs/evidence/edai2/mlops/c1_feast_incremental/`.

| Screenshot | Shows |
|---|---|
| `c1_01_dag_enabled.png` | DAG listed and unpaused |
| `c1_02_grid_success.png` | Grid with seven green tasks |
| `c1_03_graph.png` | Graph with the task order |
| `c1_04_gke_job.png` | `feast-inc-*` Job succeeded in the GKE console |
| `c1_05_readback.png` | `06-readback.json` with comparisons and zero mismatches |
| `c1_06_repeat_completed.png` | Second run reporting `COMPLETED` |

## 3. C2: Flink offline and online stores

### 3.1 Local rehearsal

**Local only.** This uses real Redpanda, Flink, Feast and a loopback Redis. It proves readiness, not
a cloud result. Keep at least 8 GiB free, and stop DP2 or vLLM work first.

```bash
docker run -d --name c-redis-test -p 127.0.0.1:16399:6379 \
  redis@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952
docker compose -f infra/docker/flink-benchmark/compose.yml build jobmanager
scripts/streaming/block_a_verify.sh up
scripts/streaming/block_a_verify.sh run verify-owner-1
scripts/streaming/block_a_verify.sh replay verify-owner-1
BLOCK_A_PHASE_DELAY=45 BLOCK_A_RESTART_AFTER_SECONDS=150 \
  scripts/streaming/block_a_verify.sh run verify-owner-2
scripts/streaming/block_a_verify.sh down
docker rm -f c-redis-test
```

**Expected:** each run ends with `"status": "PASS"`. A namespace can be used once. The second run
restarts after the late phases, because watermarks do not survive a restore, as the
[contract](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai2/platform/C_DATA_PLATFORM_INTEGRATION.md#5-c2-flink-dual-store-path) explains.

### 3.2 Cloud run

**MUTATING (E2).** Hosting is a decision for the owner, because Redpanda and Flink have never run in
the cloud. These manifests use a bounded stack in `ml-platform`.

```bash
export FLINK_IMAGE=<digest from E2>
export SINKS_IMAGE=<digest from E2>
export REGISTRY_ID=online-c2-20261107
export ONLINE_REGISTRY_URI=gs://$BUCKET/features/registries/$DATASET/online/$REGISTRY_ID/registry.db
export OFFLINE_FEATURE_ROOT=gs://$BUCKET/streaming-features
export BLOCK_A_NAMESPACE=verify-gke-1
export HISTORY_ROOT=gs://$BUCKET/streaming-history/$BLOCK_A_NAMESPACE
export FEAST_OFFLINE_DATA_ROOT="$OFFLINE_FEATURE_ROOT/campaigns/$BLOCK_A_NAMESPACE/runs/$BLOCK_A_NAMESPACE/offline"
export FEAST_REDIS_SECRET=feast-online-redis-verify
export DATASET_VERSION="$DATASET"
export ONLINE_STORE_ID=canonical-verify # rehearsal-online for rehearsal-5gb-v1
export FEATURE_RUN_ID=<accepted-feature-run>
export FEAST_SNAPSHOT_ID=<accepted snapshot>
export BLOCK_A_ESTIMATED_REDIS_BYTES=<reviewed positive estimate>

scripts/streaming/block_a_cloud.sh render "$BLOCK_A_NAMESPACE" > /tmp/block-a.yaml  # READ-ONLY
kubectl --context "$KUBE_CONTEXT" apply --dry-run=server -f /tmp/block-a.yaml  # READ-ONLY

scripts/streaming/block_a_cloud.sh preflight "$BLOCK_A_NAMESPACE" \
  --execute --approve-redis-claim
FEAST_ONLINE_IMAGE="$SINKS_IMAGE" REDIS_CAMPAIGN_ID="$BLOCK_A_NAMESPACE" \
  SNAPSHOT_ID="$FEAST_SNAPSHOT_ID" ESTIMATED_REDIS_BYTES="$BLOCK_A_ESTIMATED_REDIS_BYTES" \
  scripts/mlops/feast_online_job.sh c2-apply-20261107 --execute -- apply
scripts/streaming/block_a_cloud.sh deploy "$BLOCK_A_NAMESPACE" --execute
scripts/streaming/block_a_cloud.sh run "$BLOCK_A_NAMESPACE" --execute
scripts/streaming/block_a_cloud.sh collect "$BLOCK_A_NAMESPACE" --execute
```

Open the Flink UI, then read its metrics. **READ-ONLY.**

```bash
kubectl --context "$KUBE_CONTEXT" -n ml-platform port-forward svc/block-a-flink-jobmanager 18081:8081
curl -s localhost:18081/jobs/overview
```

### 3.3 PASS and FAIL

| Check | PASS |
|---|---|
| `consistency-report.log` | `status` is `PASS`, 189 features compared, `timestamp_mismatches` 0 |
| Dispositions | `disposition_problems` is empty |
| Flink metrics | `late_accepted_total` 1, `too_late_total` 1, `duplicates_detected_total` 2, `dlq_total` 1 |
| Watermark | `currentOutputWatermark` is in June 2026, not the wall clock |
| GCS | `gsutil ls "$HISTORY_ROOT/runs/verify-gke-1/**"` lists objects |

The feature count holds for this scenario's seed family; a different namespace can change it
slightly. A `PASS` with fewer than 100 features should be investigated.

### 3.4 Troubleshooting

| Symptom | Meaning | Action |
|---|---|---|
| `expected LATE_ACCEPTED, saw ON_TIME` | Watermark had not moved between phases | Raise `--phase-delay-seconds` |
| Watermark near today's date | Old image without the event-time fix | Rebuild the Flink image |
| `namespace already used` | Topics exist | Use a new namespace |
| Zero Feast writes | Sink stopped before timers fired | Check `--max-idle-seconds` against the publish time |
| Sink cannot reach Redis | Pod label or NetworkPolicy | The pod must keep `app.kubernetes.io/name: feast-online-operator` |
| `MISSING` features | Feast writer failed | Read the `block-a-feast` log |
| `TIMESTAMP_MISMATCH` | A real consistency failure | Keep the report as a finding |

### 3.5 Cleanup and rollback

**MUTATING.** The stack is labelled, and its storage disappears with it.

```bash
scripts/streaming/block_a_cloud.sh cleanup "$BLOCK_A_NAMESPACE" --execute
```

Do not clear DB 1 automatically. Keep its owner marker and all Redis/GCS/registry
evidence; use a separately approved dedicated target for another campaign.

### 3.6 Evidence

Copy `~/ewallet-evidence/c2-block-a/<namespace>/` to
`docs/evidence/edai2/mlops/c2_flink_dual_store/`.

| Screenshot | Shows |
|---|---|
| `c2_01_flink_job_running.png` | Job graph, `RUNNING` |
| `c2_02_watermarks.png` | Watermark panel with an event-time value |
| `c2_03_late_metrics.png` | `late_accepted_total` and `too_late_total` |
| `c2_04_redpanda_topics.png` | Namespaced topics and offsets |
| `c2_05_gcs_history.png` | History objects by run and partition |
| `c2_06_consistency_pass.png` | Report with `PASS` and 189 features |

## 4. C3: Gold equivalence

**READ-ONLY.** This reads the two Gold outputs and creates no Dataproc batch. It downloads about
4.2 GB and needs about 12 GB of free memory.

```bash
export BASE=gs://$BUCKET/lakehouse/runs/ab-20261031035745-baseline-gold-r261031035746/gold
export OPT=gs://$BUCKET/lakehouse/runs/ab-20261031035745-optimized-gold-r261031035746/gold
PYTHONPATH=. uv run --locked --project ai_platform/features/feast python \
  -m ops.gcp.validate_gold_row_equivalence \
  --baseline-root "$BASE" --optimized-root "$OPT" \
  --table feat_user_90d --table opt_merchant_performance \
  --exact-equivalence docs/evidence/dp2_method2_ab-20261031035745/raw/dp2-gold-equivalence.json \
  --output-dir ~/ewallet-evidence/c3-gold-equivalence/$(date -u +%Y%m%dT%H%M%SZ)
```

| Result | Meaning |
|---|---|
| `TOLERANCE_EQUIVALENT` | Only allowlisted float columns differ, within tolerance. The exact gate stays failed and visible |
| `NOT_EQUIVALENT` | A real failure. Report it, and do not change the policy to pass |
| `EXACT_EQUIVALENT` | Only possible with a new exact gate artifact |

The artifacts are `dp2-gold-row-equivalence.json` and `dp2-gold-final-equivalence.json`. Adopting
the optimized output is a separate owner decision. This tool does not select a winner.

**Screenshot:** `c3_01_gold_verdict.png`, the final JSON with the status and digests.

## 5. C3: schema diagrams

Superseded on 2026-11-11. The schema diagrams are produced only from the 5GB campaign `ab-20261110225456`: a campaign-bound, read-only export and dbdiagram.io DBML. Use Stages 1, 2 and 4 of [DATAHUB_SCHEMA_OWNER_EVIDENCE.md](../edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md). The earlier 100GB export, DBeaver import and `gold_erd_import.sql` were removed.

## 6. C3: Spark UI evidence

Dataproc Serverless keeps event logs in `gs://$BUCKET/spark-events/`, and no persistent History
Server exists. Both methods below are **READ-ONLY** on the cloud.

| Run | Application id |
|---|---|
| DP2 Silver baseline | `app-20261031035947993-0068` |
| DP2 Silver optimized | `app-20261031044729565-0300` |
| DP2 Gold baseline | `app-20261031061021397-0934` |
| DP2 Gold optimized | `app-20261031082220536-0729` |
| DP3 canonical | `app-20261026030136645-0407` |

The four DP2 entries were confirmed: each report's `runtime_seconds` matches the published
application runtime (2,656.6, 3,496.5, 7,810 and 6,005 seconds). The DP3 entry comes from its
application name and start time, so confirm it before quoting it.

### 6.1 Metrics report

```bash
mkdir -p ~/ewallet-evidence/c3-spark && cd ~/ewallet-evidence/c3-spark
gsutil cp gs://$BUCKET/spark-events/app-20261031061021397-0934.zstd \
          gs://$BUCKET/spark-events/app-20261031082220536-0729.zstd .
cd - >/dev/null
OUT=~/ewallet-evidence/c3-spark
python -m ops.gcp.spark_stage_report report --event-log $OUT/app-20261031061021397-0934.zstd --output $OUT/gold-baseline.json
python -m ops.gcp.spark_stage_report report --event-log $OUT/app-20261031082220536-0729.zstd --output $OUT/gold-optimized.json
python -m ops.gcp.spark_stage_report compare --baseline $OUT/gold-baseline.json --optimized $OUT/gold-optimized.json \
  --input-identity ab-20261031035745-baseline-silver-r261031035745 --output $OUT/gold-comparison.json
```

Each report gives runtime, stage durations, shuffle read and write, spill, a skew flag, executor
utilization and SQL plan fingerprints. `--input-identity` must name the input both runs read. The
pair manifest holds it, in `upstream_run_ids`. Comparing runs over different inputs does not prove
an improvement, and a slower optimized run is a valid result to report.

### 6.2 Spark UI screenshots

Run a local History Server over the downloaded logs.

```bash
export SPARK_HOME=$(python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$HOME/ewallet-evidence/c3-spark -Dspark.history.ui.port=18080"
"$SPARK_HOME/sbin/start-history-server.sh"
# Open http://localhost:18080, then stop it:
"$SPARK_HOME/sbin/stop-history-server.sh"
```

| Screenshot | Page |
|---|---|
| `c3_04_spark_jobs_<run>.png` | Jobs, with the application id visible |
| `c3_05_spark_stages_<run>.png` | Stages sorted by duration, with shuffle columns |
| `c3_06_spark_skew_<run>.png` | Task summary of the most skewed stage |
| `c3_07_spark_executors_<run>.png` | Executors |
| `c3_08_spark_sql_<run>.png` | SQL plan of the main query |

## 7. Cloud approval package

Common target: project `ewallet-data-ai-platform-hg26`, cluster `ewallet-dev`
(`asia-southeast1-b`), namespace `ml-platform`, bucket `ewallet-data-ai-platform-hg26-data`.
Source: the HEAD of `feature/c-data-platform-completion`.

Costs are estimates from prior runs. No billing data was read.

### E0: not needed

An earlier version of this runbook asked to add this machine's `/32` to `masterAuthorizedNetworks`,
because the audit reported the cluster as unreachable. That was wrong: the IAM-authenticated DNS
endpoint in Section 1 reaches the cluster with no network change. Do not run this step.

### E1: C1 materialization

| Item | Detail |
|---|---|
| Mutations | One image in Artifact Registry; Secret `feast-online-redis-verify`; new registry object; Jobs in `ml-platform`; keys in Redis `db=1` |
| Not touched | Redis `db=0`, the live registry, the Fraud API, KServe |
| Blast radius | Redis memory is shared and capped at 768 MB with `noeviction`, so a full instance rejects writes, including to `db=0` |
| Cost and duration | Existing nodes; about 25 minutes of Jobs, based on 11 minutes per one-hour window on 31 October |
| Dry run | DAG default mode; `feast_online_job.sh` without `--execute` |
| Verify | Section 2.4 |
| Rollback | Section 2.6 |

**Check first:** `INFO memory` on Redis. Two one-hour windows load the latest row per entity, and
the size of that set was not measured. Stop if `used_memory` plus the expected load approaches the
cap.

### E2: C2 Flink dual-store

| Item | Detail |
|---|---|
| Decision needed | Host Redpanda and Flink on GKE as these manifests do, or keep them local and connect to cloud Redis and GCS |
| Mutations | Two images; three Deployments; two Services; one ConfigMap; five Jobs; a new registry; objects under `streaming-history/`; keys in Redis `db=1` |
| Resources | With all sinks running: requests 2 CPU and 8 GiB, limits 7 CPU and about 10.3 GiB, on four `e2-standard-4` nodes |
| Not touched | Network policies, IAM, the live registry, Redis `db=0`. Sinks reuse `training` and the labelled Redis path. `ewallet-training` already has `roles/storage.objectUser` |
| Blast radius | Pending pods if capacity is short; shared Redis memory, though this run writes under 100 keys |
| Cost and duration | Existing nodes, unless autoscaling adds one; under 30 minutes |
| Dry run | `block_a_cloud.sh render`, then `kubectl apply --dry-run=server` |
| Verify | Section 3.3 |
| Rollback | Section 3.5 |

The stack was validated with a server dry run on a local kind cluster, in another namespace. It has
never started on GKE. Istio ambient behaviour in `ml-platform` is unverified, and Redpanda or Flink
traffic could need attention there.

### E3: C3 Gold validation

| Item | Detail |
|---|---|
| Mutations | None; it is read-only and writes local files |
| Target | Two Gold run roots in the bucket |
| Cost | About 4.2 GB of GCS egress, under one US dollar at list price |
| Verify | Section 4 |

### E4: optional, new controlled DP2 Gold or DP3 run

Not needed for C3 acceptance, because the existing outputs can be validated. It is listed only in
case the owner wants new Spark UI evidence.

| Item | Detail |
|---|---|
| Mutations | Dataproc Serverless batches; new run-scoped output in GCS |
| Cost | Prior Gold pair used about 68 and 52 DCU-hours |
| Verify | Sections 4 and 6 |
| Rollback | Outputs are run-scoped and can be left unused |

## 8. Rubric status

| Row | IMPLEMENTED | LOCAL_VALIDATED | CLOUD_RUNTIME_VERIFIED | RUBRIC_EVIDENCE_COMPLETE |
|---|---|---|---|---|
| EDAI-2 row 11 | Yes | Yes | No | No |
| EDAI-2 row 12 | Yes | Yes | No | No |
| EDAI-1 rows 14, 25 (Gold gate) | Yes | Yes, on real data read locally | No | No |
| EDAI-1 rows 34, 37 (schema) | Yes | Yes | Not applicable; generated from real logs | No, screenshots pending |
| EDAI-1 row 11 (Spark UI) | Yes | Yes | Not applicable; read from real logs | No, screenshots pending |
| EDAI-1 rows 16, 17 (Flink) | Yes | Yes | No | No |
