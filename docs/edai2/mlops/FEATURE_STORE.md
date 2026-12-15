# Feature Store

**Scope.** This report covers how the fraud features are stored, versioned, loaded
and served:

- the canonical offline Delta feature tables;
- the Feast Offline Store, Registry and Online Store (Redis);
- the Airflow materialization DAG and its DataHub lineage;
- the streaming Feature Writer;
- the Feature API.

All data comes from the `rehearsal-5gb-v1` dataset on GCS and GKE. The report
keeps four kinds of evidence apart:

- **Historical acceptance runs** (2026-11-12 to 2026-12-07), with their original
  identifiers.
- **The FS-01 acceptance of 2026-12-08**: Airflow materialization from the
  canonical Delta tables into isolated verification Redis databases, and its
  DataHub lineage (§3.1, §3.4, §6.4).
- **The 2026-12-08 observation of production** (owner screenshots FS02/FS03 and
  a read-only Feature API run). This observes state; it does not repeat the
  earlier tests.
- **Gaps** that no evidence closes (§8).

Four statements are deliberately limited, and the report never goes beyond
them:

- **Materialization target.** The Airflow DAG materializes the canonical Delta
  tables into verification databases only. It refuses production DB 0, which is
  still loaded by the one-off canonical bootstrap and updated by the Feature
  Writer (§3.2). FS-01 is not a production cutover.
- **Feature Writer on GKE.** Its failure and recovery behaviour (store outages,
  replay, no duplicate keys) was shown locally only. On GKE, the live end-to-end
  cases and correction mirroring were shown.
- **Streaming lifecycle.** It is not fully accepted on GKE: the P1 bootstrap
  watermark fix has never run there (§6.2).
- **Feature API on 2026-12-08.** The read-only run used
  `/internal/v1/entity-timestamps`, which is not the instrumented
  `/v1/features/lookup`.

Step-by-step operation is in the
[Feature Store runbook](../../runbooks/edai2/FEATURE_STORE_RUNBOOK.md). The batch
pipeline that writes the feature tables is described in
[BATCH_PROCESSING_AND_ORCHESTRATION.md](../../edai1/BATCH_PROCESSING_AND_ORCHESTRATION.md),
and the Flink job in [FLINK_STREAMING.md](../../edai1/streaming/FLINK_STREAMING.md).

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

### 1.1 Purpose

The fraud model scores a payment from 41 inputs:

- **31 behavioural aggregates from the Feature Store.** For example, how many
  transactions a user made in the last hour, how much an account spent in
  24 hours, how old a device is, or how many distinct users a merchant served in
  10 minutes.
- **4 request fields.**
- **6 features derived at request time.**

The Feature Store provides the 31 aggregates in two forms:

- **Offline.** Every value keeps its event time, so a training example is joined
  with the values that existed at that moment and never with later ones
  (point-in-time correctness).
- **Online.** The latest value per entity, one Redis lookup away, for the Fraud
  API.

The two forms must agree. Most of the design exists to make that agreement
checkable instead of assumed.

### 1.2 Data flow

```mermaid
flowchart LR
    DP3["DP3 (Spark, Dataproc)<br/>full load + incremental MERGE"] -->|"versioned writes"| DELTA[("Canonical offline Delta<br/>lakehouse-v2/features/feat_*")]
    FL["Flink feature job"] --> TOPIC[("Redpanda<br/>online topic")] --> FW["Feature Writer<br/>(1 replica)"]
    FW -->|"(1) insert absent keys"| DELTA
    FW -->|"(2) Feast push, PushSource:<br/>updates entity hashes in place"| REDIS[("Feast Online Store, Redis DB 0<br/>173,382 pre-existing + 8,689 bootstrap<br/>= 182,071 keys (unchanged to 2026-12-08)")]
    FW -->|"(3) commit offset"| TOPIC
    DELTA -.->|"DP3 Change Data Feed:<br/>OnlineCorrections, skip_dedup push"| FW
    DELTA -->|"DuckDB offline store,<br/>read in place"| OFF["Feast Offline"] --> KFP["KFP F9 training,<br/>monitoring, oracles"]
    DELTA -->|"online_parity bootstrap<br/>(one-off, 2026-12-05, 8,689 keys)"| REDIS
    DELTA -->|"FS-01: Airflow DAG feast_incremental_materialization<br/>(GKE Jobs, bounded windows)"| RVER[("Redis verification DBs 2–7<br/>(rehearsal-online)")]
    DELTA -.->|"lineage: 4 tables → materialize_window<br/>→ 4 Online FeatureViews"| DH["DataHub<br/>(local GMS)"]
    REG[("Feast registry<br/>production-v1/registry.db")] -.-> FAPI
    REG -.-> FRAUD
    REDIS --> FAPI["Feature API"]
    REDIS --> FRAUD["Fraud API<br/>(reads Feast directly)"]
```

*Figure A — Feature Store data flow as implemented on 2026-12-08, drawn for this
report:*

- *Solid edges are data movements.*
- *Dotted edges carry no feature values. The Change Data Feed edge is the Feature
  Writer reading DP3 commits from Delta between batches. The DataHub edge is
  metadata published by the DAG's last task (§3.4). Dotted lines to the two APIs
  mean that they load the registry.*
- *The Airflow DAG reads the canonical tables in place and writes only isolated
  verification databases (§3.1). It never writes production DB 0.*
- *Production DB 0 holds two groups of keys (§3.2):*
  - *173,382 pre-existing keys (173,378 project entity keys outside the
    canonical tables, plus 4 non-project keys);*
  - *8,689 keys added by the one-off canonical bootstrap.*

  *Feature Writer pushes are updates to existing entity hashes, not a third
  group: the key count stayed at 182,071 through 2026-12-08.*

The canonical feature tables have two writers:

- **DP3, the batch path.** It recomputes features with full history and corrects
  rows: a full load, then incremental MERGE.
- **The Feature Writer, the streaming path.** It inserts provisional rows that
  Flink produced for keys DP3 has not written yet.

Neither writer overwrites the other's rows (§2.4). All readers of offline data
(training, monitoring, the Delta oracles of the serving tests, and the
materialization DAG) read the same tables in place through Feast's DuckDB
offline store, with no export copy.

### 1.3 Historical architecture

Until DATA-R1 (2026-12-04), the Feature Store read only Parquet. The offline
store was an immutable Parquet snapshot exported from DP3, read by Feast 0.66 with
Dask. Streaming updates went to Parquet and Redis through two independent
consumers. The two diagrams below are unchanged from that design. They still
describe the accepted batch-materialization and streaming-verification
campaigns of 2026-11-12 and 2026-11-14 (§6.5).

The snapshot export in Figure B is not a step of the current materialization
path. Since FS-01 the same DAG reads the canonical Delta tables directly
(§3.1); the snapshot mode remains in the code only to reproduce the historical
runs.

```mermaid
flowchart LR
    DP3["DP3 Gold feature tables<br/>(Delta, 5 GB campaign)"] -->|"(1) export, row-count check"| SNAP["Feast Offline snapshot<br/>GCS Parquet + manifest"]
    SNAP -->|"(2) validate manifest digest"| AF["Airflow DAG<br/>feast_incremental_materialization"]
    AF -->|"(3) Kubernetes Job:<br/>materialize one window"| OP["Feast operator<br/>(GKE Job)"]
    SNAP -.->|"read window"| OP
    OP -->|"(4) write"| REDIS[("Feast Online Store<br/>Redis")]
    OP -->|"(5) advance watermark"| REG[("Feast registry<br/>GCS")]
    AF -->|"(6) Kubernetes Job:<br/>read back and compare"| OP
    AF -->|"(7) lineage + run properties"| DH["DataHub"]
```

```mermaid
flowchart LR
    GEN["Scenario publisher<br/>(Job)"] -->|"raw transactions"| RP[("Redpanda")]
    RP --> FL["Apache Flink job<br/>dedup → event time → feature state"]
    FL -->|"accepted / late / DLQ"| RP
    FL -->|"feature updates topic"| RP
    RP -->|"accepted events"| HIST["History writer (Job)"] --> GH[("GCS history")]
    RP -->|"feature updates"| OFF["Offline writer (Job)"] --> GP[("GCS Parquet<br/>+ offset manifests")]
    RP -->|"feature updates"| ON["Feast Online writer (Job)"] --> R[("Redis")]
    GH --> VAL["Consistency validator (Job)"]
    GP --> VAL
    R --> VAL
```

*Figures B and C — Historical batch and streaming designs (Feast 0.66, Parquet
offline store). Kept as the design of the 2026-11 campaigns.*

### 1.4 Entities and features

One declaration,
[`schema.py`](../../../ai_platform/features/feast/schema.py), generates three
things:

- the offline Feast objects,
  [`feature_repo/feature_definitions.py`](../../../ai_platform/features/feast/feature_repo/feature_definitions.py);
- the online Feast objects,
  [`online_repo/feature_definitions.py`](../../../ai_platform/features/feast/online_repo/feature_definitions.py);
- the feature set the Flink job computes.

A feature therefore cannot exist in one path and be missing from another.

| Entity (join key) | FeatureView | Features | Examples |
|---|---|---:|---|
| user (`user_id`) | `user_behavior` | 9 | transactions in 5 min / 1 h / 24 h, amount sum 1 h, 30-day mean and std, 24 h failure rate, distinct merchants 24 h |
| account (`account_id`) | `account_behavior` | 10 | transactions 5 min / 1 h / 24 h, amount sums 1 h / 24 h, 30-day mean and std, failure rate, seconds since last transaction |
| device (`device_id`) | `device_behavior` | 5 | device age, transactions 1 h / 24 h, amount 24 h, failure rate |
| merchant (`merchant_id`) | `merchant_behavior` | 7 | transactions 10 min / 1 h / 24 h, unique users 10 min / 1 h, amount sum 1 h, 24 h mean |

There are 4 FeatureViews and 31 features. Counts are `Int64`; amounts and rates
are `Float64`. Every row carries a UTC microsecond `event_timestamp`. The
canonical tables also carry a `created` column. When two rows share an entity and
an `event_timestamp`, point-in-time retrieval returns the later-written one.

## 2. Implementation

### 2.1 Canonical offline Delta feature tables

The four tables live at
`gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/features/feat_{user,account,device,merchant}_behavior`
(Figure FS-1). They are Delta tables written by DP3 (Spark 3.5.3, Delta 3.2.0)
and by the Feature Writer (delta-rs 0.25.5).

All four tables share the same commit history. Every writer commits to the four
tables together. The history below was read from the `_delta_log` commit files:

| Version | Commit time (UTC) | Writer | Content |
|---:|---|---|---|
| 0 | 2026-12-04 05:23:12 | DP3 full load (git `51f47795`) | user 18,599,553; account 18,599,553; device 18,599,560; merchant 7,439,478 rows |
| 1 | 2026-12-05 14:01:36 | Feature Writer `online-corrections` | Baseline: progress marker only, 0 data files |
| 2 | 2026-12-05 19:43:35 | DP3 incremental MERGE `lh-dp3-inc-20261206-f0` (git `1dc89151+p1-d0125447de8a`) | 1 file / 3 rows per table |
| 3 | 2026-12-05 20:26:55 | Feature Writer `online-corrections` | Mirrored DP3 v2 to Redis (1 entity), 0 data files |
| 4–6 | 2026-12-06 02:15, 02:28, 02:37 | Feature Writer append, `app_id` `ewallet-feature-writer-v1/ewallet.features.online.v1/7` | Offsets 1 / 3 / 5, 1 row each (P1 live cases A, B, C) |
| 7–8 | 2026-12-06 19:34, 19:47 | Feature Writer append, same `app_id` | Offsets 9 / 11; 2 and 1 rows (P2 C4 events) |

Version 8 is the version that the F9 training run of 2026-12-07 recorded
(`feature_table_versions` = 8 for all four tables; see
[ML_PIPELINE_SERVING.md](ML_PIPELINE_SERVING.md)). Version 0 is the version that
G-FEAST-1 pinned (§6.1). Delta time travel makes both reproducible.

![Canonical feature tables in GCS](../../evidence/edai2/feature-store/fs-final-20261208/screenshots/FS02-01_GCS_Canonical_Feature_Tables.png)

*Figure FS-1 — `lakehouse-v2/features/` in bucket
`ewallet-data-ai-platform-hg26-rehearsal-5gb-data`, with the four
`feat_*_behavior` tables. Owner capture, 2026-12-08, accepted as FS02-01.*

![Delta log of feat_user_behavior](../../evidence/edai2/feature-store/fs-final-20261208/screenshots/FS02-02_GCS_Feature_DeltaLog.png)

*Figure FS-2 — `feat_user_behavior/_delta_log/` with commits
`00000000000000000000.json` to `…08.json`. Creation times are shown in local
time (UTC+7). Commit 0 at 12:23:13 local is 05:23:13Z on 2026-12-04, and the
other commits match the table above. Owner capture, 2026-12-08, accepted as
FS02-02.*

### 2.2 Feast Offline Store (DuckDB over Delta)

[`feature_store.duckdb.yaml`](../../../ai_platform/features/feast/feature_repo/feature_store.duckdb.yaml)
configures Feast 0.68 with `offline_store: duckdb` and no online store.
`EWALLET_FEAST_SOURCE_FORMAT=delta` makes the definitions read
`<root>/features/<feat_view>` in place. On GKE the tables are mounted read-only
through GCS FUSE CSI, and access is limited to managed folders (§5.2).
`get_historical_features()` performs the point-in-time join: for every
`(entity, timestamp)` request it returns the latest row at or before that time.

The same reader serves four consumers:

- **F9 training-set builder.** Labels are joined after retrieval and never passed
  to Feast.
- **Monitoring-window builder.**
- **Delta oracles** of the serving tests.
- **`online_parity`** comparison of Redis against Delta, which also serves as the
  readback check of the materialization DAG (§3.1).

The materialization Jobs read the same tables through the canonical operator
([`canonical_materialization.py`](../../../ops/mlops/canonical_materialization.py)).
The Parquet path (`EWALLET_FEAST_SOURCE_FORMAT=parquet`, Dask) still exists for
the historical snapshot and the DAG's historical snapshot mode (§3.1).

### 2.3 Registry and Online Store

**Registry.** The serving registry is
`features/registries/rehearsal-5gb-v1/online/production-v1/registry.db`
(Figure FS-3), created in the P1 closure campaign (2026-12-05). It holds the
4 FeatureViews with their 31 features from the
[online repository](../../../ai_platform/features/feast/online_repo/feature_store.yaml).
Each FeatureView has a `FileSource` for batch definitions and a `PushSource` for
streaming writes. The Fraud API and the Feature API mirror this file at start-up.
The Fraud API's Workload Identity holds only `objectViewer` on this one managed
folder. That grant was made in the ML closure campaign of 2026-12-07, and the
pod logged `feast_registry_mirrored` with the object generation
`1796502068358937`.

![Feast registry in GCS](../../evidence/edai2/feature-store/fs-final-20261208/screenshots/FS03-01_GCS_Feast_Registry.png)

*Figure FS-3 — `production-v1/registry.db` (10.8 KB) in the rehearsal data
bucket. Owner capture, 2026-12-08, accepted as FS03-01.*

**Online Store.** Redis 7 in namespace `feature-store` runs with
`maxmemory-policy noeviction` and persistent Feast keys (`key_ttl_seconds: null`).
Readers judge freshness from the stored feature timestamps. Feast's Redis writer
keeps the newest `event_timestamp` per entity and view, so a replayed or older
row cannot move a feature backwards. Production and verification share one
instance, separated by database number and by an atomically claimed owner
marker ([`redis_isolation.py`](../../../ai_platform/features/feast/redis_isolation.py)):

| Logical store | Redis DB | Use |
|---|---|---|
| `canonical-online` | 0 | Production; read by the Fraud API and the Feature API |
| `canonical-verify` | 1 | Earlier verification of the production path |
| `rehearsal-online` | one empty DB in 2–7 | Batch materialization runs |
| `rehearsal-stream` | one empty DB in 8–15 | Streaming verification campaigns |

No tool flushes Redis. A verification run refuses DB 0, and a non-empty database
that is unclaimed, or claimed by another campaign, stops the run.

### 2.4 Feature Writer (dual-write)

[`feature_writer.py`](../../../data_platform/streaming/sinks/feature_writer.py)
is one Kafka consumer of the Flink online topic, with auto-commit off. It is
deployed as one replica. For each partition batch,
[`FeatureWriter.flush`](../../../data_platform/streaming/sinks/feature_writer.py#L366)
does three things in order:

1. **Offline.** For each view, it reads which keys `(entity, event_timestamp)` of
   the batch are already stored. Within a batch, the first delivery of a key
   wins. It then appends only the absent keys, with `created` = now, in one
   Delta commit. That commit carries the application transaction
   `(app_id = <group>/<topic>/<partition>, version = last offset)`. If that
   version is already recorded for the table, the view is `ALREADY_COMMITTED`
   and nothing is appended.
2. **Online.** For **every** key of the batch, whether just inserted or already
   in Delta, it pushes the canonical row now stored at that key to Redis. The
   push uses `FeatureStore.push(…, PushMode.ONLINE)` through each view's
   `PushSource`, in timestamp order
   ([`feast/online.py`](../../../data_platform/streaming/feast/online.py)).
   Feast keeps a row only if its `event_timestamp` is newer than the stored one.
3. **Offset.** It commits `last offset + 1` synchronously, after steps 1 and 2
   have returned.

Failure handling:

- **Sink error.** Any error in steps 1–2 raises, uncommitted batches are
  discarded, and the process exits without committing. After a restart the
  batch is replayed from the committed offset. The Delta step is then
  `ALREADY_COMMITTED`, but the online step still pushes the stored rows. This
  is how a Redis outage after a successful Delta append converges (local
  phase B to C, §6.2).
- **Malformed updates** go to the dead-letter topic and are committed.
- **Rebalance.** On a partition rebalance, uncommitted batches are dropped and
  the new owner replays them.

Delivery is **at-least-once with idempotent writes**, not exactly-once across
the two stores. There is no cross-store transaction:

- **Offline.** Each append carries a Delta application transaction
  `(app_id = <group>/<topic>/<partition>, version = last offset)`. A batch whose
  version is already recorded appends nothing.
- **Online.** Redis keeps the newest timestamp, so a replay changes nothing.
- **DP3 race.** A key that DP3 inserts concurrently, between the writer's check
  and its append, can produce a duplicate. DP3's `reconciled_keys_unique` gate
  reports such duplicates.

**Corrections.** A DP3 correction keeps the key and timestamp of the row it
corrects, so Feast's timestamp check would drop it on push. The writer therefore
reads the Change Data Feed of DP3 commits since its last recorded version. For
every entity those commits touched, it writes the entity's current canonical
latest row with Feast's `skip_dedup` write. The value comes from the current
Delta snapshot, not from the correction record, so an older correction cannot
win.

Progress is a separate application transaction, `<group>/online-corrections`.
It is recorded only after Redis accepted the rows, so a crash repeats the pass.
Delta versions 1 and 3 in §2.1 are these markers. The pass runs at most every
`correction_seconds`, and only while the pod owns every partition of the online
topic. With more replicas, two pods could push the same entity concurrently.

### 2.5 Feature API

The Feature API
([`feature_app.py`](../../../ai_platform/inference/feature_app.py)) serves Online
features over HTTP. It has two endpoints with different purposes:

| Endpoint | Purpose | App-level metrics |
|---|---|---|
| [`POST /v1/features/lookup`](../../../ai_platform/inference/feature_app.py#L164) | Public lookup: 31 features and their timestamps; rejects stale features (HTTP 424 `stale_feature`) | `feature_api_requests_total`, `feature_api_request_latency_seconds` |
| [`POST /internal/v1/entity-timestamps`](../../../ai_platform/inference/feature_app.py#L188) | Internal: stored view timestamps per entity, used to build traffic fixtures; not routed by the gateway | None (HTTP server metrics only) |

Both endpoints are read-only. They reach Redis only through
`FeastOnlineReader`, which calls `store.get_online_features`
([`feast_online.py`](../../../ai_platform/inference/feast_online.py)).

The Fraud API does not call the Feature API. It reads Feast and Redis directly
with the same registry.

## 3. Lifecycle and orchestration

### 3.1 Batch materialization DAG (canonical Delta, FS-01)

The Airflow DAG
[`feast_incremental_materialization`](../../../data_platform/orchestration/airflow/dags/feast_incremental_materialization.py)
loads one bounded time window at a time from the canonical Delta tables into a
Feast Online Store in Redis (`source_kind=canonical`). It is manual
(`schedule=None`) and runs one DagRun at a time.

```mermaid
flowchart TB
    DELTA[("Canonical Delta feature tables (GCS)<br/>lakehouse-v2/features/feat_* — 4 tables, 31 features")]
    OFF["Feast 0.68 + DuckDB Offline Store<br/>online FeatureViews from schema.py"]
    AF["Airflow DAG feast_incremental_materialization<br/>8 tasks, dry_run → execute"]
    JOB["GKE Jobs (canonical operator, F9 Feast image)<br/>inspect · state · materialize · parity"]
    REDIS[("Feast Online Store, Redis<br/>isolated verification DB (2–7)")]
    DH["DataHub<br/>datasets + lineage"]
    DELTA -->|"read in place (GCS FUSE, read-only)"| OFF
    AF -->|"one Job per step"| JOB
    OFF --> JOB
    JOB -->|"FeatureStore.materialize<br/>one bounded window"| REDIS
    AF -->|"publish_datahub_lineage"| DH
```

*Figure D — Current batch materialization path (FS-01), drawn for this report.*

**Components.**

- **Source.** The four canonical tables of §2.1 at
  `gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/features/`,
  read in place. There is no export step.
- **Feast definitions.** Each Job builds the four online FeatureViews of the
  shared declaration (§1.4) in a temporary, Job-local registry and reads the
  tables through the DuckDB offline store (§2.2).
- **Operator.** [`canonical_materialization.py`](../../../ops/mlops/canonical_materialization.py)
  runs in the F9 Feast 0.68 image as one Kubernetes Job per command, started by
  [`feast_online_job.sh`](../../../scripts/mlops/feast_online_job.sh). The
  accepted image is `f9-feast-prep@sha256:2fec7921…` (built from `57e814cb`).
- **Progress.** Progress is a state record in the claimed Redis database, next to
  its owner marker (§2.3). It records the request identity and, per view, the
  `materialized_end` and the Delta version that was loaded. It advances by
  compare-and-set only after every view of the window has loaded and the Delta
  versions read are proven equivalent to the attested ones.
- **Orchestration.** Each task calls one stage of
  [`ops/mlops/feast_incremental.py`](../../../ops/mlops/feast_incremental.py) and
  writes one JSON artifact (`01-config.json` … `08-datahub-lineage.json`) to the
  DagRun's evidence folder.

**The eight tasks.**

| Task | Retries | What it does in canonical mode |
|---|---:|---|
| `validate_config` | 0 | Checks the request; refuses a `target_end` after the streaming cutover (Flink owns that range); in execute mode requires the dry run's approval token |
| `validate_source_identity` | 1 | Read-only `inspect` Job: four tables, 31 features, column contract (`check_schema`), row count and event-time range; attests one Delta version per table |
| `determine_window` | 1 | Read-only `state` Job: verifies the owner marker and the state record of the claimed database and the Redis capacity; decides `NEW_WINDOW`, `PARTIAL`, `COMPLETED` or `NO_NEW_DATA` |
| `materialize_window` | 1 | One Job `feast-inc-<window>-a<attempt>` loads the window; refuses if a table moved past its attested version inside the window, or if a commit since the recorded progress changed rows at or before `materialized_end` (`HISTORICAL_CORRECTIONS_PENDING`) |
| `verify_job_completion` | 1 | Read-only `state` Job: every view's `materialized_end` reached the window end |
| `verify_online_readback` | 1 | `parity` Job: Feast Online values against Feast Offline point-in-time values at the window end, for a deterministic sample of 5 entities per view (155 feature values) |
| `record_run_provenance` | 0 | Records the request, window, attested Delta versions, operator image digest, commit and the digest of every artifact |
| `publish_datahub_lineage` | 1 | Publishes the canonical datasets and their lineage to DataHub and reads every aspect back (§3.4) |

**Initial and incremental loads.**

- **Initial load.** A store without progress needs an explicit `initial_start`.
  The first window is `[initial_start, target_end)`. There is never an implicit
  full-history load.
- **Incremental load.** Later requests leave `initial_start` empty. The window
  starts at the recorded `materialized_end` and ends at the requested
  `target_end`, at most `max_window_hours` (6 h) later. Giving `initial_start` to
  a store that already records progress fails in `determine_window`.
- **Window decisions.** `NEW_WINDOW` loads every view and `PARTIAL` only the views
  that are behind. `COMPLETED` (every view already reached the target) and
  `NO_NEW_DATA` are no-ops: `materialize_window` is `SKIPPED`, nothing is
  written, and the run is not counted as an incremental load.

**Approval and recovery.**

- **Dry run, then execute.** The DAG runs in `dry_run` mode by default. A dry run
  renders the Jobs and the DataHub records and changes nothing. It emits the
  approval token `approve-<window_id>`, where the window ID is derived from the
  request; an execute run must present that token.
- **Retries and replays.** A task retry reuses the artifact of a stage that
  already finished. A retried or replayed `materialize_window` attaches to a
  running Job for its window, reuses a succeeded one, or creates attempt *n+1*.
  A reused Job must have loaded exactly the Delta versions that the current
  DagRun attested, otherwise the stage fails. A reload of the same window is
  idempotent: Feast keeps the newer `event_timestamp`, and progress is written
  only after the load.
- **Foreign ownership.** A database whose owner marker or state record belongs
  to another campaign or source stops the run in `determine_window`.
- **Job failure.** A failed Kubernetes Job makes `feast_online_job.sh` exit
  non-zero, so the Airflow task fails and no later stage runs.

**Isolation from production.** The DAG pins `C1_EXECUTION_POLICY=verification`.
Canonical runs write only a claimed, empty `rehearsal-online` database (DB 2–7)
through Secret `feast-online-redis-rehearsal`, and refuse DB 0. Production DB 0
is not loaded by this DAG; its canonical keys came from the one-off bootstrap in
§3.2, and the Feature Writer updates them (§2.4). The FS-01 campaigns verified
this read-only: the key and value digests of DB 0 were identical before and after
each campaign (§6.4).

Step-by-step operation is in §3.5 of the
[runbook](../../runbooks/edai2/FEATURE_STORE_RUNBOOK.md#35-canonical-delta-source-fs-01).

#### Snapshot mode (historical)

Before FS-01 the same DAG read an **exported Parquet snapshot**
(`source_kind=snapshot`, still the default when a request names no source kind). The snapshot
was created by
[`export_gold_to_parquet.py`](../../../ai_platform/features/feast/sources/export_gold_to_parquet.py)
from the DP3 run that the pipeline marked complete
([`provenance.py`](../../../ai_platform/features/feast/provenance.py)), with
`_control/export_manifest.json` recording the row count and Delta version per
table. The snapshot of record is `feast-r5gb-20261111-214544`: 63,238,144 rows,
events from 2026-01-01T00:00:01Z to 2026-05-31T23:59:58Z, and manifest SHA-256
`3aa7e2f2b017d7375eaa506974562929c0983077edfa3825a2babb9a81ed2bca`.

In that mode `validate_source_identity` checks the manifest against its expected
SHA-256, progress is each view's watermark in a GCS Feast registry, Feast work
runs through
[`online_operator.py`](../../../ai_platform/features/feast/online_operator.py),
and readback compares Redis with the snapshot. Its accepted run is in §6.5. The
mode is kept to reproduce those runs; it is not part of the current path.

### 3.2 Production Online Store: provenance of the DB 0 keys

[`online_parity.py`](../../../ops/mlops/online_parity.py)`bootstrap` performs a
one-off canonical bootstrap of an Online store:

- **Mechanism.** It uses Feast's own materialization with the online
  FeatureViews, sourced from the canonical Delta tables.
- **Content.** It writes the latest row per entity of a bounded window, with that
  row's own `event_timestamp`. It never stamps a new time, so an old row stays
  old for the Fraud API's staleness check.
- **Runtime.** It runs as a Kubernetes Job
  ([`online-bootstrap-job.yaml.tmpl`](../../../infra/kubernetes/streaming-block-a/online-bootstrap-job.yaml.tmpl)).

It is not the Airflow DAG of §3.1.

The two figures quoted for DB 0, **8,689** and **182,071**, are different
measures taken at different times. Neither is a count of Feature Writer output:

| Stage | Time (UTC) | Measure | Value | Receipt |
|---|---|---|---:|---|
| **A. Pre-existing keys** | 2026-11-07 (cloud-lab wake), 2026-11-12, 2026-12-05 13:16 | `DBSIZE` of DB 0 | 173,382 | `CLOUD_LAB_RUNBOOK`, `fs-cloud-20261112/row11/redis-db-scan.txt`, P1 `06-redis/01-preflight.txt` |
| **B. Canonical bootstrap** | 2026-12-05, after 13:48 | `keys_added` by the bootstrap of the window 2026-05-31 22:00 to 2026-06-01 00:00 (all four views) | **8,689** (`keys_before` 173,382 to `keys_after` 182,071, `keys_saved` 0) | P1 `06-redis/05-db0-job.log`; manifest `ee68bc8a…` |
| B'. Bootstrap check | same Job | `compare` against Delta at 2026-06-01 | 620 comparisons, 0 mismatches / missing / stale | same log |
| **C. Classification** | 2026-12-05 evening (P1 closure, wake 1) | read-only `legacy-check` with the manifest | `dbsize` 182,071 = 182,067 keys of this Feast project + 4 other keys. Of the project keys: 8,689 canonical keys, all added by the bootstrap (0 collisions); 173,378 keys of entities that are **not** in the canonical feature tables | P1 `10-wake1/09-legacy-check-with-manifest.log`; `08-manifest-keys-present.txt`: 8,689/8,689 |
| **D. Feature Writer activity** | 2026-12-05 to 2026-12-06 | DB 0 `DBSIZE` after live A–C, recovery and C4 X/D/E | Unchanged at 182,071 | P1 `14-sleep/03-readback.txt` (2026-12-06 02:4x); P4 closure and P5 readbacks (2026-12-07, after the P2 C4 events) |
| **E. Final observed state** | 2026-12-08 08:5x and 09:56Z | `DBSIZE` of DB 0 | 182,071 | `final-evidence/20261208/gke/LEDGER.md` (G6, post-Phase-2), `SLEEP_RECEIPT.md` |

**Reading.**

- **The 8,689 keys** are the canonical entities with a row in the last two hours
  of the dataset. The serving tests draw their entities from the same end of
  the dataset (F08).
- **The Feature Writer added no net keys.** Feast stores one Redis hash per
  entity key, so a push for an entity that already has a key adds no key, and
  the Writer never deletes keys (and no key TTL is configured). A constant
  `DBSIZE` therefore shows that every Writer update went to an existing entity
  hash; the Writer created no separate group of keys.
- **The 173,378 older keys** belong to the same Feast project but not to the
  canonical tables. They existed before the canonical tables were created
  (2026-12-04). `online_parity` treats them as values of an older (retired)
  dataset, and the bootstrap left them untouched.
- **The 4 remaining keys** are not Feast-project keys. The check does not decode
  them.

**Limitation (FS-09).** The run that originally wrote the 173,382 pre-existing
keys is not identified in the available evidence. Their dataset is inferred
from the check, not proven. The 4 non-project keys are not identified either.
Legacy entity values therefore coexist with canonical values in DB 0. Whether a
Feature API or Fraud API lookup can reach a legacy value has not been verified.
No contamination has been observed. The serving tests used canonical entities
from the bootstrap window, but that does not prove the absence of such reads.

### 3.3 Streaming path

The streaming lifecycle has a forward path and a correction path:

1. **Forward.** PostgreSQL CDC to Debezium to Redpanda to Flink feature job. Flink
   publishes complete FeatureView updates to the online topic (see
   [FLINK_STREAMING.md](../../edai1/streaming/FLINK_STREAMING.md)). The Feature
   Writer then writes canonical Delta (insert absent keys), pushes to Redis
   through the Feast `PushSource`, and commits the Kafka offset (§2.4).
2. **Correction.** DP3 later recomputes the affected tail with full history and
   MERGEs corrected rows into the canonical tables. The Writer's
   `OnlineCorrections` pass reads the DP3 commits through the Change Data Feed
   and overwrites the affected entities in Redis with their current canonical
   row (`skip_dedup`).

**Flink state bootstrap.** On first deployment, Flink's keyed state was seeded by
`FIRST_DEPLOY_BOOTSTRAP` in P1: a compact 30-day window from Silver, a CDC
barrier LSN, device and account seeds, and a savepoint handoff to
`NORMAL_STREAMING`. All later job versions resumed from savepoints. Their state
therefore descends from that bootstrap, including the defect described in
§6.2.

### 3.4 Lineage and metadata (DataHub)

The last task of the DAG, `publish_datahub_lineage`, publishes the run's lineage
through
[`feast_materialization.py`](../../../data_platform/metadata/datahub/lineage/feast_materialization.py),
built only from the run's `07-provenance.json`:

```mermaid
flowchart LR
    subgraph IN["4 canonical Delta feature tables (gcs)"]
        U["feat_user_behavior"]
        A["feat_account_behavior"]
        D["feat_device_behavior"]
        M["feat_merchant_behavior"]
    end
    J["DataJob materialize_window<br/>DataFlow feast_incremental_materialization"]
    subgraph OUT["4 Feast Online FeatureViews (feast)"]
        OU["user_behavior"]
        OA["account_behavior"]
        OD["device_behavior"]
        OM["merchant_behavior"]
    end
    U --> J
    A --> J
    D --> J
    M --> J
    J --> OU
    J --> OA
    J --> OD
    J --> OM
```

*Figure E — DataHub relationship published by a canonical run, drawn for this
report. Each Online dataset also carries a direct upstream edge to its own
Delta table.*

**Identities.**

| Entity | URN pattern |
|---|---|
| Canonical Delta table | `urn:li:dataset:(urn:li:dataPlatform:gcs,gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/features/feat_<view>,PROD)` — the exact GCS URI, the same convention as the batch lineage ([`urns.py`](../../../data_platform/metadata/datahub/urns.py)) |
| DataFlow | `urn:li:dataFlow:(airflow,feast_incremental_materialization,ewallet-gcp)` |
| DataJob | the DataFlow's task `materialize_window` |
| Feast Online FeatureView | `urn:li:dataset:(urn:li:dataPlatform:feast,feast://<online_store>/<dataset_version>/<online_registry_id>/<view>,PROD)` |

**Aspects of a canonical `NEW_WINDOW` run (15).**

| Aspect | Count | Content |
|---|---:|---|
| `datasetProperties` | 4 | One per canonical table: name, qualified name (the GCS URI) and properties `source_kind`, `format=delta`, `gcs_uri`, `dataset_version`, `feast_view`, `entity_key`, `attested_delta_version`, `attested_by_dag_run_id`, `schema_contract` |
| `schemaMetadata` | 4 | One per canonical table, versioned with the attested Delta version |
| `dataFlowInfo` | 1 | DagRun ID and dataset version |
| `dataJobInfo` | 1 | DagRun ID, window ID and bounds, outcome, materialized views, `source_kind=canonical`, `source_root`, `attested_delta_versions`, operator `git_sha`, provenance digest |
| `dataJobInputOutput` | 1 | 4 canonical tables in, 4 Online FeatureViews out |
| `upstreamLineage` | 4 | Each Online FeatureView to its canonical table |

The dataset aspects register the canonical tables as DataHub entities. A URN that
is only referenced by lineage does not exist in DataHub, and its search-backed
lineage views hide it. A `PARTIAL` run registers and links only the views it
loaded. Dry runs render the records without publishing; `COMPLETED` and
`NO_NEW_DATA` runs are `SKIPPED`; without `DATAHUB_GMS_URL` the task reports
`DISABLED`. None of these is reported as `PASS`.

**Schema metadata is contract-based.** It lists the columns that the source stage
verifies with `check_schema`: the entity key (string), `event_timestamp` and
`created` (UTC timestamps), and each feature as integer or float, per
[`schema.py`](../../../ai_platform/features/feast/schema.py). It is not a full
physical schema read from the Delta log: it carries no physical widths, no
nullability and no column outside the contract.

**Verification.** The publisher writes each aspect and reads it back; any
difference fails the task (semantic readback). Acceptance additionally queried
DataHub's graph independently of the publisher: entity existence, search,
`entity.lineage`, `searchAcrossLineage` and `scrollAcrossLineage` (the Lineage
Explorer's query) (§6.4).

**Scope.** DataHub runs as a local quickstart on the operator workstation; GKE has
no GMS. The lineage covers the materialization step only. Lineage from DP1–DP3
into the canonical tables, and metadata for the rest of `lakehouse-v2`, are not
published (§8, FS-06). The historical snapshot runs published the same job with
snapshot datasets as inputs; that lineage is kept (§6.5).

## 4. Validation methodology

Each check compares a store with an independent reference, never with itself:

| Check | Reference | Pass criterion | Where it ran |
|---|---|---|---|
| Point-in-time retrieval on canonical Delta (G-FEAST-1) | Latest Delta row ≤ request time, found independently with deltalake | Every feature of the request's own view equal (9, 10, 5 or 7; 31 across the four views) for every request; no read outside the granted folders | GKE pod, 2026-12-04 |
| Historical retrieval on the Parquet snapshot | Latest Parquet row ≤ `as_of`, found independently | Every sampled value equal; no ambiguous entity | Local, 2026-11-12 |
| Batch Online readback (`parity`) | Snapshot at the window end | Every sampled Online value equals Offline | GKE Job, 2026-11-12 |
| Streaming consistency | Recomputation from accepted source events, plus both stores | All four sub-checks pass with at least one comparison | GKE Jobs, 2026-11-12 and 2026-11-14 |
| Online vs canonical Delta (`online_parity compare`) | Canonical Delta row at the stored timestamp | 0 mismatches, 0 missing in the sample | GKE Job, DB 13 and DB 0 (2026-12-05) |
| FS-01 materialization readback (`parity`) | Feast Offline point-in-time value over canonical Delta at the window end | 5 sampled entities per view, 155 feature values, 0 mismatches | GKE Jobs, verification DBs 4–7 (2026-12-08) |
| FS-01 clean-reload reference | A second database loaded from scratch with the same two windows | Identical key set and project-value digest | GKE, DB 4 (crash-recovered) vs DB 5 (2026-12-08) |
| FS-01 DataHub lineage | Publisher readback, then independent graph queries | 15/15 aspects equal; 4 upstreams and 4 downstreams in `entity.lineage`, `searchAcrossLineage` and `scrollAcrossLineage` | Local DataHub 1.7 (2026-12-08) |
| Production isolation | DB 0 key and value digests before each campaign | Identical after each campaign | Read-only, every FS-01 campaign (2026-12-08) |
| Feature Writer failure injection | Delta row count, Redis contents and committed offsets after each injected fault | No duplicate key, no lost update, offsets committed only after both stores | Local namespace, 2026-12-04 |
| Live end-to-end on GKE | Flink output for the injected transaction | Delta row = Redis row = Feature API response for all 31 features | GKE, 2026-12-06 |
| Serving Delta oracle | Canonical Delta row and model score recomputed offline | 0 value mismatches; max score difference 0.0 | GKE, 2026-12-07 (see [ML_AB_DESIGN.md](ML_AB_DESIGN.md)) |

The streaming validator of the historical campaigns produced four sub-results:

- a source-event recomputation that has no access to Flink state;
- the Offline `get_historical_features()` result against the latest eligible row;
- an Online readback at provider precision;
- a direct Offline↔Online comparison.

Its report carries a SHA-256 digest that `verification.cli check-report`
recomputes.

## 5. Experimental setup

### 5.1 Dataset and platform

- **Dataset.** `rehearsal-5gb-v1`: 18.6 M transactions from 2026-01-01 to
  2026-05-31, processed by DP1–DP3.
- **Cloud.** Project `ewallet-data-ai-platform-hg26`; GKE cluster `ewallet-dev`
  (asia-southeast1-b), at most 5 × e2-standard-4 nodes, no GPU; namespaces
  `ml-platform`, `feature-store` and `fraud-serving`.
- **Images.** Built from recorded source snapshots and referenced by digest.

### 5.2 Identity and access

The workloads use direct Workload Identity principals on GCS managed folders.
There are no key files and no bucket-wide roles:

| Principal | Grant |
|---|---|
| `ml-platform/feast-offline-reader` | `objectViewer` on `lakehouse-v2/features/` and the G-FEAST-1 expected-values folder |
| `ml-platform/feature-writer` | `objectUser` on `lakehouse-v2/features/`; `objectViewer` on the serving registry folder |
| `ml-platform/fraud-api` (GSA `ewallet-fraud-api`) | `objectViewer` on `…/online/production-v1/` |

The GCS FUSE CSI mounts use `skipCSIBucketAccessCheck`,
`enable-sidecar-bucket-access-check=false` and `enable-hns=false`. These settings
let a pod mount a bucket it can read only through managed folders.

### 5.3 Runs considered

| Run | Date (UTC) | Environment | Purpose |
|---|---|---|---|
| G-FEAST-1 `g-feast-1-check-r4` | 2026-12-04 ~18Z | GKE pod, image `g-feast-1-check@sha256:91d949ad…` (Python 3.11, `feast[duckdb]==0.68.0`, duckdb 2.0.1, deltalake 0.25.5) | Canonical Delta offline acceptance |
| Feature Writer acceptance `fw-acceptance-ir20261204` (run `ir-20261204T072401Z`) | 2026-12-04 | Local namespace `verify-ir-fw1` | Failure injection, idempotency |
| P1 GCP `gcp-20261205T124023Z` and closure `final-20261205T185428Z` | 2026-12-05/06 | GKE | Bootstrap, registry, Writer on DB 0, live cases |
| P2 C4 | 2026-12-06 19:34–19:37Z | GKE | Further live events through the Writer |
| FS-01 campaigns `gke-20261208T135324Z`, `acceptance-20261208T152746Z`, `datahub-20261208T165755Z` | 2026-12-08 13:54–17:21Z (three wakes), DataHub Scope A 17:48Z | Isolated Airflow 3 on the operator workstation + GKE Jobs, image `f9-feast-prep@sha256:2fec7921…`; local DataHub 1.7.0.1 | Canonical Delta materialization, failure handling, DataHub lineage (§6.4) |
| FS-11 batch `manual__fs11-20261112T084109Z` | 2026-11-12 | Local Airflow + GKE Jobs | Parquet-snapshot materialization |
| FS-12 streaming `verify-fs12-20261114063323` | 2026-11-14 | GKE | Historical streaming verification |
| Option C Feature API read-only run | 2026-12-08 09:33:27–09:33:40Z | GKE, in-cluster runner pod | Feature API reachability on production DB 0 |

## 6. Results and analysis

### 6.1 Canonical offline retrieval on GKE (G-FEAST-1)

The pod `g-feast-1-check-r4` ran under KSA `ml-platform/feast-offline-reader`.
It read the four tables at version 0 through FUSE, with no copy:

| Result | Value |
|---|---|
| Point-in-time requests | user 1,242; account 1,245; device 1,244; merchant 156; **total 3,887** |
| Features compared | Per request, the features of its own view: user 9, account 10, device 5, merchant 7 (31 distinct features across the four views). Feature values compared, derived from the per-view counts: 1,242 × 9 + 1,245 × 10 + 1,244 × 5 + 156 × 7 = 30,940 |
| Mismatches | **0** |
| Isolation | 3 × HTTP 200 inside the granted prefixes; 6 × 403 outside |
| Duration | 28.1 s |

**Analysis.** DuckDB returned exactly the rows that an independent deltalake
lookup found, at the pinned version, under a least-privilege identity. This is
the evidence that the canonical tables can be the offline store, with no export
copy. It does not exercise the materialization DAG (§3.1).

### 6.2 Feature Writer dual-write

**Local failure injection (`fw-acceptance-ir20261204`).**

| Phase | Injected fault | Observed |
|---|---|---|
| A | Delta unavailable | Writer exits with status 1; no offset committed |
| B | Redis down | Delta written; offsets **not** committed |
| C | Recovery | 1 already-applied batch skipped by its application transaction; 12 batches committed |
| D | Rerun | 0 work |
| Totals | — | 4,880 rows for 4,880 updates, 0 duplicate keys; Redis 4,545 entities, 0 mismatches |

**GKE (P1 closure `final-20261205T185428Z`).**

| Case | Observed |
|---|---|
| DP3 v2 correction mirror | Writer on DB 0 mirrored the correction (Delta v3). Feature API returned `user_failed_rate_24h` = 0.5 |
| Live A `cc50e43c`, B `b0501513` | Flink to online topic to Writer to Delta v4 (4 tables) and DB 0 to Feature API HTTP 200, 31 features equal to the Flink output |
| Feature-state recovery, then C `e8a4b45c` | JobManager and TaskManager pods deleted; restored from checkpoint; C counted 3, sum 340,000; Feature API equal |
| P2 C4 (2026-12-06) | Events X `72982dac`, D, E: Delta v7/v8 and Feature API 31/31 PASS |

**Evidence scope of the Feature Writer.**

| Behaviour | Local (`fw-acceptance-ir20261204`) | GKE |
|---|---|---|
| Normal path: Delta insert to Feast push to offset commit, values equal to Flink | Yes | **Yes**: live A, B, C (P1) and C4 X/D/E (P2) |
| DP3 correction mirrored by `OnlineCorrections` | Yes | **Yes**: DP3 v2 correction to Delta v3 marker to Feature API |
| Delta store unavailable (no commit, exit) | Yes (phase A) | **No** |
| Redis unavailable after a Delta append, then replay converges | Yes (phases B–C) | **No** |
| Idempotent rerun (0 work) and no duplicate keys | Yes (phase D; 4,880 = 4,880) | Not as a test; Delta application-transaction versions advance once per offset (v4–v8, §2.1) |
| Writer pod restart or partition rebalance during a batch | Not as a separate case | **No**. The GKE recovery test restarted the Flink JobManager and TaskManager, not the Writer |

**Analysis.** On GKE the evidence shows correct dual-write on the normal path for
every live case, plus correction mirroring. The failure and recovery behaviour of
the Writer itself was proven only on the local stack, with the same code. It
remains a GKE evidence gap (FS-02).

**P1 bootstrap watermark defect.** The defect record is
`p1/final-20261205T185428Z/12-live/24-DEFECT-bootstrap-watermark.md`.

- **Defect.** During `FIRST_DEPLOY_BOOTSTRAP`, the source assigned Debezium event
  time to every CDC envelope, including in-snapshot CDC records that the parser
  later discards. The CDC record of tx3 (event time 14:56:12.9) moved the
  bootstrap watermark past the window events tx1 (14:03:51.2, failed) and tx2
  (14:03:56.2). Those events were routed `TOO_LATE`, and bootstrap `TOO_LATE`
  rows have no sink, so they were silently dropped.
- **Observed impact.** One user, account, device and merchant (the 4 entity keys
  of the 3 window events) had 24 h features computed from 1 of 3 events: live A
  showed count 1 and sum 90,000, where 3 and 340,000 were expected, and a failure
  rate of 0 where 1/3 was expected. The 5,634,702 seeds carry no timestamp and
  were not affected.
- **Potential impact.** For any future bootstrap where in-snapshot CDC is newer
  than window events, window aggregates of the affected entities are undercounted
  until those events age out of the windows in event time: 24 h for the 24 h
  features, 30 days for the 30-day counts.
- **Fix.** In [`job.py`](../../../data_platform/streaming/flink/job.py#L73), the
  bootstrap's timestamp assigner ignores CDC envelopes. The test
  `test_bootstrap_assigner_ignores_cdc_event_time` covers it. The fix is in P1
  commit `65948d82`.
- **Deployment status.** P1's GKE images were built before the fix. The later P2
  streaming releases R1 (`b78ff5a8`) and S4 (`b42bc50b`) were built from commits
  that contain `65948d82`. Their `job.py` includes the fix, checked at commit
  level; the image layers were not inspected. Those releases resumed from
  savepoints and never ran `FIRST_DEPLOY_BOOTSTRAP` again. The fixed bootstrap
  path has therefore **never executed on GKE**, and the restored feature state
  still descends from the defective P1 bootstrap.
- **Acceptance still needed.** A re-bootstrap with the fixed image on a new
  cutover, then a window check of entities that have in-snapshot CDC. The P1
  report's plan is: DP1/DP2 incremental, new T0 and barrier, feeder,
  `FIRST_DEPLOY_BOOTSTRAP`, then `NORMAL_STREAMING` from its savepoint.

The P1 technical verdict stays `P1_PARTIAL`. The owner decision was
`P1_LIFECYCLE_ACCEPTED_WITH_KNOWN_LIMITATIONS`. Full GKE acceptance of the
streaming lifecycle is therefore **not** claimed.

### 6.3 Production Online state and the 2026-12-08 Feature API run

The Option C campaign of 2026-12-08 sent **300 read-only requests** to
`POST /internal/v1/entity-timestamps` from an in-cluster runner pod. The purpose
was to fit traffic fixtures to the stored view timestamps.

| Result | Value |
|---|---|
| Window | 09:33:27Z start; all 300 completed between two scrapes, by 09:33:40Z |
| HTTP | 300 × 200; manifest `checked 300, usable 300, fitted 300` |
| Server metrics (`http_server_request_duration_seconds`, route `/internal/v1/entity-timestamps`) | p95 0.0243 s, mean 0.0138 s; route count 0 to 300 |
| Feast `get_features` (backend client) | mean 0.0103 s |
| `feature_api_requests_total` | unchanged (no series), by design: this endpoint is not app-instrumented |
| Redis DB 0 | 182,071 keys before and after; Flink job list empty (`[]`) |

**Analysis.** The run shows that the Feature API was healthy on the production
registry and DB 0, and that the internal endpoint is read-only. It is **not** a
test of `/v1/features/lookup`, it is not a load test, and it does not appear on
the Feature API dashboard panels (§7). The last public-lookup evidence is the P1
and P2 live cases in §6.2.

### 6.4 Canonical Delta materialization and lineage (FS-01)

FS-01 was accepted on 2026-12-08 in three GKE campaigns, each with its own wake
and sleep. All runs used dataset `rehearsal-5gb-v1`, the four canonical tables
at **Delta v8** (attested by every run), the streaming cutover
`2026-12-05T14:56:12.904908Z`, and the operator image
`f9-feast-prep@sha256:2fec7921…` built from `57e814cb`. The windows are
`[2026-05-31 12:00, 18:00)` (initial) and `[2026-05-31 18:00, 2026-06-01 00:00)`
(incremental). Every readback compared 5 sampled entities per view, 155 feature
values.

| Campaign (code) | Redis DB | Purpose |
|---|---|---|
| `gke-20261208T135324Z` (`57e814cb`, then `aa6ba0a1`) | 4, reference 5 | Initial and incremental loads, crash recovery, clean-reload reference, refusals |
| `acceptance-20261208T152746Z` (`5f3a6289`) | 6 | Initial load at the fixed code; replay, foreign owner, Job failure |
| `datahub-20261208T165755Z` (`dfc53a3b`; Scope A `0c7d8927`) | 7 | Initial and incremental loads with live DataHub publication |

In the first two campaigns `publish_datahub_lineage` was `SKIPPED` by design:
that code had no canonical lineage yet. Their results cover materialization only.

**Initial and incremental loads.**

| DagRun | Decision | Result |
|---|---|---|
| `manual__fs01-acc-initial-20261208T153449Z` | `NEW_WINDOW` 12:00 to 18:00 | 7 tasks `PASS`, DataHub `SKIPPED`; DB 6: 66,802 feature keys + 2 control keys (owner marker, state record); readback 155 / 0 mismatches |
| `manual__fs01-incr-20261208T142505Z` | `NEW_WINDOW` 18:00 to 00:00 | Attempt 1 killed (below), attempt 2 `feast-inc-021311a1be7b-a2` completed; readback 155 / 0 |
| `manual__fs01-dh-initial-20261208T170448Z` | `NEW_WINDOW` 12:00 to 18:00 | **8/8 tasks `PASS`**; readback 155 / 0; DataHub `PASS` |
| **`manual__fs01-dh-incr-20261208T170927Z`** | **`NEW_WINDOW` 18:00 to 00:00**, all four views | **8/8 tasks `PASS`** in 4 min 38 s; Job `feast-inc-0994d48dfa31-a1`; readback 155 / 0; DataHub `PASS`, 7 aspects, 0 mismatches |

After the incremental load, DB 7 held 208,843 keys (208,841 feature keys + 2
control keys). Its key set and project-value digests (`833987f2…`,
`07d5dc2b…`) are identical to those of the clean-reload reference DB 5 and the
crash-recovered DB 4 of the first campaign.

**Replay, recovery and refusals.**

| Case | DagRun or evidence | Observed |
|---|---|---|
| Replay of a completed window | `manual__fs01-test-a-replay-20261208T154158Z`, `manual__fs01-incr-replay-20261208T143249Z` | `COMPLETED`; `materialize_window` `SKIPPED`; DB 6 and DB 4 fingerprints unchanged |
| Materialize pod killed mid-load | `03-failure/kill.log` (first campaign) | Pod `feast-inc-021311a1be7b-a1-z5k6p` force-deleted at 14:27:05Z with DB 4 at 109,192 keys; the retry created attempt 2, which reloaded the window. Recovered DB 4 = clean reload DB 5 (208,841 feature keys, identical digests) |
| `initial_start` on a store with progress | `manual__fs01-reinit-20261208T141423Z` | `determine_window` failed: "initial_start was given but the store already records progress" |
| `target_end` after the streaming cutover | `manual__fs01-cutover-dry-20261208T145047Z` | `validate_config` failed: "target_end is after the streaming cutover; Flink owns that range" |
| Database owned by another campaign | `manual__fs01-test-b-foreign-20261208T154658Z` | `determine_window` failed on both tries: "materialization state belongs to another campaign or source"; DB 6 unchanged |
| Failed Kubernetes Job | `manual__fs01-test-c-jobfail-20261208T155031Z` | The `state` Job refused a Redis target outside the binding and failed (attempts a1, a2, `BackoffLimitExceeded`); `feast_online_job.sh` exited non-zero ("did not complete"); the task failed and no window artifact was written |

**DataHub lineage.** The incremental run published the job lineage (7 aspects)
with semantic readback 7/7. The canonical tables did not yet exist as DataHub
entities, so the Lineage Explorer hid them. The dataset registration of §3.4
(Scope A, commit `0c7d8927`) was then published from the same provenance at
2026-12-08T17:48:33Z:

| Check | Result |
|---|---|
| Publication and semantic readback | `PASS`: 15 aspects (4 `datasetProperties`, 4 `schemaMetadata`, 7 unchanged lineage aspects), 15/15 match, 0 mismatches |
| Canonical datasets | All 4 URNs exist and are found by searching the table name; qualified name = exact GCS URI; `attested_delta_version` 8; contract schema version 8 (12, 13, 8 and 10 fields for user, account, device and merchant) |
| `materialize_window` | 4 canonical inputs, 4 Feast Online outputs (`feast://rehearsal-online/rehearsal-5gb-v1/fs01-dh-202612081658/<view>`) |
| `entity.lineage` | 4 upstreams, 4 downstreams |
| `searchAcrossLineage` | 4 upstreams (0 before Scope A), 4 downstreams; dataset-to-dataset hop in both directions |
| `scrollAcrossLineage` (Lineage Explorer) | 4 upstreams, 4 downstreams |
| Historical metadata | Datasets 130 to 134 (+4), DataJobs and DataFlows unchanged; the upstream edges of all 14 Feast datasets, including the 2026-11-12 snapshot lineage, unchanged |

![Airflow incremental materialization](../../evidence/edai2/feature-store/screenshots/FS01-UI-02-Airflow-Incremental-Materialization-Success.png)

*Figure FS01-UI-02 — DagRun `manual__fs01-dh-incr-20261208T170927Z` of
`feast_incremental_materialization`: all eight tasks successful, including
`publish_datahub_lineage`. Times are shown in UTC+7. Owner capture, 2026-12-08.*

![DataHub canonical lineage](../../evidence/edai2/feature-store/screenshots/FS01-UI-03-DataHub-Canonical-Delta-to-Feast-Lineage.png)

*Figure FS01-UI-03 — DataHub Lineage Explorer of `materialize_window`: the four
canonical Delta tables in GCS to `materialize_window` to the four Feast Online
FeatureViews of campaign `fs01-dh-202612081658`. The column counts are the
contract fields. Owner capture, 2026-12-08.*

**Production safety and cost.** In every campaign, DB 0 had 182,071 keys with
the same key and value digests (`1d683b6e…`, `2d0c30de…`) before and after; the
rehearsal Secret was restored to DB 2; and GKE returned to 0 nodes through `plan-sleep`
(`SAFE_TO_SLEEP`) and a plain sleep (asleep at 15:05:26Z, 16:05:40Z and 17:21:13Z).
The verification databases DB 4 and DB 5 were dropped with `online_parity drop`
(2 control keys remain each); DB 6 and DB 7 keep their data. The acceptance and
DataHub campaigns also recorded that serving Deployments and InferenceServices
kept their generations.

**Analysis.** The DAG loads the canonical tables in bounded, approved windows and
proves each load against Feast Offline, with no export copy. Two independent
checks show that the result does not depend on how it was reached: a crashed and
retried incremental load and a clean reload produce identical stores, and a
fresh campaign reproduces the same key set and values. No-ops are reported as
`COMPLETED`, and every refusal and failure stops the DagRun before anything is
written. The acceptance used verification databases only. It does not change how
production DB 0 is loaded (§3.2).

### 6.5 Historical Parquet-path results

These results remain valid for the Parquet snapshot path and the code they ran.

**Batch materialization on GKE, 2026-11-12** (DagRun
`manual__fs11-20261112T084109Z`, image `feast-online@sha256:30b23392…f3c5`,
commit `e913224f`, registry `fs11-r5gb-20261112`, Redis DB 2):

| Result | Value |
|---|---|
| DagRun | `success`, 8/8 tasks, 08:41:12–08:55:30Z |
| Window | `NEW_WINDOW` 2026-05-31 18:00 to 23:00 UTC, all four views |
| Online readback | 5 sampled entities per view (20 entities); 155 comparisons = 5 × (9 + 10 + 5 + 7); 0 mismatches |
| DataHub | Lineage published and read back, 7 aspects `MATCH` |
| Redis | DB 2 204,934 keys; production DB 0 unchanged at 173,382 |

Historical retrieval on the snapshot at 2026-05-20T12:00:00.5Z: 20 rows (5
sampled entities per view), each compared on its own view's features, so
155 comparisons = 5 × (9 + 10 + 5 + 7); 0 mismatches, 0 ambiguous entities.

**Streaming verification on GKE, 2026-11-14** (campaign
`verify-fs12-20261114063323`, commit `6e3a81b1`):

- Flink 1.19.1, 4/4 tasks, 13/13 checkpoints;
- 6/6 Jobs complete;
- 47 Parquet files with 47 offset manifests;
- Redis DB 9 with 26 entity keys;
- 203 comparisons, 0 mismatches, `PIT_VALUES_VERIFIED` 26/26;
- report digest `sha256:1757faa4…2c6f`, independent `check-report` PASS.

An earlier campaign (2026-11-12) gave the same result.

![Airflow DagRun](../../evidence/edai2/feature-store/screenshots/batch-04_airflow_incremental_materialization_success.png)

*Figure FS-4 — Historical (2026-11-12): execute DagRun of
`feast_incremental_materialization` on the Parquet snapshot, 8/8 tasks
successful.*

![Offline/Online consistency](../../evidence/edai2/feature-store/screenshots/stream-07_offline_online_consistency_pass.png)

*Figure FS-5 — Historical (2026-11-14): consistency report of
`verify-fs12-20261114063323`, 203 comparisons over 26 entities, 0 mismatches.*

The other historical figures, listed in the
[screenshot README](../../evidence/edai2/feature-store/screenshots/README.md),
are:

- batch-01 to batch-07: snapshot, manifest, retrieval, DataHub, window
  evidence;
- stream-01 to stream-08: Flink UI, checkpoints, job graph, Parquet, Redis
  keys, offset provenance, Jobs.

## 7. Observability

| Signal | Source | State on 2026-12-08 |
|---|---|---|
| Feature API process | Prometheus job `feature-api-pods` | UP (1/1) |
| `feature_api_requests_total`, `feature_api_request_latency_seconds` | [`feature_app.py`](../../../ai_platform/inference/feature_app.py) | Recorded only on `/v1/features/lookup` (defect OD-4) |
| HTTP server metrics per route | OpenTelemetry FastAPI instrumentation | Present for both endpoints; correct seconds buckets |
| Feast backend latency and freshness (`backend_client_latency_seconds`, `feast_feature_freshness_seconds`) | [`observability.py`](../../../ai_platform/inference/observability.py) | Exported. Histogram buckets are milliseconds-scale on seconds values (OD-1); the ML Platform dashboard queries `ewallet_`-prefixed names (OD-2) |
| Feature Writer | — | No Prometheus metrics. Progress is visible only in the Delta application transactions and the consumer-group lag |
| Redis | Key count and memory read by the campaign tools | DB 0 182,071 keys, `noeviction` |

The Serving dashboard's "Feature API request rate" and "Feature API p95" panels
showed **No data** during the 2026-12-08 run. This is expected given OD-4: see
Figure ML-12 in [ML_PIPELINE_SERVING.md](ML_PIPELINE_SERVING.md#7-observability),
which also defines OD-1 to OD-6. No dashboard or instrumentation was changed
during that run.

**Update (2026-12-08, 18:50–19:45Z).** The defects were corrected the same
evening ([OBSERVABILITY.md §2.2](../observability/OBSERVABILITY.md#22-corrections-accepted-on-gke-2026-12-08)).
The Feature API was rolled to the telemetry-only image `6a69e413…` with
second-scale buckets (OD-1) and is scraped per pod. 200 public lookups produced
200 counts and 200 latency samples (p95 0.0096 s), and 5 schema-invalid lookups
were counted as `invalid_request` without a latency sample. The counter still
covers only the public `/v1/features/lookup` endpoint (OD-4, by design). The
Feature Writer still exports no metrics (FS-04).

## 8. Known limitations

The Type column says whether closing an item needs new code or deployment
(**implementation**), only a new run or capture (**evidence**), or both.

| # | Limitation | Type | Consequence |
|---|---|---|---|
| FS-01 | Airflow materialization from canonical Delta is accepted for verification stores only | Closed for verification (2026-12-08, §6.4); production loading out of scope | The DAG refuses DB 0 by design. Production DB 0 is still loaded by the one-off `online_parity bootstrap` and updated by the Feature Writer (§3.2); moving production loading to the DAG would be a separate, approved cutover. The DAG is manual (no schedule) and runs from an isolated Airflow on the operator workstation |
| FS-02 | Feature Writer failure and recovery (store outage, Writer restart, rebalance) proven locally only | Evidence | On GKE only the normal path, correction mirroring and Flink pod recovery were exercised (§6.2) |
| FS-03 | P1 bootstrap watermark defect | Implementation and evidence | 2 of 3 bootstrap-window events dropped for 4 entity keys. The fix is in code and in the source of the P2 images, but the fixed bootstrap never ran on GKE and the live state descends from the defective bootstrap. Verdict `P1_PARTIAL`, accepted with known limitations |
| FS-04 | Feature Writer is single-replica and exports no metrics | Implementation | Correction mirroring requires ownership of every partition; no alerting on lag or failures |
| FS-05 | The 2026-12-08 morning Feature API run used the uninstrumented internal endpoint (OD-4) | Evidence | Public lookups were counted and timed on GKE in the evening verification (200 lookups, §7); no Feature API panel screenshot was selected, so the metric evidence is the recorded query results ([`03-metric-queries.json`](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/03-metric-queries.json)). The internal endpoint remains uncounted by design |
| FS-06 | Canonical DataHub metadata covers only the materialization step | Implementation | Accepted for the four canonical tables, `materialize_window` and the four Online FeatureViews (§3.4, §6.4). Not published: lineage from DP1–DP3 into `lakehouse-v2/features` and metadata for the rest of `lakehouse-v2` (Scope B). The schema metadata is the verified column contract, not the full physical Delta schema. DataHub is a local quickstart; GKE has no GMS, so a run without `DATAHUB_GMS_URL` reports `DISABLED` |
| FS-07 | Shared Redis instance | Implementation | Isolation by DB number and owner marker; memory pressure is shared |
| FS-08 | Serving reads the latest stored row (F08) | Implementation | Redis holds the latest row per entity. Serving acceptance used the bootstrap's end-of-dataset entities, not live asynchronous scoring of new transactions. The 2026-12-08 run is therefore reproducible only against that latest snapshot |
| FS-09 | Legacy keys in production DB 0 | Evidence | §3.2. (1) The run that wrote the 173,382 pre-existing keys (173,378 project entity keys and 4 non-project keys) is not identified. (2) Legacy entity values coexist with the 8,689 canonical bootstrap keys in DB 0. (3) Whether Feature API or Fraud API retrieval can reach those legacy values is not verified; no contamination has been observed. The keys are left untouched (no flush or migration) |
| FS-10 | Historical Parquet-path runs used older images | Evidence | Batch (2026-11-12) used `e913224f` and streaming (2026-11-14) used `6e3a81b1`; neither was rerun on later commits |
| FS-11 | Downstream ML limitations, recorded in the other reports | See the linked reports | Observability defects OD-1 to OD-6 corrected on 2026-12-08; the Airflow `model_monitoring` grid screenshot is still PENDING ([ML_PIPELINE_SERVING.md §8](ML_PIPELINE_SERVING.md#8-known-limitations)). The A/B dashboard is deployed with the experiment API and the isolated A/B ran once on GKE ([ML_AB_DESIGN.md §6.6](ML_AB_DESIGN.md#66-isolated-rfhgb-ab-on-gke-2026-12-08), [§8](ML_AB_DESIGN.md#8-known-limitations)) |

## 9. Evidence index and references

### 9.1 Published evidence (this report)

Directory
[`fs-final-20261208/`](../../evidence/edai2/feature-store/fs-final-20261208/SHA256SUMS)
holds 8 files, verified by `sha256sum -c SHA256SUMS`. The screenshots are
byte-identical copies of the owner's originals.

| File | Provenance |
|---|---|
| `screenshots/FS02-01_GCS_Canonical_Feature_Tables.png` | Owner, Cloud Console, 2026-12-08; accepted |
| `screenshots/FS02-02_GCS_Feature_DeltaLog.png` | Owner, Cloud Console, 2026-12-08; accepted |
| `screenshots/FS03-01_GCS_Feast_Registry.png` | Owner, Cloud Console, 2026-12-08; accepted |
| `raw/09-counters-3-before-feature.json`, `raw/09-counters-4-after-feature.json` | Prometheus counter snapshots, 09:33:26Z and 09:35:59Z; `feature_api_requests` empty in both |
| `raw/13-feature-http-before.json`, `raw/13-feature-http-after.json` | `http_server` request count on `/internal/v1/entity-timestamps`: none before, 300 after |
| `raw/13-feature-refit-out.manifest.json` | Runner manifest: checked 300, usable 300, fitted 300 |

### 9.2 Historical evidence in the repository

- Batch: [`fs-cloud-20261112/`](../../evidence/edai2/feature-store/fs-cloud-20261112/README.md)
  and [`fs-20261112/`](../../evidence/edai2/feature-store/fs-20261112/README.md).
- Streaming: [`fs12-cloud-20261114/`](../../evidence/edai2/feature-store/fs12-cloud-20261114/README.md).
- Screenshots, including the two FS-01 captures (§6.4): [`screenshots/README.md`](../../evidence/edai2/feature-store/screenshots/README.md)
  and [`SHA256SUMS`](../../evidence/edai2/feature-store/screenshots/SHA256SUMS).

### 9.3 Campaign evidence outside the repository

These paths are on the operator workstation, under `~/ewallet-evidence/`:

| Topic | Path |
|---|---|
| G-FEAST-1 and DATA-R1 lifecycle | `data-r1/final-iam/DATA_R1_LIFECYCLE_CLOSURE_REPORT.md` |
| Feature Writer local acceptance | `data-r1/integrated-gcp-acceptance/ir-20261204T072401Z/` (section G) |
| P1 bootstrap and Writer on GKE | `p1/gcp-20261205T124023Z/P1_GCP_CAMPAIGN_REPORT.md` |
| P1 live cases and verdict | `p1/final-20261205T185428Z/P1_FINAL_CLOSURE_REPORT.md` |
| 2026-12-08 run ledger | `final-evidence/20261208/gke/LEDGER.md` (manifest `SHA256SUMS`, 73 files) |
| FS-01 materialization, recovery and refusals | `fs01/gke-20261208T135324Z/` (`airflow/`, `03-failure/`, `04-reference/`, `90-closeout/`) |
| FS-01 acceptance tests A–C | `fs01/acceptance-20261208T152746Z/ACCEPTANCE_SUMMARY.md` (manifest `SHA256SUMS`) |
| FS-01 DataHub lineage and Scope A | `fs01/datahub-20261208T165755Z/ACCEPTANCE_SUMMARY.md`, `07-scope-a-live/SCOPE_A_ACCEPTANCE.md` (`graph-verification.json`, `ui-query-scrollAcrossLineage.json`) |

### 9.4 Source

[`schema.py`](../../../ai_platform/features/feast/schema.py) ·
[`feature_store.duckdb.yaml`](../../../ai_platform/features/feast/feature_repo/feature_store.duckdb.yaml) ·
[`online_repo/feature_store.yaml`](../../../ai_platform/features/feast/online_repo/feature_store.yaml) ·
[`feature_writer.py`](../../../data_platform/streaming/sinks/feature_writer.py) ·
[`online_parity.py`](../../../ops/mlops/online_parity.py) ·
[`canonical_materialization.py`](../../../ops/mlops/canonical_materialization.py) ·
[`feast_incremental.py`](../../../ops/mlops/feast_incremental.py) ·
[`feast_materialization.py`](../../../data_platform/metadata/datahub/lineage/feast_materialization.py) ·
[`feast_incremental_materialization.py`](../../../data_platform/orchestration/airflow/dags/feast_incremental_materialization.py) ·
[`feature_app.py`](../../../ai_platform/inference/feature_app.py) ·
[`feast_online.py`](../../../ai_platform/inference/feast_online.py)
