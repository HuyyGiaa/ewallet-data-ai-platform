# Flink Streaming Feature Pipeline

**Scope.** This report covers the Block A streaming feature job: how it is designed, how it is built, and how it behaved in the local R2 benchmark. That benchmark ran on 2026-12-08 at commit `09cc7c47`. Every figure and number below comes from four runs on a single workstation: a Docker Compose stack with one JobManager, one TaskManager and one Redpanda broker. Nothing here is evidence of production behaviour, high availability, disaster recovery, maximum throughput, or behaviour under other data distributions. The Flink UI screenshots were captured by the project owner and are still pending the owner's review.

## Contents

1. [Purpose and boundaries](#1-purpose-and-boundaries)
2. [Contracts and topology](#2-contracts-and-topology)
3. [Event time and stateful features](#3-event-time-and-stateful-features)
4. [State, checkpoints and recovery](#4-state-checkpoints-and-recovery)
5. [Operations and observability](#5-operations-and-observability)
6. [Correctness validation (C1-Small)](#6-correctness-validation-c1-small)
7. [Performance evaluation (P1)](#7-performance-evaluation-p1)
8. [Interpretation and limitations](#8-interpretation-and-limitations)
9. [Evidence and reproduction](#9-evidence-and-reproduction)

---

## 1. Purpose and boundaries

The job turns a stream of e-wallet transactions into point-in-time feature snapshots for four entity views: user, account, device and merchant. Together these views cover 31 features. One PyFlink 1.19.1 job does the work, with its entry point in [`job.py`](../../../data_platform/streaming/flink/job.py).

The streaming platform has four separate responsibilities. Flink owns only the second.

| Responsibility | Component | Writes to |
|---|---|---|
| 1. CDC ingestion | PostgreSQL → Debezium → Redpanda raw topic; separately, [`cdc_landing_job.py`](../../../data_platform/streaming/flink/cdc_landing_job.py) lands Debezium changes in the `bronze/transactions_cdc` Delta table for the batch layer | Redpanda; CDC landing Delta table |
| 2. Streaming computation | the Block A feature job (this report) | **Kafka topics only**: accepted, late, DLQ, online, retry |
| 3. Feature serving | consumers of the online topic. On GKE this is the single dual-sink Feature Writer [`sinks/feature_writer.py`](../../../data_platform/streaming/sinks/feature_writer.py) (Deployment `feature-writer`: canonical offline Delta and Feast Redis DB 0; [FEATURE_STORE.md §2.4](../../edai2/mlops/FEATURE_STORE.md#24-feature-writer-dual-write)). The earlier separate consumers [`feast/service.py`](../../../data_platform/streaming/feast/service.py) (Feast push to Redis) and [`sinks/offline_features.py`](../../../data_platform/streaming/sinks/offline_features.py) (immutable Parquet) remain in the code | Redis via Feast; offline feature storage |
| 4. Historical / batch | [`sinks/historical_service.py`](../../../data_platform/streaming/sinks/historical_service.py) consumes the accepted topic and writes immutable, run-scoped JSONL objects to GCS; the DP1–DP3 batch pipelines reconcile and correct features | GCS; lakehouse tables |

**The Flink job never writes to GCS, Delta, Parquet or Redis.** Every output goes through the Table API Kafka connector ([`_add_kafka_sink`](../../../data_platform/streaming/flink/job.py#L175)). Storage writes belong to the downstream consumers, which commit their Kafka offsets only after their own store accepts a batch. The earlier separate consumers are wired in [`block_a_cloud.sh`](../../../scripts/streaming/block_a_cloud.sh#L179); the GKE Feature Writer is released by Jenkins ([CICD_RELEASE_EVIDENCE.md](../../edai2/cicd/CICD_RELEASE_EVIDENCE.md)). None of the consumers run in the R2 benchmark: there the benchmark's own reader collects the Flink output topics directly.

```mermaid
flowchart LR
    PG[(PostgreSQL)] --> DBZ[Debezium]
    GEN[Generator / replay] --> RAW
    DBZ --> RAW[[raw topic<br/>12 partitions]]
    RETRY[[retry topic]] --> FJ
    RAW --> FJ["Block A Flink job<br/>(streaming computation)"]
    RAW --> CDCL["CDC landing job<br/>(Flink SQL + Delta connector)"]
    CDCL --> BRONZE[(bronze/transactions_cdc<br/>Delta)]
    FJ --> ACC[[accepted topic]]
    FJ --> LATE[[late topic]]
    FJ --> DLQ[[DLQ topic]]
    FJ --> ONL[[online topic]]
    FJ --> RETRY
    ACC --> HIST["historical_service"] --> GCS[(GCS JSONL<br/>run-scoped)]
    ONL --> FW["feature_writer<br/>(dual-sink, deployed on GKE)"] --> OFFS[(offline feature<br/>storage)]
    FW --> REDIS[(Redis via Feast)]
    ONL -.earlier consumers.-> OLD["feast.service /<br/>offline_features"]
    BRONZE --> DP[DP1-DP3 batch] -.corrections.-> OFFS
```

*Diagram 1. Responsibility boundaries. Only the edges leaving "Block A Flink job" belong to the streaming computation; everything to their right is a separate process with its own delivery contract.*

---

## 2. Contracts and topology

### 2.1 Topics

The topic contract is in [`contracts/topics.py`](../../../data_platform/streaming/contracts/topics.py) and [`configs/streaming/block-a.yaml`](../../../configs/streaming/block-a.yaml). Each benchmark run uses its own namespace suffix, so runs never share topics.

| Topic | Partitions | Retention | Producer | Content |
|---|---|---|---|---|
| `ewallet.transactions.raw.v1` | 12 | 168 h | generator, Debezium, replay | transactions (keyed by `transaction_id`) and Debezium envelopes |
| `ewallet.transactions.retry.v1` | 12 | 72 h | Flink | failed feature emissions, re-read by the source (not read in benchmark mode) |
| `ewallet.transactions.dlq.v1` | 6 | 720 h | Flink, sink services | malformed input; emissions that exhausted 3 retries |
| `ewallet.transactions.late.v1` | 12 | 720 h | Flink | TOO_LATE transactions |
| `ewallet.transactions.accepted.v1` | 12 | 720 h | Flink | every deduplicated transaction, ON_TIME, LATE_ACCEPTED or TOO_LATE |
| `ewallet.features.online.v1` | 12 | 72 h | Flink | one feature snapshot per (entity view, entity, event timestamp) |

The accepted topic holds history, not just feature input. It receives ELIGIBLE events (ON_TIME and LATE_ACCEPTED) **and** TOO_LATE events, so the historical record stays complete ([`job.py` L277](../../../data_platform/streaming/flink/job.py#L277)). The feature path receives only ELIGIBLE events.

### 2.2 Operator graph

The graph is built in [`build_executable_job`](../../../data_platform/streaming/flink/job.py#L223); the operators are in [`operators.py`](../../../data_platform/streaming/flink/operators.py).

```mermaid
flowchart LR
    SRC["KafkaSource<br/>raw (+ retry outside benchmark)"] --> PV["canonical-parse-and-validate<br/>(ParseAndValidate)"]
    PV -- DLQ route --> SDLQ[[DLQ sink]]
    PV -- "keyBy transaction_id" --> DD["transaction-dedup<br/>(ManagedDeduplicate)"]
    DD -- "keyBy transaction_id" --> ET["event-time-disposition<br/>(EventTimeDisposition)"]
    ET -- "ELIGIBLE + TOO_LATE" --> SACC[[accepted sink]]
    ET -- TOO_LATE --> SLATE[[late sink]]
    ET -- ELIGIBLE --> FO["entity-fan-out<br/>(EntityFanOut)"]
    PV -- "bootstrap SEED" --> SEED[bootstrap-entity-seeds]
    FO --> U((union))
    SEED --> U
    U -- "keyBy view:entity" --> FS["managed-31-feature-state<br/>(ManagedHistoricalFeatures)"]
    FS -- online --> SONL[[online sink]]
    FS -- retry --> SRET[[retry sink]]
    FS -- "dlq (after 3 retries)" --> SDLQ
```

*Diagram 2. The logical operator graph. The Flink UI fuses these operators into five vertices (Figure 1). The Source vertex chains parse/validate and the DLQ sink. The `event-time-disposition` vertex chains the accepted and late sinks and `entity-fan-out`. A separate `_stream_key_by_map_operator` vertex takes the union of fan-out and seed events and prepares the `view:entity` key. The last vertex chains `managed-31-feature-state` with the online, retry and feature-DLQ sinks. The Source vertex also chains the bootstrap seed path.*

![Figure 1](../../evidence/edai1/streaming/r2-20261208/FR-01-B_Flink_Baseline_Job_Overview.png)

*Figure 1. Job overview, P1 baseline (job `b1835994…ee9c`, parallelism 1), taken about 4 min 51 s after submission and before the owner's START marker, so every vertex still shows 0 records. The five fused vertices and their HASH (keyBy) and FORWARD edges match Diagram 2; both inputs of `_stream_key_by_map_operator` are FORWARD edges, one carrying fan-out events from the disposition vertex and one carrying bootstrap seeds from the Source vertex. The figure confirms that the deployed graph is the one the code builds; it says nothing about throughput or correctness. sha256 `28c18625eda1…`.*

### 2.3 Input validation and the DLQ

[`ParseAndValidate`](../../../data_platform/streaming/flink/operators.py#L60) decodes each record into a `RuntimeEvent` and assigns a route:

- **VALID**: a canonical transaction, a retry envelope (with its `retry_count`), or a Debezium change parsed by `contracts/cdc.py`.
- **DLQ**: any record-level parse or validation failure. The original payload and reason are kept, and the `dlq_total` counter is incremented. A malformed record never stops the job.
- **BEFORE_CUTOVER / TOMBSTONE**: CDC changes at or below the bootstrap barrier LSN, or delete tombstones. These change no features.
- **Bootstrap records** are checked against the pinned dataset version, source run and cutover. A mismatch raises `BootstrapContractError`, which fails the job on purpose instead of routing the record to the DLQ.

### 2.4 Deduplication

[`ManagedDeduplicate`](../../../data_platform/streaming/flink/operators.py#L212) is keyed by `transaction_id`:

- **Ordinary events:** a `ValueState` flag with a TTL of 172,800 s (48 h). A second event with the same ID inside the TTL is routed DUPLICATE and dropped.
- **CDC changes:** the last applied source LSN decides. An equal LSN is a duplicate, an older one is stale, and a newer one becomes an update or delete of the same transaction.

Counters: `duplicates_detected_total`, `duplicates_removed_total`, `output_events_total`. The dedup horizon is the TTL; a duplicate arriving more than 48 h later would not be detected.

---

## 3. Event time and stateful features

### 3.1 Watermarks

The watermark strategy is set in [`build_source_watermark_strategy`](../../../data_platform/streaming/flink/job.py#L113):

- bounded out-of-orderness of 120 s;
- source idleness of 30 s, except in benchmark mode, which drains with explicit per-partition markers instead;
- timestamps taken from the transaction's event time.

Outside benchmark mode the job assigns timestamps and watermarks after the source operator. As a result the watermark advances per source subtask, not per Kafka partition. In `BENCHMARK_REPLAY` mode the strategy is attached to the source itself.

### 3.2 Disposition

[`EventTimeDisposition`](../../../data_platform/streaming/flink/operators.py#L271) classifies every unique transaction. With `W` the watermark and `L` the allowed lateness of 600 s:

| Condition | Disposition | Effect |
|---|---|---|
| `W < 0` or `ts ≥ W` | ON_TIME | accepted topic + feature path |
| `W − L ≤ ts < W` | LATE_ACCEPTED | accepted topic + feature path |
| `ts < W − L` | TOO_LATE | accepted topic + late topic; **never enters feature state** |

Outside benchmark mode, `W` is the operator's current watermark. In benchmark mode, `W` is the **logical** watermark carried in each replay payload (`logical_watermark_ms`). The replay computes it from the publish order, so every run makes the same disposition decision for the same record whatever its parallelism or timing. The **physical** Flink watermark still drives the feature timers. This split is what lets a parallelism-1 run and a parallelism-4 run produce record-identical outputs.

### 3.3 Fan-out and feature state

[`EntityFanOut`](../../../data_platform/streaming/flink/operators.py#L318) emits one entity event per view: user, account and device, plus merchant for payment transactions. These events are keyed by `view:entity` and processed by [`ManagedHistoricalFeatures`](../../../data_platform/streaming/flink/operators.py#L424). Its state per key:

- `history-by-time-us-and-id`: a MapState of the entity's events keyed `<event_us>:<transaction_id>`;
- `pending-timestamp-groups-us`: the event timestamps still waiting for a snapshot;
- `device-first-seen-us` and `account-pre-window-anchor-us`: seeded by bootstrap.

How snapshots are produced:

- **Timer.** Each new event timestamp registers an event-time timer at `event_ms + 600,000 + 1`. A snapshot is therefore emitted only once the allowed-lateness period has passed, so a LATE_ACCEPTED event can still enter the window of a later peer before that peer's snapshot exists.
- **Window.** [`managed_feature_values`](../../../data_platform/streaming/flink/operators.py#L395) computes the window `[T − w, T)` for w = 5 min, 10 min, 1 h, 24 h and 30 d. Only events strictly earlier than `T` count, and history is read in key order so floating-point sums are deterministic.
- **Features.** 31 in total: user 9, account 10, device 5, merchant 7.
- **CDC.** An update or delete replaces or removes the stored version and emits nothing new; correcting rows already emitted is left to DP3 reconciliation.
- **Retention.** History is bounded by `history_ttl_seconds` = 2,592,600 s (30 d + 10 min).
- **Failed emissions** go to the retry topic, at most three times, then to the DLQ.

The design has a latency cost that is easy to misread: **feature latency includes the allowed-lateness hold by construction.** A snapshot is emitted only when the physical watermark, which trails the largest event time seen by 120 s, passes `event_ms + 600 s`, so 720 s of *event time* must pass. How much *wall-clock* time that takes depends on how fast event time advances:

- In live operation event time follows the wall clock, so the hold is roughly 720 s of real time.
- The benchmark replay publishes recorded events faster than they happened ([`canonical_phases`](../../../data_platform/streaming/benchmark/replay.py#L381)). P1 publishes 30,459.6 s of event time in 300 s (×101.5), so the 720 s horizon passes in about 7.1 s of wall time; C1-Small compresses 2,871.2 s into about 101 s (×28.5), about 25.3 s. After the last event, per-partition drain markers advance the watermark past every remaining timer.

The benchmark's feature latency therefore reflects the replay speed-up, not the 600 s design value, and it is not comparable with live latency. Section 7 reports it separately from processing latency; the part of it beyond the timer delay was not broken down in R2.

---

## 4. State, checkpoints and recovery

| Setting | Baseline profile | Optimized profile | Source |
|---|---|---|---|
| Parallelism | 1 | 4 | [`flink-baseline.yaml`](../../../configs/streaming/flink-baseline.yaml), [`flink-optimized.yaml`](../../../configs/streaming/flink-optimized.yaml) |
| Checkpoint interval | 120 s | 30 s | same |
| State backend | RocksDB (embedded) | RocksDB (embedded) | same |
| Incremental checkpoints | false | true | same |
| Checkpoint mode | EXACTLY_ONCE | EXACTLY_ONCE | same |
| Externalized checkpoints | retained on cancellation | retained on cancellation | [`job.py` L247](../../../data_platform/streaming/flink/job.py#L247) |
| Restart strategy | fixed delay, 3 attempts, 10 s | fixed delay, 3 attempts, 10 s | profiles |

These are the only differences between the profiles. The semantics (watermarks, lateness, dedup TTL, history TTL) come from `block-a.yaml` and are identical for both. A third profile, `flink-optimized-shared.yaml` (parallelism 2), exists for a shared session cluster that also runs the CDC landing job; it was not used in R2.

**Delivery semantics.** EXACTLY_ONCE checkpointing makes Flink state and the source offsets consistent with each other. It does **not** make the outputs exactly-once:
- the Kafka sinks use `sink.delivery-guarantee = at-least-once` ([`job.py` L187](../../../data_platform/streaming/flink/job.py#L187));
- `block-a.yaml` states `end_to_end_exactly_once_claimed: false`.

After a restart from a checkpoint, records emitted since that checkpoint can be written again. Two different properties are involved, and the report keeps them apart:

- **Downstream idempotency (implemented in code; the feature writer and offline feature writer have unit tests; not exercised in R2).** Each consumer commits its Kafka offset only after its store accepts the batch, and its writes tolerate replays:
  - [`feature_writer`](../../../data_platform/streaming/sinks/feature_writer.py) inserts only absent keys, and tags each Delta append with an application transaction `(group/topic/partition, last offset)` so a replayed batch appends nothing;
  - [`feast/service`](../../../data_platform/streaming/feast/service.py) relies on Feast's Redis store keeping the newest `event_timestamp` per entity and view;
  - [`offline_features`](../../../data_platform/streaming/sinks/offline_features.py) and [`historical_service`](../../../data_platform/streaming/sinks/historical_service.py) write immutable objects (`if_generation_match=0`), so a replay cannot overwrite an existing object.
- **Checkpoint restore and recovery (designed, not demonstrated).** That a restarted job resumes from its last checkpoint, re-emits only the records since then, and converges downstream is the design intent. R2 did not test it (see below).

**Bootstrap and recovery paths.** Three operating modes exist besides the live mode:
- `FIRST_DEPLOY_BOOTSTRAP`: replays a pinned Silver snapshot through [`bootstrap/service.py`](../../../data_platform/streaming/bootstrap/service.py) and refuses live records;
- `ISOLATED_VERIFICATION`;
- `BENCHMARK_REPLAY`.

The designed restart source is `flink_checkpoint_or_savepoint_plus_retained_raw_topic`. **R2 exercised none of the following:** restore from a checkpoint or savepoint, the restart strategy, bootstrap, or CDC. Each run started from empty state on fresh topics, and the job never failed. The final checkpoints were retained on the benchmark's `flink-data` volume (for example `chk-15` for the C1-Small baseline and `chk-41` for the C1-Small optimized run), but no restore was attempted from them.

---

## 5. Operations and observability

### 5.1 Benchmark stack

[`infra/docker/flink-benchmark/compose.yml`](../../../infra/docker/flink-benchmark/compose.yml) defines the stack. Both profiles ran on the same stack session (`20261208T024627Z-04813da0`) and the same image (`sha256:476fdbbe…`):

| Container | CPU limit | Memory limit | Notes |
|---|---|---|---|
| Redpanda (single broker) | 2 | 4 GiB | `--memory=3G` |
| JobManager | 1 | 2 GiB | `jobmanager.memory.process.size: 1600m` |
| TaskManager | 4 | 7 GiB | `taskmanager.memory.process.size: 6144m`, 4 slots |
| Generator, sink-reader | 2 each | 3 / 5 GiB | benchmark harness only |

### 5.2 Run protocol

[`scripts/streaming/flink_bench.sh`](../../../scripts/streaming/flink_bench.sh) drives each run. The procedure is in the [R2 runbook](../../runbooks/edai2/FLINK_R2_BENCHMARK_RUNBOOK.md). Each run goes through these steps:

1. **Submit** the job. It waits at `READY` until the owner creates a `START` marker, so the owner can open the UI first.
2. **Publish** the pinned workload at a fixed target rate, followed by one drain marker per partition.
3. **Completion predicate.** The run is complete only when all of these hold:
   - the source has 0 pending records;
   - the `managed-31-feature-state` output watermark has reached `marker − 120 s − 1 ms`, which is past every feature timer;
   - all six run topics have stayed unchanged for 30 s.

   A run with no progress for 300 s ends as STALLED; a run still active at the 3,600 s cap ends as ACTIVE_BUT_INCOMPLETE. Either outcome makes the run INVALID.
4. **Freeze** a sequential per-partition high-watermark cut of the six topics and read the outputs up to it. Any later growth invalidates the collection (exit 6), and no oracle runs.
5. **Oracles** ([`outputs.py`](../../../data_platform/streaming/benchmark/outputs.py)). They check the collected outputs against independent references:
   - **O1:** comparison with the DP3 batch reference. It applies only to a full-slice replay; R2 replays part of the slice, so the result is `NOT_APPLICABLE_PARTIAL_REPLAY` by design.
   - **O2:** independent recomputation of all 31 features from the replayed records.
   - **O3:** per-record disposition receipts for each injected fault.
6. **HOLD**: the job stays alive for owner screenshots until the owner creates `RELEASE`.
7. **Compare** two runs ([`compare.py`](../../../data_platform/streaming/benchmark/compare.py)). **O4** requires the normalized accepted, late, DLQ and online records to be identical between the two runs, and fails closed if a record dump is missing.

Provenance gates refuse a run with a dirty tree, an image revision different from HEAD, or a stack-session mismatch. They also refuse a run unless the timestamp probe and the P1 baseline pre-drain watermark gate have both passed on the current stack session.

### 5.3 Metrics

The job exposes these counters:
- `canonical-parse-and-validate.dlq_total`;
- `transaction-dedup.duplicates_removed_total`;
- `event-time-disposition.{on_time,late_accepted,too_late}_total`;
- `managed-31-feature-state.{online_updates,retry,dlq,corrections}_total`.

The harness polls the Flink REST API (vertex metrics, checkpoints, watermarks), Kafka offsets, and `docker stats` at a fixed cadence throughout each run. These samples are the source of every number in sections 6 and 7; the screenshots illustrate them.

---

## 6. Correctness validation (C1-Small)

**Workload.** The input is a fixed block of 3,000 unique transactions from the pinned R2 Silver slice (`r2-silver-v2-20260530T0000Z-20260531T0200Z-09cc7c47`). It contains these injected faults:

| Fault | Count | Notes |
|---|---|---|
| Duplicate | 20 | — |
| LATE_ACCEPTED | 10 | among the 3,000 |
| TOO_LATE | 5 | among the 3,000 |
| Malformed | 3 | — |

All late injections were chosen to change a merchant 10-minute window. The raw topic therefore carries 3,023 records plus 12 drain markers, published at 30 events/s. The logical input SHA-256 is `4f33f7eb…`, identical for both runs.

| Run | Job | Profile | Quiescence wait | Hold (owner) |
|---|---|---|---|---|
| C1S-B `bench-r2-correctness-small-baseline-20261208t031905z` | `fb31cb57…0fed` | baseline | 50.7 s, quiesced 03:25:00 UTC | 03:25:06–03:49:21 UTC |
| C1S-O `bench-r2-correctness-small-optimized-20261208t035053z` | `422586eb…9655` | optimized | 30.6 s, quiesced 03:56:42 UTC | 03:56:47–04:12:32 UTC |

### 6.1 Observed outputs

Both runs produced the same outputs:

| Stream | Records |
|---|---|
| accepted | 3,000 |
| late | 5 |
| DLQ | 3 |
| online | 10,176 |
| retry | 0 |

All 38 fault receipts matched:
- 20 DUPLICATE dropped as duplicates;
- 10 LATE_ACCEPTED;
- 5 TOO_LATE, sent to the late topic;
- 3 MALFORMED, sent to the DLQ.

Oracle results:
- O2 recomputation found 0 mismatches over 10,176 expected snapshot rows;
- O3 passed;
- O4 found the records identical: accepted 3,000/3,000, DLQ 3/3, late 5/5, online 10,176/10,176, with 0 rows unique to either run.

![Figure 2](../../evidence/edai1/streaming/r2-20261208/FR-13-B-C1Small_Malformed_DLQ.png)

*Figure 2. Source vertex, counter `0.canonical-parse-and-validate.dlq_total`, C1-Small baseline (job `fb31cb57…0fed`) during HOLD, 11 min 37 s after submission. The counter reads 3, and the vertex sent 3,020 records downstream: the 3,023 inputs minus the 3 malformed records, which go to the in-chain DLQ sink while the job keeps running. The DLQ payloads themselves are checked by the O3 receipts, not by this view. sha256 `9067559b7207…`.*

![Figure 3](../../evidence/edai1/streaming/r2-20261208/FR-10-B-C1Small_Duplicate_Metrics.png)

*Figure 3. `transaction-dedup` vertex, C1-Small baseline during HOLD. Both dedup counters read 20, and the vertex received 3,020 records and sent 3,000: the 20 injected duplicates are removed before disposition, so each `transaction_id` reaches the accepted topic once (`accepted_duplicate_keys = 0`). The workload did not test dedup beyond the 48 h TTL or the CDC LSN path. sha256 `d6733558b4d0…`.*

![Figure 4](../../evidence/edai1/streaming/r2-20261208/FR-11-12-B-C1Small_Event_Time_Disposition.png)

*Figure 4. `event-time-disposition` vertex, counters `on_time_total`, `late_accepted_total` and `too_late_total`, C1-Small baseline during HOLD. The UI renders the counters with duration units ("2s 985ms", "10ms", "5ms"); the values are the counts **2,985, 10 and 5**, which sum to the 3,000 records the vertex received and to the accepted-topic count, because the accepted topic carries all three dispositions (§2.1). "Records Sent" (10,176) counts only the fan-out to feature state from the 2,995 ELIGIBLE events, since the accepted and late sinks are chained. Whether the right events were classified is checked per record by O3. sha256 `22543ad01a6c…`.*

### 6.2 Window demonstrations

For each late-fault type, `window_demonstrations.json` follows one injected event to the `merchant_tx_count_10m` feature of a peer transaction on the same merchant. The values are the same for both profiles.

| Case | Peer event time (UTC) | O2 expected | Flink | DP3 batch |
|---|---|---|---|---|
| LATE_ACCEPTED | 2026-05-30 11:32:45.176885 | 1 | 1 | 1 |
| TOO_LATE | 2026-05-30 11:34:14.187435 | 0 | 0 | 1 |
| DUPLICATE | 2026-05-30 11:59:28 | 1 | 1 | 1 |

**Why TOO_LATE differs from DP3.** DP3 is a batch recomputation over the final data. It counts every transaction that exists, however late it arrived. The streaming contract is different on purpose: a TOO_LATE event arrives after the watermark has passed by more than the allowed lateness, so it never enters feature state (§3.2). The online value therefore stays 0. That event is still preserved on the accepted and late topics, which is how the batch layer can later correct the value to 1. O2 models the streaming contract, so Flink = O2 = 0 is the expected result, not a defect. The other two cases agree with DP3: a LATE_ACCEPTED event within 600 s is counted, and a duplicate is counted once.

### 6.3 Watermark progression

![Figure 5](../../evidence/edai1/streaming/r2-20261208/FR-14a-B-C1Small_Watermark_01.png)

*Figure 5. `managed-31-feature-state` watermarks, C1-Small baseline **while publishing** (1 min 58 s after submission, 243 records in feature state). The watermark `1780140055335` (2026-05-30 11:20:55 UTC; the UI shows browser-local time) shows the physical watermark advancing during publishing, not only at drain, which is what the pre-drain watermark gate checks: the baseline and optimized runs recorded 8 and 9 distinct pre-drain values. Behaviour under source idleness is not covered, because benchmark mode replaces it with drain markers. sha256 `83375230d07c…`.*

![Figure 6](../../evidence/edai1/streaming/r2-20261208/FR-14b-O-C1Small_Final_Watermarks.png)

*Figure 6. `managed-31-feature-state` watermarks, C1-Small optimized (job `422586eb…9655`, parallelism 4) during HOLD, 19 min 42 s after submission. All four subtasks show `1780143547996` (2026-05-30 12:19:07.996 UTC), equal to `drain_watermark_ms` in `quiescence.json`: every keyed subtask has passed the last feature timer, so no snapshot is pending when outputs are collected. The baseline reached the same value on its single subtask. sha256 `70383208d3bf…`.*

### 6.4 Run-to-run comparison at low load

| Metric | Baseline | Optimized |
|---|---|---|
| End-to-end completion rate | 28.39 eps | 28.38 eps |
| Processing latency p50 / p95 | 4,348 / 5,378 ms | 4,425 / 5,599 ms |
| Max busy (busiest vertex) | 752 ms/s | 399 ms/s |
| Checkpoints completed (up to quiescence) | 2 | 9 |
| Checkpoint duration p50 (up to quiescence) | 3,298.5 ms | 397 ms |
| Largest checkpointed size (up to quiescence) | about 5.6 MB | about 5.7 MB |

The checkpoint rows cover the compare window, which ends at quiescence. Checkpointing continued during HOLD: the HOLD captures show 14 completed baseline checkpoints (7.17 MB each, non-incremental) and 11 completed optimized checkpoints, the last uploading 300 KB of a 5.54 MB full state (incremental).

At 30 events/s both profiles keep up with the input. Completion rate and latency are bounded by the publish rate, and they do not separate the profiles. C1-Small is a correctness workload, not a performance one.

---

## 7. Performance evaluation (P1)

**Workload.**
- **Input:** 30,000 transactions from the same Silver slice, published at a target of 100 events/s for about 300 s (7.1 s warm-up + 292.9 s steady state). The achieved send rate was 100.0 eps in both runs.
- **Faults:** none injected.
- **Identity:** logical input SHA-256 `e9f4d271…`, identical for both runs.
- **Configs:** config SHA-256 `bb986fdb…` for baseline and `4716db10…` for optimized.

| Run | Job | Publishing (UTC) | Quiesced (UTC) | Hold |
|---|---|---|---|---|
| P1-B `bench-r2-performance-p1-baseline-20261208t025251z` | `b1835994…ee9c` | from 03:00:22 | 03:17:38 | released by owner, 0 s* |
| P1-O `bench-r2-performance-p1-optimized-20261208t041432z` | `97fa9b17…bba0` | from 04:17:08 | 04:23:26 | 04:23:40–04:25:35 UTC |

\* The owner asked for the P1 baseline to be released while it was still draining. The `RELEASE` marker existed before the run reached HOLD, so the hold lasted 0 s. **All P1 baseline screenshots below were captured while publishing or draining. None is a HOLD capture.**

**Correctness under load.**
- Both runs: O2 PASS, O3 PASS, O1 not applicable (partial replay).
- O4 found the outputs identical: accepted 30,000/30,000, online 102,016/102,016, DLQ and late 0/0.
- The optimized profile changes performance, not results.

### 7.1 Results

The compare report separates metrics by measurement window. Mixing the windows would overstate or understate the difference between the profiles.

**(a) Whole run: first raw send to last accepted output**

| Metric | Baseline | Optimized |
|---|---|---|
| End-to-end completion rate | **33.86 eps** (885.9 s window) | **96.87 eps** |
| Processing latency p50 / p95 / p99 (accepted sink − send time) | 234,844 / 553,484 / 594,677 ms | 5,746 / 14,531 / 17,264 ms |
| Feature latency p50 / p95 / p99 (online output − send time) | 558,311 / 691,832 / 697,061 ms | 57,428 / 72,037 / 75,288 ms |
| Drain (publish end → quiesced) | 732.5 s | 73.6 s |
| Checkpoints completed / failed (up to quiescence) | 12 / 0 | 15 / 0 |
| Checkpoint duration p50 / max | 26,208 / 240,959 ms | 21,144 / 33,097 ms |
| Checkpointed size max / state size max | 67.2 MB / 67.2 MB | 49.5 MB / 62.7 MB |

**(b) Active publishing: steady-state snapshots, 57 samples per run**

| Metric | Baseline | Optimized |
|---|---|---|
| Max KafkaSource pending records | 217 | 0 |
| Max committed offset lag | 29,703 | 5,997 |
| Max source / sink rate | 195.8 / 191.5 eps | 93.6 / 101.6 eps |
| Max busy (busiest vertex) | 1,000 ms/s | 994 ms/s |
| Max backpressured (busiest vertex) | 1,276 ms/s † | 1,321 ms/s † |
| Distinct watermark values before drain | 10 | 35 |

**(c) Container resources (`docker stats`, by phase)**

| Metric | Baseline | Optimized |
|---|---|---|
| TaskManager CPU while publishing, avg / max | 121.8 % / 225.5 % | 391.1 % / 416.8 % |
| TaskManager memory max while publishing | 3.19 GiB | 4.48 GiB |
| TaskManager CPU while draining, avg | 106.8 % | 205.6 % |
| TaskManager memory max while draining | 3.85 GiB | 4.60 GiB |
| Redpanda memory max | about 1.40 GiB | about 1.65 GiB |

† See §8.2: values above 1,000 ms/s cannot be a time fraction, and their aggregation has not been verified.

### 7.2 Where the baseline saturates

![Figure 7](../../evidence/edai1/streaming/r2-20261208/FR-02-B_Flink_Baseline_Backpressure.png)

*Figure 7. `managed-31-feature-state` back-pressure, P1 baseline (parallelism 1) **while publishing**, 7 min 6 s after submission. At that instant the single subtask is 0 % backpressured and 42 % busy, while 2,746 records have left the Source vertex but only 1,778 have passed dedup and 3,965 entity events have reached feature state. This is one instantaneous sample; the harness snapshots for the run show the busiest vertex at 1,000 ms/s busy and up to 217 pending source records, consistent with the single feature-state subtask being the bottleneck and work queuing upstream. sha256 `68c44dc1ebfb…`.*

![Figure 8](../../evidence/edai1/streaming/r2-20261208/FR-06-O_P1_BackPressure.png)

*Figure 8. Same view, P1 optimized (parallelism 4) **while publishing**, 2 min 49 s after submission. All four subtasks are 0 % backpressured and 93–96 % busy, and dedup keeps pace with the source (7,634 in, 7,634 out). The feature-state work is spread over four nearly fully used subtasks; during this run that was enough to keep source pending at 0. Busy levels of 93–96 % suggest little headroom, but no rate above 100 events/s was tested. sha256 `e92c3bbfde78…`.*

### 7.3 Checkpoint behaviour

![Figure 9](../../evidence/edai1/streaming/r2-20261208/FR-03-B_Flink_Baseline_Checkpoints_History.png)

*Figure 9. Checkpoints → History, P1 baseline **during drain**, 12 min 53 s after submission. Checkpoints 1–4, taken before or at the very start of publishing, are 49.4 KB and took 55–131 ms. Once the backlog builds (Figure 7), checkpoint 5 (triggered 03:02:27 UTC, shown as 10:02:27 browser time) took 2 min 24 s at 16.1 MB and checkpoint 6 took 1 min 20 s at 22.7 MB; checkpoint 7 is in progress. With incremental checkpoints off, checkpointed size equals full size. The jump from milliseconds to minutes as the backlog grows is consistent with barriers queuing behind unprocessed records in the single-subtask pipeline; the harness recorded later checkpoints at 52–241 s, the longest being checkpoint 9 (240,959 ms at 59.7 MB), and all 12 completed within the 10 min timeout. The split between barrier alignment and state upload was not measured. sha256 `91bdeaf17e66…`.*

![Figure 10](../../evidence/edai1/streaming/r2-20261208/FR-07-O_P1_Checkpoints_History.png)

*Figure 10. Same view, P1 optimized during HOLD, 8 min 34 s after submission (rows 8–17). Checkpoints 8–13, under active load, took 20.0–33.1 s (the harness recorded 4–7 at 13.0–28.3 s); checkpoint 14, triggered during drain, took 18.5 s; checkpoints 15–17, after quiescence, took 48–123 ms. Checkpointed size (the data uploaded for that checkpoint: 7.6–8.4 MB on most active-load checkpoints, 343 KB after quiescence) is far below the full size (26.5 → 59.8 MB), as expected from incremental RocksDB checkpoints that upload mainly new SST files. Checkpoint 12 uploaded 47.2 MB, which is consistent with compaction rewriting files but was not verified. Active-load checkpoints of 20–33 s against a 30 s interval leave the checkpointer almost continuously busy; what that costs in throughput would need a separate experiment. sha256 `45da78e163aa…`.*

![Figure 11](../../evidence/edai1/streaming/r2-20261208/FR-07-O_P1_Checkpoints_Configuration.png)

*Figure 11. Checkpoints → Configuration, P1 optimized during HOLD: Exactly Once, FileSystemCheckpointStorage, EmbeddedRocksDBStateBackend, 30 s interval, 10 min timeout, at most 1 concurrent checkpoint, unaligned checkpoints disabled, externalized checkpoints retained on cancellation, 0 tolerable failures, State Changelog disabled. The baseline differs only in its 2 min interval. "State Changelog: Disabled" refers to the separate changelog state backend and does **not** mean incremental checkpoints are off; this page does not show the incremental flag, and Figure 10's checkpointed-versus-full sizes are the evidence that they were active. "Exactly Once" applies to state and source offsets, not to the Kafka outputs (§4). sha256 `74fc31db8e93…`.*

### 7.4 Resource allocation versus usage

![Figure 12](../../evidence/edai1/streaming/r2-20261208/FR-04-B_Flink_Baseline_TaskManager_Resources.png)

*Figure 12. Task Managers → Resources, P1 baseline **while publishing**. One slot is allocated to job `b1835994…ee9c` (1 core, 595 MB task heap, 527 MB managed memory) and 3 of 4 slot cores are unassigned. This is Flink's **logical slot allocation**, not usage: `docker stats` measured the TaskManager at 121.8 % CPU on average during publishing, where values above 100 % mean more than one core in use (JVM threads plus the PyFlink Python worker). sha256 `d1c589c823e1…`.*

![Figure 13](../../evidence/edai1/streaming/r2-20261208/FR-08-O_P1_TaskManager_Resources.png)

*Figure 13. Same view, P1 optimized while publishing: all four slots are allocated to job `97fa9b17…bba0`. Measured usage rose accordingly, to 391.1 % average TaskManager CPU (close to the 4-CPU limit) and 4.48 GiB peak memory against 3.19 GiB for the baseline: the lower latency is bought with more CPU and memory on the same 4-CPU, 7 GiB container. Cost-efficiency at other rates and behaviour with more TaskManagers were not tested. sha256 `f8854f6bd33d…`.*

---

## 8. Interpretation and limitations

### 8.1 What the evidence supports

- **Correctness is independent of the profile.**
  - Both workloads produced record-identical outputs across parallelism 1 and 4 (O4).
  - Both passed the independent recomputation (O2) and the per-fault receipts (O3).
  - Duplicates, malformed records, LATE_ACCEPTED and TOO_LATE events followed the designed contract.
- **On this host, the baseline profile fell behind a 100 events/s input; the optimized profile kept up for the tested workload.** The baseline's single feature-state subtask saturated: busy 1,000 ms/s, source backlog, and a whole-run completion rate of 33.86 eps against a 100 eps input. Its latency therefore reflects queueing, not processing cost: p50 235 s. The optimized profile completed at 96.87 eps, held source pending at 0, and drained in 74 s instead of 733 s. This covers one 300 s, 30,000-event run per profile. It shows the optimized profile kept up for that run, not that it would sustain 100 events/s indefinitely or under heavier state growth.
- **Checkpoints stayed healthy in both profiles.** There were no failures. Optimized active-load checkpoints took about 13–33 s, and checkpoints after quiescence took under 0.2 s. Baseline checkpoints under saturation took up to 241 s.

### 8.2 What it does not support

- **No single-knob attribution.** The profiles differ in three settings at once: parallelism, checkpoint interval and incremental checkpoints. The improvement is the combined effect. The evidence points to parallelism of the feature-state operator as the main factor, but no ablation was run, so the report attributes no share to any one setting.
- **`max_backpressured_ms_per_s` is not interpreted.** Values above 1,000 ms/s (1,276 baseline, 1,321 optimized) cannot be a fraction of a second. In both runs they appear on vertices upstream of feature state, as the per-subtask maximum the REST API reports. How Flink produced values above 1,000 has not been verified. They are therefore not converted to a percentage, and they are not used to claim the optimized profile reduced backpressure. The busy metric and the UI samples (Figures 7–8) are the supported evidence.
- **Some metrics depend on the profile itself.** Committed offset lag advances only when a checkpoint completes, so it depends on the interval (120 s vs 30 s) and is not an independent lag measure. The baseline's higher maximum source rate (195.8 vs 93.6 eps) comes from catch-up bursts after stalls, not from greater capacity.
- **Feature latency includes the 600 s allowed-lateness hold by design.** It is not operator processing time.
- **Scope.** These are two runs per workload:
  - on one workstation, with one broker and one TaskManager;
  - with one data slice, at one input rate per workload;
  - with no repetition, so no variance or confidence interval;
  - without testing maximum throughput, rates above 100 events/s, recovery from failure, restore from checkpoint or savepoint, bootstrap, the CDC path, or the downstream storage consumers.

  Nothing here is evidence for production, HA or DR behaviour.

### 8.3 Historical context

Earlier EDAI-1 material is superseded by this report:
- a 12,180-record baseline/optimized benchmark (screenshots `03_…`–`11_…` in [`docs/evidence/edai1/streaming/`](../../evidence/edai1/streaming/));
- the original windowed pipeline (`data_platform/processing/flink/streaming_pipeline.py`, evidence in [`docs/evidence/flink/`](../../evidence/flink/)).

That evidence is kept unchanged for traceability. It was produced by different code and a different harness, so its numbers are not comparable with R2.

---

## 9. Evidence and reproduction

- **Source revision:** `09cc7c4705b55d1c22e75ce12b18b72457a310e2`, with a clean tree recorded in each `run.json`.
- **Raw run evidence** (git-ignored, kept on the benchmark workstation): `evidence/flink-benchmark/<run-id>/`. Each run directory holds:
  - `run.json`, `quiescence.json`, `outputs_summary.json`;
  - `oracle_report.json`, `fault_receipts.json`, `window_demonstrations.json`;
  - `metrics/snapshot_*.json`, `docker_stats.jsonl`;
  - Flink logs and the record dumps.
- **Compare reports** (byte-identical copies of the harness output; the source of the §6.4 and §7.1 tables):
  - [C1-Small baseline vs optimized](../../evidence/edai1/streaming/r2-20261208/compare-bench-r2-correctness-small-baseline-20261208t031905z-vs-bench-r2-correctness-small-optimized-20261208t035053z.md) (sha256 `2a9592b0…`);
  - [P1 baseline vs optimized](../../evidence/edai1/streaming/r2-20261208/compare-bench-r2-performance-p1-baseline-20261208t025251z-vs-bench-r2-performance-p1-optimized-20261208t041432z.md) (sha256 `094ba43e…`).
- **Figures:** [`docs/evidence/edai1/streaming/r2-20261208/`](../../evidence/edai1/streaming/r2-20261208/). These are byte-identical copies of the owner's captures; each caption gives the sha256 prefix. Other captures from the same session (C1-Small checkpoint views, per-subtask views of the optimized run, TaskManager memory) are kept in the owner's capture folder and are not reproduced here.
- **Procedure:** the [R2 benchmark runbook](../../runbooks/edai2/FLINK_R2_BENCHMARK_RUNBOOK.md). Tests:
  - [`tests/streaming/test_flink_benchmark.py`](../../../tests/streaming/test_flink_benchmark.py);
  - [`tests/streaming/test_flink_benchmark_r2.py`](../../../tests/streaming/test_flink_benchmark_r2.py);
  - mini-cluster runtime tests [`test_benchmark_event_time_runtime.py`](../../../tests/streaming/test_benchmark_event_time_runtime.py) and [`test_event_time_flink_runtime.py`](../../../tests/streaming/test_event_time_flink_runtime.py), run with `EWALLET_RUN_FLINK_RUNTIME=1`.
