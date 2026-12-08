# Batch Processing and Orchestration — DP1/DP2/DP3

This document covers the Spark batch pipelines DP1–DP3 and their Airflow orchestration as they are implemented today. The pipelines run on Dataproc Serverless in two modes:

- **Stable lakehouse.** This is the operational path. DP1–DP3 maintain one Delta lakehouse, `lakehouse-v2`. They are loaded once in full and then advanced incrementally from CDC changes, under the manual Airflow DAG `lakehouse_incremental`.
- **Run-scoped campaign.** This is the benchmark path. Three campaign DAGs rebuild every table under a new run ID. It was used once with a Baseline and once with an Optimised Spark profile on the 5 GB rehearsal dataset (§6.1).

Both modes use the same transformations (§2). They differ in what they recompute, where they write, and how a run is controlled.

**Evidence.**

- Campaign: [`docs/evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/README.md), called `evidence/` from here on. Each of its screenshots has a source identity in the [screenshot manifest](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/MANIFEST.md).
- Stable lakehouse: [`docs/evidence/edai1/lakehouse/w3-20261208/`](../evidence/edai1/lakehouse/w3-20261208/SHA256SUMS), called `w3/` from here on. It holds byte-identical copies of the owner's console captures (Figures W1–W12), sanitized excerpts of the stage logs, and the raw reports (§8).

**Times.** All times are UTC. The Google Cloud console and the local Airflow UI display UTC+7, so a capture shows the time seven hours later than the text. Batch IDs carry the local date: `lh-dp1-inc-20261206-f0` ran on 2026-12-05 UTC.

## Contents

| Section | Topic |
|---|---|
| [1. Architecture](#1-architecture) | Execution modes, data flow, components, dataset |
| [2. Implementation](#2-implementation) | Stage runner, CDC landing versus the Bronze writer, DP1, DP2, DP3, skew |
| [3. Incremental processing](#3-incremental-processing) | Progress tracking, change detection, affected dates and entities, no-op, replay, idempotency |
| [4. Orchestration](#4-orchestration) | `lakehouse_incremental` and its dry-run contract; the campaign DAGs |
| [5. Validation](#5-validation) | Rule sets, in-batch gates, independent parity |
| [6. Experimental evidence](#6-experimental-evidence) | Spark campaign, canonical full load, CDC to DP1, canonical incremental chain, A3 acceptance, A4 parity, Airflow dry run |
| [7. Limitations](#7-limitations) | What the evidence does not show |
| [8. Evidence index](#8-evidence-index) | Where every artifact is |

## 1. Architecture

### 1.1 Two execution modes

| | Stable lakehouse (operational) | Run-scoped campaign (benchmark) |
|---|---|---|
| Root | `gs://…-rehearsal-5gb-data/lakehouse-v2`, one table per dataset and zone | `gs://…/lakehouse/runs/<run>/<zone>/`, new tables for every run |
| Modes | `full` (initial load or approved rebuild), then `incremental` | Full rebuild only |
| Code | [`lakehouse/run_stage.py`](../../data_platform/processing/spark/lakehouse/run_stage.py) and [`lakehouse/stages.py`](../../data_platform/processing/spark/lakehouse/stages.py) | [`source_to_bronze.py`](../../data_platform/ingestion/spark/source_to_bronze.py), [`silver_pipeline.py`](../../data_platform/processing/spark/silver/silver_pipeline.py), [`gold_pipeline.py`](../../data_platform/processing/spark/gold/gold_pipeline.py), [`historical_feature_pipeline.py`](../../data_platform/processing/spark/gold/historical_feature_pipeline.py) |
| State between runs | The `_control/progress` Delta table (§3.1) | Handoff manifests (§4.2) |
| Validation | Gates inside the stage batch (§5.2) | Separate validator batches (§5.1) |
| Airflow | `lakehouse_incremental`: one DAG, three tasks, manual, dry run by default (§4.1) | `dp1_source_to_bronze`, `dp2_bronze_to_curated`, `dp3_historical_features` (§4.2) |

### 1.2 Data flow

```mermaid
flowchart LR
    SRC[("Source<br/>186 Parquet shards<br/>+ manifest")] -->|"DP1 full"| BR
    PG[(PostgreSQL)] --> DBZ[Debezium] --> RAW[[raw topic]]
    RAW --> CDCL["CDC landing job<br/>(Flink SQL + Delta connector)"]
    CDCL --> LAND[("bronze/transactions_cdc<br/>append-only landing")]
    LAND -->|"DP1 incremental"| BR[("Bronze<br/>9 Delta tables")]
    BR -->|DP2| SI[("Silver<br/>9 Delta tables")]
    SI -->|DP2| GO[("Gold<br/>12 Delta tables")]
    SI -->|DP3| FE[("Features<br/>4 Delta tables")]
    FW["Streaming feature writer"] -.->|"reconciled, not overwritten"| FE
    BR & SI & GO & FE -.-> PROG[("_control/progress")]
```

*Diagram 1. Stable-lakehouse data flow. The CDC landing table is written only by the Flink landing job, and Bronze only by DP1. The streaming feature writer also adds rows to the feature tables; DP3 reconciles a tail of them instead of overwriting them (§3.5). Each stage appends one row to the progress table after its gates pass.*

The run-scoped campaign has the same zones, without the CDC landing table, the feature writer or the progress table. Each run writes new tables under its run ID.

### 1.3 Components

| Component | Role |
|---|---|
| Spark on Dataproc Serverless | Runs every transformation and every gate. Each stage is one batch, and no cluster is kept running |
| GCS | Holds the immutable Source, the Delta tables, the Spark event logs and, in the campaign, the validation reports and handoff manifests |
| Flink session cluster (GKE) | Runs the CDC landing job, which is the only writer of `bronze/transactions_cdc` |
| Airflow 3 (local) | Control plane only. It decides when a stage may run, renders or submits the batch, and waits for its state. No data passes through Airflow |

### 1.4 Dataset

| Item | Value |
|---|---|
| Dataset | `rehearsal-5gb-v1`: 186 Parquet shards, 5,000,608,241 bytes |
| Source manifest SHA-256 | `ac2dfb0eac16e173261b3c3f65e83a03d388528538daefd9ec669bef7123eb80` |
| Platform | Dataproc Serverless, Standard tier, `asia-southeast1`. Spark 3.5, Scala 2.13, Java 17. Runtime 2.2.90 (campaign), 2.2.91 (A2–A4), 2.2.92 (P1) |
| Delta | `delta-spark` 3.2.0 for Spark; `delta-flink` 3.2.1 for the CDC landing job |

## 2. Implementation

### 2.1 Stage runner

[`run_stage.py`](../../data_platform/processing/spark/lakehouse/run_stage.py) runs one stage (`dp1`, `dp2` or `dp3`) in one mode (`full` or `incremental`) against one lakehouse root, and prints the stage result as JSON. [`stages.py`](../../data_platform/processing/spark/lakehouse/stages.py) reuses the campaign transformations (Silver cleaners, Gold builders, SCD2, feature definitions). It only decides what to recompute and how to write it. The driver [`run_stage`](../../data_platform/processing/spark/lakehouse/stages.py#L777) reads the stage's last progress row, runs the stage with its gates, and only then [records progress](../../data_platform/processing/spark/lakehouse/stages.py#L815).

[`ops/gcp/lakehouse_task.py`](../../ops/gcp/lakehouse_task.py) wraps one stage for the DAG and the CLI. With `--target dataproc` it renders a Dataproc Serverless batch with the same jars and packaging as the campaign submitters. [Without `--execute`](../../ops/gcp/lakehouse_task.py#L301) it prints the command and returns: nothing is submitted and nothing is written. With `--execute` it holds an exclusive lock file per lakehouse root, submits, waits, and fails unless the batch ends `SUCCEEDED`.

Every Delta commit carries the run's `userMetadata` (stage, run ID, Git SHA, dataset version, plus table-specific fields), so `DESCRIBE HISTORY` shows which run wrote each version ([`RunContext.commit_metadata`](../../data_platform/processing/spark/lakehouse/layout.py#L122)).

### 2.2 CDC landing versus the Bronze writer

Two separate writers meet at Bronze, and each owns one table:

| | CDC landing | DP1 incremental |
|---|---|---|
| Code | [`streaming/flink/cdc_landing_job.py`](../../data_platform/streaming/flink/cdc_landing_job.py) (Flink SQL + `delta-flink` 3.2.1) | [`dp1_incremental`](../../data_platform/processing/spark/lakehouse/stages.py#L245) |
| Writes | `bronze/transactions_cdc`: Delta protocol (1,2), append-only, **no Change Data Feed**, one commit per Flink checkpoint | `bronze/transactions` (and the other Bronze tables when their landing tables exist) |
| Row identity | Each Debezium change with its source LSN (`_cdc_version`), operation (`_cdc_op`) and Kafka partition and offset | `(transaction_id, _cdc_version)` |
| Exactly-once mechanism | The connector's Delta `txn` action (app ID per job, increasing version) lets a restart from a checkpoint skip commits already made | Delta `txnAppId = ewallet-dp1:<table>`, `txnVersion = landing version` ([`append_idempotent`](../../data_platform/processing/spark/lakehouse/delta_io.py#L94)), plus a check against changes already in Bronze |

The landing table is a staging table. Nothing downstream reads it except DP1, and DP1 never writes it. This keeps the streaming writer (one commit per checkpoint, minutes apart) separate from the batch writer of Bronze, which validates and stamps `_ingested_at` once per run.

The job's docstring says the Delta `txn` records "(app id, checkpoint id)". The landing log shows a counter instead: version 1, 2, …, while the Flink log names checkpoint 264 for the first commit (Figure W1). This does not change the exactly-once argument, but the wording is inaccurate (§7).

### 2.3 DP1 — Source and landing to Bronze

**Full mode** reads each entity's Parquet shards and the dataset manifest and writes 9 Bronze Delta tables: `users`, `accounts`, `merchants`, `devices`, `transactions`, `balance_snapshots`, `login_events`, `fraud_labels`, `merchant_history`. The largest is `transactions`: 18,972,000 rows (duplicates included), 3.26 GB. The campaign uses [`source_to_bronze.py`](../../data_platform/ingestion/spark/source_to_bronze.py); the stable lakehouse uses [`dp1_full`](../../data_platform/processing/spark/lakehouse/stages.py#L226) with the same readers. Full mode refuses to replace existing tables unless `overwrite_existing` is set.

**Incremental mode** appends the new landing commits to Bronze (§3.3).

**Schema evolution.** Transactions before 2026-03-15 (V1) have no `channel` column; later ones (V2) do. DP1 aligns the two versions explicitly instead of relying on a permissive merge:

```python
def combine_transaction_versions(v1: DataFrame, v2: DataFrame) -> DataFrame:
    v1_with_channel = v1.withColumn("channel", F.lit(None).cast("string"))
    return v1_with_channel.unionByName(v2, allowMissingColumns=False)
```

`allowMissingColumns=False` makes any other, unexpected schema difference fail the job rather than silently produce nulls. Silver then maps a missing channel to `UNKNOWN`, and trims and lower-cases present values ([`silver/transactions.py`](../../data_platform/processing/spark/silver/transactions.py)). For CDC rows, DP1 [requires](../../data_platform/processing/spark/lakehouse/stages.py#L153) the landing columns to match Bronze exactly; it adds the `_cdc_*` and `_kafka_*` columns to Bronze `transactions` with a schema merge only on first use.

**Result** (campaign).

- Bronze rule `transactions.channel_schema`: `channel` exists and is a string. PASS.
- Silver rules `channel_not_null` and `valid_channel`: 0 violations.
- The Silver plan filters `channel IN (app, web, atm, UNKNOWN)` (image in §2.4).

### 2.4 DP2 — Bronze to Silver and Gold

**Silver** ([`silver/silver_pipeline.py`](../../data_platform/processing/spark/silver/silver_pipeline.py)) writes 9 Silver tables:

- type casting and domain filters: transaction type and status, channel, VND currency, amount > 0, non-negative balances;
- deduplication (below);
- merchant history kept as point-in-time snapshots.

Date-partitioned tables are written with a fixed task count per table ([`common/write_layout.py`](../../data_platform/processing/spark/common/write_layout.py)): `transactions` 128 tasks, `balance_snapshots` and `login_events` 48.

**Deduplication.** 2 % of transactions are delivered twice with the same `transaction_id` (at-least-once delivery). Silver keeps the most recently ingested copy:

```python
window_spec = Window.partitionBy("transaction_id").orderBy(F.col("ingested_at").desc())
df = (df.withColumn("_row_number", F.row_number().over(window_spec))
        .filter(F.col("_row_number") == 1).drop("_row_number"))
```

([`silver/transactions.py`](../../data_platform/processing/spark/silver/transactions.py)). The other entities use `dropDuplicates` on their business keys ([`silver/cleaners.py`](../../data_platform/processing/spark/silver/cleaners.py)). For CDC rows the order is the source LSN, not the ingestion time: [`resolve_transaction_changes`](../../data_platform/processing/spark/lakehouse/stages.py#L126) keeps the highest `_cdc_version` per `transaction_id` and turns a delete into a key to remove.

**Result** (campaign).

- Bronze `transactions` had 18,972,000 rows and Silver has 18,600,000, so 372,000 duplicate deliveries were removed.
- `duplicate_key` = 0 on all 8 keyed Silver tables.
- Fraud labels: 18,600,000 in Bronze and Silver, equal to the Silver transactions.

![Silver dedup plan](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/16_dp2_silver_baseline_physical_plan_dedup.png)

*SQL plan of the Silver `transactions` write (Baseline batch `ab-20261110225456-baseline-silver-r261110225457`, URL visible). From bottom to top:*

- *type casts;*
- *the domain filter, including `channel IN (app, web, atm, UNKNOWN)` and `currency = VND`;*
- *`Window row_number()` partitioned by `transaction_id` and ordered by `ingested_at DESC`, then `Filter (_row_number = 1)`;*
- *`RepartitionByExpression [event_date], 128` before the Delta write.*

**Gold** ([`gold/gold_pipeline.py`](../../data_platform/processing/spark/gold/gold_pipeline.py)) writes 12 tables:

| Group | Tables | Builder |
|---|---|---|
| Dimensions | `dim_user`, `dim_account`, `dim_merchant`, `dim_device`, `dim_date` | `dimension_builder.py` |
| SCD Type 2 | `dim_merchant_scd2` (78,294 versions of 55,800 merchants) | `scd2.py` |
| Facts | `fact_transactions`, `fact_login_events`, `fact_balance_snapshot` | `fact_builder.py` |
| Wide table and aggregates | `obt_transaction_enriched`, `feat_user_90d`, `opt_merchant_performance` | `obt_builder.py`, `feature_builder.py`, `analytics_builder.py` |

Write layout: `fact_transactions` 128 tasks, the other two facts 48, and `obt_transaction_enriched` 160.

### 2.5 DP3 — Historical feature engineering

| | |
|---|---|
| Input | Silver `transactions` and `devices`, and the Gold dimensions for the integrity rules (campaign: the runs named in the DP2 handoff) |
| Code | [`gold/historical_feature_pipeline.py`](../../data_platform/processing/spark/gold/historical_feature_pipeline.py) and [`gold/features/`](../../data_platform/processing/spark/gold/features/) (user, account, device and merchant builders) |
| Output | 4 tables, one row per entity per event: `feat_user_behavior` and `feat_account_behavior` (18,599,553 rows each in the campaign), `feat_device_behavior` (18,599,560), `feat_merchant_behavior` (7,439,478; payments only) |
| Write layout | 64 tasks per table |

Each row holds windowed aggregates (counts, sums, failure rates over 5 minutes to 30 days) of the entity's **earlier** events, plus `event_timestamp` (the event time) and `created` (the materialisation time).

**Point-in-time correctness.** A feature computed from events at or after its own `event_timestamp` would leak the future into model training. Every window therefore ends 1 µs before the current event ([`features/temporal.py`](../../data_platform/processing/spark/gold/features/temporal.py)):

```python
def historical_window(entity_column: str, seconds: int):
    """Return an exclusive point-in-time window: [T-seconds, T)."""
    return (Window.partitionBy(entity_column).orderBy(F.col("_event_micros"))
            .rangeBetween(-seconds * MICROSECONDS_PER_SECOND, -1))
```

![DP3 window plan](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/18_dp3_baseline_physical_plan_historical_window.png)

*SQL plan of an account-feature write (DP3 Baseline, from the owner's capture label). The window is `RangeFrame(-300000000, -1)` over `_event_micros`: 5 minutes ending 1 µs before the event. Below it are `Deduplicate [account_id, event_timestamp]` and `Repartition 64`.*

### 2.6 Data skew: what the implementation does

The synthetic data is skewed by design: payment traffic concentrates on a few merchants and on peak hours. The implementation handles skew with three mechanisms:

| Mechanism | Where | Effect on skew |
|---|---|---|
| AQE in the Optimised profile | `spark_profiles.py` | Re-plans each shuffle from measured sizes: coalesces small partitions and converts joins to broadcast when one side turns out small |
| Broadcast threshold 192 MB (both profiles) | resource contract | A join side estimated below 192 MB is broadcast instead of shuffled, so a skewed key on the large side does not need a shuffle join. The final campaign plans contain 3 (Baseline) and 8 (Optimised) broadcast joins in Gold; the event log does not show which tables |
| Fixed write layout | `write_layout.py` | Bounds output file count and size per table; this is not a skew remedy (§6.1.6) |

AQE skew-join handling is off in both profiles. It only splits oversized *join* partitions, and the measured skew is in write repartitions (§6.1.6), where it would not apply. The incremental stages rewrite only affected date partitions (§3.4), so their writes are much smaller than a full rebuild.

## 3. Incremental processing

### 3.1 Progress tracking

Every successful stage appends one row to the Delta table `_control/progress` under the lakehouse root ([`record_progress`](../../data_platform/processing/spark/lakehouse/delta_io.py#L278)):

| Column | Content |
|---|---|
| `stage`, `run_id`, `mode` | e.g. `dp2`, `lh-dp2-inc-20261206-f0`, `incremental` |
| `dataset_version`, `git_sha` | `rehearsal-5gb-v1`, the code label of the batch |
| `source_versions` | The Delta version of every input table the stage consumed |
| `output_versions` | The Delta version of every table the stage owns after it ran |
| `completed_at`, `details` | Completion time and the stage result (row counts, affected dates, `tail_start`, `skipped`) |

The next run of a stage reads its latest row ([`read_progress`](../../data_platform/processing/spark/lakehouse/delta_io.py#L256)) and processes only versions after the recorded ones. Progress is written **after** the stage's writes and gates. A stage that fails therefore records nothing, and its next run starts again from the last validated versions.

### 3.2 Change detection

[`changes_since`](../../data_platform/processing/spark/lakehouse/delta_io.py#L178) returns the rows committed after a recorded version:

- **Bronze, Silver and Gold tables** have Change Data Feed enabled. They are read with `readChangeFeed` between the recorded and the current version.
- **The CDC landing table has no CDF** (protocol (1,2), written by the Flink connector). For it, [`appended_since`](../../data_platform/processing/spark/lakehouse/delta_io.py#L209) compares the data files present at the two versions and reads only the added files. If any file was removed in between, the table was not append-only and the stage stops.

The module docstring of `stages.py` says change detection is "Delta Change Data Feed"; the landing table is the one exception, handled by `appended_since`.

### 3.3 DP1: append each landing commit once

For every landing table that has new commits, [`dp1_incremental`](../../data_platform/processing/spark/lakehouse/stages.py#L245):

1. reads the appended rows and requires them all to be inserts;
2. requires the landing columns to match Bronze;
3. keeps each change `(transaction_id, _cdc_version)` once ([`_new_cdc_changes`](../../data_platform/processing/spark/lakehouse/stages.py#L309)): a Kafka redelivery inside the batch or a change Bronze already holds is skipped and counted as `cdc_duplicates_skipped`, and two different row images with the same identity stop the stage;
4. stamps `_ingested_at` and [appends](../../data_platform/processing/spark/lakehouse/stages.py#L299) with `txnAppId = ewallet-dp1:<table>` and `txnVersion = landing version`. If the same landing version is offered again, Delta ignores the write.

If nothing new arrived on any landing table, the stage result is `skipped`.

### 3.4 DP2: merge changed rows, rebuild affected dates and entities

[`dp2_silver`](../../data_platform/processing/spark/lakehouse/stages.py#L343) reads the Bronze changes since the recorded versions and MERGEs only those rows into Silver:

- `transactions` from batch loads: the newest `ingested_at` wins ([`update_condition`](../../data_platform/processing/spark/lakehouse/stages.py#L382));
- `transactions` from CDC: the highest LSN wins regardless of `ingested_at`, and CDC deletes remove the transaction and cascade to its fraud label;
- reference tables: upsert on their business keys; `merchant_history`: insert new rows only.

[`dp2_gold`](../../data_platform/processing/spark/lakehouse/stages.py#L439) derives what changed from the Silver Change Data Feed:

| Gold output | Incremental rule |
|---|---|
| `fact_transactions`, `obt_transaction_enriched`, `fact_login_events`, `fact_balance_snapshot` | Replace only the [affected date partitions](../../data_platform/processing/spark/lakehouse/stages.py#L474) (`event_date`, `login_date`, `snapshot_date` of the changed rows) |
| `dim_merchant_scd2` | Recompute only the affected merchants, each from its full history |
| `dim_user`, `dim_account`, `dim_merchant`, `dim_device` | Rebuild only when their Silver input changed |
| `dim_date` | Rebuild when any dated Silver table changed |

The stage result records what it touched, for example `changed_bronze_rows: 3` and `obt: '1 dates'` (Figure W5) or `obt: '9 dates'` (Figure W8). If no Silver table changed, Gold [returns `skipped`](../../data_platform/processing/spark/lakehouse/stages.py#L486) without writing.

### 3.5 DP3: recompute a tail and reconcile it

[`dp3_features`](../../data_platform/processing/spark/lakehouse/stages.py#L698) finds the earliest event time among the changed Silver transactions. That time is `tail_start` ([`plan_feature_recompute`](../../data_platform/processing/spark/lakehouse/windows.py#L69)):

- Every feature row with `event_timestamp >= tail_start` is recomputed from Silver, starting one maximum window (30 days) earlier, so the windows of the tail rows see their full history.
- The recomputed tail is **reconciled** into the feature tables: a MERGE on (entity, `event_timestamp`) plus exact deletes of keys that vanished. Rows that another writer (the streaming feature writer) added for keys the batch does not know are preserved.
- A device dimension change rebuilds `feat_device_behavior` in full.
- If `tail_start` is more than `max_lateness_days` (default 45) before the latest event, the stage stops unless `allow_backfill` is set. A rebuild that old is a full run, not an increment.
- If neither transactions nor devices changed, the result is `skipped` with the reason `no transaction or device changes`.

### 3.6 No-op, replay and idempotency

| Situation | Mechanism | What happens |
|---|---|---|
| A stage runs with nothing new | `changes_since` returns nothing | DP1 and DP2 report `skipped`; DP3 reports the reason. No table is written; progress records the unchanged versions |
| The same landing batch is written again | [`landing.write_batch`](../../data_platform/processing/spark/lakehouse/landing.py#L204) uses `txnAppId = ewallet-landing:<table>:<batch_id>` | Delta ignores the second write: the landing table gets no new version |
| DP1 re-reads a landing version already in Bronze | `txnAppId = ewallet-dp1:<table>` plus the `(transaction_id, _cdc_version)` check | No new Bronze version |
| A stage crashes after its writes but before progress | Progress is recorded last; Silver and features use MERGE, Gold replaces whole partitions | The re-run recomputes the same changes and converges on the same state |
| Two stages on one root at once | The lock file in `lakehouse_task.py` (executed runs only) | The second fails immediately |

**What a failed gate leaves behind.** The gates run after the writes they check. A failed stage therefore can leave a new table version behind, even though it records no progress. This happened on the canonical root: `lh-dp2-inc-20261205-p1b` merged two CDC transactions into Silver (Silver `transactions` v1), then failed its label-coverage gate. The next DP2 run, `lh-dp2-inc-20261206-f0`, started from the last recorded progress, merged the same changes again and passed (§6.4). Downstream stages never read the unvalidated version, because they consume versions recorded in progress, not the latest one.

### 3.7 Full mode and rebuilds

`mode=full` is the initial load or an approved rebuild. It refuses to replace existing tables unless `overwrite_existing` is set. The canonical root was loaded once in full by A2 (§6.2). A full rebuild of a copy of the root is also the reference for independent parity (§5.3).

## 4. Orchestration

### 4.1 `lakehouse_incremental`: the operational DAG

[`dags/lakehouse_incremental.py`](../../data_platform/orchestration/airflow/dags/lakehouse_incremental.py) has three tasks, `dp1 >> dp2 >> dp3`. Each is a `BashOperator` that runs `python -m ops.gcp.lakehouse_task` for one stage. The stage's gates run inside its batch, so a failing gate fails the task and the next stage does not start.

```mermaid
flowchart LR
    T["Manual trigger<br/>(params, dry run by default)"] --> D1["dp1<br/>lakehouse_task --stage dp1"]
    D1 --> D2["dp2<br/>lakehouse_task --stage dp2"]
    D2 --> D3["dp3<br/>lakehouse_task --stage dp3"]
    D3 -.->|outlet| A[["Asset<br/>ewallet://lakehouse/features"]]
```

*Diagram 2. `lakehouse_incremental`. Each task renders, or with `execute=true` submits, one Dataproc batch.*

| Setting | Value |
|---|---|
| Trigger | Manual only: [`schedule=None`](../../data_platform/orchestration/airflow/dags/lakehouse_incremental.py#L124), `catchup=False` |
| Concurrency | [`max_active_runs=1`, `max_active_tasks=1`](../../data_platform/orchestration/airflow/dags/lakehouse_incremental.py#L113) |
| Retries | 0: a paid stage never retries automatically, and a failed stage is re-run by an explicit decision |
| Timeouts | dp1 3 h, dp2 6 h, dp3 4 h |
| [Parameters](../../data_platform/orchestration/airflow/dags/lakehouse_incremental.py#L43) | `mode` (`incremental`/`full`), `target` (`dataproc`/`local`), **`execute` (default `false`)**, `lakehouse_root`, `dataset_version`, `git_sha`, `overwrite_existing`, `allow_backfill`, `max_lateness_days`, optional source and Terraform output paths. Each has a type and a regex or enum |
| Parameter passing | As environment variables expanded once by Bash, never as shell text |
| Batch naming | `LH_RUN_ID = lh-<stage>-<run_after as YYYYMMDDtHHMMSS>`; the Airflow run ID is passed as `--airflow-run-id` |
| Output | DP3 publishes the Asset `ewallet://lakehouse/features` for downstream consumers |

**Dry-run contract.** With `execute=false` each task:

1. reads the Terraform outputs (`terraform output -json`, or the JSON file given as a parameter), which is read-only;
2. renders the full `gcloud dataproc batches submit pyspark …` command with the stage, mode, root, run ID and dataset version;
3. prints `DRY RUN — no Dataproc batch was submitted and nothing was written` and the command, then exits 0.

It takes no lock, builds no package and calls no Dataproc API. A dry run therefore checks parameters, templates, the task chain and the rendered command, and nothing beyond them.

**Airflow 3 manual runs.** A manually triggered DagRun in Airflow 3 has no logical date, so the template variable `ts_nodash` is undefined. The first dry run failed at template rendering for that reason (§6.7). The run ID template now uses `dag_run.run_after`, which every DagRun has ([L71](../../data_platform/orchestration/airflow/dags/lakehouse_incremental.py#L71)), and keeps the same naming. The regression test `test_manual_run_without_logical_date_renders_and_dry_runs_every_stage` ([`tests/unit/test_lakehouse_orchestration.py`](../../tests/unit/test_lakehouse_orchestration.py)) builds a manual DagRun context with `logical_date=None`, renders all three tasks and runs the rendered Bash command with fake Terraform outputs. It fails on the previous template and passes on the current one.

**Not configured.** The DAG docstring describes an optional daily schedule. No schedule is configured, no scheduled run has happened, and no canonical stage has yet been executed through Airflow: every executed canonical batch in §6 was submitted from the CLI with the same `lakehouse_task.py`.

### 4.2 Campaign DAGs

```mermaid
flowchart LR
    subgraph DP1 [dp1_source_to_bronze]
      p1[preflight] --> b1[bronze] --> f1[publish dp1_handoff]
    end
    subgraph DP2 [dp2_bronze_to_curated]
      p2[verify dp1_handoff] --> s2[silver] --> g2[gold] --> f2[publish dp2_handoff]
    end
    subgraph DP3 [dp3_historical_features]
      p3[verify dp2_handoff] --> x3[features] --> f3[publish dp3_completion<br/>+ campaign_manifest]
    end
    f1 -. handoff .-> p2
    f2 -. handoff .-> p3
```

*Diagram 3. Campaign control flow. Each stage group (`bronze`, `silver`, `gold`, `features`) has the same four tasks: `wait_quota` → `submit_transformation` → `physical_validation` → `semantic_validation`. The DAGs are separate and are linked only by the handoff manifests.*

| DAG | File | Task groups | Publishes |
|---|---|---|---|
| `dp1_source_to_bronze` | [`dags/dp1_source_to_bronze.py`](../../data_platform/orchestration/airflow/dags/dp1_source_to_bronze.py) | preflight → bronze → finalize | `dp1_handoff.json` |
| `dp2_bronze_to_curated` | [`dags/dp2_bronze_to_curated.py`](../../data_platform/orchestration/airflow/dags/dp2_bronze_to_curated.py) | preflight → silver → gold → finalize | `dp2_handoff.json` |
| `dp3_historical_features` | [`dags/dp3_historical_features.py`](../../data_platform/orchestration/airflow/dags/dp3_historical_features.py) | preflight → features → finalize | `dp3_completion.json`, `campaign_manifest.json` |

All three are built by [`edai1_pipeline.py`](../../data_platform/orchestration/airflow/edai1_pipeline.py). Each task is a `BashOperator` that runs one action of [`ops/gcp/campaign_task.py`](../../ops/gcp/campaign_task.py). Parameters reach it through environment variables, never through shell text. Every DAG is manual (`schedule=None`), with `catchup=False`, `max_active_runs=1` and `max_active_tasks=1`. Dependencies are strictly linear.

**Tasks.**

| Task | Stage | Retries | Timeout | What it does |
|---|---|---:|---|---|
| `preflight.verify_identity_and_absence` | validate | 0 | 30 min | Checks every parameter, including the pipeline-bound approval token, and that none of this run's batches, outputs or manifests exist |
| `preflight.verify_source_dataset` (DP1) | validate | 2 | 30 min | Re-reads the Source manifest; checks its SHA-256 and the object listing |
| `preflight.verify_dp1_handoff` / `verify_dp2_handoff` | validate | 2 | 30 min | Reads the upstream handoff, compares its identity with this run and re-checks the validation reports it names |
| `preflight.verify_bronze_inputs` / `verify_silver_gold_inputs` | validate | 2 | 30 min | Checks the exact upstream Delta table set |
| `<stage>.wait_quota` | ingest | 0 | 20 min | Waits until regional CPU quota allows the 28 vCPU a batch starts with |
| `<stage>.submit_transformation` | ingest | 0 | 10 h | Submits the Dataproc batch, named by its run ID; records the Spark application and event log |
| `<stage>.physical_validation` | validate | 2 | 30 min | Checks the exact expected Delta table set at the run's output prefix |
| `<stage>.semantic_validation` | validate | 0 | 8 h | Runs the validator batch `v<try>-<run>`; fails unless its JSON report says `PASS` |
| `finalize.publish_*` | publish | 2 | 30 min | Writes the handoff once; a retry can only find identical content |

**Handoffs.** Each handoff (`gs://<bucket>/lakehouse/campaigns/<benchmark>/<profile>/…`) records:

- the dataset, Source SHA-256, Git SHA, profile and run IDs;
- the producing DAG and DagRun;
- each stage's validation status and report URI;
- the SHA-256 of the upstream handoff.

DP2 and DP3 refuse to start unless the upstream handoff exists and matches. `campaign_manifest.json` records the SHA-256 of each handoff, and `dp3_completion.json` records the manifest's. `scripts/edai1/verify_handoffs.sh` re-checks the chain read-only. It returned PASS for all three handoffs of both profiles, and all six recorded hashes match the published objects (`evidence/manifests/`).

**Retries, failures and idempotency.**

- **Paid work never retries automatically.** The transformation and validator batches have `retries=0`. Read-only checks and the write-once publication retry twice, one minute apart.
- **Outputs are immutable.** Every run writes under its own run ID, and preflight refuses an existing output or batch. A failed transformation is therefore never re-run over its output: a new benchmark starts from DP1.
- **A validator retry is a new attempt.** Clearing `semantic_validation` gives batch `v2-…` and report `…-a2.json`. No report is overwritten.
- **A failed validation blocks the hand-over.** The handoff is published only after `PASS`, so a downstream DAG cannot read unvalidated data.

**Parameters, connections and configuration.**

| Mechanism | Use |
|---|---|
| DAG `Param`s | Dataset, benchmark, profile, Git SHA, Source SHA, run IDs, project, region, bucket, Dataproc TTL and the approval token; each is validated by a regex or enum, and the defaults never execute |
| Approval token | `EXECUTE-PAID-DATAPROC:<DP1\|DP2\|DP3>:<benchmark>:<profile>:<dataset>:<sha12>`, which binds a DagRun to one pipeline and one run |
| Airflow Connections and Variables | Not used, in either mode. Google credentials come from the worker's identity, and non-secret configuration is passed as validated parameters. No secret is stored in DAG code or parameters |
| Operator scripts | `scripts/edai1/{prepare_campaign,run_dp1,run_dp2,run_dp3,status_campaign,verify_handoffs}.sh` ([runbook](../runbooks/edai1/cloud/edai1_campaign_runbook.md)) |

## 5. Validation

### 5.1 Rule set (260 rules)

The campaign runs these rules as separate validator batches. The stable lakehouse runs the same rules inside the stage batches (§5.2).

**Bronze (54 rules).**

| Check | Observed in the campaign (both profiles) |
|---|---|
| Source integrity: preflight re-reads the manifest, its SHA-256 and the shard listing before any paid job | 186 shards, SHA-256 `ac2dfb0e…` |
| All 9 tables: Delta readable, required columns, compatible types, full scan, non-empty | 45 PASS |
| Fraud labels: domain {0,1}; `fraud_type` present only when label = 1; unique `transaction_id` | 0 violations |
| Labels against transactions: every label has a transaction, and every distinct transaction has a label | 18,600,000 labels = 18,600,000 distinct transactions |
| Schema evolution: `transactions.channel_schema` (`channel` exists and is a string) | PASS |

Report: `evidence/validation_reports/<profile>-bronze.json`.

![DP1 Bronze validation](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/07_dp1_baseline_semantic_validation_pass.png)

*Task log of `bronze.semantic_validation` (Baseline):*

- *the fraud-label relationship rules;*
- *the report URI;*
- *`Validation summary: 54 PASS | 0 FAIL`;*
- *validator batch `v1-20261110225456-baseline-bronze-r261110225456`.*

*The red cells in the left grid are earlier DagRuns and DAG versions, not this run.*

**Silver (60 rules) and Gold (93 rules).**

| Check | How | Observed in the campaign (both profiles) |
|---|---|---|
| Silver keys and domains | Duplicate keys, NOT NULL, the domain rules of §2.4, `merchant_id` required for payments and `counterparty_account_id` for transfers; `channel_not_null`, `valid_channel` | 0 violations |
| Silver referential integrity | 11 orphan-key checks: transactions → users, accounts, devices and merchants; balances → accounts; logins → users and devices; labels → transactions | 0 orphans |
| Merchant history | Schema; unique `snapshot_id` and (`merchant_id`, `snapshot_ts`); synthetic provenance; latest snapshot equals `merchants` | PASS; 334,800 history rows |
| Gold keys | Non-empty, required columns, unique primary key, for all 12 tables | PASS |
| Silver-to-Gold completeness | Each dimension and fact against its Silver source; facts against the OBT | Equal, e.g. 18,600,000 = `fact_transactions` = `obt_transaction_enriched` |
| Gold referential integrity | 15 fact→dimension and aggregate→dimension checks, including `date_key → dim_date` | 0 orphans |
| SCD Type 2 | 13 rules, listed below | 0 violations |
| `feat_user_90d.created` | One value per table, equal to the clock recorded in the Delta commit | PASS |

The 13 SCD Type 2 rules check:

- `valid_to_ts > valid_from_ts`;
- `is_current` exactly when `valid_to_ts IS NULL`;
- one current version per merchant;
- contiguous, non-overlapping intervals;
- no redundant versions;
- the current version equals `dim_merchant`;
- every transaction with a merchant resolves to exactly one version.

![Silver validation](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/08_dp2_silver_baseline_semantic_validation_pass.png)

*`silver.semantic_validation` of `ab-20261110225456-baseline-dp2`. It shows the orphan-key rules (`actual=0`), the label population (`labels=18600000, transactions=18600000`), the merchant-history rules and `Silver Data Quality validation PASSED`, from batch `v1-20261110225456-baseline-silver-r261110225457`.*

![Gold validation](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/09_dp2_gold_optimized_semantic_validation_pass.png)

*`gold.semantic_validation` of `ab-20261110225456-optimized-dp2`. It shows the 13 `dim_merchant_scd2` rules and `Validation summary: 93 PASS | 0 FAIL`, from batch `v1-20261110225456-optimized-gold-r261110225458`.*

**Features (53 rules).**

| Check | How | Observed in the campaign (both profiles) |
|---|---|---|
| Grain and completeness | Unique (entity, `event_timestamp`); one row per Silver transaction per entity | Each table equals its Silver population (§2.5) |
| Value sanity | Non-negative metrics; rates within [0, 1]; smaller windows never exceed larger ones | 0 violations |
| `event_timestamp` and `created` | Both typed `timestamp` and not null; one `created` per table, equal to the recorded clock and shared by all 4 tables | PASS |
| Point-in-time correctness | For a 1/1000 sample of entities, the 1-hour count is recomputed from Silver over [T − 3600 s, T) and compared | 0 mismatches over 18,217 / 18,873 / 18,048 / 10,376 sampled rows (user / account / device / merchant) |
| Referential integrity | Each entity exists in its dimension | 0 orphans |

![DP3 validation](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/10_dp3_optimized_semantic_validation_pass.png)

*`features.semantic_validation` of `ab-20261110225456-optimized-dp3`. It shows the `created` and timestamp rules, `dp3_features.created_shared_by_run`, the four `pit_*_matches_recomputation` rules and `53 PASS | 0 FAIL`, from batch `v1-20261110225456-optimized-feat-r261110225459`.*

### 5.2 In-batch gates of the stable lakehouse

In the stable lakehouse, each stage runs its gates inside its own batch ([`gates.py`](../../data_platform/processing/spark/lakehouse/gates.py)). A failed gate raises `GateError`, which fails the batch, the Airflow task and the chain, and progress is not recorded. Each gate result is logged as `[gate <name>] PASS|FAIL <rule> actual=… expected=…` (Figures W5, W6, W8).

| Gate | Full run | Incremental run |
|---|---|---|
| `dp2-silver-*` | Per-table rules on all Silver tables, then the cross-table rules on the persisted tables | Per-table rules on the touched tables only, then the same cross-table rules |
| `dp2-gold-*` | All Gold rules, including SCD2 | The rules of the rewritten tables, plus `fact_transactions.affected_dates_unique_transaction_id` and `fact_transactions.affected_dates_match_silver` ([`date_partition_integrity`](../../data_platform/processing/spark/lakehouse/gates.py#L96)): the rewritten partitions hold exactly the Silver keys of those dates |
| `dp3-*` | The 53 feature rules | 12 of the 53, plus 20 tail-reconciliation rules ([`feature_results_incremental`](../../data_platform/processing/spark/lakehouse/gates.py#L141)): reconciled keys unique and present, reconciled values match the recomputation, vanished keys removed, `created_not_after_run`, and the four PIT recomputations |

The number of gates in an incremental run therefore depends on which tables changed: DP2 ran 128 gates on the canonical root (§6.4), 113 in A3 and 135 in the second A3 cycle (§6.5). The DATA-R1 acceptance checked coverage against the 260 rules of §5.1. Every rule ran on GCP at least once, but only as the union of the full and incremental paths: one incremental run does not execute all 53 feature rules or the per-table rules of unchanged Silver dimensions.

**Labels for live CDC transactions.** A live transaction arrives through CDC before its ground-truth fraud label. In an incremental run, label coverage is therefore checked only for non-live transactions (`fraud_labels.non_live_transaction_coverage`). Live transactions without a label are counted and reported, not failed (`fraud_labels.unlabelled_live_transactions`, [`validate_silver.py`](../../data_platform/quality/validate_silver.py#L734); the live IDs are passed from [`stages.py`](../../data_platform/processing/spark/lakehouse/stages.py#L425)). Before this rule existed, the first canonical DP2 run failed on exactly this case (§6.3).

### 5.3 Independent parity (A4)

Gates check one root against its own inputs. A4 checks that the incremental path produces the same result as a full rebuild. [`compare.py`](../../data_platform/processing/spark/lakehouse/compare.py) compares two roots table by table:

- all Silver, Gold and feature tables, with the same set of tables required on both sides;
- an exact multiset comparison of each table (doubles rounded to 6 decimals);
- the SCD2 invariants and the PIT sample on both roots.

For A4 the left root was the A3 clone after its increments (§6.5) and the right root a full rebuild from the same inputs (`lakehouse-v2-a4-reference-acceptance-ir20261204`). The result is in §6.6.

## 6. Experimental evidence

| § | Run | Root | Mode | What it shows |
|---|---|---|---|---|
| 6.1 | Campaign `ab-20261110225456` (2026-11-10/11) | Run-scoped | Full, Baseline vs Optimised | Spark profiles; Airflow campaign DAGs; semantic equivalence |
| 6.2 | A2 (2026-12-04) | `lakehouse-v2` | Full | The canonical root's initial load |
| 6.3 | P1 round 1 (2026-12-05) | `lakehouse-v2` | CDC landing + incremental DP1 | CDC changes reach Bronze through the landing table |
| 6.4 | P1 final `f0` (2026-12-05) | `lakehouse-v2` | Incremental DP1 → DP2 → DP3 | The canonical incremental chain on real CDC changes |
| 6.5 | A3 (2026-12-04) | Shallow clone `lakehouse-v2-a3-acceptance-ir20261204` | Incremental, no-op, replay | Affected dates and entities at scale; no-op; replay |
| 6.6 | A4 (2026-12-04) | A3 clone vs full reference | Parity | Incremental equals full, within float summation order |
| 6.7 | D-02 (2026-12-08) | `lakehouse-v2`, dry run | Airflow `lakehouse_incremental` | The DAG renders all three stages; nothing submitted |

### 6.1 Spark Baseline and Optimised campaign

#### 6.1.1 Setup

| Item | Value |
|---|---|
| Benchmark | `ab-20261110225456` |
| Code | Git `aae22b08eee20fa055c4aefc8d23c14cc3ae5f8c`, pinned before the first run and recorded on every batch |
| Platform | Dataproc Serverless runtime 2.2.90 |
| Orchestration | Airflow 3 (local scheduler), three campaign DAGs, six DagRuns |

The experiment has two goals:

1. Prove the pipeline is correct and traceable end to end on Dataproc: every stage validated, every hand-over verified.
2. Measure how the Optimised Spark profile changes execution compared with the Baseline on the same immutable input.

It is **one trial per profile**, so it describes behaviour. It does not rank configurations (§6.1.8).

Both profiles run the same code on the same Source. Each is a separate set of three DagRuns: `ab-20261110225456-baseline-dp{1,2,3}` and `…-optimized-dp{1,2,3}`. The profile only changes Spark SQL settings. The resources are identical: 4-core driver and executors, 9,600 MB heap plus 3,840 MB overhead, dynamic allocation 2 / 6 / 7 (min / initial / max) executors, and a 192 MB broadcast threshold.

Profiles are defined in [`data_platform/config/spark_profiles.py`](../../data_platform/config/spark_profiles.py) and applied both to the Dataproc batch properties and to the SparkSession ([`common/spark_session.py`](../../data_platform/processing/spark/common/spark_session.py)).

| Pipeline | Baseline | Optimised |
|---|---|---|
| DP1 Bronze | AQE off, 200 shuffle partitions | AQE on, 200 partitions, `dynamicAllocation.profile=performance` |
| DP2 Silver | AQE off, 200 | AQE on, 200, coalescing on, `parallelismFirst=false`, advisory 64 MiB |
| DP2 Gold | AQE off, 200 | AQE on, 400 (coalescing at Spark default: on) |
| DP3 features | AQE off, 200 | AQE on, 200, coalescing on, `parallelismFirst=false`, advisory 64 MiB |

These are the properties the batches actually received (`evidence/dataproc_usage.json`). AQE skew-join handling is off everywhere. The validators use one fixed session (AQE on) in both campaigns, which makes them a control for run-to-run variation (§6.1.7). Silver Environment captures of both profiles ([13](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/13_dp2_silver_baseline_spark_environment_01.png), [14](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/14_dp2_silver_optimized_environment_01.png)) confirm the Silver settings: AQE `false` against `true`, and advisory size 67108864.

#### 6.1.2 DP1

![DP1 Baseline DagRun](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/01_dp1_baseline_airflow_success.png)

*DagRun `ab-20261110225456-baseline-dp1`: preflight (2 tasks) → `bronze` (wait_quota → submit_transformation → physical_validation → semantic_validation) → finalize. All Success, 00:09:23 (563.9 s in the Airflow metadata). The Optimised run, `…-optimized-dp1`, took 00:11:33 ([screenshot 02](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/02_dp1_optimized_airflow_success.png)).*

![DP1 Optimised environment](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/12_dp1_optimized_spark_environment_01.png)

*Spark Environment of the Optimised Bronze application `app-20261111071153068-0019` (its `spark.app.id` is visible): `spark.sql.adaptive.enabled=true`, 200 shuffle partitions. This shows the profile was actually applied. In the Baseline application the same key is `false`.*

The DP1 Baseline Stages view ([screenshot 11](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/11_dp1_baseline_spark_stages_overview.png), captured while the job was running) shows `Listing leaf files and directories for 186 paths`: the 186 Source shards.

| DP1 | Baseline | Optimised | Change |
|---|---:|---:|---:|
| Spark application runtime | 165.1 s | 213.8 s | +29.5 % |
| Tasks | 3,751 | 3,202 | −14.6 % |
| Shuffle read = write | 1.39 GB | 1.39 GB | 0 |
| Executor run time | 1,794 s | 1,867 s | +4.1 % |

**Explanation.** DP1 has almost no shuffle, so AQE has little to re-plan: only 3 coalesced shuffle reads. The executor work barely changed (+4.1 %). The higher runtime is within the variation of the control (§6.1.7).

#### 6.1.3 DP2

![Gold Optimised environment](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/15_dp2_gold_optimized_spark_environment_aqe_shuffle.png)

*Spark Environment of the Gold Optimised application `app-20261111080642050-0186` (its `spark.app.id` is visible): AQE on with 400 shuffle partitions, the only two settings that differ from the Baseline.*

![DP2 Baseline DagRun](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/03_dp2_baseline_airflow_success.png)

*DagRun `ab-20261110225456-baseline-dp2`: preflight (3 tasks) → `silver` (4) → `gold` (4) → finalize. All Success, 00:28:28 (1,708.9 s). The Optimised run took 00:32:11 ([screenshot 04](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/04_dp2_optimized_airflow_dag_success.png)).*

| DP2 | Silver Baseline | Silver Optimised | Gold Baseline | Gold Optimised |
|---|---:|---:|---:|---:|
| Spark application runtime | 197.9 s | 292.3 s (+47.7 %) | 314.9 s | 335.8 s (+6.7 %) |
| Tasks | 5,631 | 2,933 (−47.9 %) | 5,136 | 2,923 (−43.1 %) |
| Shuffle read = write | 19.08 GB | 19.06 GB | 24.44 GB | **19.42 GB (−20.5 %)** |
| Executor run time | 2,536 s | 3,426 s (+35.1 %) | 4,229 s | **4,036 s (−4.6 %)** |
| Broadcast / sort-merge joins in final plans | 0 / 0 | 0 / 0 | 3 / 4 | 8 / 6 |

![Gold stage 173](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/21_dp2_gold_optimized_stage_173_shuffle_read.png)

*Gold Optimised application `app-20261111080642050-0186`, stage 173. This is the 160-task repartition of `obt_transaction_enriched` by `event_date` before its Delta write. Median task 4.41 s, maximum 27.25 s, matching the event log (4,436.5 and 27,253 ms). The Baseline equivalent, stage 125, has median 4.3 s and maximum 20.1 s. The plan of a 128-task Gold write is [screenshot 17](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/17_dp2_gold_baseline_physical_plan_fact_transactions.png).*

**Explanation.**

- **Gold is the one stage where AQE reduced work.** With measured sizes, AQE broadcast 5 more join sides, which cut shuffle by 20.5 % and executor time by 4.6 %. The application was still 6.7 % slower, which is within the control's variation (§6.1.7).
- **Silver is the one stage slower by more than its control.** Its runtime rose 47.7 % against 9.3 % for the Silver validator. Two deterministic causes are visible in the event log:
  - coalescing reduced 5 large shuffle stages to 12–16 tasks on 24 cores;
  - under AQE, the cached transactions frame is built by a separate job and read back (§6.1.5).

#### 6.1.4 DP3

![DP3 Optimised DagRun](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/06_dp3_optimized_airflow_success.png)

*DagRun `ab-20261110225456-optimized-dp3`: preflight (3 tasks) → `features` (4) → finalize, all Success, 00:13:51 (831.2 s).*

*In the Baseline capture ([screenshot 05](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/05_dp3_baseline_airflow_success.png), 00:10:36), the run header shows Success but the task list still shows `publish_dp3_completion` as Running. That is a UI refresh lag: the metadata records `success`, try 1.*

| DP3 | Baseline | Optimised | Change |
|---|---:|---:|---:|
| Spark application runtime | 160.2 s | 196.7 s | +22.8 % |
| Tasks | 1,391 | 695 | −50.0 % |
| Shuffle read = write | 7.90 GB | 8.05 GB | +1.8 % |
| Executor run time | 1,895 s | 2,253 s | +18.9 % |

![DP3 Baseline stage 8](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/19_dp3_baseline_stage08_shuffle_read_write.png)

*Baseline application `app-20261111000612449-0263`, stage 8, the largest windowed shuffle: 200 tasks, median 1.09 s, median shuffle read 1.38 MiB. These are many small partitions.*

![DP3 Optimised stage 13](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/20_dp3_optimized_stage13_metrics.png)

*The same shuffle in the Optimised application `app-20261111084230605-0566`, stage 13: AQE merged it into 23 tasks of about 10–12 MiB, median 14.87 s. Stage wall time was about the same (19.3 s against 18.5 s). Fewer tasks removed overhead, but 23 tasks leave cores idle.*

**Explanation.** With an advisory size of 64 MiB and `parallelismFirst=false`, AQE honours the partition size even when that leaves fewer tasks than cores. At 5 GB, 4 of DP3's 8 large shuffle stages (over 256 MiB) ran with 9–23 tasks on 24 cores. The validator control also slowed by 53.8 % in the same window, so DP3's +22.8 % runtime cannot be attributed to the profile.

**The six DagRuns.**

| DagRun | State | Duration (metadata) | Screenshot |
|---|---|---:|---|
| `ab-20261110225456-baseline-dp1` | success | 563.9 s | [01](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/01_dp1_baseline_airflow_success.png) |
| `ab-20261110225456-baseline-dp2` | success | 1,708.9 s | [03](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/03_dp2_baseline_airflow_success.png) |
| `ab-20261110225456-baseline-dp3` | success | 636.4 s | [05](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/05_dp3_baseline_airflow_success.png) |
| `ab-20261110225456-optimized-dp1` | success | 693.4 s | [02](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/02_dp1_optimized_airflow_success.png) |
| `ab-20261110225456-optimized-dp2` | success | 1,931.7 s | [04](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/04_dp2_optimized_airflow_dag_success.png) |
| `ab-20261110225456-optimized-dp3` | success | 831.2 s | [06](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/06_dp3_optimized_airflow_success.png) |

All 54 task instances (7 + 12 + 8 per profile) succeeded on try 1 (`evidence/airflow_dagruns.json`).

#### 6.1.5 Durations, summary and what AQE changed

Four kinds of duration are measured separately and never added together:

| Duration | Covers | Source |
|---|---|---|
| Airflow DagRun | Preflight, quota waits, the transformation and validator batches, and publication | Airflow metadata |
| Dataproc batch | Batch creation to final state, including provisioning | `gcloud dataproc batches describe` |
| Spark application runtime | Application start to end; the basis for comparisons | Event log (`spark_stage_report.py`) |
| Stage and task metrics | Work inside the application | Event log |

| Pipeline | DagRun B → O | Batch B → O | Spark app B → O | Change | DCU-hours B → O |
|---|---:|---:|---:|---:|---:|
| DP1 Bronze | 563.9 → 693.4 s | 245.5 → 317.1 s | 165.1 → 213.8 s | +29.5 % | 1.390 → 1.849 |
| DP2 Silver | 1,708.9 → 1,931.7 s (DP2 total) | 260.1 → 389.8 s | 197.9 → 292.3 s | +47.7 % | 1.626 → 2.180 |
| DP2 Gold | (same DagRun) | 389.2 → 432.0 s | 314.9 → 335.8 s | +6.7 % | 2.483 → 2.533 |
| DP3 features | 636.4 → 831.2 s | 240.4 → 295.5 s | 160.2 → 196.7 s | +22.8 % | 1.418 → 1.680 |

- **Resources.** Transformation DCU-hours, Dataproc's approximate usage rather than billed cost, rose from 6.917 to 8.242 (+19.2 %).
- **No spill and no failures.** All 16 applications had 0 spill, 0 failed tasks and no executor removed.
- **Executor utilisation** (busy over allocated core time) was 0.39–0.55 in every transformation.
- **Per-application detail:** `evidence/stage_reports/` and `evidence/stage_comparisons/`.

| Pipeline | Coalesced shuffle reads | Broadcast joins B → O | Spark jobs B → O | Effect |
|---|---:|---:|---:|---|
| DP1 | 3 | 0 → 0 | 64 → 89 | Little to re-plan |
| Silver | 15 | 0 → 0 | 64 → 119 | Tasks −48 %; some stages below the core count |
| Gold | 14 | 3 → 8 | 68 → 116 | Shuffle −20.5 %, executor time −4.6 % |
| DP3 | 4 | 1 → 2 | 14 → 26 | Tasks −50 %; 4 stages below the core count |

**Cache re-reads.** Silver, Gold and DP3 each cache one large frame. Under AQE the cache is materialised by its own job, and the next stage reads it back, which adds 3.7–3.8 GB of cache reads per pipeline (2.5 GB in DP3). The Spark "input bytes" metric counts those reads, so it rose 16–31 %. GCS reads did not grow. This was checked per SQL execution (`derived_metrics.json`, `tools/derive_metrics.py`).

#### 6.1.6 Skew observed

The remaining skew is in the **write layout**, in both profiles. Each date-partitioned table is repartitioned by `event_date` into a fixed number of tasks (128 or 160). The data has 151 event dates, so some tasks receive two dates. The slowest task is 4.3–6.7× the median (Silver stage 76; Gold stages 125 and 173).

AQE neither coalesces nor splits a repartition with an explicit count, and skew join only applies to joins. Neither profile therefore changes this skew, and the run shows **no measured improvement of skew over the Baseline**. In DP3, the Baseline had no skew-flagged stage. The Optimised run had one short stage (stage 4, 50 tasks, slowest task 10.4 s). Merchant-window skew at full volume remains unmeasured.

#### 6.1.7 Control: the validators

| Validator (same code and settings in both campaigns) | App runtime B → O | Change |
|---|---:|---:|
| Bronze | 134.1 → 166.1 s | +23.9 % |
| Silver | 314.3 → 343.6 s | +9.3 % |
| core Gold | 332.6 → 353.5 s | +6.3 % |
| features | 183.0 → 281.6 s | +53.8 % |

The Optimised campaign ran 8 hours after the Baseline. Executors also started later: 13.2–15.9 s after application start, against 7.7–12.2 s.

Validators with nothing changed varied by 6–54 %. The transformation runtime differences are of the same size, so they **cannot be attributed to the profiles** from one trial each. What *can* be attributed are the deterministic plan changes in §6.1.5.

#### 6.1.8 Correctness and semantic equivalence

**Per-run validation.** All 260 rules per profile passed (54 + 60 + 93 + 53), with identical observed values in both profiles (`evidence/validation_reports/`).

**Semantic equivalence: `SEMANTIC_EQUIVALENT`.** The read-only comparison batch `c1-20261110225456` (SUCCEEDED 2026-11-11 10:31Z, 7.20 DCU-hours) compared all 34 tables of the two campaigns:

- Silver, Gold and features row by row on logical keys, and Bronze as an exact multiset;
- floats within 1e-12 relative and 1e-9 absolute tolerance;
- excluding only the `created` and `created_timestamp` audit columns.

Every table passed with 0 differences (`evidence/comparison.json`, `evidence/comparison_batch.json`). The Optimised plans therefore changed how the work was done, not what it produced.

**Conclusion.** The rehearsal shows that DP1–DP3 run end to end on Dataproc under Airflow, validated at every step and traceable from the Source manifest to each output. Both profiles produced semantically equivalent results. The Optimised profile was **not faster** in this trial. AQE reduced Gold's shuffle and halved task counts, but at 5 GB coalescing also left cores idle and caching added extra jobs. Choosing a configuration for larger data needs repeated, interleaved trials at that scale. This run does not settle it (§7).

### 6.2 Canonical full load (A2)

A2 loaded `lakehouse-v2` once in full on 2026-12-04, from the same Source manifest (code `51f47795`, runtime 2.2.91). Bronze `transactions` v0 is this load (Figure W3).

| Batch | Window (UTC) | DCU-h | Gates |
|---|---|---:|---|
| `lh-dp1-full-20261204-a2` | 04:30:17–04:33:20 | 1.398 | — |
| `lh-dp2-full-20261204-a2` | 04:36:06–05:16:36 | 20.137 | `dp2-silver-full` 39/39, `dp2-gold-full` 92/92 |
| `lh-dp3-full-20261204-a2` | 05:20:53–05:34:03 | 6.665 | `dp3-full` 53/53 (PIT 0 mismatches) |

The root holds 28,057,863,335 bytes. These figures come from the A2 acceptance report, which is not reproduced in `w3/`.

### 6.3 CDC landing to DP1 on the canonical root

The P1 streaming campaign wrote two batches of CDC changes into the canonical landing table, and DP1 appended them to Bronze.

| Landing version | Committed (UTC) | Changes | Applied to Bronze by |
|---|---|---|---|
| v0 | 2026-12-05 13:22:03 | Table created by the landing job | — |
| v1 | 2026-12-05 14:10:44 | `71f9e60d…` insert (LSN 26,655,256), `f3d4d514…` insert (LSN 26,655,816) | `lh-dp1-inc-20261205-p1a` → Bronze v1 |
| v2 | 2026-12-05 14:56:38 | `41c95177…` insert (LSN 26,657,176), `71f9e60d…` update to `failed` (LSN 26,658,704) | `lh-dp1-inc-20261206-f0` → Bronze v2 (§6.4) |
| v3–v11 | up to 2026-12-06 19:47:11 | 9 later changes | **Not applied.** No DP1 run has consumed them |

![Figure W1](../evidence/edai1/lakehouse/w3-20261208/D01-04_Logging_Flink_Landing_Commit_v1.png)

*Figure W1. Cloud Logging, Flink session cluster, job `00c8897c…` (the CDC landing job, restored from checkpoint 264 of its previous run). Checkpoints 265 and 266 complete, and the Delta sink logs `Successfully committed transaction (appId='ea15f3ff-c4a2-4126-81e9-a3ab6ab12462', checkpointId='264')` at 2026-12-05 14:10:45Z: landing v1. GKE is asleep, so the Flink UI was not available; the log stands in for it. sha256 `92f650331c78…`.*

![Figure W2](../evidence/edai1/lakehouse/w3-20261208/D01-02_GCS_Landing_DeltaLog.png)

*Figure W2. `lakehouse-v2/bronze/transactions_cdc/_delta_log`, versions 0 to 11 (console times UTC+7). This is the table only the landing job writes. Versions 1 and 2 are the ones DP1 consumed; versions 3–11 are pending. sha256 `a4d9d4ef2a5f…`.*

`lh-dp1-inc-20261205-p1a` (runtime 2.2.92, 3 min 47 s, 1.052 DCU-h) consumed landing v1. Its stage result, logged at 14:23:38Z, reads `source_versions: bronze.transactions_cdc: 1`, `bronze.transactions.appended_rows: 2`, `cdc_duplicates_skipped: 0` and `output_versions: bronze.transactions: 1`. The other landing tables are `null`: they do not exist, so only transactions arrive through CDC ([log excerpt](../evidence/edai1/lakehouse/w3-20261208/raw/d01-p1a/lh-dp1-inc-20261205-p1a.excerpt.log)).

![Figure W3](../evidence/edai1/lakehouse/w3-20261208/D01-07_GCS_Bronze_Transactions_DeltaLog.png)

*Figure W3. `lakehouse-v2/bronze/transactions/_delta_log`: v0 at 2026-12-04 04:32:56Z (the A2 full load), v1 at 2026-12-05 14:23:20Z (`p1a`) and v2 at 18:58:22Z (`f0`). Each Bronze version after the full load corresponds to one landing version. The folder tree also shows the isolated acceptance roots (`lakehouse-v2-a3-acceptance-…`, `lakehouse-v2-a4-reference-acceptance-…`, `lakehouse-v2-b2-acceptance-…`) next to `lakehouse-v2`. sha256 `9b3a686b42af…`.*

**The first DP2 runs failed.** After `p1a`, two DP2 runs did not pass:

- `lh-dp2-inc-20261205-p1a` was rejected at submission (runtime version `2.2`, validation errors) after 3 s and did nothing.
- `lh-dp2-inc-20261205-p1b` merged the two CDC transactions into Silver (Silver `transactions` v1), then failed `dp2-silver-incremental`: `fraud_labels.complete_transaction_coverage actual=2` and `population_matches_transactions` (18,600,000 labels against 18,600,002 transactions). The two live transactions had no ground-truth label yet. This led to the live-label rule of §5.2. Raw log: [`raw/d01-p1a/lh-dp2-inc-20261205-p1b.FAILED.log`](../evidence/edai1/lakehouse/w3-20261208/raw/d01-p1a/lh-dp2-inc-20261205-p1b.FAILED.excerpt.log).

Neither run recorded progress (§3.6).

### 6.4 Canonical incremental chain (P1 final `f0`)

The chain `lh-dp{1,2,3}-inc-20261206-f0` ran from the CLI on 2026-12-05 (code label `1dc89151+p1-d0125447de8a`, runtime 2.2.92). It is the latest validated state of every table it owns.

| Stage | Window (UTC) | Duration | DCU-h | Result |
|---|---|---|---:|---|
| `lh-dp1-inc-20261206-f0` | 18:55:11–18:58:41 | 3 min 29 s | 1.037 | Landing v2 → Bronze `transactions` v2 (2 rows) |
| `lh-dp2-inc-20261206-f0` | 19:00:00–19:38:14 | 38 min 13 s | 18.91 | 128/128 gates PASS; `changed_bronze_rows: 3`; `obt: '1 dates'`; Silver `transactions` v2; Gold `fact_transactions` v1 |
| `lh-dp3-inc-20261206-f0` | 19:39:13–19:50:37 | 11 min 24 s | 4.908 | 32/32 gates PASS; `tail_start` 2026-12-05 14:03:51.200264Z; the 4 feature tables → v2 |

DP2 read Bronze changes from v0 (its last recorded progress) to v2. That is 4 change rows for 3 transactions, resolved by LSN: `71f9e60d…` ends as `failed`. The Silver MERGE updated one row and inserted one; the third transaction had already been merged by the failed `p1b` run. The `fraud_labels.unlabelled_live_transactions` rule observed 3 live transactions without labels.

![Figure W4](../evidence/edai1/lakehouse/w3-20261208/D03-01_Dataproc_Batches_List_f0.png)

*Figure W4. Dataproc batch list (newest first). It shows the `f0` chain SUCCEEDED, the failed DP2 attempts `p1a` (runtime 2.2, 3 s) and `p1b` (20 min 40 s), the successful `lh-dp1-inc-20261205-p1a`, and below them the 2026-12-04 acceptance batches (`fc-b2-*`, `fc-a4-*` including the FAILED `fc-a4-compare`, `ir-v-*`, `ir-a3-*`). sha256 `3bf462566b6c…`.*

![Figure W5](../evidence/edai1/lakehouse/w3-20261208/D03-04_Dataproc_DP2_f0_Output_Gates.png)

*Figure W5. Output of `lh-dp2-inc-20261206-f0`: the last `dp2-gold-incremental` gates (SCD2 rules, then `fact_transactions.affected_dates_unique_transaction_id actual=0` and `affected_dates_match_silver actual=3/3 missing=0`), then the stage result: `changed_silver: ['transactions']`, `changed_bronze_rows: 3`, `obt: '1 dates'`, `dims_changed: false`, `cdc_deletes: 0`, source `bronze.transactions: 2`, output `silver.transactions: 2` and `gold.fact_transactions: 1`. Unchanged tables keep their version. Raw log: [`raw/d03-p1-final/dp2.log`](../evidence/edai1/lakehouse/w3-20261208/raw/d03-p1-final/dp2.excerpt.log). sha256 `ff77a139a722…`.*

![Figure W6](../evidence/edai1/lakehouse/w3-20261208/D03-06_Dataproc_DP3_f0_Output_Gates.png)

*Figure W6. Output of `lh-dp3-inc-20261206-f0`: the tail-reconciliation gates (`reconciled_keys_unique`, `reconciled_keys_present`, `reconciled_values_match`, `vanished_keys_removed`), the four PIT recomputations with 0 mismatches over 18,217 / 18,873 / 18,048 / 10,376 sampled rows, and the result `tail_start: 2026-12-05 14:03:51.200264+00:00`, `device_table_rebuilt: false`, source `silver.transactions: 2`, the 4 feature tables at v2. `tail_start` is the event time of `71f9e60d…`, the earliest changed transaction. Raw log: [`raw/d03-p1-final/dp3.log`](../evidence/edai1/lakehouse/w3-20261208/raw/d03-p1-final/dp3.excerpt.log). sha256 `0cc0f4f55625…`.*

After this chain, the streaming feature writer committed feature versions v3–v8, and the progress table reached v6. DP3 did not write those versions. They are the reason DP3 reconciles instead of overwriting (§3.5).

### 6.5 A3 acceptance: increments, no-op and replay on a clone

A3 ran on 2026-12-04 on `lakehouse-v2-a3-acceptance-ir20261204`. This is a Delta shallow clone of the 34 accepted tables at their accepted versions (`ir-a3-clone`). The clone shares data files with `lakehouse-v2` and must never be vacuumed. Its input is not CDC: [`landing.py`](../../data_platform/processing/spark/lakehouse/landing.py) wrote one deterministic synthetic batch into the clone's landing tables. Code label `51f47795+ir-ir-20261204T072401Z`, runtime 2.2.91. `lakehouse-v2` itself had the same object count and bytes before and after A3.

**Input batch `accept-20261204-01`** (`ir-a3-landing-r2`; the first submission `ir-a3-landing` was rejected at submission after 4 s): 200 new transactions, 5 duplicates, 3 late events, 2 moved events (event time two hours later, so both dates become affected), 203 labels.

| Batch | Window (UTC) | Result |
|---|---|---|
| `ir-a3-dp1-inc` | 10:34:49–10:36:55 | Bronze `transactions` +210, `fraud_labels` +203 |
| `ir-a3-dp2-inc` | 10:38:01–11:08:48 | 113 gates PASS; `obt: '9 dates'`; `affected_dates_match_silver` 984,600/984,600 |
| `ir-a3-dp3-inc` | 11:09:36–11:24:39 | 32 gates PASS; `tail_start` 2026-05-21 23:59:58.182351Z; PIT 0 mismatches |
| `ir-a3-dp1-noop` | 11:25:30–11:27:14 | skipped |
| `ir-a3-dp2-noop` | 11:28:34–11:31:04 | skipped (`changed_silver: []`) |
| `ir-a3-dp3-noop` | 11:32:01–11:34:58 | skipped (`no transaction or device changes`) |
| `ir-a3-landing-replay` | 11:35:48–11:40:00 | Same batch ID written again: no new landing version |
| `ir-a3-dp1-replay` | 11:41:15–11:42:58 | skipped |

No Delta commit was made on the A3 root between 11:24:39Z (the end of `ir-a3-dp3-inc`) and 12:04:15Z (the second cycle). A second incremental cycle (`ir-v-*`, batch `accept-20261204-02`: 150 new, 4 duplicates, 2 moved, 2 late) ran after the relationship gates were restored: DP2 135/135, DP3 32/32.

![Figure W7](../evidence/edai1/lakehouse/w3-20261208/D04-01_Dataproc_A3_Batches_List.png)

*Figure W7. Dataproc batch list filtered to `ir-a3`: 11 batches, newest first. All SUCCEEDED except the first landing submission `ir-a3-landing` (runtime 2.2, 4 s), which was resubmitted as `ir-a3-landing-r2`. sha256 `ac0da199abe5…`.*

![Figure W8](../evidence/edai1/lakehouse/w3-20261208/D04-05_Dataproc_A3_DP2_Affected_Dates.png)

*Figure W8. Output of `ir-a3-dp2-inc`: the last `dp2-gold-incremental` gates, including `affected_dates_match_silver actual=984600/984600 missing=0`, then the result: `transactions.changed_bronze_rows: 210`, `fraud_labels.changed_bronze_rows: 203`, `obt: '9 dates'`, `tx_dates: 9`, `dims_changed: false`. Only the partitions of 9 event dates were rewritten; the 984,600 keys are all Silver transactions of those dates. Raw log: [`raw/d04-a3/ir-a3-dp2-inc.log`](../evidence/edai1/lakehouse/w3-20261208/raw/d04-a3/ir-a3-dp2-inc.excerpt.log). sha256 `2b6de7185eb2…`.*

The DP3 counterpart, `ir-a3-dp3-inc`, recomputed the tail from 2026-05-21 23:59:58Z, the earliest of the late and moved events, and passed its 32 gates ([raw log](../evidence/edai1/lakehouse/w3-20261208/raw/d04-a3/ir-a3-dp3-inc.excerpt.log)).

![Figure W9](../evidence/edai1/lakehouse/w3-20261208/D04-02_Logging_A3_Noop_Replay_Skipped.png)

*Figure W9. Cloud Logging query `resource.labels.batch_id=~"^ir-a3-(dp[123]-noop|dp1-replay)$"` with `jsonPayload.message:"incremental complete"`. Four entries: `stage dp1 incremental complete: {}` (11:27:10Z), `stage dp2 … {'changed_silver': [], 'skipped': True}` (11:31:00Z), `stage dp3 … {'reason': 'no transaction or device changes'}` (11:34:54Z) and, after the landing replay, `stage dp1 … {}` (11:42:54Z). Empty DP1 details mean nothing was appended. Raw logs: [`raw/d04-a3/`](../evidence/edai1/lakehouse/w3-20261208/raw/d04-a3/). sha256 `fff3a6551561…`.*

![Figure W10](../evidence/edai1/lakehouse/w3-20261208/D04-03_GCS_A3_Landing_DeltaLog.png)

*Figure W10. `lakehouse-v2-a3-acceptance-ir20261204/bronze/transactions_cdc/_delta_log` (console times UTC+7): v0 at 10:32:42Z (`ir-a3-landing-r2`) and v1 at 12:04:15Z (the second cycle, `ir-v-landing`). There is no version from `ir-a3-landing-replay` (11:35:48–11:40:00Z): the replay was absorbed by the landing transaction ID. sha256 `e911858945db…`.*

### 6.6 A4 independent parity

A4 rebuilt the A3 inputs in full on a separate root (`fc-a4-clone`, `fc-a4-dp2-full`, `fc-a4-dp3-full`, all SUCCEEDED) and compared it with the A3 clone after its increments.

**`fc-a4-compare` FAILED** (`pass: false`, 18.0 DCU-h; Figure W4). Its report ([`raw/a4/compare_report.json`](../evidence/edai1/lakehouse/w3-20261208/raw/a4/compare_report.json)):

| Area | Result |
|---|---|
| Tables | 24 of 25 equal: Silver 9/9, Gold 11/12, features 4/4 |
| Membership | No table only on one side |
| SCD2 invariants, PIT sample | PASS on both roots |
| `gold.opt_merchant_performance` | 1,009 of 55,800 rows differ at 6 decimals on each side |

The diagnosis ([`raw/a4/diag_opt_merchant.json`](../evidence/edai1/lakehouse/w3-20261208/raw/a4/diag_opt_merchant.json)) found that all 55,800 keys match and every integer and string column is identical. Only the double columns `total_amount` and `avg_amount` differ, by at most 7.7e-16 relative (1.4e-6 absolute on values up to 2.4e9). This is floating-point summation order: the incremental root sums a merchant's amounts in a different order from the full rebuild. The input `gold.fact_transactions` matched row for row.

**The owner accepted A4 with a documented exception:** `A4_ACCEPTED_WITH_DOCUMENTED_FLOAT_TOLERANCE_EXCEPTION`. A4 was not rerun on GCP. `compare.py` was then changed (commits `ef2eda73`, `010d89fc`): after an exact comparison fails, doubles are matched by key with a 1e-12 relative tolerance. Unit tests guard both directions: the observed noise passes, while a +1 count, a changed string, a changed key and a 1e-9 change in a double each still fail the table. The revised comparator has been tested locally only. The planned no-op runs on the A4 reference root (`fc-a4-dp2-noop`, `fc-a4-dp3-noop`) did not run.

### 6.7 Airflow dry run of `lakehouse_incremental`

Before 2026-12-08, `lakehouse_incremental` had never had a DagRun: every canonical batch in §6.2–6.4 was launched from the CLI. On 2026-12-08 the owner approved one dry-run DagRun on the local Airflow 3.3.1 (DAG paused before and after, `execute=false`, `mode=incremental`, target `dataproc`, root `lakehouse-v2`, dataset `rehearsal-5gb-v1`, `git_sha=e05b4a7e`).

1. **`d02-dryrun-20261208` FAILED** at 07:24:23Z. Task `dp1` failed while rendering its environment template (`'ts_nodash' is undefined`); `dp2` and `dp3` ended `upstream_failed`. No command ran ([`raw/d02-airflow/04-dp1-attempt1.log`](../evidence/edai1/lakehouse/w3-20261208/raw/d02-airflow/04-dp1-attempt1.excerpt.log)). The run is kept in the Airflow metadata.
2. The template was fixed and the regression test added (§4.1).
3. **`d02-dryrun-20261208-r2` SUCCEEDED** (created 07:33:52Z): `dp1` 07:33:53.7–55.1, `dp2` 55.8–57.4, `dp3` 57.6–58.9. Each task printed the dry-run line and the rendered command for batch `lh-dp{1,2,3}-20261208t073352` with `--airflow-run-id=d02-dryrun-20261208-r2`.

**What this run did not do.** It submitted no Dataproc batch and wrote nothing. The GCP snapshot before and after the run is identical except for its timestamp: 104 batches, and the same Delta log heads for Bronze, landing, Silver, Gold, features and progress ([before](../evidence/edai1/lakehouse/w3-20261208/raw/d02-airflow/11-gcp-before-run2.txt), [after](../evidence/edai1/lakehouse/w3-20261208/raw/d02-airflow/14-gcp-after-run2.txt)). The pending landing versions v3–v11 are therefore still unapplied. An executed run would apply them to canonical Bronze and is a separate, paid decision.

![Figure W11](../evidence/edai1/lakehouse/w3-20261208/D02-05_Airflow_lakehouse_incremental_Grid_Success.png)

*Figure W11. Airflow 3.3.1, DagRun `d02-dryrun-20261208-r2` (UI times UTC+7): run type Manual, Success, duration 00:00:06.071, DAG version v2 (the fixed template), with `dp1`, `dp2` and `dp3` all success. The pause toggle next to the DAG name is off: the DAG was re-paused after the run. sha256 `d99f4bf859d2…`.*

![Figure W12](../evidence/edai1/lakehouse/w3-20261208/D02-06_Airflow_dp1_DryRun_Log.png)

*Figure W12. Log of task `dp1` in the same run: `DRY RUN — no Dataproc batch was submitted and nothing was written:`, the start of the rendered `gcloud dataproc batches submit pyspark …` command, and `Command exited with return code 0`. Full task logs: [`raw/d02-airflow/`](../evidence/edai1/lakehouse/w3-20261208/raw/d02-airflow/). sha256 `ce60b75a15ba…`.*

## 7. Limitations

**Stable lakehouse.**

- **Canonical increments are small.** The canonical root has advanced through one validated chain (`f0`), which carried 3 transactions on 1 event date. The scale test of affected dates and entities (210 transactions, 9 dates) ran on the A3 clone with synthetic landing input, not on `lakehouse-v2` and not from CDC.
- **No-op and replay were shown on the A3 clone only.** They have not been run on canonical `lakehouse-v2`. The A4 reference root's no-op runs did not run.
- **A4 parity has a documented exception.** `fc-a4-compare` FAILED on float summation order. The tolerant comparator has passed only local tests and has not been run on GCP.
- **Pending landing versions.** Landing v3–v11 have not been applied to Bronze, so canonical Bronze, Silver, Gold and the DP3 part of the features lag the landing table.
- **Airflow is verified only up to rendering.** The DAG's only successful run is a dry run. No canonical stage has been executed through Airflow, and no schedule exists. Scheduling, retries after failure and recovery of a failed executed DagRun have not been tested.
- **Failure leaves table versions.** A failed gate leaves the versions written before it (§3.6). They are not read downstream, and a re-run converges, but nothing rolls them back.
- **Incremental validation is partial per run.** Rule coverage is complete only as the union of the full and incremental paths (§5.2).
- **Wording discrepancies in the code.** The CDC landing job's docstring calls the Delta `txn` version a checkpoint ID (§2.2). The `stages.py` docstring presents CDF as the only change-detection method (§3.2). The DAG and `lakehouse_task.py` docstrings mention a daily schedule and a daily DAG that do not exist (§4.1).

**Campaign** (§6.1).

- One trial per profile, 8 hours apart, with ±50 % run-to-run variation.
- At 5 GB nothing spills and stages last seconds, so fixed costs dominate: executor start, AQE re-planning and Delta log work.
- Bronze and Gold change two settings at once, so their effects cannot be separated.
- The 5 GB run cannot show behaviour at full volume: spill, merchant-window skew, executor loss.

## 8. Evidence index

**Campaign** (`evidence/` = [`docs/evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/README.md)).

| Evidence | Location in `evidence/` |
|---|---|
| Handoff and campaign manifests, both profiles | `manifests/<profile>/` |
| 8 validation reports | `validation_reports/` |
| Semantic comparison report and batch record | `comparison.json`, `comparison_batch.json` |
| Per-application Spark metrics and pair comparisons | `stage_reports/`, `stage_comparisons/` |
| AQE plan facts, coalescing, executor start | `derived_metrics.json`, `tools/derive_metrics.py` |
| Applied properties, Dataproc usage, Airflow durations | `dataproc_usage.json`, `airflow_dagruns.json` |
| Spark event logs (stored in GCS) | `EVENT_LOGS.sha256` |
| 21 screenshots with purpose, identity and SHA-256 | [`screenshots/MANIFEST.md`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/screenshots/MANIFEST.md) |
| Checksums of every file | `SHA256SUMS` |

**Stable lakehouse** (`w3/` = [`docs/evidence/edai1/lakehouse/w3-20261208/`](../evidence/edai1/lakehouse/w3-20261208/SHA256SUMS)). Every file is listed with its SHA-256 in `SHA256SUMS`.

| Evidence | Location in `w3/` |
|---|---|
| Figures W1–W12: byte-identical copies of the owner's captures, under their original file names | `D01-*.png`, `D02-*.png`, `D03-*.png`, `D04-*.png` |
| CDC to DP1: `p1a` DP1 log; failed `p1b` DP2 log | `raw/d01-p1a/` |
| Airflow dry runs: failed attempt, three task logs of `-r2`, trigger parameters, GCP snapshots before and after | `raw/d02-airflow/` |
| Canonical chain `f0`: submission timeline and DP1–DP3 logs | `raw/d03-p1-final/` |
| A3: landing, incremental, no-op and replay logs | `raw/d04-a3/` |
| A4: comparison report and `opt_merchant_performance` diagnosis | `raw/a4/` |

The JSON reports, trigger parameters, GCP snapshots and `chain.txt` are verbatim copies. Every `*.excerpt.log` is a **sanitized excerpt** of an operator log. It keeps only the gate results, stage results, dry-run or submission status and errors, with local paths replaced by `<repo>`, `<home>` or `<staging>`. Its first line names the original file and the start of its SHA-256; the originals are kept in the operator's evidence archive. Dataproc batch descriptions and summary pages are not published, because they show the submitting account. Other captures from the same sessions (the landing table listing, the DP1 `p1a` output page, the empty DAG graph, the A3 DP3 output) are kept in the owner's capture folder and are not reproduced: the figures and excerpts above show the same facts.
