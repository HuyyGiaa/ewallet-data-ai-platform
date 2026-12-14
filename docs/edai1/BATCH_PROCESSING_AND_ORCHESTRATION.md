# Batch Processing and Orchestration — DP1/DP2/DP3

This document covers the Spark batch pipelines DP1–DP3 and their Airflow orchestration as they are implemented today. The pipelines run on Dataproc Serverless in two modes:

- **Stable lakehouse.** This is the operational path. DP1–DP3 maintain one Delta lakehouse, `lakehouse-v2`. They are loaded once in full and then advanced incrementally from CDC changes, under the manual Airflow DAG `lakehouse_incremental`.
- **Run-scoped campaign.** This is the benchmark path. Three campaign DAGs rebuild every table under a new run ID. The final campaign, `ab-20261213065156`, ran it once with a Baseline and once with an Optimised Spark profile on the 100 GB dataset `canonical-100gb-v2` (§6.1).

Both modes use the same transformations (§2). They differ in what they recompute, where they write, and how a run is controlled. The two modes also use different data: the stable lakehouse was built and advanced on the 5 GB rehearsal dataset, and the final campaign ran on the 100 GB dataset (§1.4).

**Evidence.**

- Campaign: [`docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156/`](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/README.md), called `evidence/` from here on. Its screenshots appear here as Figures C1 to C15 (others are linked from the captions), and each of the 31 has a source identity in the [screenshot manifest](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/MANIFEST.md).
- Stable lakehouse: [`docs/evidence/edai1/lakehouse/w3-20261208/`](../evidence/edai1/lakehouse/w3-20261208/SHA256SUMS), called `w3/` from here on. It holds byte-identical copies of the owner's console captures (Figures W1–W12), sanitized excerpts of the stage logs, and the raw reports (§8).
- Historical: the earlier 5 GB campaign `ab-20261110225456` keeps its own evidence in [`rehearsal-5gb-ab-20261110225456/`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/README.md). It ran an earlier revision of the Optimised profile and is summarised only where it explains the current one (§6.1.8).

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
    SRC[("Source<br/>Parquet shards<br/>+ manifest")] ---|"DP1 full"| BR
    PG[(PostgreSQL)] --- DBZ[Debezium] --- RAW[[raw topic]]
    RAW --- CDCL["CDC landing job<br/>(Flink SQL + Delta connector)"]
    CDCL --- LAND[("bronze/transactions_cdc<br/>append-only landing")]
    LAND ---|"DP1 incremental"| BR[("Bronze<br/>9 Delta tables")]
    BR ---|DP2| SI[("Silver<br/>9 Delta tables")]
    SI ---|DP2| GO[("Gold<br/>12 Delta tables")]
    SI ---|DP3| FE[("Features<br/>4 Delta tables")]
    FW["Streaming feature writer"] -.-|"reconciled, not overwritten"| FE
    BR & SI & GO & FE -.- PROG[("_control/progress")]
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

| Item | Campaign (§6.1) | Stable lakehouse (§6.2–6.7) |
|---|---|---|
| Dataset | `canonical-100gb-v2`: 3,721 Parquet shards, 100,050,931,097 bytes | `rehearsal-5gb-v1`: 186 Parquet shards, 5,000,608,241 bytes |
| Source manifest SHA-256 | `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b` | `ac2dfb0eac16e173261b3c3f65e83a03d388528538daefd9ec669bef7123eb80` |
| Bronze `transactions` | 379,542,000 rows (372,100,000 logical transactions plus 2 % redeliveries) | 18,972,000 rows |
| Dataproc runtime | 2.2.92 and 2.2.93 (§6.1.1) | 2.2.91 (A2–A4), 2.2.92 (P1) |

Both run on Dataproc Serverless, Standard tier, `asia-southeast1`: Spark 3.5, Scala 2.13, Java 17, `delta-spark` 3.2.0. The CDC landing job uses `delta-flink` 3.2.1. How the 100 GB dataset was generated and verified is documented in [Data Generation and Simulation](data_generator/DATA_GENERATION_AND_SIMULATION.md).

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

**Full mode** reads each entity's Parquet shards and the dataset manifest and writes 9 Bronze Delta tables: `users`, `accounts`, `merchants`, `devices`, `transactions`, `balance_snapshots`, `login_events`, `fraud_labels`, `merchant_history`. The largest is `transactions`: 379,542,000 rows on the 100 GB dataset and 18,972,000 on the 5 GB dataset, duplicates included. The campaign uses [`source_to_bronze.py`](../../data_platform/ingestion/spark/source_to_bronze.py); the stable lakehouse uses [`dp1_full`](../../data_platform/processing/spark/lakehouse/stages.py#L226) with the same readers. Full mode refuses to replace existing tables unless `overwrite_existing` is set.

**Incremental mode** appends the new landing commits to Bronze (§3.3).

**Schema evolution.** Transactions before 2026-03-15 (V1) have no `channel` column; later ones (V2) do. DP1 aligns the two versions explicitly instead of relying on a permissive merge. The body of [`combine_transaction_versions`](../../data_platform/ingestion/spark/source_to_bronze.py#L184-L186):

```python
    v1_with_channel = v1.withColumn("channel", F.lit(None).cast("string"))
    return v1_with_channel.unionByName(v2, allowMissingColumns=False)
```

`allowMissingColumns=False` makes any other, unexpected schema difference fail the job rather than silently produce nulls. Silver then maps a missing channel to `UNKNOWN`, and trims and lower-cases present values ([`silver/transactions.py`](../../data_platform/processing/spark/silver/transactions.py)). For CDC rows, DP1 [requires](../../data_platform/processing/spark/lakehouse/stages.py#L153) the landing columns to match Bronze exactly; it adds the `_cdc_*` and `_kafka_*` columns to Bronze `transactions` with a schema merge only on first use.

**Result** (100 GB campaign, both profiles).

- Bronze rule `transactions.channel_schema`: `channel` exists and is a string. PASS.
- Silver rules `channel_not_null` and `valid_channel`: 0 violations.
- The Silver plan filters `channel IN (app, web, atm, UNKNOWN)` (Figure C1).

### 2.4 DP2 — Bronze to Silver and Gold

**Silver** ([`silver/silver_pipeline.py`](../../data_platform/processing/spark/silver/silver_pipeline.py)) writes 9 Silver tables:

- type casting and domain filters: transaction type and status, channel, VND currency, amount > 0, non-negative balances;
- deduplication (below);
- merchant history kept as point-in-time snapshots.

Date-partitioned tables are written with a fixed task count per table ([`SILVER_WRITE_LAYOUTS`](../../data_platform/processing/spark/common/write_layout.py#L43-L47)): `transactions` 128 tasks, `balance_snapshots` and `login_events` 48. The Optimised profile replaces the layout of `transactions` with a salted one (§2.6).

**Deduplication.** 2 % of transactions are delivered twice with the same `transaction_id` (at-least-once delivery). Silver keeps the most recently ingested copy:

```python
window_spec = Window.partitionBy("transaction_id").orderBy(F.col("ingested_at").desc())
df = (df.withColumn("_row_number", F.row_number().over(window_spec))
        .filter(F.col("_row_number") == 1).drop("_row_number"))
```

([`silver/transactions.py`](../../data_platform/processing/spark/silver/transactions.py)). The other entities use `dropDuplicates` on their business keys ([`silver/cleaners.py`](../../data_platform/processing/spark/silver/cleaners.py)). For CDC rows the order is the source LSN, not the ingestion time: [`resolve_transaction_changes`](../../data_platform/processing/spark/lakehouse/stages.py#L126) keeps the highest `_cdc_version` per `transaction_id` and turns a delete into a key to remove.

**Result** (100 GB campaign, both profiles).

- Bronze `transactions` had 379,542,000 rows and Silver has 372,100,000, so 7,442,000 duplicate deliveries were removed.
- `duplicate_key` = 0 on all 8 keyed Silver tables.
- Fraud labels: 372,100,000 in Bronze and Silver, equal to the Silver transactions.

![Silver dedup plan](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/16_dp2_silver_baseline_physical_plan_dedup.png)

*Figure C1. SQL plan of the Silver `transactions` write, Baseline batch `ab-20261213065156-baseline-silver-r261213065157` (URL visible). From bottom to top: type casts; the domain filter on `type`, `status` and `channel IN (app, web, atm, UNKNOWN)` (the rest of the line is cut off in the image); `Window row_number()` partitioned by `transaction_id` and ordered by `ingested_at DESC`, then `Filter (_row_number = 1)`; and `RepartitionByExpression [event_date], 128` before the Delta write. The Optimised write of the same table is Figure C4 (§2.6).*

**Gold** ([`gold/gold_pipeline.py`](../../data_platform/processing/spark/gold/gold_pipeline.py)) writes 12 tables:

| Group | Tables | Builder |
|---|---|---|
| Dimensions | `dim_user`, `dim_account`, `dim_merchant`, `dim_device`, `dim_date` | `dimension_builder.py` |
| SCD Type 2 | `dim_merchant_scd2`, one row per merchant version (1,116,300 merchants at 100 GB) | `scd2.py` |
| Facts | `fact_transactions`, `fact_login_events`, `fact_balance_snapshot` | `fact_builder.py` |
| Wide table and aggregates | `obt_transaction_enriched`, `feat_user_90d`, `opt_merchant_performance` | `obt_builder.py`, `feature_builder.py`, `analytics_builder.py` |

Write layout: `fact_transactions` 128 tasks, the other two facts 48, and `obt_transaction_enriched` 160. In the Optimised profile `fact_transactions` and `obt_transaction_enriched` use the salted layout (§2.6).

![Gold fact plan](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/17_dp2_gold_baseline_physical_plan_fact_transactions.png)

*Figure C2. SQL plan of the Gold `fact_transactions` write, Baseline batch `ab-20261213065156-baseline-gold-r261213065158` (URL visible). The physical plan ends in `RepartitionByExpression [event_date], 128` under a Delta `SaveIntoDataSourceCommand` with the options `maxrecordsperfile` 2500000 and partition column `event_date`.*

### 2.5 DP3 — Historical feature engineering

| | |
|---|---|
| Input | Silver `transactions` and `devices`, and the Gold dimensions for the integrity rules (campaign: the runs named in the DP2 handoff) |
| Code | [`gold/historical_feature_pipeline.py`](../../data_platform/processing/spark/gold/historical_feature_pipeline.py) and [`gold/features/`](../../data_platform/processing/spark/gold/features/) (user, account, device and merchant builders) |
| Output | 4 tables, one row per entity per event. In the 100 GB campaign: `feat_user_behavior` and `feat_account_behavior` 372,090,877 rows each, `feat_device_behavior` 372,091,044, `feat_merchant_behavior` 148,826,880 (payments only) |
| Write layout | 64 tasks per table |

Each row holds windowed aggregates (counts, sums, failure rates over 5 minutes to 30 days) of the entity's **earlier** events, plus `event_timestamp` (the event time) and `created` (the materialisation time).

**Point-in-time correctness.** A feature computed from events at or after its own `event_timestamp` would leak the future into model training. Every window therefore ends 1 µs before the current event ([`features/temporal.py`](../../data_platform/processing/spark/gold/features/temporal.py)):

```python
def historical_window(entity_column: str, seconds: int):
    """Return an exclusive point-in-time window: [T-seconds, T)."""
    return (Window.partitionBy(entity_column).orderBy(F.col("_event_micros"))
            .rangeBetween(-seconds * MICROSECONDS_PER_SECOND, -1))
```

![DP3 window plan](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/18_dp3_baseline_physical_plan_historical_window.png)

*Figure C3. SQL plan of the user-feature write, Baseline batch `ab-20261213065156-baseline-feat-r261213065159` (URL visible). The window is `count(1)` over `user_id` ordered by `_event_micros` with `RangeFrame, -300000000, -1`: 5 minutes ending 1 µs before the event. Above it are `Deduplicate [user_id, event_timestamp]` and `Repartition 64, true` before the Delta write.*

### 2.6 Data skew and the write layout

The synthetic data is skewed by design: payment traffic concentrates on a few merchants and on peak hours. The implementation addresses skew and partition size with four mechanisms:

| Mechanism | Where | Effect |
|---|---|---|
| AQE in the Optimised profile | [`spark_profiles.py`](../../data_platform/config/spark_profiles.py#L268-L307) | Re-plans each shuffle from measured sizes: coalesces small partitions toward the advisory size and converts joins to broadcast when one side turns out small |
| Larger initial shuffle partition counts in the Optimised profile | same | Silver 800, Gold 1,000, DP3 400 instead of 200, so the largest shuffles start near 100 MB per partition instead of about 400 MB |
| Broadcast threshold 192 MB (both profiles) | resource contract | A join side estimated below 192 MB is broadcast instead of shuffled, so a skewed key on the large side does not need a shuffle join |
| Salted write layout for transaction-grain tables (Optimised only) | [`OPTIMIZED_WRITE_LAYOUTS`](../../data_platform/processing/spark/common/write_layout.py#L58-L72), [`apply_write_layout`](../../data_platform/processing/spark/common/write_layout.py#L92-L112) | Splits each `event_date` into 8 slices before the Delta write |

**Why the write layout needed salting.** Every date-partitioned table is repartitioned by its date column into a fixed number of writer tasks before the Delta write, which bounds the number and size of output files. With 151 event dates hashed into 128 or 160 tasks, some tasks receive no date and others receive several whole dates. At 100 GB one date holds about 2.46 million transactions, and in the Baseline the largest writer task of `fact_transactions` held six dates (14.8 million rows) and that of `obt_transaction_enriched` four dates (9.9 million rows) (§6.1.3). AQE cannot help here: it neither coalesces nor splits a repartition with an explicit task count, and its skew-join handling applies only to joins, which is why it is off in both profiles.

The Optimised profile therefore writes the three transaction-grain tables (Silver `transactions`, Gold `fact_transactions` and `obt_transaction_enriched`) with 512 tasks, hashing on the date and on a salt derived from the transaction key:

```python
salt = F.pmod(F.xxhash64(F.col(layout.salt_column)), F.lit(layout.salt_buckets))
return dataframe.repartition(layout.target_tasks, *partition_columns, salt)
```

The salt only changes which writer task handles a row, so the table content and its `event_date` partitioning are unchanged; each date directory receives up to 8 files instead of one per task. The evidence of each write records the strategy as `fixed_hash_tasks_by_partition_columns_and_salt` ([`WriteLayout.evidence`](../../data_platform/processing/spark/common/write_layout.py#L30-L40)). The layout is selected by [`resolve_write_layout`](../../data_platform/processing/spark/common/write_layout.py#L78-L89) only when the stage runs with the Optimised profile, so the Baseline keeps the original layout and the two runs differ only in the profile.

![Salted Silver write](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/23_dp2_silver_optimized_physical_plan_salted_write.png)

*Figure C4. SQL plan of the Silver `transactions` write in the Optimised batch `ab-20261213065156-optimized-silver-r261213065157` (URL visible). The repartition is `RepartitionByExpression [event_date, pmod(xxhash64(transaction_id, 42), cast(8 as bigint))], 512` (attribute IDs omitted); `42` is Spark's default seed for `xxhash64`. The deduplication window and filter below it are the same as in the Baseline (Figure C1).*

Hashing (date, salt) pairs into 512 tasks still leaves some collisions: in the Optimised OBT write the busiest task read 3.5 times the median number of rows (§6.1.3). Salting bounds the largest task; it does not make tasks equal. The incremental stages of the stable lakehouse rewrite only affected date partitions (§3.4) and use the shared layout.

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
    T["Manual trigger<br/>(params, dry run by default)"] --- D1["dp1<br/>lakehouse_task --stage dp1"]
    D1 --- D2["dp2<br/>lakehouse_task --stage dp2"]
    D2 --- D3["dp3<br/>lakehouse_task --stage dp3"]
    D3 -.-|outlet| A[["Asset<br/>ewallet://lakehouse/features"]]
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
      p1[preflight] --- b1[bronze] --- f1[publish dp1_handoff]
    end
    subgraph DP2 [dp2_bronze_to_curated]
      p2[verify dp1_handoff] --- s2[silver] --- g2[gold] --- f2[publish dp2_handoff]
    end
    subgraph DP3 [dp3_historical_features]
      p3[verify dp2_handoff] --- x3[features] --- f3[publish dp3_completion<br/>+ campaign_manifest]
    end
    f1 -. handoff .- p2
    f2 -. handoff .- p3
```

*Diagram 3. Campaign control flow. Each stage group (`bronze`, `silver`, `gold`, `features`) has the same four tasks, in this order: `wait_quota`, `submit_transformation`, `physical_validation`, `semantic_validation`. The DAGs are separate and are linked only by the handoff manifests.*

| DAG | File | Task groups | Publishes |
|---|---|---|---|
| `dp1_source_to_bronze` | [`dags/dp1_source_to_bronze.py`](../../data_platform/orchestration/airflow/dags/dp1_source_to_bronze.py) | preflight, bronze, finalize | `dp1_handoff.json` |
| `dp2_bronze_to_curated` | [`dags/dp2_bronze_to_curated.py`](../../data_platform/orchestration/airflow/dags/dp2_bronze_to_curated.py) | preflight, silver, gold, finalize | `dp2_handoff.json` |
| `dp3_historical_features` | [`dags/dp3_historical_features.py`](../../data_platform/orchestration/airflow/dags/dp3_historical_features.py) | preflight, features, finalize | `dp3_completion.json`, `campaign_manifest.json` |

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

| Check | Observed in the 100 GB campaign (both profiles) |
|---|---|
| Source integrity: preflight re-reads the manifest, its SHA-256 and the shard listing before any paid job | 3,721 shards, SHA-256 `5bf0b66c…` |
| All 9 tables: Delta readable, required columns, compatible types, full scan, non-empty | 45 PASS |
| Fraud labels: domain {0,1}; `fraud_type` present only when label = 1; unique `transaction_id` | 0 violations |
| Labels against transactions: every label has a transaction, and every distinct transaction has a label | 372,100,000 labels = 372,100,000 distinct transactions |
| Schema evolution: `transactions.channel_schema` (`channel` exists and is a string) | PASS |

Report: `evidence/validation_reports/<profile>-bronze.json`.

![DP1 Bronze validation](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/07_dp1_baseline_semantic_validation_pass.png)

*Figure C5. Task log of `bronze.semantic_validation` in DagRun `ab-20261213065156-baseline-dp1`: `Validation summary: 54 PASS | 0 FAIL`, `Bronze Data Quality validation PASSED.`, and the labels of validator batch `v1-20261213065156-baseline-bronze-r261213065156`, cut off at the right edge of the image (`git_sha 49d3117…`, `scope bronze`, `spark_profile baseline`). The task took 00:12:47. The log shows the summary line, not the individual rules; those are in the report.*

**Silver (60 rules) and Gold (93 rules).**

| Check | How | Observed in the 100 GB campaign (both profiles) |
|---|---|---|
| Silver keys and domains | Duplicate keys, NOT NULL, the domain rules of §2.4, `merchant_id` required for payments and `counterparty_account_id` for transfers; `channel_not_null`, `valid_channel` | 0 violations |
| Silver referential integrity | 11 orphan-key checks: transactions against users, accounts, devices and merchants; balances against accounts; logins against users and devices; labels against transactions | 0 orphans |
| Merchant history | Schema; unique `snapshot_id` and (`merchant_id`, `snapshot_ts`); synthetic provenance; latest snapshot equals `merchants` | PASS; 6,697,800 history rows in Bronze |
| Gold keys | Non-empty, required columns, unique primary key, for all 12 tables | PASS |
| Silver-to-Gold completeness | Each dimension and fact against its Silver source; facts against the OBT | Equal, e.g. 372,100,000 Silver transactions = `fact_transactions` = `obt_transaction_enriched` |
| Gold referential integrity | 15 fact-to-dimension and aggregate-to-dimension checks, including `date_key` against `dim_date` | 0 orphans |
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

![Silver validation](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/08_dp2_silver_baseline_semantic_validation_pass.png)

*Figure C6. `silver.semantic_validation` of `ab-20261213065156-baseline-dp2`, captured while the `gold` group was still running: the last merchant-history rule, `Silver Data Quality validation PASSED.` and `Batch [v1-20261213065156-baseline-silver-r261213065157] finished.`, with the batch labels (`scope silver`, `spark_profile baseline`). The task took 00:26:43.*

![Gold validation](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/09_dp2_gold_optimized_semantic_validation_pass.png)

*Figure C7. `gold.semantic_validation` of `ab-20261213065156-optimized-dp2`: the last SCD2 rule `dim_merchant_scd2.transactions_resolve_to_one_version`, `Validation summary: 93 PASS | 0 FAIL`, `Gold Data Quality validation PASSED.` and batch `v1-20261213065156-optimized-gold-r261213065158` (`scope core-gold`, `spark_profile optimized`). The task took 00:25:03.*

**Features (53 rules).**

| Check | How | Observed in the 100 GB campaign (both profiles) |
|---|---|---|
| Grain and completeness | Unique (entity, `event_timestamp`); one row per Silver transaction per entity | Each table equals its Silver population (§2.5) |
| Value sanity | Non-negative metrics; rates within [0, 1]; smaller windows never exceed larger ones | 0 violations |
| `event_timestamp` and `created` | Both typed `timestamp` and not null; one `created` per table, equal to the recorded clock and shared by all 4 tables | PASS |
| Point-in-time correctness | For a 1/1000 sample of entities, the 1-hour count is recomputed from Silver over [T − 3600 s, T) and compared | 0 mismatches over 370,797 / 371,468 / 371,646 / 144,420 sampled rows (user / account / device / merchant) |
| Referential integrity | Each entity exists in its dimension | 0 orphans |

![DP3 validation](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/10_dp3_optimized_semantic_validation_pass.png)

*Figure C8. `features.semantic_validation` of `ab-20261213065156-optimized-dp3`: the device and merchant `pit_*_tx_count_1h_matches_recomputation` rules, `Validation summary: 53 PASS | 0 FAIL` and batch `v1-20261213065156-optimized-feat-r261213065159` (`scope features`, `spark_profile optimized`). The task took 00:19:08.*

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
| 6.1 | Campaign `ab-20261213065156` on 100 GB (2026-12-13) | Run-scoped | Full, Baseline vs Optimised | Spark profiles at full volume; Airflow campaign DAGs; validation of both profiles |
| 6.2 | A2 (2026-12-04) | `lakehouse-v2` | Full | The canonical root's initial load |
| 6.3 | P1 round 1 (2026-12-05) | `lakehouse-v2` | CDC landing + incremental DP1 | CDC changes reach Bronze through the landing table |
| 6.4 | P1 final `f0` (2026-12-05) | `lakehouse-v2` | Incremental DP1, DP2, DP3 | The canonical incremental chain on real CDC changes |
| 6.5 | A3 (2026-12-04) | Shallow clone `lakehouse-v2-a3-acceptance-ir20261204` | Incremental, no-op, replay | Affected dates and entities at scale; no-op; replay |
| 6.6 | A4 (2026-12-04) | A3 clone vs full reference | Parity | Incremental equals full, within float summation order |
| 6.7 | D-02 (2026-12-08) | `lakehouse-v2`, dry run | Airflow `lakehouse_incremental` | The DAG renders all three stages; nothing submitted |

### 6.1 Spark Baseline and Optimised campaign at 100 GB

#### 6.1.1 Setup

| Item | Value |
|---|---|
| Benchmark | `ab-20261213065156` |
| Dataset | `canonical-100gb-v2`, Source manifest SHA-256 `5bf0b66c…` (§1.4) |
| Code | Git `49d3117143efbd6830bdb4b1061657dc53c4667d`, pinned before the first run and recorded as a label on every batch |
| Platform | Dataproc Serverless, runtime 2.2.92 or 2.2.93 (below) |
| Orchestration | Airflow 3 (local scheduler), three campaign DAGs, six DagRuns on 2026-12-13 between 06:53 and 17:41 UTC |

The experiment has two goals:

1. Run DP1 to DP3 end to end on the full 100 GB dataset on Dataproc, with every stage validated and every hand-over verified.
2. Measure how the Optimised Spark profile changes execution compared with the Baseline on the same immutable input.

It is **one trial per profile**. The Baseline ran first (DP1, DP2, DP3), then the Optimised profile (06:53 to 12:51 and 12:53 to 17:41 UTC). Both read the same Source and run the same code; each is a separate set of three DagRuns, `ab-20261213065156-baseline-dp{1,2,3}` and `ab-20261213065156-optimized-dp{1,2,3}`.

**Profiles.** Profiles are defined in [`_STAGE_PROFILES`](../../data_platform/config/spark_profiles.py#L268-L307) and applied both to the Dataproc batch properties and to the SparkSession ([`common/spark_session.py`](../../data_platform/processing/spark/common/spark_session.py)). The resources are identical in both: 4-core driver and executors, 9,600 MB heap plus 3,840 MB overhead, dynamic allocation 2 / 6 / 7 (min / initial / max) executors, and a 192 MB broadcast threshold. AQE skew-join handling is off in both.

| Pipeline | Baseline | Optimised |
|---|---|---|
| DP1 Bronze | AQE off, 200 shuffle partitions | AQE on, 200 |
| DP2 Silver | AQE off, 200; write layout 128 tasks | AQE on, 800, coalescing on, `parallelismFirst=false`, advisory 128 MiB; salted write, 512 tasks |
| DP2 Gold | AQE off, 200; write layout 128 and 160 tasks | AQE on, 1,000, same AQE settings as Silver; salted writes, 512 tasks |
| DP3 features | AQE off, 200; write layout 64 tasks | AQE on, 400, same AQE settings as Silver; write layout 64 tasks |

These are the properties the batches actually received (`evidence/dataproc_usage.json`). The partition counts were sized from the 5 GB rehearsal and the earlier 100 GB attempt (§6.1.8): each count puts the largest shuffle of the stage near 100 MB per partition, and the 128 MiB advisory size lets AQE merge the smaller shuffles of the same job. The comments next to each profile in `spark_profiles.py` record these estimates.

![Silver Baseline environment](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/13_dp2_silver_baseline_spark_environment_01.png)

*Figure C9. Spark Environment of the Silver Baseline application `app-20261213073342201-0474` (batch `ab-20261213065156-baseline-silver-r261213065157`): `spark.sql.adaptive.enabled` false, `spark.sql.shuffle.partitions` 200, driver 4 cores and 9600m. The second capture of the same page is [13_02](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/13_dp2_silver_baseline_spark_environment_02.png).*

![Silver Optimised environment](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/14_dp2_silver_optimized_spark_environment_01.png)

*Figure C10. Spark Environment of the Silver Optimised batch `ab-20261213065156-optimized-silver-r261213065157`: `spark.sql.shuffle.partitions` 800 and the same dynamic-allocation settings as the Baseline. The next captures of the same page show `coalescePartitions.enabled` true, `parallelismFirst` false, executor overhead 3840m and at most 7 executors ([14_02](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/14_dp2_silver_optimized_spark_environment_02.png)), and the AQE and advisory settings ([14_03](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/14_dp2_silver_optimized_spark_environment_03.png)). The same view exists for DP1 ([12a](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/12a_dp1_optimized_spark_environment_aqe.png), [12b](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/12b_dp1_optimized_spark_environment_resources.png)), Gold ([15_01](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/15_dp2_gold_optimized_spark_environment_01.png), 1,000 partitions; [15_02](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/15_dp2_gold_optimized_spark_environment_02.png), [15_03](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/15_dp2_gold_optimized_spark_environment_03.png)) and DP3 ([22_01](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/22_dp3_optimized_spark_environment_01.png), [22_02](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/22_dp3_optimized_spark_environment_02.png), [22_03](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/22_dp3_optimized_spark_environment_03.png)).*

**Runtime patch level.** Dataproc picks the 2.2 patch release at submission. Baseline Bronze and Optimised Gold ran on 2.2.92; the other six transformation batches and all eight validator batches ran on 2.2.93. The two profiles therefore did not run on identical runtimes in DP1 and in Gold (§7).

**Validators as a control.** Every validator builds its session from the Optimised profile of its stage, whatever profile the transformation used ([`validate_bronze.py`](../../data_platform/quality/validate_bronze.py#L466-L471), [`validate_silver.py`](../../data_platform/quality/validate_silver.py#L852-L857), [`validate_gold.py`](../../data_platform/quality/validate_gold.py#L1523-L1528)). Within this campaign the validators therefore run the same code with the same settings on the same Source, and their runtime differences measure run-to-run variation (§6.1.6). Because the Optimised profile changed after the 5 GB rehearsal, the Silver validator now runs with 800 partitions instead of 200; validator runtimes cannot be compared across the two campaigns.

#### 6.1.2 DagRuns

| DagRun | Baseline | Optimised | Change |
|---|---:|---:|---:|
| DP1 `dp1_source_to_bronze` | 2,019.5 s | 1,814.0 s | −10.2 % |
| DP2 `dp2_bronze_to_curated` | 16,114.8 s | 12,424.0 s | −22.9 % |
| DP3 `dp3_historical_features` | 2,857.6 s | 2,618.5 s | −8.4 % |
| Total | 20,991.9 s | 16,856.5 s | −19.7 % |

All 54 task instances of the six DagRuns succeeded on their first try (`evidence/airflow_dagruns.json`). The DagRun time includes the validator batches and the queue wait, which are not part of the profile.

![DP1 Baseline DagRun](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/01_dp1_baseline_airflow_success.png)

*Figure C11. DagRun `ab-20261213065156-baseline-dp1` in the Airflow UI (times shown in UTC+7): `preflight` (2 tasks), `bronze` (`wait_quota`, `submit_transformation`, `physical_validation`, `semantic_validation`) and `finalize`, all Success on try 1, duration 00:33:39. The other five DagRuns have the same view: [02](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/02_dp1_optimized_airflow_success.png) (00:30:14), [03](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/03_dp2_baseline_airflow_success.png) (04:28:34), [04](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/04_dp2_optimized_airflow_dag_success.png) (03:27:03), [05](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/05_dp3_baseline_airflow_success.png) (00:47:37) and [06](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/06_dp3_optimized_airflow_success.png). The table above uses the start and end times in the Airflow metadata.*

![DP1 Bronze stages](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/11_dp1_baseline_spark_stages_overview.png)

*Figure C12. Stages of the DP1 Baseline application `app-20261213065557018-0881`, captured while it was running (20 stages completed, the Delta `save` stage 20 active). Each entity read starts with `Listing leaf files and directories for 3721 paths`: the 3,721 Source shards of §1.4.*

#### 6.1.3 Spark applications

The comparison below uses the Spark application runtime of each transformation batch, taken from its event log, and the Dataproc usage of the batch (`evidence/stage_comparisons/`, `evidence/dataproc_usage.json`).

| Stage | App runtime Baseline | App runtime Optimised | Change | DCU-hours Baseline | DCU-hours Optimised |
|---|---:|---:|---:|---:|---:|
| DP1 Bronze | 976.3 s | 946.7 s | −3.0 % | 8.211 | 7.959 |
| DP2 Silver | 3,350.0 s | 3,111.4 s | −7.1 % | 28.666 | 26.619 |
| DP2 Gold | 9,269.9 s | 5,895.1 s | −36.4 % | 80.822 | 51.071 |
| DP3 features | 1,397.3 s | 1,246.7 s | −10.8 % | 12.083 | 10.832 |
| Total | 14,993.5 s | 11,199.9 s | −25.3 % | 129.782 | 96.481 |

| Stage | Disk spill B / O | Memory spill B / O | Shuffle read B / O | Tasks B / O | Failed tasks B / O |
|---|---|---|---|---|---|
| DP1 Bronze | 0 / 0 | 0 / 0 | 27.7 / 27.7 GB | 41,534 / 41,339 | 0 / 0 |
| DP2 Silver | 73.8 / 25.9 GB | 118.4 / 41.2 GB | 380.5 / 382.5 GB | 7,451 / 7,921 | 0 / 0 |
| DP2 Gold | 248.9 / 28.5 GB | 471.6 / 48.2 GB | 660.2 / 503.1 GB | 11,351 / 11,637 | 7 / 0 |
| DP3 features | 0 / 0 | 0 / 0 | 166.5 / 166.4 GB | 3,679 / 4,393 | 0 / 0 |

(B = Baseline, O = Optimised; bytes in decimal GB.)

**DP1.** Bronze reads 3,721 Parquet files per entity and writes them to Delta with almost no shuffle and no spill in either profile. AQE re-planned 48 times but coalesced only one shuffle read. The 3.0 % difference is smaller than the variation of the validators (§6.1.6) and is not attributed to the profile.

**DP2 Silver.** The shuffle volume is the same in both profiles (380 GB), because Silver deduplicates and filters the same rows. With 800 instead of 200 partitions each shuffle partition held about a quarter of the data, and disk spill fell by 65 %. The pipeline log times each table (`evidence/log_excerpts/`):

| Silver phase | Baseline | Optimised |
|---|---:|---:|
| Four small entities | 4 min 58 s | 4 min 02 s |
| `transactions` read and deduplication | 14 min 53 s | 12 min 51 s |
| `transactions` write | 17 min 24 s | 16 min 11 s |
| `balance_snapshots` | 2 min 51 s | 2 min 01 s |
| `login_events` | 10 min 45 s | 12 min 03 s |
| Total (logged) | 3,343.8 s | 3,107.5 s |

Most phases were 7 to 30 % shorter, and `login_events` was 12 % longer. The salted `transactions` write (Figure C4) saved 73 s of 17 minutes. The net change, −7.1 %, is a modest gain from less spill, close to the size of run-to-run variation.

AQE coalesced 15 shuffle reads in Silver. Because `parallelismFirst` is false, AQE honours the 128 MiB advisory size even when that leaves fewer tasks than cores: 10 of the 22 shuffle stages above 256 MiB ran with 6 to 19 tasks on 24 initial cores (`evidence/derived_metrics.json`). The Baseline had 5 such stages, each with 16 tasks. Under AQE each cached frame is also materialised by its own job and read back, so "input bytes" rose by 31 % although GCS reads did not change.

**DP2 Gold.** Gold carries the largest gain: 3,375 s less application time and 29.8 fewer DCU-hours, 36.8 % of the Gold cost. Shuffle read fell by 24 %, disk spill by 89 % and executor core time by 32 % (218,367 to 148,016 executor-seconds). AQE turned two more joins into broadcast hash joins (1 to 3) and coalesced 17 shuffle reads. Per table (log):

| Gold table | Baseline | Optimised | Change |
|---|---:|---:|---:|
| Dimensions and SCD2 (6 tables) | 189.8 s | 188.6 s | −0.6 % |
| `fact_transactions` | 868.0 s | 867.6 s | 0.0 % |
| `fact_login_events` | 313.4 s | 329.4 s | +5.1 % |
| `fact_balance_snapshot` | 124.1 s | 109.4 s | −11.8 % |
| `obt_transaction_enriched` | 7,201.0 s | 3,299.0 s | −54.2 % |
| `feat_user_90d` | 222.8 s | 458.0 s | +105.6 % |
| `opt_merchant_performance` | 171.6 s | 333.3 s | +94.2 % |

The OBT saved 3,902 s, more than the whole Gold difference; the two aggregates that read it afterwards took 397 s longer. The aggregates are not investigated further here: they read the OBT, whose files the salted layout split into up to 8 per date, and the extra time may come from reading more and smaller files, but the event log of one trial does not show it. The Baseline OBT ran for two hours, for two reasons that the event log separates (`evidence/gold_write_stages.json`, produced by [`tools/stage_detail.py`](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/tools/stage_detail.py) from the event logs):

1. **Spill in the 200-partition shuffle.** Stage 126, the 200-task shuffle that feeds the OBT write, ran for 2,669 s. Its median task took 231 s and its slowest 2,125 s, and it spilled 76 GiB to disk.
2. **A failed write stage and its recomputation.** Stage 127, the 160-task OBT write, spilled another 41 GiB. Seven of its tasks then failed with `FetchFailed` from executor 0 (`TimeoutException: Waited 30000 milliseconds`, ten minutes between 10:50 and 11:00 UTC), and Spark re-ran ten upstream stages (117 to 126, attempt 1, 45 to 765 s each) and then 70 tasks of the write (attempt 1, 465 s, 36 GiB more spill).

The Optimised OBT write is stage 186 (Figure C13). It ran once, with no failed task and 1.1 GiB of disk spill in total.

The fetch failures are a consequence of the Baseline configuration rather than outside noise: they happened while the executors were serving the output of 200-partition shuffles under heavy spill, and they occurred in both 100 GB Baseline runs (this one and the earlier attempt, §6.1.8) and in neither Optimised run. The event log shows the timeout and the recomputation; it does not show why executor 0 stopped answering, so the root cause is not isolated.

![Gold stage 186](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/21_dp2_gold_optimized_stage_186_obt_shuffle_read.png)

*Figure C13. Stage 186 (attempt 0) of the Gold Optimised application, batch `ab-20261213065156-optimized-gold-r261213065158`: the 512-task salted write of `obt_transaction_enriched`. Task duration median 37.16 s, maximum 2.85 min; shuffle read median 24.38 MiB / 616,478 records, maximum 148.38 MiB / 2,156,789 records; disk spill 0 B up to the 75th percentile and 567.92 MiB in the largest task. The event log gives the same quantiles (`gold_write_stages.json`).*

**Write skew before and after salting.** The writer stages of the two transaction-grain Gold tables, from the same event logs:

| Write stage | Tasks | Rows read per task: median / max | Slowest task | Disk spill |
|---|---:|---|---:|---:|
| Baseline `fact_transactions` (stage 91) | 128 | 2.46 M / 14.79 M | 338 s | 39.6 GiB |
| Optimised `fact_transactions` (stage 127) | 512 | 0.62 M / 2.16 M | 69 s | 0 |
| Baseline `obt_transaction_enriched` (stage 127, attempt 0) | 160 | 2.46 M / 9.86 M | 1,002 s | 41.4 GiB |
| Optimised `obt_transaction_enriched` (stage 186) | 512 | 0.62 M / 2.16 M | 171 s | 1.1 GiB |

One event date holds about 2.46 million transactions. In the Baseline the median writer task held one date and the largest held six (`fact_transactions`) or four (OBT) whole dates; some tasks held none. With 8 slices per date the largest task held about seven slices, 2.16 million rows. The maximum-to-median ratio fell from 6.0 to 3.5 for `fact_transactions` and from 4.0 to 3.5 for the OBT, and the largest task became 4.6 to 6.8 times smaller. The skew is reduced, not removed: (date, slice) pairs still collide in the 512-way hash, which is why the busiest Optimised writer still reads 3.5 times the median number of rows.

For `fact_transactions` the shorter write did not shorten the table: both profiles took 868 s. The write stage itself went from 518 s to 367 s, so the time moved to the stages before it; the event log does not attribute it further.

**DP3.** The four feature tables took 11 % less time in total (1,368 to 1,218 s in the log: user 443 to 423 s, account 364 to 329 s, device 352 to 285 s, merchant 209 to 181 s). DP3 does not spill in either profile. The shuffle volume is unchanged (166.5 GB), and the Optimised run used 400 instead of 200 tasks for each window shuffle.

![DP3 Baseline stage 8](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/19_dp3_baseline_stage08_shuffle_read_write.png)

*Figure C14. Stage 8 of the DP3 Baseline application (batch `ab-20261213065156-baseline-feat-r261213065159`): 200 tasks, duration median 23.97 s and maximum 34.55 s, shuffle write median 116.01 MiB / 1,860,568 records.*

![DP3 Optimised stage 13](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/20_dp3_optimized_stage13_shuffle_read_write.png)

*Figure C15. Stage 13 of the DP3 Optimised application `app-20261213165939512-0259` (batch `ab-20261213065156-optimized-feat-r261213065159`), the same window shuffle as Figure C14: 400 tasks, duration median 6.83 s and maximum 18.26 s, shuffle write median 57.98 MiB / 930,030 records. Both stages write about 22.6 GiB in total. AQE did not merge these partitions, because 58 MiB is below the 128 MiB advisory size of the next read.*

Twice as many tasks halved the data per task and cut the median task from 24 s to 7 s. Stage time is not reduced in the same proportion, because the stage now needs more waves of tasks on the same 24 to 28 cores.

#### 6.1.4 Cost

The eight transformation batches used 129.78 DCU-hours in the Baseline and 96.48 in the Optimised profile, 25.7 % less; Gold alone accounts for 29.75 of the 33.30 DCU-hours saved. The eight validator batches used 39.87 and 37.34 DCU-hours (`evidence/dataproc_usage.json`).

#### 6.1.5 Correctness

**Per-run validation.** All 260 rules passed for each profile (54 + 60 + 93 + 53, 0 FAIL). The reports carry the same observed value for every one of the 260 rules in both profiles: row counts of all tables, duplicate and orphan counts, SCD2 invariants, the population of every feature table and the four point-in-time recomputations (`evidence/validation_reports/`).

**No row-level comparison.** The read-only comparator [`compare_campaign_outputs.py`](../../ops/gcp/compare_campaign_outputs.py) compares two campaigns table by table on logical keys with a floating-point tolerance. It was run for the 5 GB rehearsal (§6.1.8) but **not** for this campaign: at 100 GB it would need a further batch of several hours, and the owner decided against it. This campaign therefore shows that both profiles pass the same rule set with identical observed values. It does not show that every row and every aggregated value is equal; in particular, float aggregates whose summation order depends on the partitioning (the reason the earlier 100 GB Gold result was not adopted, §6.1.8) were not compared.

#### 6.1.6 Run-to-run variation

The validators ran the same code with the same settings in both campaigns (§6.1.1):

| Validator | Baseline campaign | Optimised campaign | Change |
|---|---:|---:|---:|
| Bronze | 657.6 s | 530.4 s | −19.3 % |
| Silver | 1,488.1 s | 1,482.7 s | −0.4 % |
| Gold | 1,450.3 s | 1,382.2 s | −4.7 % |
| Features | 1,092.0 s | 1,034.7 s | −5.3 % |

Identical jobs varied by 0.4 to 19 % between the two campaigns, and all four were faster in the second, Optimised, half of the day. Against this:

- The Gold difference (−36.4 %) is far larger than any validator difference, and the mechanisms behind it are visible in the event log: less spill, fewer shuffled bytes, more broadcast joins and no failed stage.
- The Silver (−7.1 %) and DP3 (−10.8 %) differences are of the same order as the variation and point in the same direction as the validators. They are consistent with less spill (Silver) and smaller tasks (DP3), but one trial cannot separate them from run-to-run effects.
- The Bronze difference (−3.0 %) is smaller than the variation.

#### 6.1.7 Interpretation

At 100 GB the Optimised profile ran the whole pipeline in 19.7 % less DagRun time and 25.7 % fewer DCU-hours, and both profiles passed the same 260 rules with the same observed values. The gain is concentrated where the Baseline spilled: Gold, and specifically the OBT, whose 200-partition shuffle spilled 76 GiB and whose write lost a stage to fetch timeouts. Raising the shuffle partitions to put the largest shuffle near 100 MB per partition removed most of the spill, and salting the date-partitioned writes bounded the largest writer task. Where the Baseline did not spill (DP1, DP3) the profile changed little.

What the campaign does not establish: a ranking from repeated trials, the effect of each setting on its own (the Optimised Gold run changes AQE, the partition count and the write layout together), and row-level equivalence of the outputs.

#### 6.1.8 Earlier campaigns

Two earlier Baseline and Optimised campaigns used other revisions of the Optimised profile. They are summarised here because they explain the current settings.

**5 GB rehearsal `ab-20261110225456` (2026-11-10/11).** Optimised meant AQE with 200 partitions and a 64 MiB advisory size (Gold 400 partitions). All six DagRuns succeeded, all 260 rules passed in both profiles, and the read-only comparison batch `c1-20261110225456` found all 34 tables `SEMANTIC_EQUIVALENT` within a float tolerance of 1e-12 relative and 1e-9 absolute. The Optimised profile was not faster: application runtime changed by +29.5 % (Bronze), +47.7 % (Silver), +6.7 % (Gold) and +22.8 % (DP3), while the validators also varied by 6 to 54 %. At 5 GB nothing spilled, and coalescing to 64 MiB left 4 of DP3's 8 large shuffle stages with 9 to 23 tasks on 24 cores. Evidence: [`rehearsal-5gb-ab-20261110225456/`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/README.md).

**Earlier 100 GB attempt (v1 dataset).** Silver with 304 partitions and no AQE was 31.6 % slower than the Baseline; Gold with AQE and 400 partitions was 23.1 % faster, but three float columns differed and the result was not adopted under the exact-equality rule of that campaign. Its Baseline Gold also lost an executor's shuffle output with a `FetchFailedException`. Source: [archived optimisation matrix](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/spark/OPTIMIZATION_MATRIX.md).

The current profile follows from both: the partition count is sized from the measured shuffle volume of each stage at 100 GB instead of a fixed 200, the advisory size is 128 MiB so that small shuffles are not merged far below the core count, the DP1 `performance` allocation profile was dropped after it was slower in both earlier runs, and the write layout of the transaction-grain tables is salted.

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
| v1 | 2026-12-05 14:10:44 | `71f9e60d…` insert (LSN 26,655,256), `f3d4d514…` insert (LSN 26,655,816) | `lh-dp1-inc-20261205-p1a` wrote Bronze v1 |
| v2 | 2026-12-05 14:56:38 | `41c95177…` insert (LSN 26,657,176), `71f9e60d…` update to `failed` (LSN 26,658,704) | `lh-dp1-inc-20261206-f0` wrote Bronze v2 (§6.4) |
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
| `lh-dp1-inc-20261206-f0` | 18:55:11–18:58:41 | 3 min 29 s | 1.037 | Landing v2 applied as Bronze `transactions` v2 (2 rows) |
| `lh-dp2-inc-20261206-f0` | 19:00:00–19:38:14 | 38 min 13 s | 18.91 | 128/128 gates PASS; `changed_bronze_rows: 3`; `obt: '1 dates'`; Silver `transactions` v2; Gold `fact_transactions` v1 |
| `lh-dp3-inc-20261206-f0` | 19:39:13–19:50:37 | 11 min 24 s | 4.908 | 32/32 gates PASS; `tail_start` 2026-12-05 14:03:51.200264Z; the 4 feature tables at v2 |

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

- **One trial per profile.** The Baseline ran first and the Optimised profile about six hours later. Identical validator jobs varied by up to 19 % between the two halves, so the Bronze, Silver and DP3 differences cannot be attributed to the profile from this campaign alone.
- **No row-level comparison.** The comparator was not run at 100 GB. Both profiles passed the same 260 rules with identical observed values, but equality of every row and of float aggregates was not checked (§6.1.5).
- **Settings changed together.** The Optimised Silver and Gold runs change AQE, the partition count and the write layout at once, so the share of each in the result is not known.
- **Runtime patch levels differ.** Baseline Bronze and Optimised Gold ran on Dataproc 2.2.92, the other batches on 2.2.93.
- **Root cause of the Baseline fetch failures not isolated.** The timeouts recurred in both 100 GB Baseline runs and in no Optimised run, but the event log does not show why executor 0 stopped serving shuffle blocks.
- **Residual write skew.** The salted layout still leaves the busiest writer task at 3.5 times the median (§6.1.3), and the two Gold aggregates that read the OBT were slower in the Optimised run without a measured cause.
- **Validator settings follow the current profile.** Validator runtimes are a control within this campaign but are not comparable with the 5 GB rehearsal, whose validators ran under the earlier profile.
- **Stable lakehouse and campaign use different data.** The incremental evidence of §6.2 to §6.7 was produced on the 5 GB dataset; the incremental path has not been run at 100 GB.

## 8. Evidence index

**Campaign** (`evidence/` = [`docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156/`](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/README.md)).

| Evidence | Location in `evidence/` |
|---|---|
| Handoff and campaign manifests, both profiles (byte copies from GCS) | `manifests/<profile>/` |
| 8 validation reports (byte copies) | `validation_reports/` |
| Per-application Spark metrics and pair comparisons | `stage_reports/`, `stage_comparisons/` |
| AQE plan facts, coalescing, executor start | `derived_metrics.json` |
| Task statistics of the Gold write stages | `gold_write_stages.json`, `tools/stage_detail.py` |
| Applied properties, Dataproc usage, Airflow durations | `dataproc_usage.json`, `airflow_dagruns.json` |
| Sanitized excerpts of the six transformation task logs | `log_excerpts/` |
| Spark event logs (stored in GCS, not in the repository) | `EVENT_LOGS.sha256` |
| 31 screenshots with purpose, identity and SHA-256 | [`screenshots/MANIFEST.md`](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/screenshots/MANIFEST.md) |
| Checksums of every file | `SHA256SUMS` |

The earlier 5 GB campaign, including its semantic comparison report, is in [`rehearsal-5gb-ab-20261110225456/`](../evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/README.md).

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
