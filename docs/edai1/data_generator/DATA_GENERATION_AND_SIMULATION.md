# Data Generation and Simulation

## Contents

1. [Overview](#1-overview)
2. [Generator architecture](#2-generator-architecture)
3. [How the transaction data acquires its problems](#3-how-the-transaction-data-acquires-its-problems)
4. [Deterministic sharding and immutable publication](#4-deterministic-sharding-and-immutable-publication)
5. [The canonical-100gb-v2 run](#5-the-canonical-100gb-v2-run)
6. [Configured properties measured on the published data](#6-configured-properties-measured-on-the-published-data)
7. [Streaming simulation](#7-streaming-simulation)
8. [Reproducing the dataset](#8-reproducing-the-dataset)
9. [Limitations](#9-limitations)

## 1. Overview

The platform's pipelines need input that behaves like real e-wallet payment data
and that can be regenerated exactly. Real payment data is skewed in time, channel
and merchant; it carries high-cardinality identifiers; its schema changes over
time; it contains duplicate records from retries; and its streaming form arrives
late and out of order. The generators in this repository synthesise all of these
problems on purpose, from a versioned configuration and a fixed seed, so that
every downstream result can be traced back to a known input.

The final project dataset is **`canonical-100gb-v2`**: 3,721 shards,
100,050,931,097 bytes of Parquet, 372.1 million logical transactions and 7.442
million deliberate duplicates, published to
`gs://ewallet-data-ai-platform-hg26-data/source/canonical-100gb-v2` on
2026-12-12/13. Section 5 describes the run; Section 6 shows a full scan of the
published Parquet that measures each configured problem.

The 5 GB rehearsal dataset `rehearsal-5gb-v1`, generated with the same code, is the input of
the DP1 to DP3, storage, governance and Feature Store results currently reported
in the other EDAI-1 documents, until those campaigns are rerun on
`canonical-100gb-v2`. `canonical-100gb-v1` is retired.

## 2. Generator architecture

The offline generator builds one bounded population of users, accounts, merchants,
devices and transactions in memory and writes it as Parquet. To reach 100 GB on a
laptop, a sharded layer runs that generator many times on small, independently
seeded populations and publishes every shard to GCS before the next ones are
generated. Nothing larger than one shard is ever held in memory or on local disk.

```mermaid
flowchart TB
    CFG["Generator configuration<br/>settings_merchant_history.yaml"] --- PLAN["Shard plan<br/>digest, global seed, 3,721 shards"]
    PLAN --- WORK["8 worker processes<br/>one shard each, own seed"]
    WORK --- STAGE["Local staging<br/>shard-NNNNN/ with 10 Parquet files"]
    STAGE --- UP["6 upload threads<br/>create-only, size and MD5 verified"]
    UP --- SHM["Per-shard manifest<br/>_control/shards/shard-NNNNN.json"]
    SHM --- FIN["Dataset manifest, status COMPLETE<br/>_control/dataset_manifest.json"]
    FIN --- GATE["Source gate<br/>verify_source_dataset"]
    FIN --- PROP["Property scan<br/>verify_dataset_properties"]
    GATE --- DP1["DP1 Source to Bronze"]
```

| Component | Responsibility | Implementation |
|---|---|---|
| Offline generator | Entities, transactions and every configured problem for one population | [`generate_offline_datasets`](../../../data_platform/generation/src/offline/offline_generator.py#L593-L684) |
| Fraud injector | Fraud scenarios and one label per logical transaction | [`inject_fraud`](../../../data_platform/generation/src/offline/fraud.py#L381) |
| Merchant history | Synthetic merchant snapshots for the SCD Type 2 dimension | [`generate_merchant_history`](../../../data_platform/generation/src/offline/merchant_history.py#L126) |
| Planner | Plan digest and per-shard seeds | [`build_shard_plan`](../../../data_platform/generation/src/sharded/planner.py#L33-L77), [`derive_shard_seed`](../../../data_platform/generation/src/sharded/planner.py#L78-L94) |
| Shard generator | One shard into local staging, with row counts, bytes, SHA-256, MD5 and schema fingerprints | [`generate_shard`](../../../data_platform/generation/src/sharded/generator.py#L121-L194) |
| Publisher | Create-only upload, shard manifests, final dataset manifest | [`DatasetPublisher`](../../../data_platform/generation/src/sharded/manifest.py#L48-L319) |
| Coordinator CLI | Resume scan, bounded generation and upload pipeline, finalisation | [`generate_source_dataset.py`](../../../ops/gcp/generate_source_dataset.py) |
| Dataset registry | Version, bucket, seed, shard count, size tolerance, generator configuration | [`dataset_identity.py`](../../../data_platform/config/dataset_identity.py#L70-L78) |
| Source gate | Identity and integrity of the published objects | [`verify_source_dataset.py`](../../../ops/gcp/verify_source_dataset.py) |
| Property scan | The configured problems, measured in the Parquet columns | [`verify_dataset_properties.py`](../../../ops/gcp/verify_dataset_properties.py) |

The design keeps two questions apart. The source gate asks whether the published
bytes are exactly the bytes the plan produced. The property scan asks whether
those bytes contain the behaviour the configuration asked for. A dataset can pass
the first and fail the second (a correct copy of a wrong generator), so both run.

## 3. How the transaction data acquires its problems

All offline settings live in one file,
[`settings_merchant_history.yaml`](../../../data_platform/generation/config/settings_merchant_history.yaml).
It is the base configuration plus the `merchant_history` block, which adds a tenth
table without changing the other nine. The registry pins this file for
`canonical-100gb-v2`, and the plan records its SHA-256
(`aa9c0ee2…6e12`) so that the source gate rejects a dataset generated from any
other version of it.

Within one population, `generate_offline_datasets` applies the problems in a fixed
order, and the order matters:

1. **Base transactions.** [`generate_transactions`](../../../data_platform/generation/src/offline/offline_generator.py#L304)
   draws users, accounts, devices and merchants for 100,000 transactions in the
   fixed event-time window 2026-01-01 to 2026-05-31.
2. **Channel and merchant skew** are decided as each transaction is drawn. A share
   `skew_ratio_channel = 0.60` of users is app-loyal and uses the app with
   probability `channel_loyal_weight = 0.9`; the other users pick uniformly among
   app, web and ATM ([L327-L342](../../../data_platform/generation/src/offline/offline_generator.py#L327-L342)).
   The first 5% of the shard's merchants receive 80% of merchant picks
   ([L375-L383](../../../data_platform/generation/src/offline/offline_generator.py#L375-L383)).
3. **Hour skew.** [`apply_skew`](../../../data_platform/generation/src/offline/offline_generator.py#L548-L559)
   moves `skew_ratio_hour = 0.75` of the rows into one of seven
   [peak hours](../../../data_platform/generation/src/offline/offline_generator.py#L51)
   (07, 08, 09, 12, 18, 19, 20).
4. **Fraud.** `inject_fraud` mutates transactions for four scenarios (velocity,
   amount anomaly, account takeover, merchant burst) at a target prevalence of 2%,
   and writes `fraud_labels` with one row per transaction. It runs
   [before duplication](../../../data_platform/generation/src/offline/offline_generator.py#L626-L642)
   so that every `transaction_id` is still unique and labels stay at logical grain.
5. **Duplicates.** [`apply_duplicates`](../../../data_platform/generation/src/offline/offline_generator.py#L562-L568)
   samples `duplicate_rate_offline = 0.02` of the rows and appends copies whose
   `ingested_at` is 1 to 29 seconds later. Every other column is identical, which
   is what an at-least-once ingestion retry produces.
6. **Schema evolution.** [`split_transaction_schema_versions`](../../../data_platform/generation/src/offline/offline_generator.py#L571-L590)
   writes rows before the cutover `2026-03-15T00:00:00` to `transactions_v1`
   without the `channel` column and the rest to `transactions_v2` with it. The
   column is physically absent from V1 rather than written as null, so DP1 has to
   reconcile two real schemas. The function refuses to produce an empty version.
7. **Merchant history.** Last, and on a private random state, `generate_merchant_history`
   writes monthly snapshots in which a merchant changes its name or category once
   (probability 0.2) or twice (0.1). Running it last is why the nine original
   tables are identical with or without the extension.

The streaming settings in the same file (`late_arrival_rate`,
`duplicate_rate_stream`, burst windows) are not used by the offline generator;
Section 7 covers them.

## 4. Deterministic sharding and immutable publication

**Plan and seeds.** `build_shard_plan` turns the dataset version, global seed,
shard count, per-shard sizes and the configuration hash into a canonical JSON plan
and its SHA-256 digest. `derive_shard_seed` hashes the version, global seed, plan
digest and shard ID into a 32-bit seed, and
[`_shard_config`](../../../data_platform/generation/src/sharded/generator.py#L85-L99)
uses it for both the population and the fraud injector. A shard therefore has the
same content whatever worker generates it, in whatever order, on whatever retry.
The [deterministic sharding report](../novel_ideas/01_DETERMINISTIC_SHARDING.md)
covers this mechanism in depth.

**Generation and upload pipeline.**
[`generate_and_publish_shards`](../../../ops/gcp/generate_source_dataset.py#L124-L217)
keeps at most `--workers` shards in generation at once in a process pool, and
consumes their results in shard order. Each finished shard is handed to a thread
pool of `--publish-workers` uploaders; at most twice that many shards wait for
upload, which bounds local disk use. Uploads of different shards touch disjoint
objects, so running them concurrently does not change what is published. On any
exception both pools are cancelled and the error is raised.

**Create-only upload.**
[`_verify_or_write_file`](../../../data_platform/generation/src/sharded/manifest.py#L152-L183)
checks the local file's MD5 against the shard manifest, then either writes the
object with an if-absent precondition or, if the object already exists, requires
its size and MD5 to match. A published object is never overwritten; a mismatch
stops the run with `ObjectConflictError`.
[`publish_shard`](../../../data_platform/generation/src/sharded/manifest.py#L184-L225)
writes the shard manifest only after all ten objects are verified, re-reads it,
and only then deletes the local staging copy.

**Resume.** Before generating anything,
[`find_missing_shards`](../../../ops/gcp/generate_source_dataset.py#L101-L122)
checks every shard manifest in parallel and schedules only the missing shards. An
interrupted run is resumed by rerunning the same command; a shard regenerated
after an interruption is compared with any objects it had already uploaded.

**Finalisation.** [`finalize`](../../../data_platform/generation/src/sharded/manifest.py#L227-L319)
requires all shard manifests, aggregates rows, bytes, schema fingerprints and the
file list of every table, and writes `_control/dataset_manifest.json` with status
`COMPLETE`, again create-only. Downstream pipelines read only finalised datasets.

**Registry lock.** A canonical version may be published only while the registry
marks it `publishable`. `canonical-100gb-v2` was publishable during this run and
was locked in commit `9ffb1ba4` after the source gate passed; the same commit pins
its manifest SHA-256 in the campaign CLI, so every DP1 to DP3 campaign verifies it
reads exactly these bytes.

## 5. The canonical-100gb-v2 run

### 5.1 Plan

| Parameter | Value |
|---|---:|
| Dataset version | `canonical-100gb-v2` |
| Global seed | 7001 |
| Shards | 3,721 |
| Users / merchants / logical transactions per shard | 12,500 / 300 / 100,000 |
| Target and accepted range | 100,000,000,000 bytes, ±5% |
| Plan digest | `3614d6f6c8ba71537fda77dbdf782e5572c13fba1167837706af70a59525094a` |
| Configuration SHA-256 | `aa9c0ee26af56a99870dc0058852e4b9fa5c2d11cd656a2433057aa80e946d12` |

The shard count comes from a calibration run that generated sample shards and
measured 268.75 bytes per logical transaction, so 3,721 shards of 100,000
transactions were expected to land near 100 GB.

### 5.2 Generation

The owner ran the coordinator on a 22-thread, 30 GB laptop with 8 generation
workers and 6 upload threads, from `main` at `9dc4ddbf`. The command and the plan
header are in the [log excerpt](../../evidence/edai1/data_generator/canonical-100gb-v2/raw/generate.excerpt.log).

![Generation complete](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-06_generation_complete.png)

*Figure 1. Terminal, end of `generate.log`. The last shards report
`generated, uploaded, verified`, finalisation prints
`dataset COMPLETE: 372100000 logical transactions, 100050931097 bytes`, and
`/usr/bin/time` reports a wall clock of 9:55:09, 1,916% CPU, 0 swaps and exit
status 0.*

The run took almost ten hours, about three times the three hours that the 9.2 MB/s
upload link alone would need. The average throughput, 100 GB in 9.9 hours or
about 2.8 MB/s, is well below that link, so upload was not the bottleneck;
generation was. A check during the run (not part of the published evidence) found
all 22 threads busy and the CPU thermally throttled, which is also why more
workers were not tried. The largest process stayed at 432 MB resident memory, so
memory was never a constraint.

### 5.3 Published layout

![GCS source tree and shard manifests](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-07a_gcs_source_tree_control_shards.png)

*Figure 2. GCS Console, bucket `ewallet-data-ai-platform-hg26-data`. The folder
tree shows `source/canonical-100gb-v2/` with `_control/` and ten table folders
(`accounts` to `users`, including `merchant_history`). The right pane lists
`_control/shards/`, one 4.1 KB manifest per shard, created from 19:25 on
2026-12-12 onward.*

![transactions_v2 Parquet objects](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-07b_gcs_transactions_v2_parquet.png)

*Figure 3. GCS Console, `source/canonical-100gb-v2/transactions_v2/`. Each shard
contributes one `shard-NNNNN.parquet` object of about 6.4 to 6.5 MB
(`application/vnd.apache.parquet`). The layout is by dataset version, table and
shard, never by a business key, so the number of objects is fixed by the plan.*

### 5.4 Source gate

`verify_source_dataset` reads the dataset manifest and the plan and checks them
against the registry
([`check_registry_contract`](../../../ops/gcp/verify_source_dataset.py#L74-L99)):
plan digest, version, shard count 3,721, global seed 7001, configuration hash, and
total bytes inside the ±5% range. It then lists the whole prefix
([`check_object_inventory`](../../../ops/gcp/verify_source_dataset.py#L102-L130))
and requires exactly the expected objects, no missing and no extra ones, each
with the size and MD5 recorded in the manifest.

![Source gate PASS](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-08_source_gate_pass.png)

*Figure 4. Terminal, `verify_source_dataset` for `canonical-100gb-v2`
([raw report](../../evidence/edai1/data_generator/canonical-100gb-v2/raw/source-gate.json)).*

| Measured at the source | Value |
|---|---:|
| Status | `PASS` |
| Physical bytes | **100,050,931,097** (0.05% over target) |
| Shards / shard manifests | 3,721 / 3,721 |
| Parquet objects | 37,210 (10 tables × 3,721) |
| Logical transactions | 372,100,000 |
| Physical transaction rows | 379,542,000 |
| Merchant-history rows | 6,697,800 |
| Dataset manifest SHA-256 | `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b` |

The gate establishes that the published bytes are complete, unaltered and
produced by the pinned plan and configuration. It says nothing about the content
of the columns; that is the property scan.

## 6. Configured properties measured on the published data

### 6.1 How the scan works

`verify_dataset_properties` reads every shard straight from GCS with PyArrow,
loading only the columns it needs, in a pool of worker processes.
[`profile_shard`](../../../ops/gcp/verify_dataset_properties.py#L79-L111)
concatenates V1 and V2, identifies duplicates by `transaction_id`, then measures
on the deduplicated (logical) rows: hour counts, channel counts, the share of the
shard's 15 most frequent merchants, fraud labels, and merchant-history versions.
All counts are additive, so [`merge`](../../../ops/gcp/verify_dataset_properties.py#L114-L132)
sums them and [`evaluate`](../../../ops/gcp/verify_dataset_properties.py#L135-L188)
compares each total with a value derived from the same configuration file. The
expected values are computed, not typed in: for example the expected app share is
`0.60 × 0.9 + 0.40 / 3 = 0.673`, and the expected peak-hour share is
`0.75 + 0.25 × 7/24 = 0.823`.

![Property scan progress](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-09b_properties_progress_3721_shards.png)

*Figure 5. Terminal, property scan progress (UTC timestamps). The scan read all
3,721 shards, from 02:55 to 04:19 UTC on 2026-12-13 with 12 workers; it is a full
scan, not a sample.*

![Property scan result](../../evidence/edai1/data_generator/canonical-100gb-v2/screenshots/G-09b_properties_pass.png)

*Figure 6. Terminal, property scan result: totals (379,542,000 physical,
372,100,000 logical, 7,442,000 duplicates), 13 checks with configured and observed
values, and `STATUS: PASS`
([raw report](../../evidence/edai1/data_generator/canonical-100gb-v2/raw/properties.json),
[log](../../evidence/edai1/data_generator/canonical-100gb-v2/raw/properties.log)).*

### 6.2 Results

| Property | Configuration | Expected | Observed (full scan) |
|---|---|---:|---:|
| Duplicate rows | `duplicate_rate_offline: 0.02` | 7,442,000 | **7,442,000** |
| Duplicates repeat the transaction | only `ingested_at` differs | true | true |
| V1 has no `channel`, V2 has it | `schema_evolution.enabled` | false / true | false / true |
| Schema cutover | `2026-03-15T00:00:00` | V1 before, V2 from | V1 max 23:59:59.83 on 03-14, V2 min 00:00:00.0003 on 03-15 |
| Event-time window | 2026-01-01 to 2026-05-31 | inside | 2026-01-01 00:00:00.06 to 2026-05-31 23:59:58.88 |
| Peak-hour share | `skew_ratio_hour: 0.75` | ≥ 0.75 (about 0.823) | 0.8176 |
| App share of V2 transactions | `skew_ratio_channel: 0.60`, `channel_loyal_weight: 0.9` | 0.673 ± 0.03 | 0.6696 |
| Top 5% merchants' share | `merchant_skew_*: 0.05 / 0.80` | 0.80 ± 0.03 | 0.7906 |
| Fraud prevalence | `fraud.prevalence.target_rate: 0.02` | 0.02 ± 0.005 | 0.0200 |
| Merchants with one change | `one_change_probability: 0.2` | 0.2 ± 0.03 | 0.2023 |
| Merchants with two changes | `two_change_probability: 0.1` | 0.1 ± 0.03 | 0.0978 |

**Duplicates.** The 7,442,000 duplicate rows are exactly 2% of 372,100,000
logical transactions, which matches the generator's per-shard rule
`int(100,000 × 0.02) = 2,000` times 3,721 shards. For every repeated
`transaction_id`, merchant, amount, event time and channel are identical, so these
are true retries rather than colliding IDs. This is the input that DP2's
deduplication must reduce from 379,542,000 to 372,100,000 rows; whether it does so
on this dataset is shown in the batch-processing evidence, not here.

**Schema evolution.** V1 holds 183,469,563 rows and V2 196,072,437; both are
large, and the boundary is exact to the microsecond on both sides of the cutover.
Because `channel` is absent from every V1 file, the scan's schema check is a
physical fact about the Parquet footers, not an inference from nulls.

**Hour skew.** The seven peak hours hold about 43.46 million logical transactions
each, the other seventeen about 3.99 million each, a ratio of roughly 11 to 1.
The peak share of 0.8176 clears the configured 0.75 floor, which is the bound the
check enforces, but sits 0.005 below the analytical 0.823. The gap was not
investigated.

**Channel skew.** Only V2 rows have a channel: 128,707,484 app, 31,766,611 web
and 31,752,237 ATM. Web and ATM are almost equal, as the generator draws them with
the same probability; the app share is within 0.004 of its expected value.

**Merchant skew.** Merchants are generated per shard (300 each, 1,116,300 in
total), so the skew is measured per shard as the share of the 15 most frequent
merchants and then summed: 117,669,613 of 148,833,052 merchant transactions.
There is no single global set of "top merchants" across shards.

**Fraud and labels.** `fraud_labels` holds 372,100,000 rows, one per logical
transaction, and 7,442,000 of them are positive.

**Merchant history.** Of 1,116,300 merchants, 781,329 never change, 225,826
change once and 109,145 twice. Each merchant has six monthly snapshots, which
gives the 6,697,800 rows reported by the source gate.

Together with the source gate, the scan shows that the published 100 GB carries
the problems the configuration specifies, measured over all of it. It does not
show how the pipelines handle them.

## 7. Streaming simulation

The streaming generator
([`streaming_generator.py`](../../../data_platform/generation/src/streaming/streaming_generator.py))
emits transaction events from the same configuration file:

```yaml
base_events_per_min: 50
burst_multiplier: 30
burst_windows: ["12:00-12:20", "17:20-17:40"]
late_arrival_rate: 0.12
late_delay_min_max: [5, 1440]
duplicate_rate_stream: 0.015
```

A late event keeps its business event time while its arrival is delayed by 5
minutes to one day, so Flink can tell on-time, accepted-late and too-late events
apart with watermarks. A stream duplicate re-emits the same `transaction_id`, as a
producer retry would. Burst windows multiply the base rate thirty-fold.

The evidence for these behaviours so far is historical and comes from Flink
campaigns, not from `canonical-100gb-v2`:

- a functional replay of 600 unique events recorded 528 `ON_TIME` and 72
  `TOO_LATE`, exactly 12%;
- a 100 events/s campaign at Flink SHA `22c0c7f` received 12,180 raw records per
  profile, 12,000 logical events plus 180 duplicates, and accepted 12,000 unique
  records.

![100 EPS duplicate and dedup comparison](../../evidence/edai1/streaming/11_flink_100eps_comparison.png)

*Figure 7. Historical comparison at Flink SHA `22c0c7f`: identical input
digests, 12,180 raw records, 12,000 accepted unique records, and passing bounded
functional checks for both baseline and optimised jobs. It predates the 100 GB
dataset.*

Streaming results are analysed in the [Flink report](../streaming/FLINK_STREAMING.md).
Late arrival, stream duplicates and bursts will be measured again when the
streaming flow runs against the new dataset; this report will not claim them for
`canonical-100gb-v2` before then.

## 8. Reproducing the dataset

The [canonical-100gb-v2 runbook](../../runbooks/edai1/cloud/canonical_100gb_v2_runbook.md)
has the full procedure. In short, from the repository root:

```bash
uv run --locked --project data_platform/generation python -u -m ops.gcp.generate_source_dataset \
  --config data_platform/generation/config/settings_merchant_history.yaml \
  --environment gcp --dataset-version canonical-100gb-v2 --global-seed 7001 \
  --shard-count 3721 --users-per-shard 12500 --merchants-per-shard 300 \
  --transactions-per-shard 100000 --workers 8 --publish-workers 6 \
  --staging-dir ~/ewallet-gen-staging --execute

uv run --locked --project data_platform/generation python -m ops.gcp.verify_source_dataset \
  --bucket ewallet-data-ai-platform-hg26-data --dataset-version canonical-100gb-v2 \
  --output source-gate.json

uv run --locked --project data_platform/generation python -u -m ops.gcp.verify_dataset_properties \
  --dataset-version canonical-100gb-v2 --workers 12 --output properties.json
```

The generation command now refuses this version, by design: the registry no
longer marks it publishable, and the published prefix is immutable. Generation is
deterministic for a given plan, so the same version, seed and parameters always
produce the same shards; a new run therefore needs a new dataset version (a
reviewed registry change), whose different version string yields a different plan
digest and different shard seeds. Without `--execute` the generator prints the
plan and stops. Leftover `shard-NNNNN/` directories in the staging folder
from an interrupted run must be removed before resuming.

## 9. Limitations

- The data is synthetic. Fraud scenarios and traffic shapes are controlled test
  behaviour, not a statistical model of a real wallet.
- Merchants, users and their skew are shard-local. The 100 GB dataset is 3,721
  populations of 12,500 users and 300 merchants, not one population of 46.5
  million users with a global merchant ranking.
- The peak-hour share is 0.005 below its analytical value; the check enforces only
  the configured floor, and the cause was not investigated.
- The generation and scan logs do not record the Git SHA; the revision is the
  `main` HEAD at the time the owner started them.
- Streaming late arrival, duplicates and bursts are not yet measured on
  `canonical-100gb-v2` (Section 7).
- The DP1 to DP3 results reported elsewhere still use `rehearsal-5gb-v1` until the
  campaigns are rerun on this dataset.
