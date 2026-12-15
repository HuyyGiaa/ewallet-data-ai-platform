# Schema Design

This is the schema-design report for the EDAI-1 lakehouse. It covers the 100 GB campaign:

| Identity | Value |
|---|---|
| Benchmark | `ab-20261213065156` |
| Spark profile | `optimized` |
| Dataset version | `canonical-100gb-v2` |
| Pipeline Git SHA | `49d3117143efbd6830bdb4b1061657dc53c4667d` |
| GCS bucket | `ewallet-data-ai-platform-hg26-data` |
| Source manifest SHA-256 | `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b` |

How the campaign ran is described in [Batch Processing and Orchestration](../BATCH_PROCESSING_AND_ORCHESTRATION.md). The 100 GB evidence (screenshots, Trino outputs and checksums) is in [`docs/evidence/edai1/schema/canonical-100gb/`](../../evidence/edai1/schema/canonical-100gb/MANIFEST.md).

**What was re-captured at 100 GB.** Before the Gold change of 2026-12-16 (below), the observed physical schema of the 100 GB campaign was identical to the one of the 5 GB rehearsal `ab-20261110225456`: the same 34 Delta tables with the same column names, types and nullability, and the same 10 Source datasets (§2.1). Everything that depends only on the schema was therefore not captured again:
- the ERDs (SC02–SC04) are rendered from the same contract and the same columns; only the provenance note in the DBML header changes;
- the per-zone inventory (SC01), the SCD2 `DESCRIBE` (SC05) and the naming classification (SC08) return the same rows.

These screenshots stay those of the 5 GB rehearsal, in [`docs/evidence/edai1/schema/rehearsal-5gb/`](../../evidence/edai1/schema/rehearsal-5gb/MANIFEST.md), and the same results were re-queried as text on the 100 GB metastore (§8). The checkpoints whose values depend on the data, SC06 (SCD2 runtime) and SC07 (feature timestamps), were captured again on the 100 GB tables.

**Gold change on 2026-12-16.** A Dataproc job ([`rewrite_gold_money.py`](../../../ops/gcp/rewrite_gold_money.py)) removed `gold_zone.dim_merchant` from the optimized run and rewrote the Gold money columns as `decimal` (§2.1). The core-gold and features validations ran again on the rewritten tables: 92/92 and 53/53 PASS. The observed schema was exported again and the DBML, the inventory and the registration SQL were rendered from it. The Gold ERD is drawn by [`render_gold_erd.py`](../../../data_platform/schema/render_gold_erd.py) (§3.4). Screenshots that show the Gold tables before this change (SC01, SC03, SC04, SC08) are PENDING recapture; the evidence of the change is in [`gold-erd-20261216/`](../../evidence/edai1/schema/gold-erd-20261216/raw/01_export.json).

| Row | Requirement | Section | Evidence | Status |
|---:|---|---|---|---|
| 34 | Tables of all zones | §2, §8 | SC01, SC02, SC03; 100 GB metadata output | IMPLEMENTED, RUNTIME_VERIFIED, OWNER_SCREENSHOT_PENDING (SC01, SC03) |
| 35 | Dimension with SCD Type 2 | §5 | SC05, SC06 (100 GB) | IMPLEMENTED, RUNTIME_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 36 | Feature tables with `event_timestamp` and `created` | §6 | SC07 (100 GB) | IMPLEMENTED, RUNTIME_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 37 | Dimension–fact relationships | §3 | SC02, SC03, SC04 | IMPLEMENTED, RUNTIME_VERIFIED (by validator rules), OWNER_SCREENSHOT_PENDING (SC03, SC04) |
| 38 | Naming convention | §7 | SC08; 100 GB metadata output | IMPLEMENTED, RUNTIME_VERIFIED, OWNER_SCREENSHOT_PENDING (SC08) |

## 1. Objectives and scope

The schema design has to make every table of the platform understandable and checkable. A reviewer should be able to:
1. see which tables exist in each zone and what they contain;
2. see how the analytical tables join, and which joins are guaranteed;
3. follow attribute history (SCD Type 2) and feature time (point-in-time features);
4. read a table's role from its name.

**Architecture.** The platform follows the Medallion architecture on GCS:
- Spark on Dataproc Serverless writes Delta tables per run;
- Airflow orchestrates the three batch pipelines DP1, DP2 and DP3;
- a local, read-only Trino exposes the cloud tables for inspection.

**Scope.** Everything reported here is the output of one campaign: `canonical-100gb-v2`, profile `optimized`, 43 physical tables. The `baseline` profile is not repeated and its Gold was not rewritten. No row-level comparison of the two profiles was run at 100 GB; before the Gold change both profiles passed the same 260 validator rules with identical observed values. After the change the optimized profile passes 259 rules ([validation reports](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/)).

## 2. Schema architecture

```mermaid
flowchart LR
    SRC["Source · Parquet<br/>hive.source_zone · 10"] ---|DP1| BR["Bronze · Delta<br/>delta.bronze_zone · 9"]
    BR ---|DP2 silver| SI["Silver · Delta<br/>delta.silver_zone · 9"]
    SI ---|DP2 gold| G["Gold core · Delta<br/>delta.gold_zone · 11"]
    SI ---|DP3| F["Historical features · Delta<br/>delta.gold_zone · 4"]
```

*Figure 1. Zones of the lakehouse, read left to right, with the Trino schema and table count of each. Edge labels name the pipeline that writes the zone on the right.*

| Zone | Trino schema | Tables | Format | Role |
|---|---|---:|---|---|
| Source | `hive.source_zone` | 10 | Parquet shards | Immutable synthetic input with a manifest. `transactions_v1` and `transactions_v2` are two physical schema versions of one logical table, so 10 datasets carry 9 logical tables |
| Bronze | `delta.bronze_zone` | 9 | Delta | Source-shaped ingestion. Bronze unions the two transaction versions by column name and adds a nullable `channel` to v1 |
| Silver | `delta.silver_zone` | 9 | Delta | Cleaned, typed and deduplicated tables. Event tables gain a date partition column |
| Gold core | `delta.gold_zone` | 11 | Delta | Dimensional model: 5 dimensions, 3 facts, 1 OBT, 1 analytical output, 1 user aggregate feature table |
| Historical features | `delta.gold_zone` | 4 | Delta | Point-in-time feature snapshots written by DP3 |
| **Total** | | **43** | | |

The Source manifest pins 3,721 Parquet shards and 100,050,931,097 bytes. Every pipeline run writes to its own root, `gs://ewallet-data-ai-platform-hg26-data/lakehouse/runs/<run id>/<zone>/<table>`. The expected tables of each zone are defined once, in [`schema_inventory.py`](../../../data_platform/contracts/schema_inventory.py). The observed-schema export, the DBML renderer and the DataHub publisher all compare against that module.

### 2.1 Same schema at 5 GB and 100 GB

The observed-schema export of the 100 GB campaign ([`01_export.json`](../../evidence/edai1/schema/canonical-100gb/raw/01_export.json)) was compared table by table with the 5 GB export it replaced. All 34 Delta tables have identical column lists, types and nullability, and the 44 datasets carry 323 fields in both. Only the data volume changed: the 100 GB tables hold about 20 times more rows (table below). This is the basis for keeping the schema-only screenshots of the 5 GB rehearsal.

After the Gold change of 2026-12-16 the export ([`01_export.json`](../../evidence/edai1/schema/gold-erd-20261216/raw/01_export.json)) holds 33 Delta tables and 43 datasets with 320 fields. `dim_merchant` is gone and these Gold columns changed type from `double`:

| Table | Columns | Type |
|---|---|---|
| `fact_transactions`, `obt_transaction_enriched` | `amount`, `old_balance`, `new_balance` | `decimal(18,2)` |
| `fact_balance_snapshot` | `closing_balance` | `decimal(18,2)` |
| `opt_merchant_performance` | `total_amount` | `decimal(28,2)` |
| `opt_merchant_performance` | `avg_amount` | `decimal(22,6)` |

The `feat_*` tables keep `double`.

**Tables.** Row counts are the observed values of the `non_empty` rules in the campaign's validation reports, which count each Delta table after it is written. Column counts are the observed physical schema.

| Zone | Table | Rows | Columns | Logical key | Purpose |
|---|---|---:|---:|---|---|
| Bronze / Silver | `users` | 46,512,500 | 6 / 6 | `user_id` | Customer identity and KYC |
| Bronze / Silver | `accounts` | 62,788,533 | 5 / 5 | `account_id` | Wallet accounts of a user |
| Bronze / Silver | `merchants` | 1,116,300 | 3 / 3 | `merchant_id` | Current merchant state |
| Bronze / Silver | `devices` | 53,280,633 | 5 / 5 | `device_id` | Devices of a user |
| Bronze / Silver | `transactions` | 379,542,000 / 372,100,000 | 15 / 16 | `transaction_id` | Payments and transfers. Silver removes controlled duplicates and adds `event_date` |
| Bronze / Silver | `balance_snapshots` | 362,206,337 | 3 / 3 | `(account_id, snapshot_date)` | Daily closing balance |
| Bronze / Silver | `login_events` | 372,078,281 | 5 / 6 | `login_id` | Login attempts. Silver adds `login_date` |
| Bronze / Silver | `fraud_labels` | 372,100,000 | 3 / 3 | `transaction_id` | Ground-truth labels, kept out of every feature |
| Bronze / Silver | `merchant_history` | 6,697,800 | 6 / 6 | `snapshot_id` | Merchant attribute snapshots, the SCD2 input |
| Gold | `dim_user`, `dim_account`, `dim_device` | 46,512,500 / 62,788,533 / 53,280,633 | 6 / 5 / 5 | entity id | Current-state dimensions |
| Gold | `dim_date` | 151 | 8 | `date_key` | Shared calendar |
| Gold | `dim_merchant_scd2` | 1,562,990 | 7 | `merchant_sk` | Merchant attribute history (§5) |
| Gold | `fact_transactions` | 372,100,000 | 17 | `transaction_id` | Central transaction fact |
| Gold | `fact_login_events` | 372,078,281 | 7 | `login_id` | Login fact |
| Gold | `fact_balance_snapshot` | 362,206,337 | 4 | `(account_id, snapshot_date)` | Daily balance fact |
| Gold | `obt_transaction_enriched` | 372,100,000 | 32 | `transaction_id` | Transaction fact with its dimension attributes |
| Gold | `opt_merchant_performance` | 1,116,300 | 9 | `merchant_id` | Merchant analytics output |
| Gold | `feat_user_90d` | 46,512,500 | 8 | `user_id` | 90-day user aggregate |
| Features | `feat_user_behavior` | 372,090,877 | 12 | `(user_id, event_timestamp)` | Point-in-time user behaviour |
| Features | `feat_account_behavior` | 372,090,877 | 13 | `(account_id, event_timestamp)` | Point-in-time account behaviour |
| Features | `feat_device_behavior` | 372,091,044 | 8 | `(device_id, event_timestamp)` | Point-in-time device behaviour |
| Features | `feat_merchant_behavior` | 148,826,880 | 10 | `(merchant_id, event_timestamp)` | Point-in-time merchant behaviour (payments only) |

The `merchant_history` row count of Silver and the `dim_merchant_scd2` count are not reported by a `non_empty` rule as a number; they come from the Bronze report and from the Trino query of SC06.

**Partitioning.** Seven tables are partitioned by a date column:
- `event_date`: Silver `transactions`, and Gold `fact_transactions`, `fact_login_events` and `obt_transaction_enriched`;
- `login_date`: Silver `login_events`;
- `snapshot_date`: Silver `balance_snapshots` and Gold `fact_balance_snapshot`.

**Schema evolution.** `transactions_v1` has no `channel` column, and `transactions_v2` has one. Bronze holds 15 columns because it adds `channel` to v1 as a nullable column before the union. Silver normalizes a missing channel to `UNKNOWN`; the Silver rules `transactions.channel_not_null` and `transactions.valid_channel` both report 0 violations.

## 3. Logical data modeling

### 3.1 Three different things

| Layer | What it is | Where it lives | How it is checked |
|---|---|---|---|
| Logical relationships | Keys, references and cardinalities of the data model | [`schema_relationships.yml`](../../../data_platform/contracts/relationships/schema_relationships.yml), rendered as DBML `Ref`s | The renderer refuses a reference whose columns or types do not match the observed schema |
| Physical schema | Column names, types, nullability and partition columns of each Delta or Parquet table | Delta transaction logs and Parquet footers, exported to `observed_schemas.json` | Trino `DESCRIBE` and `information_schema` (SC01, SC05, SC07) |
| Referential integrity | Whether the rows actually satisfy each logical reference | Spark validator rules in the campaign's validation batches | Each rule's result in the committed validation reports; all PASS |

Delta Lake declares no primary or foreign key. Every column of the observed tables is physically nullable. The DBML `pk`, `Ref`, `not null` and `null` markers therefore describe the **logical** model and the business rules: `not null` on a referencing column means that the validator requires the value, not that the storage enforces it. The DBML files say this in their header. Integrity holds for every run that passes the validators.

### 3.2 Coverage of the contract

| Model | Tables | References | Enforcement |
|---|---:|---:|---|
| Silver | 9 | 12 | 12 validated |
| Gold core and historical features | 15 | 20 | 19 validated (15 core, 4 features), 1 builder-only |
| **Total** | **24** | **32** | **31 validated, 1 builder-only** |

A **validated** reference names the rule that checks it, for example `fact_transactions.merchant_id_exists_in_dim_merchant_scd2`. The renderer refuses to draw a validated reference unless that rule PASSed in the optimized profile of this campaign. All 31 did at 100 GB.

The one **builder-only** reference is `obt_transaction_enriched.transaction_id` to `fact_transactions`. It has no orphan rule. Its completeness rests on unique keys and the population rule `fact_transactions_count_equals_obt_transaction_enriched_count`.

### 3.3 Silver logical model

Silver keeps the operational entities and their natural keys. `users` is the root. `accounts` and `devices` reference it. `transactions` references users, accounts, devices and merchants. `login_events`, `balance_snapshots`, `fraud_labels` and `merchant_history` reference their owning entity.

Two transaction references are **optional**:
- `merchant_id` is required only for payments;
- `counterparty_account_id` is required only for transfers.

The contract marks them `nullable: true`. The validator checks them as conditional requirements (`merchant_id_required_for_payment`, `counterparty_account_id_required_for_transfer`) plus an orphan rule on the non-null values.

### 3.4 Gold dimensional model

Gold is a **fact constellation**:

| Group | Tables | Notes |
|---|---|---|
| Facts | `fact_transactions`, `fact_login_events`, `fact_balance_snapshot` | Many-to-one references to the shared dimensions; `date_key` joins `dim_date` |
| Dimensions | `dim_user`, `dim_account`, `dim_device`, `dim_date`, `dim_merchant_scd2` | `dim_account` and `dim_device` reference `dim_user`, forming a small snowflake |
| OBT | `obt_transaction_enriched` | One row per transaction with the attributes of five dimensions, one-to-one with the fact |
| Analytical outputs | `opt_merchant_performance`, `feat_user_90d` | One row per merchant or user, one-to-one with their dimension and complete (count-equality rules) |
| Historical features | four `feat_*_behavior` tables | Many-to-one to their entity dimension (§6) |

`fact_transactions` carries the two optional references of Silver: `merchant_id` to `dim_merchant_scd2` and `counterparty_account_id` to `dim_account`. `merchant_id` of `dim_merchant_scd2` is a business key, declared under `business_keys` in the contract; a reference to it resolves to the current version. Transactions reach the merchant version valid at their event time through an as-of join (§5).

Cardinality is derived from the keys, never from column names. A reference is many-to-one unless the referencing column is the child's whole key. The renderer fails if a reference targets neither the parent's whole key nor its declared business key, or if the column types differ.

The Silver ERD below was captured on the 5 GB rehearsal; the 100 GB `silver.dbml` has the same tables, columns, keys and references ([`silver.dbml`](../../../data_platform/schema/generated/silver.dbml)). The Gold ERDs are drawn by [`render_gold_erd.py`](../../../data_platform/schema/render_gold_erd.py) from the schema the Gold builders return on the observed Silver schemas, with the keys and references of the contract. The same script writes [`gold_postgres.sql`](../../../data_platform/schema/generated/erd/gold_postgres.sql), a PostgreSQL DDL of the 11 Gold core tables that [`gold_erd_postgres.sh`](../../../scripts/schema/gold_erd_postgres.sh) loads for the DBeaver ER diagram.

![SC02: Silver logical ERD with 9 tables and 12 references](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC02_silver_erd_5gb.png)

*Figure 2 (SC02). Silver logical ERD, `silver.dbml` imported at dbdiagram.io. 9 tables with their observed columns, logical keys and the 12 validated references. `transactions` is the hub; `merchant_id` and `counterparty_account_id` are the two optional references.*

![SC03: Gold core ERD with 5 dimensions and 3 facts](../../evidence/edai1/schema/gold-erd-20261216/rendered/gold_core_erd.png)

*Figure 3 (SC03). Gold core ERD: 5 dimensions and 3 facts with their 11 references. `fact_transactions.merchant_id` references the business key of `dim_merchant_scd2`. Money columns are `decimal(18,2)`. DBeaver capture of the same tables: PENDING.*

![SC04: Gold derived tables and the tables they reference](../../evidence/edai1/schema/gold-erd-20261216/rendered/gold_derived_erd.png)

*Figure 4 (SC04). Gold derived tables: `obt_transaction_enriched` one-to-one with `fact_transactions`, `feat_user_90d` with `dim_user`, and `opt_merchant_performance` with the business key of `dim_merchant_scd2`. DBeaver capture: PENDING.*

## 4. Schema contracts and generation

```mermaid
flowchart LR
    INV["schema_inventory.py<br/>expected tables"] --- EXP
    CM["campaign documents<br/>checksum chain"] --- EXP["export_observed_schemas.py<br/>Delta logs and Parquet footers"]
    EXP --- OBS[("observed_schemas.json")]
    REL["schema_relationships.yml<br/>keys, refs, rules"] --- R
    VR["validation reports<br/>optimized profile"] --- R
    OBS --- R["render_schema_diagrams.py<br/>validate, then render"]
    R --- DBML["silver.dbml, gold.dbml"]
    R --- INVMD["SCHEMA_INVENTORY.md"]
    R --- SQL["trino_register_tables.sql<br/>trino_metadata_queries.sql<br/>trino_provenance_queries.sql"]
```

*Figure 5. Inputs on the left feed the exporter and the renderer; the generated files on the right are written only after every input is validated.*

| Component | Path | Responsibility |
|---|---|---|
| Zone inventory | [`data_platform/contracts/schema_inventory.py`](../../../data_platform/contracts/schema_inventory.py) | Expected tables of every zone for a dataset version |
| Relationship contract | [`data_platform/contracts/relationships/schema_relationships.yml`](../../../data_platform/contracts/relationships/schema_relationships.yml) | Logical keys, unique keys, references (with nullability, enforcement and validator rule), table groups and column notes |
| Table contracts | [`data_platform/contracts/*.yml`](../../../data_platform/contracts/) | Quality rules of selected tables, for example [`gold_dim_merchant_scd2.yml`](../../../data_platform/contracts/gold_dim_merchant_scd2.yml) |
| Observed-schema export | [`data_platform/schema/export_observed_schemas.py`](../../../data_platform/schema/export_observed_schemas.py) | Metadata-only export of one verified campaign profile |
| Renderer | [`data_platform/schema/render_schema_diagrams.py`](../../../data_platform/schema/render_schema_diagrams.py) | Validates every input, then writes the DBML, the inventory and the Trino SQL. Its default campaign is `ab-20261213065156` / `canonical-100gb-v2` |
| Generated artifacts | [`data_platform/schema/generated/`](../../../data_platform/schema/generated/README.md) | `observed_schemas.json`, `silver.dbml`, `gold.dbml`, [`SCHEMA_INVENTORY.md`](../../../data_platform/schema/generated/SCHEMA_INVENTORY.md) and the three Trino SQL files |
| Evidence queries | [`data_platform/schema/sql/schema_evidence_queries.sql`](../../../data_platform/schema/sql/schema_evidence_queries.sql) | Hand-written, read-only SCD2 and feature queries |
| Trino runtime | [`infra/docker/schema-viz/`](../../../infra/docker/schema-viz/compose.yml) | Compose stack, catalogs, access rules, `run_sql.sh`, the 5 GB and 100 GB metastore overrides |

**Observed schema.** The exporter reads only metadata:
- **Source.** It reads the Source manifest and requires its SHA-256 to equal the campaign pin. It then reads one Parquet footer per Source dataset with a byte-range request; each footer must hash to the manifest's `schema_sha256`.
- **Delta tables.** It reads the last `metaData` action of each Delta log.
- **Checks.** Each zone's table set must equal the inventory. When the campaign has a row-level comparison file, the column names must also equal its column lists; the 100 GB campaign has none, so this cross-check was replaced by the table-by-table comparison with the 5 GB export (§2.1).
- **Provenance.** The output carries a block with dataset, benchmark, profile and both manifest checksums.
- **Safety.** No data file is read and nothing is written to GCS.

**How the diagrams stay aligned with the data.** The renderer refuses to write anything when any of these holds:
- the snapshot is not bound to this campaign (wrong dataset, benchmark, profile or source manifest, or a snapshot without provenance such as the October 2026 100 GB one);
- a zone's tables differ from the inventory;
- a key, reference or note names a missing column;
- the two sides of a reference have different types;
- a validated reference's rule did not PASS in the optimized profile.

The renderer is deterministic. `render_schema_diagrams --check` fails when a committed artifact differs from what the current inputs produce, and a unit test runs the same comparison. The DBML therefore cannot drift from the contract, the observed schema or the validation results without a test failing.

The Trino registration SQL is generated from the same observed snapshot. Its 43 table locations are therefore exactly the run roots the export read, all under `ab-20261213065156-optimized-…` or `source/canonical-100gb-v2/`.

## 5. SCD Type 2 design

**Why.** `merchants` holds only the current merchant state. A past transaction must be analysed with the merchant's attributes as they were at that time, so the history comes from persisted snapshots: `merchant_history`, 6 snapshots per merchant 30 days apart. It is never inferred from the current-state table.

| Step | Code | Output |
|---|---|---|
| Generate | [`merchant_history.py`](../../../data_platform/generation/src/offline/merchant_history.py) | `source.merchant_history` (`history_source = synthetic`) |
| Ingest, clean | `source_to_bronze.py`; [`cleaners.py`](../../../data_platform/processing/spark/silver/cleaners.py) `clean_merchant_history` | `bronze_zone` and `silver_zone.merchant_history` |
| Build | [`dimension_builder.py`](../../../data_platform/processing/spark/gold/dimension_builder.py) `build_dim_merchant_scd2`, which calls [`scd2.py`](../../../data_platform/processing/spark/gold/scd2.py) | `gold_zone.dim_merchant_scd2` |
| Validate | [`scd2_quality.py`](../../../data_platform/quality/scd2_quality.py) | 13 rules in the core-gold validation report |

**Keys.**
- **Business key:** `merchant_id`. It identifies the merchant across all its versions. `fact_transactions` and `opt_merchant_performance` reference it.
- **Surrogate key:** `merchant_sk`. It identifies one version. It is the SHA-256 of `merchant_id` plus `valid_from_ts` in microseconds, so a rebuild produces identical keys.
- **Version key:** `(merchant_id, valid_from_ts)` is also unique.

**Effective time.**
- **New versions.** Within a merchant, a new version starts when `merchant_name` or `category` differs, null-safely, from the previous snapshot.
- **Interval.** `valid_from_ts` is the snapshot time. `valid_to_ts` is the next version's start, and NULL for the current version.
- **Current flag.** `is_current = (valid_to_ts IS NULL)`.
- **Lookup.** Versions are half-open UTC intervals, `[valid_from_ts, valid_to_ts)`. An as-of lookup matches `valid_from_ts <= t AND (valid_to_ts IS NULL OR t < valid_to_ts)`.

**Physical schema** (SC05, unchanged at 100 GB):

| Column | Trino type | Role |
|---|---|---|
| `merchant_sk` | `varchar` | Surrogate key |
| `merchant_id` | `varchar` | Business key |
| `merchant_name` | `varchar` | Tracked attribute |
| `category` | `varchar` | Tracked attribute |
| `valid_from_ts` | `timestamp(3) with time zone` | Start of validity (inclusive) |
| `valid_to_ts` | `timestamp(3) with time zone` | End of validity (exclusive); NULL when current |
| `is_current` | `boolean` | Current-version flag |

**Runtime results** (SC06, queried in Trino on the 100 GB tables on 2026-12-14):

| Metric | 100 GB | 5 GB rehearsal |
|---|---:|---:|
| Total versions | 1,562,990 | 78,294 |
| Distinct merchants | 1,116,300 | 55,800 |
| Current versions | 1,116,300 | 55,800 |
| Historical versions | 446,690 | 22,494 |
| Merchants with 1 / 2 / 3 versions | 781,329 / 223,252 / 111,719 | |
| Merchants without exactly one current version | 0 | 0 |
| Interval violations (gap, overlap or closed last interval) | 0 | 0 |
| `is_current` disagreeing with an open end; inverted intervals | 0; 0 | 0; 0 |
| Current versions differing from `dim_merchant` (before its removal) | 0 | 0 |

The 1,562,990 versions were built from 6,697,800 snapshots, 6 per merchant. About 70 % of the merchants never change, so they keep a single open version; the rest carry 2 or 3 versions. The proportions are the same as at 5 GB, because both datasets come from the same generator.

**Validator rules.** The core-gold validation report ([`optimized-gold.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/optimized-gold.json), 92/92 PASS) holds 13 rules on `dim_merchant_scd2`. All passed, with 0 violations wherever a count is reported:
- **Shape:** `schema`, `non_empty`, `required_columns_not_null`.
- **Keys:** `unique_key(merchant_sk)`, `unique_key(merchant_id,valid_from_ts)`.
- **Intervals:** `valid_to_after_valid_from` and `contiguous_non_overlapping_intervals` (each `valid_to_ts` equals the next version's `valid_from_ts`; the last interval is open).
- **Current version:** `current_flag_matches_open_end`, `one_current_version_per_merchant`.
- **No redundant versions:** `no_redundant_versions`.
- **Consistency with Silver `merchants`:** `merchants_exist_in_silver_merchants`, `current_version_equals_silver_merchants`.

Three more rules check the current versions as a dimension: `dim_merchant_scd2(current).non_empty`, `required_columns_not_null` and `unique_key(merchant_id)`.
- **Transaction resolution:** `transactions_resolve_to_one_version` (every transaction with a merchant resolves to exactly one version).

The interval rule's run result is also published to DataHub (checkpoint DG06 of the [governance report](../datahub/DATAHUB_GOVERNANCE.md)).

![SC05: physical schema of dim_merchant_scd2](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC05_scd2_physical_schema.png)

*Figure 6 (SC05, 5 GB rehearsal). `DESCRIBE delta.gold_zone.dim_merchant_scd2` in DBeaver. Surrogate and business keys, the two tracked attributes, the `timestamp(3) with time zone` validity interval and the `is_current` flag. The 100 GB table has the same seven columns and types (§2.1).*

![SC06: SCD2 version counts at 100 GB](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_version_count_100gb.png)

*Figure 7 (SC06). Version counts of `dim_merchant_scd2` on the 100 GB metastore (DBeaver connection `delta 2`, `localhost:8091`): 1,562,990 versions of 1,116,300 merchants, 1,116,300 of them current.*

![SC06: history of one merchant](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_merchant_history_100gb.png)

*Figure 8 (SC06). The three versions of merchant `0000ab8b-d8e6-4732-af77-60d9673db062`, the lowest id among the merchants with the most versions. Each `valid_to_ts` equals the next `valid_from_ts` (2026-01-31, 2026-05-31), the last interval is open (`NULL`), and only that version has `is_current` set. The name changes between the first two versions and the category between each pair. DBeaver shows the times in +07:00; they are 00:00 UTC.*

![SC06: one current version per merchant](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_one_current_version_100gb.png)

*Figure 9 (SC06). `merchants_without_exactly_one_current` is 0 over the 1,116,300 merchants: the query behind the rule `one_current_version_per_merchant`, re-run in Trino.*

![SC06: no interval violations](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_non_overlapping_intervals_100gb.png)

*Figure 10 (SC06). `interval_violations` is 0: no version leaves a gap or an overlap with the next one, and no last version is closed. This is the query behind the rule `contiguous_non_overlapping_intervals`, re-run over the 1,562,990 versions.*

## 6. Historical feature schema

DP3 writes four point-in-time feature tables from Silver `transactions` (and, for devices, Silver `devices`):

| Table | Entity key | Rows | Grain |
|---|---|---:|---|
| `feat_user_behavior` | `user_id` | 372,090,877 | `(user_id, event_timestamp)` |
| `feat_account_behavior` | `account_id` | 372,090,877 | `(account_id, event_timestamp)` |
| `feat_device_behavior` | `device_id` | 372,091,044 | `(device_id, event_timestamp)` |
| `feat_merchant_behavior` | `merchant_id` | 148,826,880 | `(merchant_id, event_timestamp)` |

**The two timestamps answer different questions:**
- **`event_timestamp`: "as of when is this feature true?"** It is the event time of the transaction the row describes, and the point-in-time key for historical retrieval. Every window ends just before it: a 1-hour feature counts `[T − 1h, T)`.
- **`created`: "when was this row materialized?"** It is one UTC instant per DP3 run, shared by all four tables and recorded in each Delta commit.

No rule requires `created >= event_timestamp`, because the synthetic events are replayed and can be materialized before their event times.

**Types.** All eight columns (two per table) are `timestamp(3) with time zone` in Trino (SC07).

**Runtime results** (100 GB, [`11_scd2_features.txt`](../../evidence/edai1/schema/canonical-100gb/raw/11_scd2_features.txt)):

| Table | Rows | NULL `event_timestamp` | NULL `created` | Distinct `created` | `created` |
|---|---:|---:|---:|---:|---|
| `feat_user_behavior` | 372,090,877 | 0 | 0 | 1 | 2026-12-13 16:59:37.195Z |
| `feat_account_behavior` | 372,090,877 | 0 | 0 | 1 | 2026-12-13 16:59:37.195Z |
| `feat_device_behavior` | 372,091,044 | 0 | 0 | 1 | 2026-12-13 16:59:37.195Z |
| `feat_merchant_behavior` | 148,826,880 | 0 | 0 | 1 | 2026-12-13 16:59:37.195Z |
| `feat_user_90d` | 46,512,500 | 0 | 0 | 1 | 2026-12-13 14:49:28.556Z |

The four DP3 tables share one `created` value (`distinct_created_across_dp3` = 1), and the legacy `created_timestamp` of `feat_user_90d` equals its `created` (0 mismatches). The `feat_user_90d` time differs because DP2, not DP3, writes that table.

**Validator rules.** All PASS in the features report ([`optimized-features.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/optimized-features.json), 53/53):
- **Per table:**
  - `timestamp_columns_typed`, `timestamp_columns_not_null`;
  - `created_single_materialization` (one value per table);
  - `created_matches_materialization_clock` (equal to the clock recorded in the commit);
  - `unique_key(<entity>, event_timestamp)`.
- **Across tables:** `dp3_features.created_shared_by_run`, one `created` value shared by the four tables.
- **Point in time:** `pit_<entity>_tx_count_1h_matches_recomputation`, a strict `[T − 1h, T)` recount on an entity sample.
- **Population:** each table's event population equals the Silver population it is built from.

The Gold user aggregate `feat_user_90d` also carries `event_timestamp` and `created`. Its legacy `created_timestamp` is checked equal to `created` (`feat_user_90d.created_matches_created_timestamp`). Its timestamp rules PASS in the Gold report.

This report claims the schema and the validated materialization semantics. The Feast offline-store retrieval built on these tables belongs to the Feature Store workstream and is not reported here.

![SC07: event_timestamp and created types on the feature tables at 100 GB](../../evidence/edai1/schema/canonical-100gb/screenshots/SC07_feature_timestamp_types_100gb.png)

*Figure 11 (SC07). `delta.information_schema.columns` on the 100 GB metastore for the five `feat_` tables: `event_timestamp` and `created` exist on every table, `feat_user_90d` also has `created_timestamp`, and all 11 columns are `timestamp(3) with time zone`.*

![SC07: one created value shared by the four DP3 tables](../../evidence/edai1/schema/canonical-100gb/screenshots/SC07_dp3_shared_created_100gb.png)

*Figure 12 (SC07). `count(DISTINCT created)` over the union of the four DP3 tables, about 1.26 billion rows, is 1: one materialization time per DP3 run, as the rule `dp3_features.created_shared_by_run` requires.*

## 7. Naming conventions

The table names are the ones the pipelines write; this section documents the convention they follow.

| Zone | Convention | Example |
|---|---|---|
| Source | Physical dataset name; a version suffix only for schema versions | `hive.source_zone.transactions_v2` |
| Bronze | `bronze_zone.<business name>` | `delta.bronze_zone.transactions` |
| Silver | `silver_zone.<business name>` | `delta.silver_zone.transactions` |
| Gold | `gold_zone.<role>_<subject>` | `delta.gold_zone.fact_transactions` |

**Gold role prefixes:**

| Prefix | Role | Tables |
|---|---|---|
| `dim_` | Dimension | `dim_user`, `dim_account`, `dim_device`, `dim_date`, `dim_merchant_scd2` |
| `fact_` | Fact | `fact_transactions`, `fact_login_events`, `fact_balance_snapshot` |
| `feat_` | Feature | `feat_user_90d` (Gold core) and the four DP3 `feat_*_behavior` tables |
| `obt_` | One big table | `obt_transaction_enriched` |
| `opt_` | Analytical output | `opt_merchant_performance` |

Bronze and Silver keep the business name, so one entity can be followed across zones: `bronze_zone.users`, then `silver_zone.users`, then `gold_zone.dim_user`. The zone is part of every qualified name: the Trino schema, the GCS path `/<zone>/<table>` and the DataHub dataset name. That carries the information a `raw_` or `stg_` prefix would. Gold mixes several roles in one zone, so its tables carry a role prefix. A unit test checks that every Gold and feature table has a known role prefix.

**Verified classification** (SC08, 2026-12-14, before the Gold change). The query classified the 44 registered tables by zone and, in Gold, by prefix. The 100 GB metastore returns the same classification ([`09_metadata.txt`](../../evidence/edai1/schema/canonical-100gb/raw/09_metadata.txt), SC08 block):

| Class | Tables |
|---|---:|
| Source | 10 |
| Bronze | 9 |
| Silver | 9 |
| Dimension | 6 |
| Fact | 3 |
| Feature | 5 |
| OBT | 1 |
| Analytical output | 1 |
| **Total** | **44** |
| Unclassified | 0 |

![SC08: naming-convention classification of the 44 tables](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC08_schema_naming_conventions.png)

*Figure 13 (SC08, 5 GB rehearsal). Classification of all 44 registered tables. Source 10, Bronze 9, Silver 9, and in `gold_zone` 6 dimensions, 3 facts, 5 features, 1 OBT and 1 analytical output; there is no `Unclassified` row.*

![SC08 detail: the classification rules](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC08_schema_naming_conventions_detail.png)

*Figure 14 (SC08 detail, 5 GB rehearsal). The same query, scrolled to the classification rules: the zone for Source, Bronze and Silver; the `dim_`, `fact_`, `feat_`, `obt_` and `opt_` prefixes for Gold; `ELSE 'Unclassified'`.*

## 8. Physical schema verification

The physical schemas are inspected through a task-owned Trino ([`infra/docker/schema-viz`](../../../infra/docker/schema-viz/compose.yml)). It reads the cloud tables in place.

| Aspect | Implementation |
|---|---|
| Data | Read from GCS with the owner's Application Default Credentials. Nothing is copied locally |
| Catalogs | `hive` for the Source Parquet datasets, as external tables (`hive.non-managed-table-writes-enabled=false`); `delta` for every Delta table |
| Metastore | A local file metastore in a Docker volume. It holds only table registrations |
| Users | `viewer` is read-only (file-based access control, [`rules.json`](../../../infra/docker/schema-viz/rules.json)) and is the user for queries and DBeaver. `registrar` has full access to the `delta` and `hive` catalogs and is used only to run the generated registration and provenance files |
| Registration | [`trino_register_tables.sql`](../../../data_platform/schema/generated/trino_register_tables.sql), generated from the observed snapshot: 4 `CREATE SCHEMA`, 33 `register_table` calls (Delta) and 10 `CREATE TABLE … external_location` (Hive) |

**Local metadata, not cloud mutation.** Registration writes only the local metastore volume. `register_table` records a Delta table's location; the Hive tables are external. No statement writes to GCS.

**One metastore volume per campaign.** Three volumes now exist, and only one is mounted at a time:

| Volume | Override | Contents |
|---|---|---|
| `edai1-schema-viz_metastore` | none (default) | October 2026 100 GB campaign `ab-20261025134342` and the `storage_bench` schema of the storage-optimization work |
| `edai1-schema-viz_metastore_5gb` | [`compose.metastore-5gb.yml`](../../../infra/docker/schema-viz/compose.metastore-5gb.yml) | 5 GB rehearsal `ab-20261110225456` |
| `edai1-schema-viz_metastore_100gb` | [`compose.metastore-100gb.yml`](../../../infra/docker/schema-viz/compose.metastore-100gb.yml) | this campaign, `ab-20261213065156` |

The 100 GB volume was created empty for this campaign, so the same table names never point at two campaigns. The other two volumes were not mounted while it was in use.

**Verification on 2026-12-14, before the Gold change** ([`canonical-100gb/raw/`](../../evidence/edai1/schema/canonical-100gb/MANIFEST.md)):
- **Registration:** 34 `register_table` calls and 10 `CREATE TABLE` ([`08_register.txt`](../../evidence/edai1/schema/canonical-100gb/raw/08_register.txt)).
- **Inventory:** `SHOW TABLES` returns 10 / 9 / 9 / 16 tables for `source_zone`, `bronze_zone`, `silver_zone` and `gold_zone` ([`09_metadata.txt`](../../evidence/edai1/schema/canonical-100gb/raw/09_metadata.txt)), the counts of SC01.
- **Locations:** all 44 locations in the generated SQL lie under `gs://ewallet-data-ai-platform-hg26-data/lakehouse/runs/ab-20261213065156-optimized-…` or `…/source/canonical-100gb-v2/`; `SHOW CREATE TABLE` on one table per zone confirms them in the metastore ([`10_provenance.txt`](../../evidence/edai1/schema/canonical-100gb/raw/10_provenance.txt)).
- **Read-only access:** `viewer` is denied `CREATE SCHEMA` and `register_table` ([`12_viewer_readonly_probe.txt`](../../evidence/edai1/schema/canonical-100gb/raw/12_viewer_readonly_probe.txt)).
- **GCS unchanged:** the object listing of the campaign prefixes is identical before and after the whole session ([`gcs_before.txt`](../../evidence/edai1/schema/canonical-100gb/raw/gcs_before.txt), [`gcs_after.txt`](../../evidence/edai1/schema/canonical-100gb/raw/gcs_after.txt)).

![SC01: per-zone inventory of the 44 registered tables](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC01_physical_schema_inventory_5gb.png)

*Figure 15 (SC01, 5 GB rehearsal). Per-zone table count in DBeaver: Source 10, Bronze 9, Silver 9, Gold and Features 16, total 44. The counts come from `hive` and `delta` `information_schema`. The 100 GB metastore returns the same counts in `09_metadata.txt`. The navigator on the left lists a cached `storage_bench` node from an earlier session on the default metastore; the 5 GB metastore has no such schema.*

## 9. Experimental results

| Result | Value | Source |
|---|---|---|
| Physical inventory | 43 tables: Source 10, Bronze 9, Silver 9, Gold core 11, features 4 | `01_export.json` (2026-12-16); SC01 PENDING |
| Schema stability | 34 Delta tables identical at 5 GB and 100 GB before the Gold change; after it 33 Delta tables, 320 fields, Gold money as `decimal` | `01_export.json`; §2.1 |
| Registration provenance | 43/43 locations in the 100 GB campaign (33 Delta, 10 Hive) | `trino_register_tables.sql`, `10_provenance.txt` |
| Logical relationships | Silver 12, Gold and features 20; 31 validated, 1 builder-only | `silver.dbml`, `gold.dbml`, `schema_relationships.yml`; SC02, SC03 |
| Fact–dimension references | `fact_transactions` to 5 dimensions (6 references, 2 optional) | SC03; `gold.dbml` |
| SCD2 physical schema | 7 columns; validity bounds `timestamp(3) with time zone` | SC05 |
| SCD2 versions | 1,562,990 versions, 1,116,300 merchants, 1,116,300 current, 446,690 historical | SC06; `11_scd2_features.txt` |
| SCD2 checks in Trino | 0 merchants without one current version, 0 interval violations, 0 flag mismatches, 0 differences from `dim_merchant` (2026-12-14) | SC06; `11_scd2_features.txt` |
| SCD2 rules | 13/13 PASS, 0 interval violations | `validation_reports/optimized-gold.json`; DG06 |
| Feature timestamps | 5 `feat_` tables, 11 columns, all `timestamp(3) with time zone`; 0 NULLs; one `created` per table and one shared by DP3 | SC07; `11_scd2_features.txt` |
| Feature rules | 53/53 PASS in the features report | `validation_reports/optimized-features.json` |
| Naming convention | 44 classified on 2026-12-14 (6 dim, 3 fact, 5 feat, 1 obt, 1 opt; 10/9/9 Source/Bronze/Silver), 0 unclassified | `09_metadata.txt`; SC08 PENDING |
| Read-only access | `viewer` denied `CREATE SCHEMA` and `register_table` | `12_viewer_readonly_probe.txt` |
| No cloud writes | GCS listing identical before and after | `gcs_before.txt`, `gcs_after.txt` |
| Generated artifacts current | `render_schema_diagrams --check` exit 0; 51 schema tests pass | §12 |
| Evidence | 6 screenshots at 100 GB (SC06, SC07) and 9 runtime files, with SHA-256; 9 screenshots of the 5 GB rehearsal for the schema-only checkpoints | [100 GB MANIFEST](../../evidence/edai1/schema/canonical-100gb/MANIFEST.md), [5 GB MANIFEST](../../evidence/edai1/schema/rehearsal-5gb/MANIFEST.md) |

## 10. Evidence SC01–SC08

| Checkpoint | Shows | Campaign | Section |
|---|---|---|---|
| SC01 | Per-zone inventory, 43 tables | PENDING | §8 |
| SC02 | Silver logical ERD | 5 GB (same DBML structure) | §3.4 |
| SC03 | Gold core ERD | **100 GB**, rendered 2026-12-16; DBeaver capture PENDING | §3.4 |
| SC04 | Gold derived tables and their references | **100 GB**, rendered 2026-12-16; DBeaver capture PENDING | §3.4 |
| SC05 | SCD2 physical schema | 5 GB (same columns and types) | §5 |
| SC06 | SCD2 version count, one merchant's history, one current version, no interval violations | **100 GB**, 4 captures | §5 |
| SC07 | Feature timestamp types, one shared `created` | **100 GB**, 2 captures | §6 |
| SC08, SC08 detail | Naming-convention classification and its rules | PENDING | §7 |

The 100 GB captures were taken by the owner on 2026-12-14 between 04:03 and 04:11 (+07:00) in DBeaver, connected to `localhost:8091` with the 100 GB metastore mounted. The 5 GB captures were taken on 2026-11-13. All files are byte copies of the originals, listed with their SHA-256 in the two evidence manifests.

## 11. Traceability

Each result links to the code that produced it, the execution artifact and the owner's screenshot. The 100 GB evidence files are listed with their SHA-256 in [`SHA256SUMS`](../../evidence/edai1/schema/canonical-100gb/SHA256SUMS).

| Result | Implementation | Execution artifact | Screenshot |
|---|---|---|---|
| Observed physical schema of the 43 tables, bound to the campaign | [`export_campaign`](../../../data_platform/schema/export_observed_schemas.py#L229-L249), [`delta_table_schema`](../../../data_platform/schema/export_observed_schemas.py#L101-L119), [`schema_inventory.py`](../../../data_platform/contracts/schema_inventory.py) | [`observed_schemas.json`](../../../data_platform/schema/generated/observed_schemas.json) (`provenance`), [`01_export.json`](../../evidence/edai1/schema/gold-erd-20261216/raw/01_export.json) | [SC01](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC01_physical_schema_inventory_5gb.png) |
| 43 tables registered read-only, every location in the 100 GB campaign | [`render_trino_registration`](../../../data_platform/schema/render_schema_diagrams.py#L493-L523), [`run_sql.sh`](../../../infra/docker/schema-viz/run_sql.sh), [`rules.json`](../../../infra/docker/schema-viz/rules.json), [`compose.metastore-100gb.yml`](../../../infra/docker/schema-viz/compose.metastore-100gb.yml) | [`trino_register_tables.sql`](../../../data_platform/schema/generated/trino_register_tables.sql), [`08_register.txt`](../../evidence/edai1/schema/canonical-100gb/raw/08_register.txt), [`09_metadata.txt`](../../evidence/edai1/schema/canonical-100gb/raw/09_metadata.txt), [`10_provenance.txt`](../../evidence/edai1/schema/canonical-100gb/raw/10_provenance.txt), [`12_viewer_readonly_probe.txt`](../../evidence/edai1/schema/canonical-100gb/raw/12_viewer_readonly_probe.txt) | [SC01](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC01_physical_schema_inventory_5gb.png) |
| Silver 12 and Gold and features 20 logical references, 31 validated | [`schema_relationships.yml`](../../../data_platform/contracts/relationships/schema_relationships.yml), [`validate_contract`](../../../data_platform/schema/render_schema_diagrams.py#L237-L295), [`render_dbml`](../../../data_platform/schema/render_schema_diagrams.py#L336-L421) | [`silver.dbml`](../../../data_platform/schema/generated/silver.dbml), [`gold.dbml`](../../../data_platform/schema/generated/gold.dbml), [`SCHEMA_INVENTORY.md`](../../../data_platform/schema/generated/SCHEMA_INVENTORY.md), [validation reports](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/) | [SC02](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC02_silver_erd_5gb.png), [SC03](../../evidence/edai1/schema/gold-erd-20261216/rendered/gold_core_erd.png), [SC04](../../evidence/edai1/schema/gold-erd-20261216/rendered/gold_derived_erd.png) |
| Diagrams cannot drift from contract, schema or results | [`require_current_snapshot`](../../../data_platform/schema/render_schema_diagrams.py#L193-L226), [`render_all`](../../../data_platform/schema/render_schema_diagrams.py#L594-L619), `--check` in [`main`](../../../data_platform/schema/render_schema_diagrams.py) | `render_schema_diagrams --check` (exit 0, §12), [`02_render.json`](../../evidence/edai1/schema/canonical-100gb/raw/02_render.json) | none |
| SCD2 dimension: 1,562,990 versions, 1,116,300 current, 0 violations in Trino | [`build_dim_merchant_scd2`](../../../data_platform/processing/spark/gold/dimension_builder.py#L53-L69), [`build_scd2_from_snapshots`](../../../data_platform/processing/spark/gold/scd2.py#L92-L133), [`lookup_as_of`](../../../data_platform/processing/spark/gold/scd2.py#L155-L181) | [`11_scd2_features.txt`](../../evidence/edai1/schema/canonical-100gb/raw/11_scd2_features.txt) | [SC05](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC05_scd2_physical_schema.png), [SC06 count](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_version_count_100gb.png), [SC06 history](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_merchant_history_100gb.png), [SC06 current](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_one_current_version_100gb.png), [SC06 intervals](../../evidence/edai1/schema/canonical-100gb/screenshots/SC06_scd2_non_overlapping_intervals_100gb.png) |
| 13 SCD2 rules PASS, 0 interval violations | [`merchant_scd2_results`](../../../data_platform/quality/scd2_quality.py#L97-L173), [`as_of_resolution_result`](../../../data_platform/quality/scd2_quality.py#L176-L198), [`gold_dim_merchant_scd2.yml`](../../../data_platform/contracts/gold_dim_merchant_scd2.yml) | [`optimized-gold.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/optimized-gold.json) | DataHub [DG06](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG06_gold_scd2_non_overlapping_intervals_pass_100gb.png) |
| `event_timestamp` and `created` on the feature tables, one `created` per run | [`with_created`](../../../data_platform/processing/spark/gold/features/temporal.py#L28-L30), [`historical_window`](../../../data_platform/processing/spark/gold/features/temporal.py#L42-L49), [`materialization.py`](../../../data_platform/processing/spark/gold/materialization.py) | [`optimized-features.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/optimized-features.json), [`11_scd2_features.txt`](../../evidence/edai1/schema/canonical-100gb/raw/11_scd2_features.txt) | [SC07 types](../../evidence/edai1/schema/canonical-100gb/screenshots/SC07_feature_timestamp_types_100gb.png), [SC07 shared created](../../evidence/edai1/schema/canonical-100gb/screenshots/SC07_dp3_shared_created_100gb.png) |
| 44 tables classified, 0 unclassified | [`gold_role`](../../../data_platform/schema/render_schema_diagrams.py#L301-L304) and its test | [`trino_metadata_queries.sql`](../../../data_platform/schema/generated/trino_metadata_queries.sql) (SC08 block), [`09_metadata.txt`](../../evidence/edai1/schema/canonical-100gb/raw/09_metadata.txt) | [SC08](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC08_schema_naming_conventions.png), [SC08 detail](../../evidence/edai1/schema/rehearsal-5gb/screenshots/SC08_schema_naming_conventions_detail.png) |
| Inspection wrote nothing to the cloud | [`gcs_log_snapshot.sh`](../../../infra/docker/schema-viz/gcs_log_snapshot.sh) | [`gcs_before.txt`](../../evidence/edai1/schema/canonical-100gb/raw/gcs_before.txt), [`gcs_after.txt`](../../evidence/edai1/schema/canonical-100gb/raw/gcs_after.txt) | none |

**Tests:**
- [`test_schema_diagrams.py`](../../../tests/unit/test_schema_diagrams.py): renderer refusals, DBML structure, committed artifacts current, read-only SQL, role prefixes, exporter on an in-memory GCS. Its table and column fixture is the 5 GB `comparison.json`, which matches the 100 GB schema (§2.1);
- [`test_schema_inventory.py`](../../../tests/unit/test_schema_inventory.py): the zone inventory.

## 12. Reproducibility

**Identifiers.** Benchmark `ab-20261213065156`, profile `optimized`, dataset `canonical-100gb-v2`. The campaign documents and validation reports are in [`docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156/`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/).

**Offline checks.** These need no cloud access or runtime:

```bash
export PYTHONPATH=$PWD UV_PROJECT_ENVIRONMENT=$HOME/.cache/ewallet-venvs/generation
uv run --locked --project data_platform/generation python -m data_platform.schema.render_schema_diagrams --check
uv run --locked --project data_platform/generation python -m pytest -q \
  tests/unit/test_schema_diagrams.py tests/unit/test_schema_inventory.py
```

**Runtime procedures.** These are in [DATAHUB_SCHEMA_OWNER_EVIDENCE.md](../../runbooks/edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md), with the 100 GB values `E=docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156`, `B=ab-20261213065156`, `DS=canonical-100gb-v2`, `P=optimized`, `SRC_SHA=5bf0b66c…2971b`:

| Stage | What | Preconditions and permissions |
|---|---|---|
| 1 | Observed-schema export (`python -m data_platform.schema.export_observed_schemas …`), without `--comparison` because no comparison file exists for 100 GB | `gcloud` credentials with read access to the bucket. It reads metadata only, but rewrites `observed_schemas.json`; run it only to refresh the snapshot |
| 2 | Render DBML and SQL (`python -m data_platform.schema.render_schema_diagrams`) | None. It writes only `data_platform/schema/generated/` |
| 4 | Start Trino on the 100 GB metastore, register once, run the read-only queries | ADC file; at least 4 GiB free RAM; port 8091 free; DataHub stopped. Registration (as `registrar`) writes the local metastore and is done only while the 100 GB metastore is empty. Never run `docker compose … down -v` on this stack |

To select a metastore:
- **100 GB:** `docker compose -f infra/docker/schema-viz/compose.yml -f infra/docker/schema-viz/compose.metastore-100gb.yml up -d`
- **5 GB:** the same command with `compose.metastore-5gb.yml`.
- **October 2026 / `storage_bench`:** the same command without an override.

**Read-only queries.**
- [`trino_metadata_queries.sql`](../../../data_platform/schema/generated/trino_metadata_queries.sql) and [`schema_evidence_queries.sql`](../../../data_platform/schema/sql/schema_evidence_queries.sql) run as `viewer`. On the 100 GB tables the evidence queries take several minutes, because SC07.1 scans two columns of up to 372 million rows per table.
- [`trino_provenance_queries.sql`](../../../data_platform/schema/generated/trino_provenance_queries.sql) runs as `registrar`, because `SHOW CREATE TABLE` needs ownership.
- The SC06 and SC07 captures run the same queries as `schema_evidence_queries.sql` and `trino_metadata_queries.sql`, typed in DBeaver; their text is visible in the screenshots.

**Evidence integrity.** Run `sha256sum -c SHA256SUMS` in `docs/evidence/edai1/schema/canonical-100gb/`.

## 13. Limitations and conclusion

**Limitations:**
- **Schema-only screenshots come from the 5 GB rehearsal.** SC01–SC05 and SC08 were not captured again, because the schema did not change (§2.1). The 100 GB metastore was queried for the same results as text, but the images show the 5 GB metastore.
- **No row-level profile comparison at 100 GB.** `baseline` and `optimized` agree on all 260 validator rules and their observed values, but no table-by-table comparison of the two profiles was run. `baseline` was not registered in Trino.
- **Relationships are logical.** Delta Lake declares no primary or foreign key, and every observed column is physically nullable. The relationships hold for runs that pass the validators; a writer outside these builders could break them, and storage would not stop it.
- **One builder-only reference.** `obt_transaction_enriched.transaction_id` to `fact_transactions` has no orphan rule. Its coverage rests on unique keys and a count-equality rule.
- **Synthetic history.** `merchant_history` is generated at 30-day intervals. The SCD2 mechanism and its rules are real, but the attribute changes are synthetic.
- **Three metastores share one endpoint.** Port 8091 serves whichever metastore is mounted. A client that cached another metastore's tree must refresh.
- **Metadata verification, not business validation.** Trino and DBeaver verify schemas, types, counts and registration. Data correctness rests on the Spark validator rules in the campaign reports.
- **Naming.** Bronze and Silver use schema qualification instead of `raw_` or `stg_` prefixes. An assessor who expects prefixes in every zone may read this differently; renaming would change run paths, DataHub URNs and downstream readers.

**Conclusion.** The 100 GB campaign's 43 tables are:
- **inventoried** from a campaign-bound, metadata-only export;
- **modelled** as a Silver entity model and a Gold fact constellation, with 32 logical references, 31 of them checked by executed validator rules;
- **rendered** as deterministic DBML that cannot drift from its inputs without a failing check;
- **inspected** read-only in Trino on a metastore of their own.

The SCD2 merchant dimension (1,562,990 versions of 1,116,300 merchants, 13 rules PASS, 0 violations in Trino) and the timestamp semantics of the feature tables (one shared `created` over about 1.26 billion DP3 rows) are verified on the 100 GB cloud tables. The naming convention classifies every table. Each claim above has a screenshot, a query output or a validation report behind it.
