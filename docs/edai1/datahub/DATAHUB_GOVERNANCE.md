# DataHub Data Governance — DP1, DP2, DP3

This is the data-governance report for the EDAI-1 batch pipelines. It covers the 100 GB batch campaign that DataHub now describes:

| Identity | Value |
|---|---|
| Benchmark | `ab-20261213065156` |
| Dataset version | `canonical-100gb-v2` |
| Spark profile | `optimized` |
| Pipeline Git SHA | `49d3117143efbd6830bdb4b1061657dc53c4667d` |
| Source manifest SHA-256 | `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b` |
| Campaign manifest SHA-256 | `944f5858a9e6877bc23ff344d89448642e68ec1bce78384026df68354dec35a1` |
| Gold rewrite and re-validation Git SHA | `f7a81920a1c3140bf67000017d7d4b2e26333884` |

The campaign itself, which ran as three Airflow DAGs submitting Spark batches, is described in [Batch Processing and Orchestration](../BATCH_PROCESSING_AND_ORCHESTRATION.md). All figures below come from the campaign's committed evidence and from the DataHub publication outputs in [`docs/evidence/edai1/datahub/canonical-100gb/`](../../evidence/edai1/datahub/canonical-100gb/MANIFEST.md).

**Gold change on 2026-12-16.** `gold_zone.dim_merchant` was removed from the optimized Gold run and the Gold money columns were rewritten as `decimal` ([Schema Design](../schema/SCHEMA_DESIGN.md), §2.1). The core-gold and features validations ran again on the rewritten tables (batches `v2-…-optimized-gold-r261213065158` and `v3-…-optimized-feat-r261213065159`), and the campaign documents point at these reports. The metadata and the assertions were published again from them; the outputs are in [`datahub/gold-erd-20261216/raw/`](../../evidence/edai1/datahub/gold-erd-20261216/raw/04_lineage_publish.json). The `dim_merchant` dataset and the 11 assertions of rules that no longer exist were soft-deleted in DataHub ([`08_soft_deleted_urns.txt`](../../evidence/edai1/datahub/gold-erd-20261216/raw/08_soft_deleted_urns.txt)).

## Summary

| Area | Result |
|---|---|
| Metadata | 43 datasets (10 Source, 9 Bronze, 9 Silver, 11 Gold, 4 historical feature tables), each with its observed physical schema (320 fields) |
| Pipelines | 3 DataFlows (one per Airflow DAG) and 8 DataJobs (the transformation and validation task of each stage) |
| Lineage | 33 `upstreamLineage` aspects, one per non-Source dataset, holding 44 upstream links taken from the Spark builder code |
| Publication | 138 metadata records published and read back, 0 mismatches |
| Data quality | 262 assertion outcomes from 259 executed Spark rules, 262 PASS; 262 definitions and 262 run events published, 0 skipped, 262 readback-verified |
| Evidence | 19 screenshots of DataHub for checkpoints DG01–DG08, plus 6 publication outputs, with SHA-256 checksums |

| Row | Requirement | Evidence | Status |
|---:|---|---|---|
| 28 | DP1 lineage | §3.1, DG01 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 29 | DP1 validation | §4, DG02 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 30 | DP2 lineage | §3.1, DG03, DG04 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 31 | DP2 validation | §4, DG05, DG06 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 32 | DP3 lineage | §3.1, DG07 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |
| 33 | DP3 validation | §4, DG08 | DATAHUB_READBACK_VERIFIED, OWNER_SCREENSHOT_CAPTURED |

## 1. Objectives and architecture

### 1.1 Objectives

Governance has to answer three questions for each pipeline:
1. Are its tables visible in DataHub?
2. Is it clear which Airflow pipeline produces each table?
3. Is the data validation of those tables visible in DataHub?

We added a fourth requirement of our own. Everything DataHub shows must be traceable to a run that actually happened. That means:
- no lineage inferred from table names;
- no assertion without an executed result;
- no metadata from another dataset size or another run.

### 1.2 How the platform fits together

```mermaid
flowchart LR
    subgraph Run["Batch campaign (already executed)"]
        AF["Airflow 3<br/>dp1 / dp2 / dp3 DAGs"] --- DP["Dataproc Serverless<br/>Spark 3.5 batches"]
        DP --- GCS[("GCS<br/>Delta tables under<br/>lakehouse/runs/&lt;run&gt;/&lt;zone&gt;")]
        DP --- VR["validation reports<br/>campaign-validation-report-v1"]
        AF --- CD["campaign documents<br/>dp1/dp2 handoffs, dp3 completion,<br/>campaign_manifest"]
    end
    subgraph Gov["Governance publication"]
        CD --- E["campaign_evidence.py<br/>verify checksum chain and identity"]
        GCS -.- OS["observed_schemas.json<br/>Delta log and Parquet footers"]
        E --- L["batch_lineage.py<br/>datasets, flows, jobs, edges"]
        OS --- L
        VR --- V["campaign_validation.py<br/>rule to dataset mapping"]
        E --- V
        L --- P["verified_cloud_publisher.py<br/>write and semantic readback"]
        V --- A["result_bound_publisher.py<br/>definition, run event, raw readback"]
    end
    P --- DH[("DataHub 1.7<br/>GMS and UI")]
    A --- DH
```

*Figure 1. The campaign (left) produces Delta tables, validation reports and campaign documents. The governance publisher (right) reads only those and writes to DataHub. Solid lines are reads and writes of the pipeline; the dotted line is the byte-range read of Delta logs and Parquet footers for the observed schemas.*

**The campaign side** was already in place.
- Airflow ran three DAGs: `dp1_source_to_bronze`, `dp2_bronze_to_curated` and `dp3_historical_features`.
- Each stage is one Spark transformation batch and one Spark validation batch on Dataproc Serverless.
- Each transformation writes Delta tables to a run-scoped GCS root, for example `gs://ewallet-data-ai-platform-hg26-data/lakehouse/runs/ab-20261213065156-optimized-gold-r261213065158/gold/`.
- Each validation batch writes a JSON report.
- The DAGs record what ran in four write-once campaign documents. Each document pins the SHA-256 of the previous ones.

**The governance side** is what this report adds.
- It reads only those committed documents, the reports and an observed-schema export.
- From them it builds the DataHub metadata, and it publishes nothing it cannot trace back to them.
- Lineage is therefore published after the run, from the campaign record, rather than emitted live by the Airflow tasks (§9).

## 2. Metadata management

### 2.1 Datasets and URNs

Every physical dataset is one DataHub dataset on the `gcs` platform. Its URN is built from its exact GCS location:

```text
urn:li:dataset:(urn:li:dataPlatform:gcs,gs://ewallet-data-ai-platform-hg26-data/lakehouse/runs/ab-20261213065156-optimized-gold-r261213065158/gold/dim_merchant_scd2,PROD)
```

Because the URN contains the run id, two runs or two dataset sizes can never share an entity. The 5 GB rehearsal published earlier to the same DataHub keeps its own entities under `…-rehearsal-5gb-data/…/ab-20261110225456-…`, and the two never mix. The run roots come from the verified campaign manifest, not from the command line. The display name follows the naming convention of each zone:

| Zone | Count | Location | Display name |
|---|---:|---|---|
| Source | 10 | `…/source/canonical-100gb-v2/<physical table>` (Parquet) | `source_zone.<table>` |
| Bronze | 9 | `…/lakehouse/runs/…-optimized-bronze-r261213065156/bronze/<table>` (Delta) | `bronze_zone.<table>` |
| Silver | 9 | `…/lakehouse/runs/…-optimized-silver-r261213065157/silver/<table>` | `silver_zone.<table>` |
| Gold | 11 | `…/lakehouse/runs/…-optimized-gold-r261213065158/gold/<table>` | `gold_zone.<table>` |
| Historical features | 4 | `…/lakehouse/runs/…-optimized-feat-r261213065159/gold/feat_*_behavior` | `gold_zone.feat_*_behavior` |

The Source zone has 10 physical datasets for 9 logical tables. Transactions arrive as two schema versions, `transactions_v1` and `transactions_v2`. The expected tables of every zone come from [`schema_inventory.py`](../../../data_platform/contracts/schema_inventory.py). If a zone is missing a table, the plan fails instead of publishing a partial zone.

### 2.2 Dataset properties and observed schemas

Each dataset carries a `datasetProperties` aspect with:
- a description naming the DAG, task and DagRun that wrote it;
- custom properties for zone, table, GCS URI, producer DAG and task, DagRun and run id;
- the campaign identity (benchmark, profile, dataset version, Git SHA, source and campaign manifest SHA-256).

It also carries a `schemaMetadata` aspect with its physical columns. These come from [`observed_schemas.json`](../../../data_platform/schema/generated/observed_schemas.json), which was exported from the Delta transaction logs and Parquet footers of this same campaign profile. Across the 43 datasets that is 320 fields. The 7 tables partitioned by date are marked `isPartitioningKey`.

The exporter records its provenance: benchmark, profile, dataset version and both manifest checksums. The lineage plan refuses any export whose provenance differs from the campaign being published, so a schema from another run cannot be attached by mistake.

The 100 GB export took 38 s, because it reads only metadata and footers. Its 34 Delta tables have the same columns, types and nullability as the 5 GB export: the data grew, the schema did not change. The export of 2026-12-16, after the Gold change, holds 33 Delta tables.

### 2.3 DataFlows and DataJobs

| DataFlow (Airflow DAG) | DataJob (Airflow task) | Inputs | Outputs | Run identity |
|---|---|---:|---:|---|
| `dp1_source_to_bronze` | `bronze.submit_transformation` | 10 Source | 9 Bronze | DagRun `…-optimized-dp1`, batch `…-bronze-r261213065156` |
| | `bronze.semantic_validation` | 9 Bronze | none | batch `v1-…-optimized-bronze-r261213065156` |
| `dp2_bronze_to_curated` | `silver.submit_transformation` | 9 Bronze | 9 Silver | DagRun `…-optimized-dp2`, batch `…-silver-r261213065157` |
| | `silver.semantic_validation` | 9 Silver | none | batch `v1-…-optimized-silver-r261213065157` |
| | `gold.submit_transformation` | 8 Silver | 11 Gold | batch `…-gold-r261213065158` |
| | `gold.semantic_validation` | 11 Gold and `silver.merchant_history` | none | batch `v2-…-optimized-gold-r261213065158` |
| `dp3_historical_features` | `features.submit_transformation` | `silver.transactions`, `silver.devices` | 4 features | DagRun `…-optimized-dp3`, batch `…-feat-r261213065159` |
| | `features.semantic_validation` | 4 features | none | batch `v3-…-optimized-feat-r261213065159` |

URNs are `urn:li:dataFlow:(airflow,<dag_id>,ewallet-gcp)` and `urn:li:dataJob:(<flow urn>,<task_id>)`.

Each DataJob carries custom properties:
- the DagRun id;
- the Dataproc batch id;
- the Spark application id;
- for transformations, the job start and end times;
- for validations, the validation status and the GCS URI of its report.

A transformation job's inputs are the union of its outputs' upstreams. A validation job's inputs are exactly the datasets its rules check. No job uses an "every input to every output" shortcut.

### 2.4 Coverage

| Aspect | Records |
|---|---:|
| `datasetProperties` | 43 |
| `schemaMetadata` | 43 |
| `dataFlowInfo` | 3 |
| `dataJobInfo` | 8 |
| `dataJobInputOutput` | 8 |
| `upstreamLineage` | 33 |
| **Total** | **138** |

## 3. Data lineage

### 3.1 Source, Bronze, Silver, Gold and historical features

```mermaid
flowchart LR
    S["Source<br/>10 datasets"] ---|"bronze.submit_transformation<br/>dp1"| B["Bronze<br/>9 tables"]
    B ---|"silver.submit_transformation<br/>dp2"| SV["Silver<br/>9 tables"]
    SV ---|"gold.submit_transformation<br/>dp2"| G["Gold<br/>11 tables"]
    SV ---|"features.submit_transformation<br/>dp3"| F["Historical features<br/>4 tables"]
```

*Figure 2. Zone-level lineage, read left to right. Each edge is labelled with the DataJob and DAG that writes the zone on its right.*

Each edge is read from the builder function that produces the table. The dependency table [`TABLE_DEPENDENCIES`](../../../data_platform/metadata/datahub/lineage/batch_lineage.py) cites the Spark pipeline it follows. Nothing is inferred from column names.

**DP1, Source to Bronze (9 aspects, 10 links).**
- Bronze is table-preserving: each Bronze table has its own Source table.
- The exception is `bronze_zone.transactions`, which has two upstreams: `transactions_v1` and `transactions_v2`.

**DP2, Bronze to Silver (9 aspects, 9 links).** Silver is also table-preserving: [`silver_pipeline.py`](../../../data_platform/processing/spark/silver/silver_pipeline.py) runs one cleaner per table.

**DP2, Silver to Gold (11 aspects, 20 links).** `gold.submit_transformation` reads 8 Silver tables; it does not read `fraud_labels`. The relationships worth noting:
- **SCD2 dimension.** `dim_merchant_scd2` is built only from `silver.merchant_history` (`build_dim_merchant_scd2(merchant_history_df)`), not from the current-state `merchants` table.
- **Date dimension.** `dim_date` is built from the three event tables: `transactions`, `login_events` and `balance_snapshots`.
- **Other dimensions and facts.** Each of these is built from its own Silver table: `dim_user`, `dim_account`, `dim_device`, `fact_transactions`, `fact_login_events` and `fact_balance_snapshot`.
- **Derived tables.** `obt_transaction_enriched` joins `fact_transactions` with five dimensions. `feat_user_90d` and `opt_merchant_performance` aggregate `fact_transactions` with `dim_user` or `dim_merchant_scd2`.

**DP3, Silver to historical features (4 aspects, 5 links).**
- The point-in-time feature tables read Silver directly, never Gold.
- `feat_device_behavior` reads `silver.transactions` and `silver.devices`.
- The other three feature tables read `silver.transactions` only.

In total there are 33 lineage aspects, one per non-Source dataset, holding 44 upstream links.

### 3.2 What the lineage proves

- **Producer.** Every non-Source dataset's description and properties name the DAG, task and DagRun that wrote it. DataHub's lineage graph connects it to that task.
- **Exact inputs.** The SCD2 dimension shows exactly one upstream dataset (DG04), and DP3 shows two Silver inputs (DG07). These are the actual reads, not a zone-level approximation.
- **Same run end to end.** Every node in a lineage path belongs to the same benchmark and profile, because the run id is part of every URN.

## 4. Data quality

### 4.1 From Spark validation to DataHub assertions

1. **Execution in Spark.** After each transformation, Airflow submitted a separate Dataproc validation batch. The validators are [`validate_bronze.py`](../../../data_platform/quality/validate_bronze.py), [`validate_silver.py`](../../../data_platform/quality/validate_silver.py), [`validate_gold.py`](../../../data_platform/quality/validate_gold.py) and [`scd2_quality.py`](../../../data_platform/quality/scd2_quality.py).
   - Each validator checks the tables just written: row counts, required columns and types, keys and uniqueness, domains, foreign keys, SCD2 intervals and point-in-time recomputation.
   - Each writes a `campaign-validation-report-v1` report to the run's GCS root.
   - Byte copies of the reports are committed in [`validation_reports/`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/).
2. **Report verification.** [`campaign_validation.py`](../../../data_platform/metadata/datahub/assertions/campaign_validation.py) accepts a report only if all of the following equal the verified campaign stage:
   - its schema, dataset version, run id, scope and status;
   - every run root it names.
   - Its `passed_rules` and `failed_rules` must also agree with its result list.
   - A missing report is an error, not a skip.
3. **Rule mapping.** Each executed rule becomes one outcome on the dataset it checks.
   - `<table>.<check>` maps to that table.
   - In the core-gold scope, `merchant_history.*` maps to the **Silver** `merchant_history` of this campaign: the Gold validator re-checks the SCD2 input.
   - `…_count_equals_<t>_count` and `…_population_equals_<t>` map to the Gold or feature table `<t>`.
   - The cross-table rule `dp3_features.created_shared_by_run` becomes one outcome on each of the four DP3 tables.
   - An unknown rule name raises an error rather than being guessed.
   - Where a rule is also declared in a data contract under [`data_platform/contracts/`](../../../data_platform/contracts/), the assertion description quotes the contract.
4. **Publication.** [`result_bound_publisher.py`](../../../data_platform/metadata/datahub/assertions/result_bound_publisher.py) writes one custom assertion definition per outcome. For an executed rule it also writes one `assertionRunEvent` with:
   - `SUCCESS` or `FAILURE`;
   - the observed value copied unchanged from the report;
   - the report's own `generated_at` as the event time.
   - An outcome without an executed boolean result would be published as a definition only. In this campaign there were none.

Each run event carries its provenance in `nativeResults`:
- the validated run id;
- the validation batch id;
- the Git SHA;
- the report's GCS URI;
- the SHA-256 of the committed report copy.

The assertion URN is `urn:li:assertion:edai1.ab-20261213065156.optimized.<scope>.<rule>`. The run id is `<dag_id>:<validated run id>:<rule>`.

### 4.2 Why 259 rules give 262 outcomes

The validators executed 259 rules: 54 Bronze, 60 Silver, 92 Gold and 53 features. One of the feature rules, `dp3_features.created_shared_by_run`, checks a property shared by all four DP3 tables: one materialization time per run. It is therefore attached to each of the four tables, so 53 rules give 56 outcomes, and 259 rules give 262 outcomes. The other 258 rules map one to one.

### 4.3 Outcomes per dataset

| Pipeline | Scope | Rules | Outcomes | Datasets checked | Result |
|---|---|---:|---:|---|---|
| DP1 | bronze | 54 | 54 | 9 Bronze | 54 PASS |
| DP2 | silver | 60 | 60 | 9 Silver | 60 PASS |
| DP2 | core-gold | 92 | 92 | 11 Gold (85), Silver `merchant_history` (7) | 92 PASS |
| DP3 | features | 53 | 56 | 4 feature tables (14 each) | 56 PASS |
| **Total** | | **259** | **262** | **33 datasets** | **262 PASS** |

## 5. Execution provenance

Every published entity can be traced back to the campaign at these levels:

| Level | Field | Value for this campaign |
|---|---|---|
| Campaign | `benchmark_id`, `spark_profile`, `dataset_version` | `ab-20261213065156`, `optimized`, `canonical-100gb-v2` |
| Code | `git_sha` | `49d3117143efbd6830bdb4b1061657dc53c4667d` |
| Input data | `source_manifest_sha256` | `5bf0b66c…2971b`, the Source manifest of `canonical-100gb-v2` |
| Campaign record | `campaign_manifest_sha256` | `944f5858…ed637` |
| Orchestration | `dag_run_id` | `ab-20261213065156-optimized-dp1`, `-dp2`, `-dp3` |
| Execution | `run_id`, `dataproc_batch_id`, `spark_application_id` | per stage, for example `ab-20261213065156-optimized-gold-r261213065158` / `app-20261213144931207-0709` |
| Validation | `source_batch_id`, `source_artifact`, `source_artifact_sha256` | per assertion run, for example batch `v1-20261213065156-optimized-bronze-r261213065156` and report `…/evidence/validation-bronze-a1.json` |

Before anything is built, [`campaign_evidence.py`](../../../data_platform/metadata/datahub/campaign_evidence.py) verifies the campaign documents:
- **Checksum chain.** `dp3_completion.json` pins the campaign manifest, and the manifest pins both handoffs. A copy edited after download is refused.
- **Identity.** Dataset version, bucket, benchmark, profile, Git SHA and source manifest SHA-256 must agree across all four documents.
- **Stages.** Every stage must be a SUCCEEDED Dataproc batch that wrote exactly one run root inside this dataset's bucket.

This is also what keeps other results out: the 5 GB rehearsal and the earlier 100 GB runs of October 2026 have a different dataset version, bucket or manifest, so their documents cannot pass the check for `canonical-100gb-v2`.

## 6. Implementation

| Module | Responsibility |
|---|---|
| [`campaign_evidence.py`](../../../data_platform/metadata/datahub/campaign_evidence.py) | Loads and verifies one profile's campaign documents. Pipeline names, DAG ids and validation scopes come from `ops/gcp/campaign_task.py`, the module that ran the campaign |
| [`urns.py`](../../../data_platform/metadata/datahub/urns.py) | URN conventions for datasets, DataFlows and DataJobs, shared with the Feast materialization publisher |
| [`schema_inventory.py`](../../../data_platform/contracts/schema_inventory.py) | Expected tables of every zone for a dataset version |
| [`lineage/batch_lineage.py`](../../../data_platform/metadata/datahub/lineage/batch_lineage.py) | Builds the plan: datasets with schemas, flows, jobs and the builder dependency table. CLI: dry run by default, `--publish` to write |
| [`lineage/verified_cloud_publisher.py`](../../../data_platform/metadata/datahub/lineage/verified_cloud_publisher.py) | Turns the plan into aspects, refusing undeclared datasets. Writes each aspect through the DataHub SDK and reads it back, stopping at the first difference |
| [`assertions/campaign_validation.py`](../../../data_platform/metadata/datahub/assertions/campaign_validation.py) | Verifies the reports and maps rules to datasets. Writes the deterministic `datahub-quality-validation-v1` artifact |
| [`assertions/validation_artifact.py`](../../../data_platform/metadata/datahub/assertions/validation_artifact.py) | The outcome model; executed and non-executed states are kept apart |
| [`assertions/result_bound_publisher.py`](../../../data_platform/metadata/datahub/assertions/result_bound_publisher.py) | Publishes definitions and run events. Reads each back through the typed SDK and the raw timeseries API |

The 100 GB publication needed no code change. The same modules that published the 5 GB rehearsal took the new campaign directory, benchmark, dataset version and source manifest SHA-256 as arguments.

**Design properties:**
- **Read-only towards the campaign.** Publication never reads data files and never writes to GCS, Airflow or Dataproc.
- **Opt-in writes.** Both CLIs default to a dry run that writes the exact records to a file. Publishing needs `--publish --gms-url …`. A token, when used, comes from `DATAHUB_GMS_TOKEN`.
- **Idempotent.** URNs, run ids and event times are derived from the campaign. Publishing again rewrites the same values instead of adding new entities or run events.
- **Verified writes.** Every aspect, definition and run event is read back and compared field by field before it counts as published.
- **One profile per DataFlow.** DataFlow and DataJob URNs are per DAG and task, so only one profile is published to avoid overwriting their inputs and outputs. We publish `optimized`. Before the Gold change both profiles executed the same 260 rules, all PASS, with identical observed values rule by rule (§7.3).

**Tests.** These tests run offline against in-memory adapters:
- [`test_batch_governance.py`](../../../tests/unit/test_batch_governance.py) covers the plan counts, the builder edges, tampered or foreign campaign documents, foreign schema snapshots and the rule mapping.
- [`test_datahub_result_assertions.py`](../../../tests/unit/test_datahub_result_assertions.py) covers the result semantics, idempotency and readback failures.

Before the 100 GB publication, the 49 governance tests and the 51 schema tests passed.

## 7. Experimental results

### 7.1 Metadata and lineage publication

| Measure | Expected | Published | Readback |
|---|---:|---:|---|
| Datasets | 43 | 43 | MATCH |
| DataFlows | 3 | 3 | MATCH |
| DataJobs | 8 | 8 | MATCH |
| Lineage aspects (44 upstream links) | 33 | 33 | MATCH |
| Metadata records | 138 | 138 | 138 MATCH, 0 mismatches |

Source: [`04_lineage_publish.json`](../../evidence/edai1/datahub/gold-erd-20261216/raw/04_lineage_publish.json), mode `PUBLISH_WITH_READBACK`, 2026-12-16. The dry run [`03_lineage_dry_run.json`](../../evidence/edai1/datahub/gold-erd-20261216/raw/03_lineage_dry_run.json) holds the 138 records with `schema_source` `observed`. Its `upstreamLineage` record for `dim_merchant_scd2` names only the Silver `merchant_history` of run `…-optimized-silver-r261213065157`.

### 7.2 Data quality publication

| Pipeline | Stage | Outcomes | PASS | Definitions | Run events |
|---|---|---:|---:|---:|---:|
| DP1 | Bronze | 54 | 54 | 54 | 54 |
| DP2 | Silver | 60 | 60 | 60 | 60 |
| DP2 | Gold | 92 | 92 | 92 | 92 |
| DP3 | Features | 56 | 56 | 56 | 56 |
| **Total** | | **262** | **262** | **262** | **262** |

- **Publication counts.** The publisher reported 262 definitions, 262 run events (all `SUCCESS`), 0 skipped and 262 verification records with raw API readback.
- **Publication time.** It ran from 2026-12-15 19:42:16Z to 19:49:38Z, about 7 minutes, almost all of it in readback waits. The run events themselves are dated at the validation time: 13:22:56Z (Bronze) and 14:47:01Z (Silver) on 2026-12-13, 19:13:07Z (Gold) and 19:32:26Z (features) on 2026-12-15. This is what the DataHub UI shows as "last evaluated".
- **Sources:**
  - artifact: [`05_validation_artifact.json`](../../evidence/edai1/datahub/gold-erd-20261216/raw/05_validation_artifact.json);
  - dry run: [`06_assertions_dry_run.json`](../../evidence/edai1/datahub/gold-erd-20261216/raw/06_assertions_dry_run.json);
  - publication: [`07_assertions_publish.json`](../../evidence/edai1/datahub/gold-erd-20261216/raw/07_assertions_publish.json).

The publication size does not depend on the data volume. Before the Gold change, the 5 GB rehearsal and this 100 GB campaign produced the same 141 metadata records and 263 assertions, because both depend on the table inventory and the rule set, not on row counts. Only the observed values inside the run events change, for example `dim_user.non_empty` observes 46,512,500 rows.

### 7.3 Pipeline context

| Measure | Result | Source |
|---|---|---|
| DagRuns | 6/6 success, 54/54 task instances on try 1 (both profiles) | [`airflow_dagruns.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/airflow_dagruns.json) |
| Validation rules | 260/260 PASS per profile before the Gold change; 259/259 PASS for `optimized` after it | [`validation_reports/`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/) |
| Profile agreement | same 260 rule names in both profiles, identical `passed` and `actual_value` for every rule | the eight reports in [`validation_reports/`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/) |

A row-level semantic comparison of the two profiles was not run for 100 GB. The agreement above is at the level of the 260 validation rules, which include row counts, key and foreign-key checks, SCD2 intervals and point-in-time recomputation.

## 8. Evidence DG01–DG08

The owner captured all screenshots from the local DataHub UI on 2026-12-14 between 02:32 and 02:55 (+07:00), after both publications. They are byte copies of the originals, listed with their SHA-256 in the [evidence manifest](../../evidence/edai1/datahub/canonical-100gb/MANIFEST.md).

The captures predate the Gold change of 2026-12-16. Four of them show values that changed and are PENDING recapture: Figure 9 (Gold lineage, now 11 tables without `dim_merchant`), Figure 14 (Quality tab of `dim_merchant_scd2`, now 17 assertions), Figure 15 and Figure 19 (last evaluated time of the re-run Gold and features validations).

Every dataset was opened from its 100 GB URN. The page header of each dataset capture shows the run path `runs > ab-20261213065156-optimized-<stage>-r…`, and the Source nodes in DG01 show `canonical-100…`.

### 8.1 DP1: Source to Bronze

**DG01: DP1 lineage.**

![DG01: dp1_source_to_bronze lineage from 10 Source datasets to 9 Bronze tables](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG01_dp1_source_bronze_lineage_100gb.png)

*Figure 3. Lineage of task `bronze.submit_transformation` in DataFlow `dp1_source_to_bronze`. It reads the 10 Source datasets of `canonical-100gb-v2` (10/10), including `transactions_v1`, `transactions_v2` and `merchant_history`, and writes the 9 Bronze Delta tables (9/9). Every Bronze table carries a passing assertion mark.*

![DG01: provenance properties of bronze.submit_transformation](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG01_dp1_datajob_provenance_100gb.png)

*Figure 4. Properties of `bronze.submit_transformation`:*
- *DagRun `ab-20261213065156-optimized-dp1`;*
- *run and Dataproc batch `ab-20261213065156-optimized-bronze-r261213065156`;*
- *Spark application `app-20261213125622632-0524`;*
- *job window 12:56:04Z to 13:12:11Z;*
- *Git SHA, source and campaign manifest SHA-256, dataset version, profile `optimized`.*

**DG02: DP1 validation on `bronze_zone.transactions`.**

![DG02: Bronze transactions assertions, part 1](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG02_bronze_transactions_quality_01_100gb.png)
![DG02: Bronze transactions assertions, part 2](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG02_bronze_transactions_quality_02_100gb.png)

*Figure 5. The Quality tab of `bronze_zone.transactions` in run `…-optimized-bronze-r261213065156` shows 6 custom assertions, all passing: `channel_schema`, `compatible_types`, `delta_readable`, `non_empty`, `persisted_data_scan` and `required_columns`. The summary attributes the table to task `bronze.submit_transformation` in DagRun `…-optimized-dp1`.*

![DG02: run detail of transactions.non_empty](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG02_bronze_transactions_execution_100gb.png)

*Figure 6. Run detail of `transactions.non_empty`: Passed, last evaluated 2026-12-13 20:22:56 (+07:00). That is the `generated_at` time of the Bronze validation report (13:22:56Z), so the result shown is the executed one.*

### 8.2 DP2: Bronze to Silver to Gold

**DG03: Bronze to Silver lineage.**

![DG03: dp2_bronze_to_curated Bronze to Silver lineage](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG03_dp2_bronze_silver_lineage_100gb.png)

*Figure 7. Lineage of task `silver.submit_transformation` in DataFlow `dp2_bronze_to_curated`. It reads the 9 Bronze tables (9/9) and writes the 9 Silver tables (9/9), one cleaner per table.*

![DG03: provenance of silver.submit_transformation](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG03_dp2_silver_transformation_provenance_100gb.png)

*Figure 8. Properties of `silver.submit_transformation`: DagRun `ab-20261213065156-optimized-dp2`, run `…-optimized-silver-r261213065157`, Spark application `app-20261213132822720-0721`, job window 13:28:12Z to 14:20:16Z.*

**DG04: Silver to Gold lineage, including the SCD2 dimension.**

![DG04: Silver to Gold lineage overview](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG04_dp2_gold_lineage_overview_100gb.png)

*Figure 9. Lineage of task `gold.submit_transformation`. It reads 8 Silver tables (8/8; `fraud_labels` is not a Gold input) and writes the 12 core Gold tables (12/12): six dimensions including `dim_merchant_scd2`, three facts, the OBT and two aggregates. The Gold tables drawn outside the right-hand column (`dim_account`, `dim_date`, `opt_merchant_performance`, `obt_transaction_enriched`) are placed there by the graph layout because other Gold tables are their upstreams.*

![DG04: provenance of gold.submit_transformation](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG04_gold_transformation_provenance_100gb.png)

*Figure 10. Properties of `gold.submit_transformation`: DagRun `…-optimized-dp2`, run `…-optimized-gold-r261213065158`, Spark application `app-20261213144931207-0709`, job window 14:49:17Z to 16:27:48Z.*

![DG04: direct upstream of dim_merchant_scd2](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG04_merchant_history_scd2_direct_lineage_100gb.png)

*Figure 11. Impact Analysis of `gold_zone.dim_merchant_scd2`, upstreams, degree 1: only `silver_zone.merchant_history` (Silver run `ab-20261213065156-optimize…`) and the task `gold.submit_transformation` (1–2 of 2). The SCD2 dimension is built from the merchant change history, not from current-state merchants. The properties panel shows the 100 GB `gcs_uri` of the table.*

**DG05: Silver validation on `silver_zone.transactions`.**

![DG05: Silver transactions assertions overview](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG05_silver_transactions_assertions_overview_100gb.png)

*Figure 12. The Quality tab of `silver_zone.transactions` in run `…-optimized-silver-r261213065157` shows 17 custom assertions, all passing. They cover keys, domains, conditional requirements and 5 foreign keys to the Silver master tables; the two account foreign keys are visible with 0 orphan keys.*

![DG05: foreign key assertion run detail](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG05_silver_transactions_fk_validation_pass_100gb.png)

*Figure 13. Run detail of `transactions.account_id_exists_in_accounts`: 0 orphan keys, quoting the data contract `silver_transactions.yml`, Passed. Last evaluated 2026-12-13 21:47:01 (+07:00), the Silver report time (14:47:01Z).*

**DG06: Gold validation on `gold_zone.dim_merchant_scd2`.**

![DG06: Gold SCD2 assertions overview](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG06_gold_scd2_assertions_overview_100gb.png)

*Figure 14. The Quality tab of `gold_zone.dim_merchant_scd2` in run `…-optimized-gold-r261213065158` shows 14 custom assertions, all passing, among them `contiguous_non_overlapping_intervals`, `current_flag_matches_open_end`, `current_version_equals_dim_merchant` and `merchant_id_exists_in_dim_merchant`.*

![DG06: contiguous non-overlapping intervals run detail](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG06_gold_scd2_non_overlapping_intervals_pass_100gb.png)

*Figure 15. `dim_merchant_scd2.contiguous_non_overlapping_intervals`: each `valid_to_ts` equals the next version's `valid_from_ts` and the last interval is open (contract `gold_dim_merchant_scd2.yml`). Passed; last evaluated 2026-12-13 23:52:57 (+07:00), the core-gold report time (16:52:57Z).*

### 8.3 DP3: historical features

**DG07: DP3 lineage.**

![DG07: dp3_historical_features lineage](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG07_dp3_historical_feature_lineage_100gb.png)

*Figure 16. Lineage of task `features.submit_transformation` in DataFlow `dp3_historical_features`. It reads only `silver_zone.devices` and `silver_zone.transactions` and writes the four point-in-time tables `feat_account_behavior`, `feat_device_behavior`, `feat_merchant_behavior` and `feat_user_behavior`.*

![DG07: provenance of features.submit_transformation](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG07_dp3_features_transformation_provenance_100gb.png)

*Figure 17. Properties of `features.submit_transformation`: DagRun `ab-20261213065156-optimized-dp3`, run and batch `…-optimized-feat-r261213065159`, Spark application `app-20261213165939512-0259`, job window 16:59:28Z to 17:20:28Z, stage `features`, with the Git SHA and both manifest checksums.*

**DG08: DP3 validation.**

![DG08: feature table assertions, part 1](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG08_feature_quality_overview_100gb.png)
![DG08: feature table assertions, part 2](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG08_feature_quality_overview_02_100gb.png)

*Figure 18. The Quality tab of `gold_zone.feat_user_behavior` in run `…-optimized-feat-r261213065159` shows 14 custom assertions, all passing. They include the cross-table rule `dp3_features.created_shared_by_run`, which also appears on the three other feature tables; `created_matches_materialization_clock`, whose recorded clock is 2026-12-13T16:59:37Z; and `pit_user_tx_count_1h_matches_recomputation`, which recomputes the 1-hour count with `[T-3600 s, T)` bounds on a 1/1000 entity sample. Together the four tables hold the 56 DP3 outcomes, all PASS (§4.3).*

![DG08: created_shared_by_run run detail](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG08_feature_quality_execution_pass_100gb.png)

*Figure 19. Run detail of `dp3_features.created_shared_by_run`: one materialization time across the four DP3 tables, Passed. Last evaluated 2026-12-14 00:39:43 (+07:00), the features report time (17:39:43Z).*

### 8.4 Earlier captures

- [`datahub/rehearsal-5gb/`](../../evidence/edai1/datahub/rehearsal-5gb/MANIFEST.md) holds the 19 captures of the 5 GB rehearsal `ab-20261110225456` from 2026-11-13. They show the same 141 records and 263 assertions on the 5 GB tables and are kept as the earlier run of the same procedure.
- The images directly under [`docs/evidence/edai1/datahub/`](../../evidence/edai1/datahub/) come from the October 2026 100 GB runs on `canonical-100gb-v1`. They show the old dataset identities and an old lineage that wrongly listed `users` as an input of `dim_account` and `dim_device`. None of them supports a claim in this report.

## 9. Limitations

- **Lineage is retrospective.** Lineage and assertions are published from the verified campaign record after the run; the Airflow tasks do not emit them as they run. The properties tie each entity to the DagRun and batch that ran, but a future run is only in DataHub once it is published the same way.
- **One profile.** Only `optimized` is published, because DataFlow and DataJob URNs are shared between profiles (§6). The `baseline` profile's lineage and assertions are not in DataHub.
- **Profile agreement is rule-level.** No row-level semantic comparison was run for 100 GB. The choice to publish one profile rests on both profiles passing the same 260 rules with identical observed values (§7.3).
- **Assertions are recorded, not evaluated, by DataHub.** They are custom assertions holding results computed by the Spark validators. DataHub does not re-run them, and no DataHub-native monitor is scheduled. A new result requires a new validation run and a new publication.
- **Shared DataFlows across publications.** The DataFlow and DataJob URNs do not contain the run, so publishing the 100 GB campaign replaced the 5 GB job inputs, outputs and properties. The 5 GB datasets and assertions remain in DataHub under their own URNs, but their task-level lineage now points to the 100 GB run. Earlier publications also left four `submit_*_dataproc` DataJobs under the same DataFlows; they carry no campaign properties. Removing them would need a deletion in DataHub, which was not done.
- **Local DataHub.** Publication went to a local DataHub Quickstart, not to a shared server. On 2026-11-13, during the 5 GB publication, a full disk made its search layer stop answering until it was repaired; the repair procedure is in the [runbook](../../runbooks/edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md) troubleshooting. The 100 GB publication ran without this problem.
- **Duplicated adapter code.** `cloud_publisher.DataHubSdkAdapter`, used by the Feast publisher, overlaps with `verified_cloud_publisher.DataHubAdapter`. They are kept separate so the Feast publisher stays unchanged.
- **Frozen October 100 GB plan.** `lineage/cloud_lineage.py` is the old plan for `canonical-100gb-v1`. It is kept because the `datahub-publisher` image build executes it for the Docker-optimization evidence. It only prints a plan and cannot publish.

## 10. Traceability

Each result links to the code that produced it, the machine-readable publication output and the owner's screenshot. The outputs are listed with their SHA-256 in [`SHA256SUMS`](../../evidence/edai1/datahub/canonical-100gb/SHA256SUMS).

| Result | Implementation | Execution artifact | Screenshot |
|---|---|---|---|
| Only verified campaign documents are published (checksum chain, identity, SUCCEEDED stages) | [`load_campaign`](../../../data_platform/metadata/datahub/campaign_evidence.py#L223-L319) | [`campaign_manifest.json`](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/manifests/optimized/campaign_manifest.json), [`03_lineage_dry_run.json`](../../evidence/edai1/datahub/canonical-100gb/raw/03_lineage_dry_run.json) (`campaign`) | [DG01 provenance](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG01_dp1_datajob_provenance_100gb.png), [DG07 provenance](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG07_dp3_features_transformation_provenance_100gb.png) |
| Observed schemas of the 100 GB tables, identical to the 5 GB schemas | [`export_observed_schemas.py`](../../../data_platform/schema/export_observed_schemas.py) | [`01_export.json`](../../evidence/edai1/datahub/canonical-100gb/raw/01_export.json), [`observed_schemas.json`](../../../data_platform/schema/generated/observed_schemas.json) | |
| 44 datasets, 3 DataFlows, 8 DataJobs, 34 lineage aspects from the builder dependencies | [`TABLE_DEPENDENCIES`](../../../data_platform/metadata/datahub/lineage/batch_lineage.py#L46-L66), [`build_plan`](../../../data_platform/metadata/datahub/lineage/batch_lineage.py#L173-L263), [`records`](../../../data_platform/metadata/datahub/lineage/verified_cloud_publisher.py#L71-L116) | [`03_lineage_dry_run.json`](../../evidence/edai1/datahub/canonical-100gb/raw/03_lineage_dry_run.json) (`counts`, 141 records) | [DG01](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG01_dp1_source_bronze_lineage_100gb.png), [DG03](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG03_dp2_bronze_silver_lineage_100gb.png), [DG04](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG04_dp2_gold_lineage_overview_100gb.png), [DG07](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG07_dp3_historical_feature_lineage_100gb.png) |
| `dim_merchant_scd2` has exactly one upstream, Silver `merchant_history` | `gold.dim_merchant_scd2` entry of [`TABLE_DEPENDENCIES`](../../../data_platform/metadata/datahub/lineage/batch_lineage.py#L53) | [`03_lineage_dry_run.json`](../../evidence/edai1/datahub/canonical-100gb/raw/03_lineage_dry_run.json) (`upstreamLineage` of `dim_merchant_scd2`) | [DG04 SCD2](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG04_merchant_history_scd2_direct_lineage_100gb.png) |
| 141 records published, 141 readback MATCH | [`publish_with_readback`](../../../data_platform/metadata/datahub/lineage/verified_cloud_publisher.py#L119-L137), [`DataHubAdapter`](../../../data_platform/metadata/datahub/lineage/verified_cloud_publisher.py#L140-L240) | [`04_lineage_publish.json`](../../evidence/edai1/datahub/canonical-100gb/raw/04_lineage_publish.json) | DG01, DG03, DG04, DG07 above |
| 260 executed rules give 263 outcomes, each bound to the dataset and run it checked | [`verify_report`](../../../data_platform/metadata/datahub/assertions/campaign_validation.py#L173-L205), [`rule_targets`](../../../data_platform/metadata/datahub/assertions/campaign_validation.py#L94-L122), [`stage_outcomes`](../../../data_platform/metadata/datahub/assertions/campaign_validation.py#L219-L285) | [validation reports](../../evidence/edai1/spark/canonical-100gb-ab-20261213065156/validation_reports/), [`05_validation_artifact.json`](../../evidence/edai1/datahub/canonical-100gb/raw/05_validation_artifact.json) | [DG02](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG02_bronze_transactions_quality_01_100gb.png), [DG05](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG05_silver_transactions_assertions_overview_100gb.png), [DG06](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG06_gold_scd2_assertions_overview_100gb.png), [DG08](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG08_feature_quality_overview_100gb.png) |
| 263 definitions and 263 run events published, 0 skipped, 263 verified | [`publish_with_readback`](../../../data_platform/metadata/datahub/assertions/result_bound_publisher.py#L102-L165), [`DataHubAdapter.put_run`](../../../data_platform/metadata/datahub/assertions/result_bound_publisher.py#L200-L228) | [`06_assertions_dry_run.json`](../../evidence/edai1/datahub/canonical-100gb/raw/06_assertions_dry_run.json), [`07_assertions_publish.json`](../../evidence/edai1/datahub/canonical-100gb/raw/07_assertions_publish.json) | [DG02 run](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG02_bronze_transactions_execution_100gb.png), [DG05 run](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG05_silver_transactions_fk_validation_pass_100gb.png), [DG06 run](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG06_gold_scd2_non_overlapping_intervals_pass_100gb.png), [DG08 run](../../evidence/edai1/datahub/canonical-100gb/screenshots/DG08_feature_quality_execution_pass_100gb.png) |

**Tests:**
- [`test_batch_governance.py`](../../../tests/unit/test_batch_governance.py): campaign verification, tampering, lineage plan, rule mapping;
- [`test_datahub_result_assertions.py`](../../../tests/unit/test_datahub_result_assertions.py): result semantics, idempotency and readback failures.

## 11. Reproduction

To run the offline checks:

```bash
PYTHONPATH=$PWD uv run --locked --project data_platform/metadata/datahub python -m pytest -q \
  tests/unit/test_batch_governance.py tests/unit/test_datahub_result_assertions.py
```

The export, dry runs and publication commands are in Stages 1 and 3 of [DATAHUB_SCHEMA_OWNER_EVIDENCE.md](../../runbooks/edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md). For this campaign set `E=docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156`, `B=ab-20261213065156`, `DS=canonical-100gb-v2`, `P=optimized` and `SRC_SHA=5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b`, and leave out `--comparison`, because no comparison file exists for 100 GB.

To verify the evidence files, run `sha256sum -c SHA256SUMS` in [`docs/evidence/edai1/datahub/canonical-100gb/`](../../evidence/edai1/datahub/canonical-100gb/MANIFEST.md).
