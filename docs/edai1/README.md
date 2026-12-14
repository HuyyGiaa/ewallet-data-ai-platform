# EDAI-1: Data Engineering Platform

The E-Wallet data engineering platform turns synthetic financial events into governed analytical and feature datasets. Its components are:

- deterministic batch and streaming data generators;
- a Bronze / Silver / Gold Delta Lakehouse on GCS;
- Spark batch pipelines on Dataproc Serverless, orchestrated by Airflow;
- Flink event-time stream processing;
- DataHub lineage and data-quality assertions;
- physical storage optimisation;
- a PostgreSQL warehouse indexing study.

## Architecture

```mermaid
flowchart LR
    DG["Deterministic batch generator"] -->|"(1) immutable Parquet shards + manifest"| SRC[("Source zone (GCS)")]
    SRC -->|"(2) DP1: Spark ingest"| B[("Bronze Delta")]
    B -->|"(3) DP2: normalise, deduplicate, validate"| S[("Silver Delta")]
    S -->|"(4) DP2: dimensions and facts"| G[("Gold Delta")]
    S -->|"(5) DP3: point-in-time features"| F[("Gold feature tables")]
    G -.->|"DP3 validation: foreign keys to dimensions"| F
    SG["Streaming generator"] -->|"(a) transaction events"| RP["Redpanda"]
    RP -->|"(b) event-time processing"| FL["Flink job"]
    FL -->|"(c) windowed features, late/duplicate outputs"| OUT["Feature and audit streams"]
    A["Airflow DP1 / DP2 / DP3"] -.->|orchestrates and validates| B
    A -.-> S
    A -.-> G
    A -.-> F
    B -.->|lineage + assertions| DH["DataHub"]
    S -.-> DH
    G -.-> DH
    F -.-> DH
```

**How to read the diagram:**

- **Batch flow (1)–(5).** Generation → Bronze → Silver → Gold → features. Each step is a Spark job on Dataproc Serverless, submitted by an Airflow DAG.
- **Streaming flow (a)–(c).** The streaming generator → Redpanda → Flink.
- **Dashed edges.** These carry orchestration and metadata, not data.

## Technical reports

Each module report ends with a *Traceability* section that links every result to its implementation (with line anchors), its machine-readable execution artifact and its screenshot.

| Topic | Report | Evidence |
|---|---|---|
| **Docker & Compose** | [Docker Optimization](docker/DOCKER_OPTIMIZATION.md) | [`docker/5gb/`](../evidence/edai1/docker/5gb/MANIFEST.md) |
| Data generation | [Data Generation and Simulation](data_generator/DATA_GENERATION_AND_SIMULATION.md) | [`data_generator/`](../evidence/edai1/data_generator/) |
| **Batch Processing & Orchestration — DP1/DP2/DP3** | [Batch Processing and Orchestration](BATCH_PROCESSING_AND_ORCHESTRATION.md): Spark DP1–DP3, the three Airflow DAGs and the 100 GB Baseline/Optimised campaign `ab-20261213065156` | [`spark/canonical-100gb-ab-20261213065156/`](../evidence/edai1/spark/canonical-100gb-ab-20261213065156/README.md) |
| Stream processing | [Flink Streaming](streaming/FLINK_STREAMING.md) | [`streaming/`](../evidence/edai1/streaming/) |
| **Storage optimization** | [Lakehouse and Warehouse Storage Optimization](storage/STORAGE_OPTIMIZATION.md) | [`storage/5gb/`](../evidence/edai1/storage/5gb/MANIFEST.md) |
| **Data Governance** | [DataHub Governance](datahub/DATAHUB_GOVERNANCE.md): DP1–DP3 lineage and executed-rule assertions of the 100 GB campaign | [`datahub/canonical-100gb/`](../evidence/edai1/datahub/canonical-100gb/MANIFEST.md) |
| **Schema Design** | [Schema Design](schema/SCHEMA_DESIGN.md): all-zone inventory, ERDs, SCD2, feature timestamps, naming | [`schema/canonical-100gb/`](../evidence/edai1/schema/canonical-100gb/MANIFEST.md) |
| Novel idea 1 | [Deterministic Sharded Generation](novel_ideas/01_DETERMINISTIC_SHARDING.md) | [`novel_ideas/`](../evidence/edai1/novel_ideas/) |
| Novel idea 2 | [Point-in-Time Leakage Prevention](novel_ideas/02_PIT_LEAKAGE_PREVENTION.md) | [`novel_ideas/`](../evidence/edai1/novel_ideas/) |

Owner procedures: [Docker and storage](../runbooks/edai1/DOCKER_STORAGE_5GB_OWNER_EVIDENCE.md), [DataHub and schema](../runbooks/edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md).

## Key results

| Area | Result | Interpretation |
|---|---|---|
| Docker | Campaign-verifier image from 396.9 MB to 44.2 MB content (−88.87 %); 95.8 % of the reduction from the slim base, 4.2 % from multi-stage packaging; identical 45-check fingerprint in all four variants; non-root hardened Compose run exit 0 | No run-time gain is claimed (start-up dominated). The October 88.44 % result is historical |
| Dataset `canonical-100gb-v2` | **100,050,931,097 bytes** in 3,721 shards: 372.1 M logical transactions, 379,542,000 physical rows after a controlled 2.00 % duplicate rate | A deterministic, resumable publication with a final manifest (SHA-256 `5bf0b66c…`); the DP1–DP3 campaign, governance and schema results in this index use this dataset |
| DP1–DP3 on Dataproc, 100 GB (`ab-20261213065156`, dataset `canonical-100gb-v2`) | 6 DagRuns and 16 batches succeeded on the first try; 260 validation rules per profile passed with identical observed values | Runs end to end at full volume, validated and traceable; row-level equality of the two profiles was not compared |
| Spark Baseline vs Optimised, 100 GB | Application runtime Baseline 976/3,350/9,270/1,397 s, Optimised 947/3,111/5,895/1,247 s (DP1/Silver/Gold/DP3); DagRuns −19.7 %, DCU-hours −25.7 %; Gold disk spill 248.9 to 28.5 GB, 7 failed tasks to 0 | One trial. The Gold gain (−36.4 %) is well above the validator variation (up to 19 %); the other stages are within it. The earlier 5 GB campaign `ab-20261110225456` is historical |
| Flink (100 events/s, 120 s) | Both profiles accepted 12,000 unique events out of 12,180 raw arrivals; the optimised profile lowered p95 latency from 10.9 s to 7.3 s | Deduplication and late-event routing behave identically in both profiles |
| Storage | Lakehouse: compaction a true no-op (one ~24 MiB file per daily partition); Z-order rewrote 7.9 GB but read the same files and bytes, so DO_NOT_ADOPT; partition pruning 7 of 151 files, 3.0–3.3× faster in Spark. Warehouse: covering index cuts the median from 174.073 ms to 0.108 ms on real Gold rows, +17 % WAL | An identical-layout A/A arm showed 5–18 % drift, which bounds the Z-order effect. Earlier 500k-row and synthetic 2M-row results are historical |
| Data Governance | 44 datasets, 3 DataFlows, 8 DataJobs and 34 lineage aspects published to DataHub with 141/141 readback `MATCH`; 260 executed validation rules published as 263 assertions with 263 run events, all `SUCCESS` | Everything in DataHub traces to a verified campaign run; nothing is inferred |
| Schema Design | 44 tables registered read-only in Trino (10/9/9/16); 33 logical references, 32 checked by validator rules; `dim_merchant_scd2` 1,562,990 versions (1,116,300 current, 0 interval violations); feature `event_timestamp`/`created` typed, one shared `created` per DP3 run; 44/44 tables classified by the naming convention | Relationships are logical (Delta enforces no keys); integrity rests on the validators |
| Point-in-time validation | 10 cases × 31 features = 310/310 values equal to an independent oracle; labels excluded from Feast | Training features cannot see the future |

## Evidence

Screenshots and raw artifacts are organised under [`docs/evidence/edai1/`](../evidence/edai1). Each report embeds genuine images where available and links raw records where an authentic capture was not retained.

| Folder | Content |
|---|---|
| `spark/canonical-100gb-ab-20261213065156/` | DP1–DP3 100 GB campaign: manifests, validation reports, Spark metrics, log excerpts, Airflow and Spark UI screenshots |
| `spark/rehearsal-5gb-ab-20261110225456/` | Historical 5 GB campaign, including its semantic comparison report |
| `streaming/` | Flink Dashboard captures |
| `datahub/canonical-100gb/` | Owner captures and publication artifacts of the 100 GB governance run, with `MANIFEST.md` and `SHA256SUMS` |
| `schema/canonical-100gb/` | Owner captures (SCD2, feature timestamps) and Trino outputs of the 100 GB schema run, with `MANIFEST.md` and `SHA256SUMS` |
| `datahub/rehearsal-5gb/`, `schema/rehearsal-5gb/` | Earlier 5 GB governance and schema runs; the schema-only captures SC01–SC05 and SC08 are still cited because the schema is identical, with `MANIFEST.md` and `SHA256SUMS`; other files in `datahub/` and `schema/` are historical |
| `datahub/`, `schema/` (top level) | Historical 100GB-era captures and logs, kept for provenance only |
| `docker/5gb/`, `storage/5gb/` | Owner captures and raw artifacts of the 5GB Docker, lakehouse and warehouse runs, with `MANIFEST.md` and `SHA256SUMS`; older files in `docker/` and `storage/` are historical ([docker](../evidence/edai1/docker/README.md), [storage](../evidence/edai1/storage/README.md)) |
| `novel_ideas/` | Google Cloud Run and Cloud Logging captures of the point-in-time validation |
| `dp2/`, `dp3/` | Clearly labelled local-fixture tests of SCD2 and feature timestamps (not cited as runtime proof) |

Programmatic terminal-like renders are not embedded in the final reports.

## Limitations

- **DP1–DP3 performance.** One Baseline and one Optimised trial on 100 GB. The Gold gain is above the validator variation; the other stages are within it.
- **Streaming.** The Flink measurements come from a local cluster. The newer streaming implementation, which writes to the feature store, is verified on GKE in the EDAI-2 [Feature Store](../edai2/mlops/FEATURE_STORE.md) report.
- **Skew.** The 5GB run diagnoses write-layout skew in the Spark UI, but no method is shown to improve it over the Baseline.
- **Optimizations without a measured gain.** The Docker images run no faster (start-up dominated); lakehouse compaction was a no-op and Z-order was not adopted. Both are reported as results.
- **Governance.** Lineage and assertions are published from the verified campaign record after the run, not emitted live by the Airflow tasks, and only the `optimized` profile is published.
- **Schema.** Relationships are logical; Delta enforces no keys, so integrity holds for runs that pass the validators. The SCD2 attribute history is synthetic.

## Historical documents

Superseded reports are listed in the [historical-document register](HISTORICAL_DOCUMENTS.md).
