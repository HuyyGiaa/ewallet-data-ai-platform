# EDAI-1 Historical Documents

The files below are internal working documents produced during development: handoffs, audits, reconciliations, proposals and earlier status reports. They are kept unchanged for traceability, but they are **not** the submission reports. Several of them describe states that were later superseded. The current technical reports are listed in the [EDAI-1 index](README.md).

These files were moved with `git mv` to `archive/legacy-docs/`; their content
and Git history remain available. The complete old-to-new path map is in the
[relocation manifest](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/README.md).

| File | Kind | Superseded by |
|---|---|---|
| [EDAI1_HANDOFF.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/EDAI1_HANDOFF.md) | Development handoff | [README](README.md) |
| [spark/OPTIMIZATION_MATRIX.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/spark/OPTIMIZATION_MATRIX.md) | Historical 100GB Spark experiments | [Batch Processing and Orchestration](BATCH_PROCESSING_AND_ORCHESTRATION.md) |
| [spark/REHEARSAL_5GB_BENCHMARK.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/spark/REHEARSAL_5GB_BENCHMARK.md) | First 5GB rehearsal write-up | [Batch Processing and Orchestration](BATCH_PROCESSING_AND_ORCHESTRATION.md) |
| [airflow/AIRFLOW_DP1_DP2_DP3_EVIDENCE.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/airflow/AIRFLOW_DP1_DP2_DP3_EVIDENCE.md) | Historical DAG versions and 100GB runs | [Batch Processing and Orchestration](BATCH_PROCESSING_AND_ORCHESTRATION.md) |
| [RUNTIME_BLOCKERS.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/RUNTIME_BLOCKERS.md) | Earlier blocker list | — |
| [SCREENSHOT_INDEX.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/SCREENSHOT_INDEX.md) | Earlier screenshot list | — |
| [DATAHUB_39_TO_32_SCOPE_RECONCILIATION.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DATAHUB_39_TO_32_SCOPE_RECONCILIATION.md) | DataHub scope reconciliation | [DataHub report](datahub/DATAHUB_GOVERNANCE.md) |
| [DATAHUB_ASSERTIONS_REMEDIATION.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DATAHUB_ASSERTIONS_REMEDIATION.md) | Remediation record | [DataHub report](datahub/DATAHUB_GOVERNANCE.md) |
| [DATAHUB_DP1_DP2_DP3_LINEAGE_AND_VALIDATION.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DATAHUB_DP1_DP2_DP3_LINEAGE_AND_VALIDATION.md) | Earlier DataHub summary | [DataHub report](datahub/DATAHUB_GOVERNANCE.md) |
| [DATAHUB_EVIDENCE_LIVING_DECISION_COPY_READY.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DATAHUB_EVIDENCE_LIVING_DECISION_COPY_READY.md) | Decision note | — |
| [DATAHUB_LINEAGE_ASSERTIONS_EVIDENCE.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DATAHUB_LINEAGE_ASSERTIONS_EVIDENCE.md) | Earlier DataHub evidence report | [DataHub report](datahub/DATAHUB_GOVERNANCE.md) |
| [DOCKER_COMPOSE_AND_OPTIMIZATION.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/DOCKER_COMPOSE_AND_OPTIMIZATION.md) | Earlier Docker stub | [Docker report](docker/DOCKER_OPTIMIZATION.md) |
| [LAKEHOUSE_CLOUD_A_B_REPORT.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/LAKEHOUSE_CLOUD_A_B_REPORT.md) | Planning stub | [Storage report](storage/STORAGE_OPTIMIZATION.md) |
| [WAREHOUSE_INDEX_BENCHMARK.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/WAREHOUSE_INDEX_BENCHMARK.md) | Earlier warehouse stub | [Storage report](storage/STORAGE_OPTIMIZATION.md) |
| [LEGACY_REUSE_VERIFICATION.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/LEGACY_REUSE_VERIFICATION.md), [LEGACY_TO_CLOUD_REUSE_MAP.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/LEGACY_TO_CLOUD_REUSE_MAP.md), [LEGACY_TO_CLOUD_SOURCE_AUDIT.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/LEGACY_TO_CLOUD_SOURCE_AUDIT.md) | Migration audits from the local to the cloud platform | — |
| [SPARK_OWNER_SCHEMA_CHANGE_PROPOSAL.md](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-docs/docs/edai1/SPARK_OWNER_SCHEMA_CHANGE_PROPOSAL.md) | Schema change proposal | [Schema Design](schema/SCHEMA_DESIGN.md) §5–6 |

Current cloud operating procedures are under `docs/runbooks/edai1/cloud/`.
Superseded campaign records from `docs/streaming/` are in the legacy archive; the folder itself was removed on 2026-12-14 and stays in Git history.
The small number of files left at compatibility paths are referenced by source,
tests or deployment contracts and are listed in the relocation manifest.

## Removed on 2026-11-11 (recoverable from git history)

These files served only the historical 100GB schema and DataHub workflows. They were deleted, not archived, when Data Governance and Schema Design moved to the 5GB campaign. Recover any of them with `git show 835ce2b3:<path>`.

| Removed | Replaced by |
|---|---|
| `docs/edai1/schema/ALL_ZONES_SCHEMA.md`, `PHASE_B_SCD2_FEATURE_TIMESTAMPS.md`, `generated/*` (100GB snapshot, Mermaid, DBeaver import SQL, `GOLD_ERD.md`), `schema/dbeaver/*` | [Schema Design](schema/SCHEMA_DESIGN.md) and the regenerated `schema/generated/` |
| `docs/runbooks/edai1/SCHEMA_VISUALIZATION_DBEAVER.md`, `docs/runbooks/DATAHUB_ASSERTIONS_REPRODUCIBILITY.md` | [DATAHUB_SCHEMA_OWNER_EVIDENCE.md](../runbooks/edai1/DATAHUB_SCHEMA_OWNER_EVIDENCE.md) |
