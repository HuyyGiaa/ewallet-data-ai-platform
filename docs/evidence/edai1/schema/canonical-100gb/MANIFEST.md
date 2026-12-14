# Schema evidence: 100 GB campaign

Evidence for [SCHEMA_DESIGN.md](../../../../edai1/schema/SCHEMA_DESIGN.md). Campaign `ab-20261213065156`, dataset `canonical-100gb-v2`, profile `optimized`, bucket `ewallet-data-ai-platform-hg26-data`. Trino on `localhost:8091` with the volume `edai1-schema-viz_metastore_100gb` mounted.

The schema-only checkpoints SC01–SC05 and SC08 are not re-captured; their screenshots are in [`../rehearsal-5gb/`](../rehearsal-5gb/MANIFEST.md), because the observed schema is identical (SCHEMA_DESIGN §2.1).

## Screenshots (owner, DBeaver, 2026-12-14)

| Checkpoint | File | Shows |
|---|---|---|
| SC06 | [SC06_scd2_version_count_100gb.png](screenshots/SC06_scd2_version_count_100gb.png) | 1,562,990 versions, 1,116,300 merchants, 1,116,300 current |
| SC06 | [SC06_scd2_merchant_history_100gb.png](screenshots/SC06_scd2_merchant_history_100gb.png) | Three versions of merchant `0000ab8b-…` |
| SC06 | [SC06_scd2_one_current_version_100gb.png](screenshots/SC06_scd2_one_current_version_100gb.png) | 0 merchants without exactly one current version |
| SC06 | [SC06_scd2_non_overlapping_intervals_100gb.png](screenshots/SC06_scd2_non_overlapping_intervals_100gb.png) | 0 interval violations |
| SC07 | [SC07_feature_timestamp_types_100gb.png](screenshots/SC07_feature_timestamp_types_100gb.png) | Timestamp columns of the `feat_` tables, all `timestamp(3) with time zone` |
| SC07 | [SC07_dp3_shared_created_100gb.png](screenshots/SC07_dp3_shared_created_100gb.png) | One distinct `created` across the four DP3 tables |

## Raw outputs

| File | Content |
|---|---|
| `raw/01_export.json` | Observed-schema export summary |
| `raw/02_render.json` | Renderer summary |
| `raw/08_register.txt` | Registration as `registrar` |
| `raw/09_metadata.txt` | Metadata queries as `viewer` (inventory, types, SC08 classification) |
| `raw/10_provenance.txt` | `SHOW CREATE TABLE` per zone |
| `raw/11_scd2_features.txt` | SCD2 and feature evidence queries |
| `raw/12_viewer_readonly_probe.txt` | `viewer` denied `CREATE SCHEMA` and `register_table` |
| `raw/gcs_before.txt`, `raw/gcs_after.txt` | GCS listing before and after; identical |

Integrity: `sha256sum -c SHA256SUMS`.
