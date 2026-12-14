# DataHub governance evidence: 100 GB campaign `ab-20261213065156` (optimized)

Evidence for [DATAHUB_GOVERNANCE.md](../../../../edai1/datahub/DATAHUB_GOVERNANCE.md), checkpoints DG01–DG08 (rubric rows 28–33). The owner captured the screenshots from a local DataHub 1.7.0.1 on 2026-12-14 between 02:32 and 02:55 (+07). Dataset `canonical-100gb-v2`, source manifest SHA-256 `5bf0b66c…971b`, campaign manifest SHA-256 `1df6b748…628f`, Git SHA `49d31171…`. Check the files with `sha256sum -c SHA256SUMS` in this folder.

The local DataHub still holds the 5 GB publication of `ab-20261110225456`. Every dataset in these screenshots was opened from its 100 GB URN (`…/lakehouse/runs/ab-20261213065156-optimized-…`), which the page header shows.

## Screenshots (19)

| Checkpoint | Row | File | Shows |
|---|---:|---|---|
| DG01 | 28 | [DG01_dp1_source_bronze_lineage_100gb.png](screenshots/DG01_dp1_source_bronze_lineage_100gb.png) | `bronze.submit_transformation` lineage: 10/10 Source inputs of `canonical-100gb-v2`, 9/9 Bronze outputs, all Bronze tables with passing assertions |
| DG01 | 28 | [DG01_dp1_datajob_provenance_100gb.png](screenshots/DG01_dp1_datajob_provenance_100gb.png) | task properties: `dag_run_id` `ab-20261213065156-optimized-dp1`, batch `…-bronze-r261213065156`, Spark app `app-20261213125622632-0524`, job 12:56:04Z to 13:12:11Z, Git and manifest SHA-256 |
| DG02 | 29 | [DG02_bronze_transactions_quality_01_100gb.png](screenshots/DG02_bronze_transactions_quality_01_100gb.png) | `bronze_zone.transactions` Quality: Custom (6); `channel_schema`, `compatible_types`, `delta_readable`, `non_empty` passing |
| DG02 | 29 | [DG02_bronze_transactions_quality_02_100gb.png](screenshots/DG02_bronze_transactions_quality_02_100gb.png) | same list scrolled: `persisted_data_scan`, `required_columns` passing |
| DG02 | 29 | [DG02_bronze_transactions_execution_100gb.png](screenshots/DG02_bronze_transactions_execution_100gb.png) | `transactions.non_empty`: Passed, last evaluated 2026-12-13 20:22:56 +07 (Bronze report 13:22:56Z) |
| DG03 | 30 | [DG03_dp2_bronze_silver_lineage_100gb.png](screenshots/DG03_dp2_bronze_silver_lineage_100gb.png) | `silver.submit_transformation` lineage: 9/9 Bronze inputs, 9/9 Silver outputs |
| DG03 | 30 | [DG03_dp2_silver_transformation_provenance_100gb.png](screenshots/DG03_dp2_silver_transformation_provenance_100gb.png) | task properties: `…-optimized-dp2`, batch `…-silver-r261213065157`, Spark app `app-20261213132822720-0721`, job 13:28:12Z to 14:20:16Z |
| DG04 | 30 | [DG04_dp2_gold_lineage_overview_100gb.png](screenshots/DG04_dp2_gold_lineage_overview_100gb.png) | `gold.submit_transformation` lineage: 8/8 Silver inputs, 12/12 Gold outputs |
| DG04 | 30 | [DG04_gold_transformation_provenance_100gb.png](screenshots/DG04_gold_transformation_provenance_100gb.png) | task properties: batch `…-gold-r261213065158`, Spark app `app-20261213144931207-0709`, job 14:49:17Z to 16:27:48Z |
| DG04 | 30 | [DG04_merchant_history_scd2_direct_lineage_100gb.png](screenshots/DG04_merchant_history_scd2_direct_lineage_100gb.png) | `dim_merchant_scd2` Impact Analysis, Upstreams, degree 1: `silver_zone.merchant_history` and `gold.submit_transformation` only (1–2 of 2); properties panel with the 100 GB `gcs_uri` |
| DG05 | 31 | [DG05_silver_transactions_assertions_overview_100gb.png](screenshots/DG05_silver_transactions_assertions_overview_100gb.png) | `silver_zone.transactions` Quality: Custom (17); FK rules `account_id_exists_in_accounts` and `counterparty_account_id_exists_in_accounts` with 0 orphan keys |
| DG05 | 31 | [DG05_silver_transactions_fk_validation_pass_100gb.png](screenshots/DG05_silver_transactions_fk_validation_pass_100gb.png) | `account_id_exists_in_accounts`: Passed, last evaluated 2026-12-13 21:47:01 +07 (Silver report 14:47:01Z) |
| DG06 | 31 | [DG06_gold_scd2_assertions_overview_100gb.png](screenshots/DG06_gold_scd2_assertions_overview_100gb.png) | `gold_zone.dim_merchant_scd2` Quality: Custom (14), passing |
| DG06 | 31 | [DG06_gold_scd2_non_overlapping_intervals_pass_100gb.png](screenshots/DG06_gold_scd2_non_overlapping_intervals_pass_100gb.png) | `contiguous_non_overlapping_intervals`: Passed, last evaluated 2026-12-13 23:52:57 +07 (core-gold report 16:52:57Z) |
| DG07 | 32 | [DG07_dp3_historical_feature_lineage_100gb.png](screenshots/DG07_dp3_historical_feature_lineage_100gb.png) | `features.submit_transformation` lineage: `silver_zone.devices` and `silver_zone.transactions` in, 4 `feat_*_behavior` tables out |
| DG07 | 32 | [DG07_dp3_features_transformation_provenance_100gb.png](screenshots/DG07_dp3_features_transformation_provenance_100gb.png) | task properties: `…-optimized-dp3`, batch `…-feat-r261213065159`, Spark app `app-20261213165939512-0259`, job 16:59:28Z to 17:20:28Z |
| DG08 | 33 | [DG08_feature_quality_overview_100gb.png](screenshots/DG08_feature_quality_overview_100gb.png) | `gold_zone.feat_user_behavior` Quality: Custom (14); cross-table `dp3_features.created_shared_by_run`, `created_matches_materialization_clock` |
| DG08 | 33 | [DG08_feature_quality_overview_02_100gb.png](screenshots/DG08_feature_quality_overview_02_100gb.png) | same list scrolled: `pit_user_tx_count_1h_matches_recomputation` ([T−3600 s, T) on a 1/1000 entity sample), `non_empty`, `non_negative_metrics` |
| DG08 | 33 | [DG08_feature_quality_execution_pass_100gb.png](screenshots/DG08_feature_quality_execution_pass_100gb.png) | `dp3_features.created_shared_by_run`: Passed, last evaluated 2026-12-14 00:39:43 +07 (features report 17:39:43Z) |


## Raw outputs (6)

| File | Content |
|---|---|
| [01_export.json](raw/01_export.json) | observed-schema export: 10 Source, 9 Bronze, 9 Silver, 12 Gold, 4 feature tables; columns, types and nullability identical to the 5 GB export |
| [03_lineage_dry_run.json](raw/03_lineage_dry_run.json) | lineage plan: 44 datasets, 3 DataFlows, 8 DataJobs, 34 upstreamLineage aspects, 141 records, schema_source observed |
| [04_lineage_publish.json](raw/04_lineage_publish.json) | PUBLISH_WITH_READBACK: 141 published, 0 readback mismatches |
| [05_validation_artifact.json](raw/05_validation_artifact.json) | datahub-quality-validation-v1: 263 outcomes, 263 PASS (DP1 54, DP2 153, DP3 56) |
| [06_assertions_dry_run.json](raw/06_assertions_dry_run.json) | 263 runs, 0 not published |
| [07_assertions_publish.json](raw/07_assertions_publish.json) | 263 definitions, 263 run events, 0 skipped, with raw API readback |
