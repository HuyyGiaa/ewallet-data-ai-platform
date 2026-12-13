# Evidence: 100 GB benchmark `ab-20261213065156`

This folder holds the evidence for §6.1 of [Batch Processing and Orchestration — DP1/DP2/DP3](../../../../edai1/BATCH_PROCESSING_AND_ORCHESTRATION.md).

- **Dataset:** `canonical-100gb-v2`, Source manifest SHA-256 `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b`.
- **Code:** Git `49d3117143efbd6830bdb4b1061657dc53c4667d`, recorded as a label on every batch.
- **Runs:** six DagRuns on 2026-12-13, 06:53 to 17:41 UTC, all `success`; 16 Dataproc batches, all `SUCCEEDED`.
- **Collected:** 2026-12-14, read-only. No cloud object was written or changed.
- **Semantic comparison:** not run for this campaign (owner decision). Both profiles passed the same 260 rules with identical observed values; row-level equality was not checked.

| Path | Content | Produced by |
|---|---|---|
| `manifests/<profile>/` | Byte copies of `dp1_handoff.json`, `dp2_handoff.json`, `dp3_completion.json` and `campaign_manifest.json` from `gs://ewallet-data-ai-platform-hg26-data/lakehouse/campaigns/ab-20261213065156/<profile>/` | `gcloud storage cp` |
| `validation_reports/<profile>-<stage>.json` | Byte copies of the 8 `validation-<scope>-a1.json` reports named in the manifests: rule name, expected and observed value, PASS/FAIL | `gcloud storage cp` |
| `stage_reports/<profile>-<stage>-<kind>.json` | One report per Spark application. `kind` is `transform` or `validate` | `python -m ops.gcp.spark_stage_report report --event-log <app>.zstd` |
| `stage_comparisons/<stage>-<kind>.json` | Baseline against Optimised for one application pair | `python -m ops.gcp.spark_stage_report compare --input-identity ab-20261213065156/canonical-100gb-v2/5bf0b66c` |
| `derived_metrics.json` | AQE plan facts, Spark jobs, executor run and GC time, large shuffle stages with fewer tasks than the 24 initial cores, first-executor latency | `derive_metrics.py` of the 5 GB evidence folder (its schema name still says `rehearsal`) |
| `dataproc_usage.json` | Batch state and times, runtime version, approximate DCU and shuffle-storage usage, applied AQE, shuffle and allocation properties. Service account and network fields are left out | the same tool over `gcloud dataproc batches describe --format=json` |
| `airflow_dagruns.json` | DagRun and task-instance states and durations | the same tool, which opens the Airflow SQLite metadata read-only |
| `gold_write_stages.json` | Per-attempt task statistics of the Gold write stages, both profiles, including the failed and recomputed Baseline stages | [`tools/stage_detail.py`](tools/stage_detail.py) |
| `log_excerpts/<profile>-<stage>-submit_transformation.excerpt.log` | **Sanitized excerpts** of the six `submit_transformation` task logs of Silver, Gold and DP3: per-table phase lines and runtimes, `FetchFailed` lines, the batch result. GCS paths are replaced by `<gcs-path>`; the first line names the original log and the start of its SHA-256 | `grep` over the local Airflow task logs |
| `screenshots/` | 31 genuine owner captures (Airflow, Spark UI, validation logs), copied unchanged; purpose, verified reference and SHA-256 per image in [`screenshots/MANIFEST.md`](screenshots/MANIFEST.md) | `cp -p` |
| `EVENT_LOGS.sha256` | SHA-256 of the 16 Spark event logs, which stay in GCS under `spark-events/` | `sha256sum` of the downloaded copies |
| `SHA256SUMS` | Checksums of every other file in this folder | `sha256sum` |

Regenerate the derived files from fresh read-only downloads:

```bash
python -m ops.gcp.spark_stage_report report --event-log <dir>/<application id>.zstd --output stage_reports/<name>.json
python docs/evidence/edai1/spark/rehearsal-5gb-ab-20261110225456/tools/derive_metrics.py \
  --event-logs <dir with the 16 .zstd logs> --batches <dir with the 16 describe JSONs> \
  --manifests docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156/manifests \
  --airflow-db data_platform/orchestration/airflow/airflow.db --output-dir <out>
python docs/evidence/edai1/spark/canonical-100gb-ab-20261213065156/tools/stage_detail.py \
  --event-log <dir>/app-20261213085828590-0702.zstd --label baseline-gold-transform --stages 91 117 118 119 120 121 122 123 124 125 126 127 \
  --event-log <dir>/app-20261213144931207-0709.zstd --label optimized-gold-transform --stages 127 166 171 178 186
```

Batch IDs, Spark application IDs and event-log URIs are listed in each `campaign_manifest.json` under `stages.<stage>.execution_metadata` and `stages.<stage>.validation.execution_metadata`.

**Screenshots.** Only real captures are included. None was generated, edited or cropped.
