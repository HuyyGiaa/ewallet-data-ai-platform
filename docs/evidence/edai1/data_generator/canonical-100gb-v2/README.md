# canonical-100gb-v2 source generation evidence

Evidence for the generation, publication and verification of the final 100 GB
source dataset `canonical-100gb-v2`. It is cited by
[Data Generation and Simulation](../../../../edai1/data_generator/DATA_GENERATION_AND_SIMULATION.md).

| Field | Value |
|---|---|
| Dataset version | `canonical-100gb-v2` |
| Source root | `gs://ewallet-data-ai-platform-hg26-data/source/canonical-100gb-v2` |
| Plan digest | `3614d6f6c8ba71537fda77dbdf782e5572c13fba1167837706af70a59525094a` |
| Dataset manifest SHA-256 | `5bf0b66c112cc6ea134097c1b75adc8a43e1563b5efaedae3b09541133a2971b` |
| Code revision | `main` at `9dc4ddbf` when generation, the source gate and the property scan were started (the logs do not record the SHA themselves) |
| Generation | Started on the evening of 2026-12-12 (+07:00) on the owner's laptop; wall clock 9:55:09; exit status 0 |
| Source gate | Run by the owner on 2026-12-13 (+07:00); `status: PASS` |
| Property scan | 2026-12-13T02:52:35Z to 04:19:58Z, all 3,721 shards, 12 workers; `status: PASS` |
| Operator | Owner. All commands were run and all screenshots captured by the owner |

## Files

| File | Kind | Content |
|---|---|---|
| `screenshots/G-06_generation_complete.png` | Screenshot, terminal | Last 28 lines of `generate.log`: `dataset COMPLETE`, `/usr/bin/time` summary |
| `screenshots/G-07a_gcs_source_tree_control_shards.png` | Screenshot, GCS Console | Source prefix tree (ten table folders and `_control/`), `_control/shards/` listing |
| `screenshots/G-07b_gcs_transactions_v2_parquet.png` | Screenshot, GCS Console | `transactions_v2/` listing of `shard-NNNNN.parquet` objects with sizes |
| `screenshots/G-08_source_gate_pass.png` | Screenshot, terminal | `verify_source_dataset` output |
| `screenshots/G-09b_properties_progress_3721_shards.png` | Screenshot, terminal | Property scan progress, 100 to 3,721 shards |
| `screenshots/G-09b_properties_pass.png` | Screenshot, terminal | Property scan result, 13 checks |
| `raw/source-gate.json` | Raw output, unmodified | Source gate report |
| `raw/properties.json` | Raw output, unmodified | Property scan report, including totals and the hour distribution |
| `raw/properties.log` | Raw output, unmodified | Property scan console log |
| `raw/generate.excerpt.log` | Extract, not raw | Plan header (lines 1 to 21) and the last 28 lines of `generate.log` |

Screenshots are byte-for-byte copies of the owner's captures. The raw generation
log (48,420 lines, SHA-256
`cc3757734367aed4bfc598369398f9a6926fbcd57663dc99926c8da7a9f2223f`) stays in the
local evidence store `~/ewallet-evidence/100gb-v2/`; only the excerpt is
published, and its header names the source file and its hash. The JSON reports
and `properties.log` are unmodified copies from the same store. A secret scan of
the published text files found no credentials.

`SHA256SUMS` lists the SHA-256 of every file in this directory except itself and
this README.
