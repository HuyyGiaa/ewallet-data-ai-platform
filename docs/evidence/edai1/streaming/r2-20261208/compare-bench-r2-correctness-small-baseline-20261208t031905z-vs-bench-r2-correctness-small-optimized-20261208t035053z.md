# Flink baseline vs optimized — measured evidence

- Baseline run: `/evidence/bench-r2-correctness-small-baseline-20261208t031905z` (job `fb31cb579e093146a48bedebd31d0fed`)
- Optimized run: `/evidence/bench-r2-correctness-small-optimized-20261208t035053z` (job `422586ebf26adbd8dc4828132b729655`)
- Source revision: baseline `09cc7c4705b55d1c22e75ce12b18b72457a310e2`, optimized `09cc7c4705b55d1c22e75ce12b18b72457a310e2`
- Image: baseline `sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c`, optimized `sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c`
- Logical input SHA-256: `4f33f7eb95f9507c029e26496febf87fdef7f80cb302af78f6cead45873f4229` / `4f33f7eb95f9507c029e26496febf87fdef7f80cb302af78f6cead45873f4229` (identical: **True**)
- Independent oracles (O1 DP3, O2 recomputation, O3 dispositions): baseline {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'}, optimized {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'}
- O4 output parity (consistency only, not an oracle): accepted_sha256=True, online_sha256=True, late_sha256=True, dlq_count=True, record_level=True
- O4 record-level diff: identical=True; accepted: 3000/3000 rows, only-baseline 0, only-optimized 0; dlq: 3/3 rows, only-baseline 0, only-optimized 0; late: 5/5 rows, only-baseline 0, only-optimized 0; online: 10176/10176 rows, only-baseline 0, only-optimized 0

| Metric | Baseline | Optimized |
|---|---|---|
| profile | baseline | optimized |
| mode | canonical-correctness | canonical-correctness |
| namespace | bench-r2-correctness-small-baseline-20261208t031905z | bench-r2-correctness-small-optimized-20261208t035053z |
| image_id | sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c | sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c |
| image_revision | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 |
| git_sha | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 |
| config_sha256 | bb986fdb52a276486dd83cbac0b8ba0756d1aa6a6e18d88eb815e59323f82a43 | 4716db10d602fa09de944ca3a53cedb2727978aaad5cdb296301a2d6f3e1225f |
| job_id | fb31cb579e093146a48bedebd31d0fed | 422586ebf26adbd8dc4828132b729655 |
| input_sha256 | 4f33f7eb95f9507c029e26496febf87fdef7f80cb302af78f6cead45873f4229 | 4f33f7eb95f9507c029e26496febf87fdef7f80cb302af78f6cead45873f4229 |
| transport_input_sha256 | 1cc57e9b8530e414ccbc5c9e101690073bb0065bd839a29ca235ed770c2cd378 | 1cc57e9b8530e414ccbc5c9e101690073bb0065bd839a29ca235ed770c2cd378 |
| target_rate_eps | 30.0 | 30.0 |
| achieved_send_rate_eps | 30.01 | 30.01 |
| input_records | 3023 | 3023 |
| accepted_records | 3000 | 3000 |
| online_records | 10176 | 10176 |
| end_to_end_completion_rate_eps | 28.39 | 28.38 |
| latency_p50_ms | 4348 | 4425 |
| latency_p95_ms | 5378 | 5599 |
| latency_p99_ms | 6793 | 6420 |
| feature_latency_p50_ms | 62216 | 45094 |
| feature_latency_p95_ms | 84426 | 83246 |
| feature_latency_p99_ms | 88422 | 87374 |
| warmup_seconds | 25.268745113131544 | 25.268745113131544 |
| steady_state_seconds | 75.49792155353512 | 75.49792155353512 |
| telemetry_samples | 28 | 28 |
| steady_telemetry_samples | 15 | 15 |
| max_pending_records | 0.0 | 0.0 |
| max_committed_offset_lag | 2606 | 946 |
| max_source_rate_eps | 100.53333333333333 | 27.15 |
| max_sink_rate_eps | 104.0 | 26.616666666666667 |
| max_source_sink_rate_eps | 104.0 | 27.15 |
| max_busy_ms_per_s | 752.0 | 399.0 |
| max_backpressured_ms_per_s | 218.0 | 0.0 |
| checkpoints_completed | 2 | 9 |
| checkpoints_failed | 0 | 0 |
| checkpoint_duration_p50_ms | 3298.5 | 397.0 |
| checkpoint_duration_max_ms | 6313 | 3330 |
| checkpointed_size_max_bytes | 5556554 | 5703950 |
| state_size_max_bytes | 5556554 | 6392613 |
| functional_checks_passed | True | True |
| raw_timestamp_contract_passed | True | True |
| watermark_in_event_time | True | True |
| watermark_distinct_event_time_values | 26 | 23 |
| pre_drain_watermark_gate | PASS | PASS |
| pre_drain_distinct_watermarks | 8 | 9 |
| min_watermark_ms | 1780140217829 | 1780140194742 |
| max_watermark_ms | 1780143547996 | 1780143547996 |
| duplicates_removed_counter | 20.0 | 20.0 |
| late_accepted_counter | 10.0 | 10.0 |
| too_late_counter | 5.0 | 5.0 |
| dlq_counter | 3.0 | 3.0 |
| online_updates_counter | 10176.0 | 10176.0 |
| oracle_verdicts | {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'} | {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'} |

## Metric definitions

- Input publish rate (`target_rate_eps`, `achieved_send_rate_eps`): what the replay producer sent.
- `end_to_end_completion_rate_eps`: accepted outputs / (last accepted output − first raw send);
  the window spans publishing, processing and drain. It is NOT a Flink operator throughput.
- Flink operator throughput: `max_source_rate_eps`, `max_sink_rate_eps`, `max_source_sink_rate_eps`
  (numRecordsOut/InPerSecond of the source and sink vertices, steady-state snapshots).
- `max_pending_records`: KafkaSource pendingRecords (records not yet read).
- `max_committed_offset_lag`: committed Kafka offsets, advanced only when a checkpoint completes,
  so it depends on the checkpoint interval (120 s baseline vs 30 s optimized); not an independent lag.
- `latency_*`: broker LogAppendTime(accepted) − producer send time (x-bench-sent-ms) of the first raw
  arrival per transaction: processing up to the accepted sink, not event lateness.
- `feature_latency_*`: online feature output − producer send time. It includes the event-time
  timer delay by design (a snapshot is emitted when the watermark passes event + 600 s allowed
  lateness, i.e. 720 s of event time divided by the replay's event-time speed-up); it is not
  operator processing latency.
- `checkpoint_*`: Flink checkpoint statistics; `max_busy_ms_per_s` / `max_backpressured_ms_per_s`: busiest vertex.
- Watermark rows: `pre_drain_watermark_gate` counts only snapshots completed before the drain
  started (recorded by the replay); drain and HOLD snapshots never count as progression.

The profiles differ in three knobs at once (parallelism, checkpoint interval, incremental
checkpoints). Differences are the combined effect of the profile; no share is attributed to a
single knob without an ablation. Status: evidence for this pair of runs only.

## O4 record-level diff

```json
{
  "identical": true,
  "streams": {
    "accepted": {
      "left": 3000,
      "only_left": 0,
      "only_right": 0,
      "right": 3000,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "dlq": {
      "left": 3,
      "only_left": 0,
      "only_right": 0,
      "right": 3,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "late": {
      "left": 5,
      "only_left": 0,
      "only_right": 0,
      "right": 5,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "online": {
      "left": 10176,
      "only_left": 0,
      "only_right": 0,
      "right": 10176,
      "sample_only_left": [],
      "sample_only_right": []
    }
  }
}
```
