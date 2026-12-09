# Flink baseline vs optimized — measured evidence

- Baseline run: `/evidence/bench-r2-performance-p1-baseline-20261208t025251z` (job `b1835994940d213ff123a667a454ee9c`)
- Optimized run: `/evidence/bench-r2-performance-p1-optimized-20261208t041432z` (job `97fa9b176d55ab3eddcecef95b94bba0`)
- Source revision: baseline `09cc7c4705b55d1c22e75ce12b18b72457a310e2`, optimized `09cc7c4705b55d1c22e75ce12b18b72457a310e2`
- Image: baseline `sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c`, optimized `sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c`
- Logical input SHA-256: `e9f4d271ebd8b8f1a3856761d253d468c67eed67c335aa2408c9f96e9fe820ed` / `e9f4d271ebd8b8f1a3856761d253d468c67eed67c335aa2408c9f96e9fe820ed` (identical: **True**)
- Independent oracles (O1 DP3, O2 recomputation, O3 dispositions): baseline {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'}, optimized {'O1': 'NOT_APPLICABLE_PARTIAL_REPLAY', 'O2': 'PASS', 'O3': 'PASS'}
- O4 output parity (consistency only, not an oracle): accepted_sha256=True, online_sha256=True, late_sha256=True, dlq_count=True, record_level=True
- O4 record-level diff: identical=True; accepted: 30000/30000 rows, only-baseline 0, only-optimized 0; dlq: 0/0 rows, only-baseline 0, only-optimized 0; late: 0/0 rows, only-baseline 0, only-optimized 0; online: 102016/102016 rows, only-baseline 0, only-optimized 0

| Metric | Baseline | Optimized |
|---|---|---|
| profile | baseline | optimized |
| mode | canonical-performance | canonical-performance |
| namespace | bench-r2-performance-p1-baseline-20261208t025251z | bench-r2-performance-p1-optimized-20261208t041432z |
| image_id | sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c | sha256:476fdbbea1c4eb7dc2f4ccff36840e7054e11cd3dd87fe8fe824ef756a5b3a9c |
| image_revision | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 |
| git_sha | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 | 09cc7c4705b55d1c22e75ce12b18b72457a310e2 |
| config_sha256 | bb986fdb52a276486dd83cbac0b8ba0756d1aa6a6e18d88eb815e59323f82a43 | 4716db10d602fa09de944ca3a53cedb2727978aaad5cdb296301a2d6f3e1225f |
| job_id | b1835994940d213ff123a667a454ee9c | 97fa9b176d55ab3eddcecef95b94bba0 |
| input_sha256 | e9f4d271ebd8b8f1a3856761d253d468c67eed67c335aa2408c9f96e9fe820ed | e9f4d271ebd8b8f1a3856761d253d468c67eed67c335aa2408c9f96e9fe820ed |
| transport_input_sha256 | 3a8f145c3ce32e4bafeea80b3ce5492bfc2b8bfc71d630f0d6b4b8c4feecf463 | 3a8f145c3ce32e4bafeea80b3ce5492bfc2b8bfc71d630f0d6b4b8c4feecf463 |
| target_rate_eps | 100.0 | 100.0 |
| achieved_send_rate_eps | 100.0 | 100.0 |
| input_records | 30000 | 30000 |
| accepted_records | 30000 | 30000 |
| online_records | 102016 | 102016 |
| end_to_end_completion_rate_eps | 33.86 | 96.87 |
| latency_p50_ms | 234844 | 5746 |
| latency_p95_ms | 553484 | 14531 |
| latency_p99_ms | 594677 | 17264 |
| feature_latency_p50_ms | 558311 | 57428 |
| feature_latency_p95_ms | 691832 | 72037 |
| feature_latency_p99_ms | 697061 | 75288 |
| warmup_seconds | 7.091362920228503 | 7.091362920228503 |
| steady_state_seconds | 292.9086370797715 | 292.9086370797715 |
| telemetry_samples | 68 | 68 |
| steady_telemetry_samples | 57 | 57 |
| max_pending_records | 217.0 | 0.0 |
| max_committed_offset_lag | 29703 | 5997 |
| max_source_rate_eps | 195.81666666666666 | 93.56666666666666 |
| max_sink_rate_eps | 191.53333333333333 | 101.61666666666666 |
| max_source_sink_rate_eps | 195.81666666666666 | 101.61666666666666 |
| max_busy_ms_per_s | 1000.0 | 994.0 |
| max_backpressured_ms_per_s | 1276.0 | 1321.0 |
| checkpoints_completed | 12 | 15 |
| checkpoints_failed | 0 | 0 |
| checkpoint_duration_p50_ms | 26208.0 | 21144.0 |
| checkpoint_duration_max_ms | 240959 | 33097 |
| checkpointed_size_max_bytes | 67154069 | 49477625 |
| state_size_max_bytes | 67154069 | 62657534 |
| functional_checks_passed | True | True |
| raw_timestamp_contract_passed | True | True |
| watermark_in_event_time | True | True |
| watermark_distinct_event_time_values | 17 | 102 |
| pre_drain_watermark_gate | PASS | PASS |
| pre_drain_distinct_watermarks | 10 | 35 |
| min_watermark_ms | 1780099519935 | 1780099322399 |
| max_watermark_ms | 1780130264766 | 1780130264766 |
| duplicates_removed_counter | n/a | n/a |
| late_accepted_counter | n/a | n/a |
| too_late_counter | n/a | n/a |
| dlq_counter | n/a | n/a |
| online_updates_counter | 102016.0 | 102016.0 |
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
      "left": 30000,
      "only_left": 0,
      "only_right": 0,
      "right": 30000,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "dlq": {
      "left": 0,
      "only_left": 0,
      "only_right": 0,
      "right": 0,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "late": {
      "left": 0,
      "only_left": 0,
      "only_right": 0,
      "right": 0,
      "sample_only_left": [],
      "sample_only_right": []
    },
    "online": {
      "left": 102016,
      "only_left": 0,
      "only_right": 0,
      "right": 102016,
      "sample_only_left": [],
      "sample_only_right": []
    }
  }
}
```
