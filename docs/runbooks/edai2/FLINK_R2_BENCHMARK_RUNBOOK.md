# Flink R2 canonical benchmark runbook (operator: Codex)

This runbook compares two profiles on one canonical Silver v2 slice:
- **Baseline:** parallelism 1, 120 s checkpoints, full checkpoints.
- **Optimized:** parallelism 4, 30 s checkpoints, incremental checkpoints.

It has three kinds of run:
- **Performance runs** P1 and P2 produce FR-01..FR-09. P1-B is also the physical-watermark prerequisite.
- **Correctness runs** C1-B and C1-O produce FR-10..FR-15. C1 is keyed (owner decision D7).

**Roles.** Claude prepared the code and this runbook. Codex runs every command, captures every screenshot and releases holds. The owner reviews and accepts the results.

**Conventions.** Commands run in a Linux shell at the repository root:
- `$R` is the repository root.
- `$FB` is `$R/evidence/flink-benchmark`. Every run directory, gate receipt and screenshot is under it.
- `PY=$HOME/miniconda3/envs/fintech/bin`.
- `export R2_SLICE=r2-silver-v2-20260530T0000Z-20260531T0200Z`; the driver needs it.

Run directories are named `$FB/bench-r2-<workload>-<profile>-<UTC stamp>`, where `<workload>` is one of `correctness`, `performance-p1`, `performance-p2`. That name is the **run ID**; it is also the Kafka namespace.

The **job ID** is the 32-hex `job_id` in `<run>/run.json`. It is also in the submit output (`JobID <32 hex>`) and in `<run>/HOLD.txt` when there is a hold.

## Guardrails (every phase)

| # | Rule |
|---|---|
| G1 | Never run `docker system/volume/image prune`, `docker compose down -v` or `kind delete`. Delete nothing not named in Phase 5. |
| G2 | Touch nothing outside the `ewallet-flink-bench` compose project (ports 18081/19092/19644). In particular: no GKE/GCP, no production Flink, Feature Writer, Kafka, Redis, Delta, MLflow, Jenkins or Terraform. |
| G3 | `~/ewallet-canonical-ro` is read-only input. |
| G4 | One run at a time. The driver refuses to start while a job is RUNNING. |
| G5 | The resource gates are part of the driver. A `RESOURCE_GATE_BLOCKED` stop is final for that attempt: never prune, stop unrelated services or edit the thresholds to get past it. |
| G11 | Gate receipts are bound to HEAD **and** to the stack session that `up` opens (`$FB/stack_session.json`). Every `up` archives the previous receipts under `$FB/gates/archive/superseded-by-<session>/` (never deleted), so after **every** `up` rerun `tsprobe` and P1-B before C1, P1-O or P2. An old-session receipt or P1-B run fails closed (`STOP: no PASS receipt of <gate> for HEAD … and stack session …`). |
| G6 | Each run's `run.json` must show `status: complete`, `git_dirty: false` and `image_revision == git_sha`. `compare` also requires the same git sha, image ID, mode, input sha256, compose sha and `uv.lock` sha for both profiles. Keep failed runs; never delete one to retry silently. |
| G7 | Exit code 0 is not acceptance. Read the verdicts. Never write `BENCHMARK_ACCEPTED`, `ACCEPTED` or `SCREENSHOT_VERIFIED`. |
| G8 | Screenshots are original captures only: no edits, composites, or crops that hide IDs. The UI is primary evidence wherever it shows the content; the terminal is used only for what the UI cannot show. |
| G9 | Never use an image whose revision label is not HEAD. `up` rebuilds from a clean HEAD with `SOURCE_SHA` and checks the label. |
| G10 | A December-2026 (wall-clock) watermark anywhere means the event-time fix is not effective: STOP the campaign. |

### STOP conditions (report to the owner; do not work around)

| Condition | Where it shows |
|---|---|
| SHA mismatch: HEAD ≠ image revision, or ≠ `run.json.git_sha` | `up`, `tsprobe`, `compare` refuse (`STOP: image revision …`) |
| Dirty tree | `git status --porcelain --untracked-files=all` not empty (ignored `evidence/` is not reported); `STOP: working tree not clean`; `run.json.git_dirty: true` |
| Resources | `RESOURCE_GATE_BLOCKED: …` |
| Kafka timestamp contract | `R2_KAFKA_TIMESTAMP_CONTRACT_FAILED` (`tsprobe`) or `raw_timestamp_contract.passed: false` in a run |
| Pre-drain watermark gate | `WATERMARK_PRE_DRAIN_GATE_FAILED` (after P1-B, or `gate-p1b`) |
| C1 oracle | `outputs_summary.json` `feature_oracle.verdicts` has O1, O2 or O3 = FAIL in C1-B or C1-O |
| Parity | `compare` refuses with O4 mismatch, or exits 3 with `--report-parity-mismatch` |
| Job crash | driver prints `run INVALID (…)`, or `run.json.status` ≠ `complete`, or a job is FAILED in the UI |
| Digest mismatch | `sha256sum -c SHA256SUMS` fails, a manifest value differs from Phase 1, or `keyed partition plan differs from the prepared workload manifest` |
| Metrics unavailable | `inflight_metrics_failed` in `run.json.failures`, or no `metrics/snapshot_*.json` |
| Production modification | any command would touch something outside G2: do not run it |
| C1 keyed semantics (D7) | any of the D7 runtime gates in Phase 3 fails: keep the failed runs; **do not fall back to a single partition** |

## Phase 0: Preflight

```bash
cd "$R"
git status --porcelain --untracked-files=all    # must be empty: the image copies whole source dirs, so untracked files count
git rev-parse HEAD                               # becomes SOURCE_SHA of the image
grep -E 'MemAvailable|SwapFree' /proc/meminfo; df -h /
docker ps --format '{{.Names}} {{.Status}}'
scripts/streaming/flink_bench.sh prereq
```

Code-level tests, recorded in the evidence (no Docker needed):

```bash
PATH=$PY:$PATH python -m pytest -q -p no:cacheprovider tests/streaming/test_flink_benchmark.py \
  tests/streaming/test_flink_benchmark_r2.py tests/streaming/test_state_contract.py
PATH=$PY:$PATH EWALLET_RUN_FLINK_RUNTIME=1 python -m pytest -q -p no:cacheprovider \
  tests/streaming/test_benchmark_event_time_runtime.py tests/streaming/test_event_time_flink_runtime.py
```

### Resource gates (CR-12)

The driver enforces these gates and prints `RESOURCE_GATE_BLOCKED: …` when one fails:

| When | MemAvailable | Disk free (`/`) |
|---|---|---|
| `up` | ≥ 18 GiB | ≥ 15 GiB |
| each run | ≥ 10 GiB | ≥ 6 GiB |

**Why 18 GiB.** The container caps are limits, not reservations, and sum to 21 GiB:

| Container | Cap |
|---|---|
| Redpanda | 4 GiB |
| JobManager | 2 GiB |
| TaskManager | 7 GiB |
| generator | 3 GiB |
| sink-reader | 5 GiB (owner-accepted change from 3 GiB) |

Expected peak use is about 14 GiB:

| Component | Peak |
|---|---|
| Redpanda | 3 GiB (`--memory=3G`) |
| TaskManager | 6 GiB (process size) |
| JobManager | 1.6 GiB |
| sink-reader oracle | 3.2 GiB (measured offline on the full slice; it runs after publishing) |
| generator | 0.35 GiB |

The gate adds 4 GiB of host headroom on top.

**Disk.** Each run adds about 0.5–1 GB of Redpanda data, up to about 1 GB of retained checkpoints, and ≤ 0.1 GB of dumps. Plan 6–10 GB for the whole matrix.

**If `up` is blocked.** The two kind clusters use about 2 GiB together. Stop them **only with explicit owner approval**, and stop the containers; never delete them:

```bash
docker stop edai-cluster-control-plane llm-agent-local-control-plane     # kind-registry stays up
# ... campaign ...
docker start edai-cluster-control-plane llm-agent-local-control-plane
kubectl --context kind-edai-cluster get nodes; kubectl --context kind-llm-agent-local get nodes   # Ready
```

**Stopping kind may not be enough.** On 2026-12-08 the host showed 12–17.6 GiB available with swap about half used, and 2 GiB from kind does not reliably close that gap.

If the gate still fails: **STOP**. Report MemAvailable, SwapFree and `ps -eo rss,comm --sort=-rss | head` to the owner. Do not close owner applications or lower any threshold or `mem_limit` yourself.

## Phase 1: Environment, dataset and Kafka timestamp contract

### 1a. Dataset (host, fintech env, reads canonical Delta only)

```bash
S="$FB/inputs/$R2_SLICE"
PATH=$PY:$PATH python -m data_platform.streaming.benchmark.canonical prepare \
  --silver-root ~/ewallet-canonical-ro/silver --features-root ~/ewallet-canonical-ro/features \
  --expect-rows 125378 --out "$S"
PATH=$PY:$PATH python -m data_platform.streaming.benchmark.canonical selfcheck \
  --slice-dir "$S" --out "$FB/inputs/$R2_SLICE.selfcheck.json"
(cd "$S" && sha256sum -c SHA256SUMS)
jq '{partitioning, partition_distribution, keyed_source_watermark_model}' "$S/correctness/manifest.json"
```

`prepare` refuses an existing output directory. It takes about 1.5 minutes and peaks at about 3.9 GB RSS.

Expected values: Claude ran two independent prepares on 2026-12-08 at the remediation tree, and every file except `SLICE_MANIFEST.json` was byte-identical. **STOP if any value differs.**

| Item | Value |
|---|---|
| Silver v2 rows in slice | 125,378 (`rows_sha256` d41b5438…) |
| `correctness/records.jsonl` | 125,681 records, sha256 e945780b… (payload 3b0ef406…) |
| `correctness/manifest.json` | `partitioning: keyed`; `keyed_source_watermark_model.passed: true`; sha256 827b0cdb… (identical in both D7 prepares; P1 manifest a1dd8e3c…, P2 manifest 08669dad…) |
| `correctness/injections.json` | sha256 d0e0f205… |
| Correctness expected | ON_TIME 125,228 · LATE_ACCEPTED 100 · TOO_LATE 50 · DUPLICATE 300 · DLQ 3 |
| C1 partition distribution | p0 10421 · p1 10466 · p2 10534 · p3 10545 · p4 10470 · p5 10595 · p6 10576 · p7 10262 · p8 10369 · p9 10439 · p10 10495 · p11 10509; keyed model: 0 bound violations, all 12 partitions active from record 17 |
| `performance-p1/records.jsonl` | 30,000 events, 100 eps, keyed, sha256 6fe61f65… |
| `performance-p2/records.jsonl` | 125,378 events, 500 eps, keyed, sha256 9fa5d0b9… |
| `dp3_expected.jsonl.gz` | 426,331 rows (DP3 features Delta v2), sha256 55360881… |
| selfcheck | `verdict: PASS`. O2 vs DP3: 24 features compared, 7 NOT_FULLY_COVERED, 0 mismatches. Injected corruption detected. |

### 1b. Stack

```bash
scripts/streaming/flink_bench.sh up       # resource gate (18 GiB / 15 GiB), clean build, label check
docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}} {{.Id}}' ewallet-flink-bench:local
```

The label must equal `git rev-parse HEAD`. `up` also prints the new stack session ID; `run.json.stack_session` and both gate receipts must carry it.

### 1c. Gate R2_KAFKA_TIMESTAMP_CONTRACT (CR-11)

The probe involves no Flink and uses its own namespace `bench-r2-tsprobe-<stamp>`.

```bash
scripts/streaming/flink_bench.sh tsprobe
jq '{verdict, passed, effective_config, readback, retention, produce_error}' "$FB/gates/R2_KAFKA_TIMESTAMP_CONTRACT.json"
```

The probe creates a fresh raw topic and checks the broker's **effective** configuration (`describe_configs`):
- `message.timestamp.type=CreateTime`;
- `retention.ms=-1`;
- `cleanup.policy=delete`;
- `retention.bytes` equal to -1 or ≥ 10 GiB.

It then publishes the first 2,000 P1 records, using the keyed plan and their May-2026 event-time timestamps. It reads every record back, checking each one's timestamp type and value. Finally it waits 35 s, longer than the broker housekeeping interval, and checks that no partition's low or high offset moved.

PASS: `verdict: PASS`. On any failure the driver prints `R2_KAFKA_TIMESTAMP_CONTRACT_FAILED` and writes the receipt with `passed: false`. All later canonical runs refuse to start without a passing receipt for HEAD.

**Never switch the topic to LogAppendTime, and never change a broker or production setting.** STOP and report.

## Phase 2: P1-B — watermark prerequisite (also P1-B performance evidence)

```bash
scripts/streaming/flink_bench.sh canonical baseline p1       # 30,000 @ 100 eps, about 330 s
```

The driver runs P1-B and then evaluates **P1_B_PRE_DRAIN_WATERMARK_GATE** automatically. It writes `$FB/gates/P1_B_PRE_DRAIN_WATERMARK_GATE.json`. To re-evaluate a finished P1-B run without rerunning it:

```bash
scripts/streaming/flink_bench.sh gate-p1b "$FB/bench-r2-performance-p1-baseline-<stamp>"
jq '{verdict, reasons, snapshot_phases, pre_drain_distinct_values, pre_drain_first_ms, pre_drain_last_ms, job_id}' \
  "$FB/gates/P1_B_PRE_DRAIN_WATERMARK_GATE.json"
```

**Phases.** The gate classifies each metric snapshot from boundaries the run recorded itself, never from elapsed time:

| Phase | Boundary that defines it |
|---|---|
| PUBLISHING | after `input_manifest.json` `publish.started_at`, and **completed** before `drain.started_at` (the replay records this after every event is acknowledged) |
| BOUNDARY | a snapshot straddling the drain start; never counts |
| DRAINING | after `drain.started_at` |
| FINALIZED | at or after `quiescence.json` `quiesced_at` |
| HOLD | between `held_at` and `released_at` in `HOLD.txt` |

PASS requires all of:
1. The Kafka timestamp contract passed (`raw_timestamp_contract.passed`).
2. No record loss (`functional_checks.raw_count_matches_input`).
3. The watermarks come from the vertex `managed-31-feature-state`, the operator whose input watermark drives the feature timers.
4. That vertex shows ≥ 2 distinct values during PUBLISHING snapshots, each within the replayed May-2026 event-time range and ≤ max event time − 120 s − 1 ms.
5. No sample anywhere is beyond event time, so there is no December or wall-clock value.

On failure the driver prints `WATERMARK_PRE_DRAIN_GATE_FAILED`. C1, P1-O and P2 then refuse to start (`STOP: no PASS receipt of <gate> for HEAD …`). **STOP and report.** Never rerun P1-B to obtain a PASS without owner approval; keep the failed run.

During P1-B you may watch the UI: job → `managed-31-feature-state` → **Watermarks**. Values are epoch milliseconds in 2026-05-30/31 and increase between refreshes. The gate receipt is the evidence; there is no screenshot ID for P1-B watermarks.

## Phase 3: Correctness C1-B / C1-O (FR-10..FR-15, D7)

```bash
FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical baseline correctness     # 125,681 @ 200 eps, about 630 s + drain
# capture FR-10..FR-15 -B during the hold, then:  touch "$FB/<C1-B run>/RELEASE"
FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical optimized correctness
# capture FR-10..FR-15 -O during the hold, then:  touch "$FB/<C1-O run>/RELEASE"
scripts/streaming/flink_bench.sh compare "$FB/<C1-B run>" "$FB/<C1-O run>"
```

A hold releases automatically after 2,700 s (`FLINK_BENCH_HOLD_MAX_S`). The release command is also in `HOLD.txt`.

### Keyed C1 (D7): what is and is not claimed

C1 publishes every record to the partition `crc32(transaction key) % 12`. This plan is frozen in `correctness/manifest.json` (`partition_distribution`). Replay refuses to publish any other layout, and the read-back layout is checked (`functional_checks.raw_partition_distribution_matches_plan`). A duplicate has the same key as its original, so it lands in the same partition after it; Flink keeps per-partition order.

Two watermarks are distinguished:
- The **logical watermark** travels in each payload (`logical_watermark_ms`). It decides ON_TIME, LATE_ACCEPTED or TOO_LATE exactly as the oracle does. It is identical for both profiles and for any partition layout.
- The **physical Flink watermark** is the KafkaSource bounded-out-of-orderness watermark: the minimum over partitions. It drives the feature timers (event + 600 s + 1 ms).

They are **not claimed equivalent.** Offline, `keyed_source_watermark_model` proves only an upper bound: for every eligible event, the physical watermark before it is ≤ its logical reference, so no feature timer can fire before that event reaches state. Whether the physical watermark actually advances during publishing is a runtime question, answered by the gates below.

**D7 runtime gates.** Each of the C1-B and C1-O runs must pass all of these. Any failure: **STOP and keep the runs.** Do not rerun C1 with a single partition; that fallback needs a new owner decision.

| Gate | Command | PASS |
|---|---|---|
| Partition distribution | `jq '.functional_checks.raw_partition_distribution_matches_plan, .raw_partition_distribution' <run>/outputs_summary.json` | `true`; the distribution equals the Phase 1 table |
| Physical progression | `compare-*.md` table rows `pre_drain_watermark_gate` and `pre_drain_distinct_watermarks` (same logic as the P1-B gate, evaluated per run) | `PASS` and ≥ 2 for both profiles |
| Timer/window effects | O2 in `oracle_report.json` (31 features recomputed independently with the logical watermark) | `PASS` |
| O1 (DP3) | `jq '.verdicts' <run>/oracle_report.json` | `PASS` (C1 replays the full slice, so `replay_scope: FULL_SLICE`) |
| O2, O3 | same | `PASS`; O3 has 453 injection receipts, all PASS |
| O4 parity | `compare` output | identical outputs B vs O |
| Watermark near the late events | informational only, not a gate | see below |

**Watermark near the late events (informational).** The receipts give each injection's `publish_index`. The publish wall time is about `publish.started_at + publish_index / 200 s`. The metric snapshot nearest to that time shows the physical watermark (`metrics/snapshot_*.json`, vertex `managed-31-feature-state`). Snapshots are taken every few seconds, so this measurement is approximate. Report it as an observation, never as proof of disposition. Disposition is proven by O3 against the logical watermark.

### C1 run directory contents

| File | Content |
|---|---|
| `oracle_report.json` | `replay_scope`, O1 (DP3), O2 (independent recomputation of all 31 features), O3 (record level), verdicts |
| `fault_receipts.json` | One row per injection: type, transaction/event ID, event time, publish index, `reference_watermark_ms` with `reference_watermark_kind: LOGICAL_PAYLOAD`, `behind_reference_watermark_ms`, `allowed_lateness_ms`, expected, observed, PASS/FAIL. DUPLICATE rows add `original_publish_index`, `entity_views` and `online_rows_for_event_id`. MALFORMED rows add `next_valid_record`, proving the job kept processing. |
| `window_demonstrations.json` | One entity per fault type: input events → 24 h window → each feature as O2 / Flink / DP3 |
| `outputs/{accepted,late,dlq,online,retry}.jsonl.gz` | Raw event-level outputs, with sha256 in `outputs_summary.json` `output_dumps` |
| `outputs_summary.json` | `raw_timestamp_contract`, `raw_partition_distribution`, `functional_checks`, `feature_oracle.verdicts` |
| `metrics/snapshot_*.json` | Operator counters, `pendingRecords`, per-subtask watermarks, `taken_at`/`completed_at` |

O4 parity: on a mismatch `compare` refuses. Rerun it with `--report-parity-mismatch`: it writes the report with the "O4 PARITY MISMATCH" banner and a record-level diff, and **exits 3**. STOP and report; never retry silently.

## Phase 4: Performance P1-O, P2-B, P2-O (FR-01..FR-09)

```bash
scripts/streaming/flink_bench.sh canonical optimized p1                     # 30,000 @ 100 eps
FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical baseline p2  # 125,378 @ 500 eps, about 280 s
# capture FR-01..FR-04 (publishing) and FR-03 (hold); then touch RELEASE
FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical optimized p2
# capture FR-05..FR-08; then touch RELEASE
scripts/streaming/flink_bench.sh compare "$FB/<P1-B run>" "$FB/<P1-O run>"
scripts/streaming/flink_bench.sh compare "$FB/<P2-B run>" "$FB/<P2-O run>"
```

**Valid comparisons.** Only P1-B vs P1-O and P2-B vs P2-O, and only with the same digest, image, definitions and resources; `compare` refuses otherwise. Never compare P1 with P2.

**Oracles in performance runs.** O2 and O3 are reported, not gated, and are computed after the measured interval.
- O1 in P1 is `NOT_APPLICABLE_PARTIAL_REPLAY`: P1 replays 30,000 of 125,378 slice transactions, and DP3 covers the whole slice. This is not a failure and not a pass.
- An O2 FAIL in P1 or P2 means features differ under advancing watermarks. Report it to the owner before using the numbers.

**Timing.** Capture FR-01/02/04 and FR-05/06/08 **while the producer publishes**. Watch `tail -f "$FB/<run>/inflight_metrics.log"`; capture after `== publish bounded replay ==` and before `== wait for output quiescence ==`, then confirm the capture time is earlier than `input/input_manifest.json` `drain.started_at`. The hold is only for FR-03 and FR-07, after quiescence. The hold does not change the reported numbers, because every snapshot, output read and oracle pass finishes before the hold. Checkpoints and `docker_stats.jsonl` sampling continue during it: ignore samples after `held_at`.

### Metric semantics (CR-13)

Report each metric separately. Only the combined effect of a profile may be stated: the profiles differ in three knobs at once, so nothing is attributed to a single knob.

| Metric | Field | Meaning |
|---|---|---|
| Publish rate | `target_rate_eps`, `achieved_send_rate_eps` | what the replay producer sent |
| Completion rate | `end_to_end_completion_rate_eps` (old name `processing_throughput_eps` kept as a deprecated alias) | accepted outputs ÷ (last accepted − first raw send); includes publishing, processing and drain. Not an operator throughput. |
| Operator throughput | `max_source_rate_eps`, `max_sink_rate_eps`, `max_source_sink_rate_eps` | Flink numRecordsIn/OutPerSecond, steady-state snapshots |
| pendingRecords | `max_pending_records` | KafkaSource records not yet read |
| Committed lag | `max_committed_offset_lag` | committed offsets advance only on a completed checkpoint, so this depends on the interval (120 s vs 30 s) |
| Processing latency | `latency_*` | accepted LogAppendTime − producer send time (first arrival per transaction) |
| Feature latency | `feature_latency_*` | online output − send time; **includes the event-time timer delay** (event + 600 s lateness) by design |
| Checkpoints | `checkpoint_*` | Flink checkpoint statistics (duration, size, count) |
| Backpressure | `max_busy_ms_per_s`, `max_backpressured_ms_per_s` | busiest vertex |

## Screenshots (FR-01..FR-15)

**Files.** Save each screenshot as `$FB/screenshots/FR-XX-<B|O>_<run ID>.png`. Add one JSON line per file to `$FB/screenshots/SCREENSHOTS.jsonl`:

```json
{"id":"FR-11-B","profile":"baseline","run_id":"<run ID>","job_id":"<32 hex from run.json>","source_sha":"<run.json git_sha>","input_sha256":"<manifest payload_sha256>","utc":"<capture time, date -u +%FT%TZ>","raw_evidence":"<run ID>/fault_receipts.json","raw_sha256":"<sha256 of raw_evidence>","caption":"draft …","status":"CAPTURED_PENDING_OWNER"}
```

**Rules for every screenshot:**
- UI root: `http://localhost:18081`.
- Job selection: **Jobs → Running Jobs**, then click the job whose ID equals `run.json.job_id`. The direct URL is `#/job/running/<job_id>/overview`. Only one job runs at a time (G4).
- The job ID must be visible in the capture. The capture time must lie inside the run's window (`run.json` start, `HOLD.txt`).
- Optimized has 4 subtasks: show all 4 and sum them in the caption.
- PyFlink fuses chained Python operators, so a counter can sit under the fused vertex. Search the Metrics dropdown by the metric suffix.
- If the UI does not offer a metric: capture the vertex and tab anyway, take the value from `metrics/snapshot_*.json` of the same job ID, and state the limitation in the caption.
- Event-level proof always comes from run outputs (`fault_receipts.json`, `outputs/*.jsonl.gz`, `window_demonstrations.json`), linked by run ID, job ID and sha256. **Never use `injections.json` (the injection plan) as proof of what happened.**
- Status is always `CAPTURED_PENDING_OWNER`.

| ID | Run | Navigation (after job selection) | Operator | Metrics / content | When (time range) | Raw counterpart | Success | RETAKE if |
|---|---|---|---|---|---|---|---|---|
| FR-01-B / FR-05-O | P2-B / P2-O | Overview (job graph) | all | job ID, RUNNING, vertices `canonical-parse-and-validate`, `transaction-dedup`, `event-time-disposition`, `managed-31-feature-state`, parallelism 1 / 4 | publishing: after the first in-flight line, before `== wait for output quiescence ==`; capture time < `drain.started_at` | `run.json`, `flink_submit.log` | IDs match; parallelism 1 / 4 | wrong job; graph cut off; not RUNNING |
| FR-02-B / FR-06-O | P2-B / P2-O | busiest vertex → **BackPressure** | busiest vertex in `inflight_metrics.log` | per-subtask backpressured/idle/busy ratio | mid-publish, after ≥ 2 refreshes (10 s) | `metrics/snapshot_*` nearest the capture time | values shown, not "Sampling" | no data; taken after publishing ended |
| FR-03-B / FR-07-O | P2-B / P2-O (hold) | **Checkpoints** → Overview, History, Configuration | job | completed count, duration, size; interval 120 s / 30 s; incremental off / on | hold: after `== HOLD ==`, before RELEASE | last snapshot `checkpoints`; compare `checkpoint_*` | ≥ 1 completed; interval matches profile | 0 completed; wrong job |
| FR-04-B / FR-08-O | P2-B / P2-O | `managed-31-feature-state` → **Watermarks**; Task Managers → TM → Metrics; Overview slots | `managed-31-feature-state` | per-subtask watermark (epoch ms in 2026-05-30/31); slots 1/4 or 4/4 | publishing | snapshot `watermarks` at the same time; compare `pre_drain_*` rows | May-2026 value on every subtask | "No Watermark" on an active subtask; **December value → STOP (G10)** |
| FR-09 | compare P1, P2 (and C1) | terminal: `scripts/streaming/flink_bench.sh compare …` output, then open `$FB/compare-*.md` | — | both job IDs, git sha, image, identical input sha, metric table, metric definitions, O1–O4, gates | after both runs of a pair | `compare-*.md` (sha256 in the manifest line) | all headers present; input sha identical | input sha differs; an oracle or gate row missing |
| FR-10-B / -O | C1 (hold) | `transaction-dedup` → **Metrics** | `transaction-dedup` | `duplicates_detected_total`, `duplicates_removed_total` (sum over subtasks) | hold | `fault_receipts.json` DUPLICATE rows (`observed: DROPPED_AS_DUPLICATE`, `online_rows_for_event_id`); `outputs/accepted.jsonl.gz` | 300 / 300; 300 receipts PASS | ≠ 300 |
| FR-11-B / -O | C1 (hold) | `event-time-disposition` → **Metrics** | `event-time-disposition` | `late_accepted_total`, `on_time_total` | hold | receipts LATE_ACCEPTED (100 PASS, `behind_reference_watermark_ms`); `outputs/accepted.jsonl.gz` | 100 / 125,228 | ≠ expected |
| FR-12-B / -O | C1 (hold) | `event-time-disposition` → **Metrics** | `event-time-disposition` | `too_late_total` | hold | receipts TOO_LATE (50 PASS, no online rows); `outputs/late.jsonl.gz` (50 records; terminal `zcat … \| wc -l` only as a second shot) | 50 | ≠ 50 |
| FR-13-B / -O | C1 (hold) | `canonical-parse-and-validate` → **Metrics** | `canonical-parse-and-validate` | `dlq_total` | hold | receipts MALFORMED (markers `r2-malformed-0/1/2`, `next_valid_record.passed`); `outputs/dlq.jsonl.gz` | 3 | ≠ 3 |
| FR-14-B / -O | C1 (publishing **and** hold) | `managed-31-feature-state` → **Watermarks** | `managed-31-feature-state` | per-subtask watermark; two captures: (a) mid-publish, (b) hold | (a) publishing; (b) hold | snapshots `watermarks`; compare `pre_drain_watermark_gate`, `pre_drain_distinct_watermarks` | (a) May-2026 value, increasing between two refreshes; (b) one May-2026 value after the drain | (a) "No Watermark" mid-publish (that is a D7 gate failure: STOP, do not retake to hide it); December value (G10) |
| FR-15-B / -O | C1 | terminal: `jq '.[] \| select(.fault=="LATE_ACCEPTED")' <run>/window_demonstrations.json` (the UI has no per-event view) | — | one entity: input events → window → features, with `flink_equals_o2: true` | after the run | `window_demonstrations.json`, `outputs/online.jsonl.gz` sha256 | Flink = O2 for every feature shown | Flink ≠ O2 |
| FR-16 | not approved | checkpoint/recovery needs failure injection; do not crash any job for it | — | — | — | — | — | — |

## Phase 5: Review and cleanup

**Review.** Codex reports; the owner decides.

```bash
for r in "$FB"/bench-r2-*; do jq -c '{run: input_filename, status, failures, git_sha, git_dirty, image_revision, job_id}' "$r/run.json"; done
jq '.raw_timestamp_contract.passed, .functional_checks, .feature_oracle.verdicts' "$FB/<run>/outputs_summary.json"
jq '{verdict, git_sha}' "$FB"/gates/*.json
```

Report `R2_RUNS_COMPLETE_PENDING_OWNER` with every gate listed and its value. Never write `BENCHMARK_ACCEPTED`.

**Cleanup.** Only benchmark-owned resources, and only after the owner has reviewed:

```bash
scripts/streaming/flink_bench.sh down          # compose project only; no -v, so volumes stay
docker ps -a --filter label=com.docker.compose.project=ewallet-flink-bench
```

Only if the owner asks, and only these two volumes by exact name:

```bash
docker volume rm ewallet-flink-bench_redpanda-data ewallet-flink-bench_flink-data
```

Keep:
- the `ewallet-flink-bench:local` image (evidence provenance);
- all of `$FB/`;
- the kind clusters (restart them if they were stopped);
- every other image and volume.

Record `free -g`, `df -h /` and `docker ps` in `$FB/CLEANUP_RECEIPT.txt`.
