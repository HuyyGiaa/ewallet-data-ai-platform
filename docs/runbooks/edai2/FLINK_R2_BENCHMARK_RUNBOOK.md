# Flink R2 canonical benchmark runbook (simplified campaign)

This runbook compares two profiles on one canonical Silver v2 slice:
- **Baseline:** parallelism 1, 120 s checkpoints, full checkpoints.
- **Optimized:** parallelism 4, 30 s checkpoints, incremental checkpoints.

The campaign has two kinds of run:
- **Correctness: C1-Small** (`correctness-small`). 3,000 canonical transactions plus 38 injected faults, published at 30 eps. It produces the event-level and window evidence (FR-10..FR-15).
- **Performance: P1** (`p1`). 30,000 transactions at 100 eps. It produces FR-01..FR-09. P1-B is also the physical-watermark prerequisite for every later run.
- P2 (125,378 at 500 eps) is optional and runs **only with explicit owner approval**.

The original 125,681-record C1 is retired. The driver refuses `canonical … correctness`, and its failed runs stay as evidence.

**Roles.**
- Claude prepared the code and this runbook. After the owner approves the reviewed local commit, Claude runs every command and monitors each run.
- The owner captures every screenshot by hand in the Flink web UI, and decides each next step.
- Claude never captures screenshots and never marks evidence accepted.

**Conventions.** Commands run in a Linux shell at the repository root:
- `$R` is the repository root.
- `$FB` is `$R/evidence/flink-benchmark`. Every run directory, gate receipt and screenshot is under it.
- `PY=$HOME/miniconda3/envs/fintech/bin`.
- `export R2_SLICE=r2-silver-v2-20260530T0000Z-20260531T0200Z`; the driver needs it.

Run directories are named `$FB/bench-r2-<workload>-<profile>-<UTC stamp>`, where `<workload>` is `correctness-small`, `performance-p1` or `performance-p2`. That name is the **run ID** and also the Kafka namespace. The **job ID** is the 32-hex `job_id` in `<run>/run.json`; it is also in `READY.txt` and `HOLD.txt`.

## Guardrails (every phase)

| # | Rule |
|---|---|
| G1 | Never run `docker system/volume/image prune`, `docker compose down -v` or `kind delete`. Delete nothing not named in Phase 6. |
| G2 | Touch nothing outside the `ewallet-flink-bench` compose project (ports 18081/19092/19644). In particular: no GKE/GCP, no production Flink, Feature Writer, Kafka, Redis, Delta, MLflow, Jenkins or Terraform. |
| G3 | `~/ewallet-canonical-ro` is read-only input. |
| G4 | One run at a time. The driver refuses to start while a job is RUNNING. The next run starts only after the current one is validated and the owner has authorized it. |
| G5 | The resource gates are part of the driver. A `RESOURCE_GATE_BLOCKED` stop is final for that attempt: never prune, stop unrelated services or edit the thresholds to get past it. |
| G6 | Each run's `run.json` must show `status: complete`, `git_dirty: false` and `image_revision == git_sha`. `compare` also requires the same git sha, image ID, mode, input sha256, compose sha and `uv.lock` sha for both profiles. Keep failed runs; never delete one or rerun silently. |
| G7 | Exit code 0 is not acceptance. Read the verdicts. Never write `BENCHMARK_ACCEPTED`, `ACCEPTED` or `SCREENSHOT_VERIFIED`. |
| G8 | Screenshots are the owner's original captures: no edits, composites, or crops that hide IDs. No generated or simulated UI. |
| G9 | Never use an image whose revision label is not HEAD. `up` rebuilds from a clean HEAD with `SOURCE_SHA` and checks the label. |
| G10 | A December-2026 (wall-clock) watermark anywhere means the event-time fix is not effective: STOP the campaign. |
| G11 | Gate receipts are bound to HEAD **and** to the stack session that `up` opens (`$FB/stack_session.json`). Every `up` archives the previous receipts under `$FB/gates/archive/superseded-by-<session>/` (never deleted). After **every** `up`, rerun `tsprobe` and P1-B before any other canonical run. |
| G12 | Restarting or stopping existing containers (`up`, `down`, kind) needs explicit owner approval each time. No source change while a run is active. |

### STOP conditions (report to the owner; do not work around)

| Condition | Where it shows |
|---|---|
| SHA mismatch: HEAD ≠ image revision, or ≠ `run.json.git_sha` | `up`, `tsprobe`, `compare` refuse (`STOP: image revision …`) |
| Dirty tree | `git status --porcelain --untracked-files=all` not empty (ignored `evidence/` is not reported); `STOP: working tree not clean` |
| Resources | `RESOURCE_GATE_BLOCKED: …` |
| Kafka timestamp contract | `R2_KAFKA_TIMESTAMP_CONTRACT_FAILED` (`tsprobe`) or `raw_timestamp_contract.passed: false` in a run |
| Pre-drain watermark gate | `WATERMARK_PRE_DRAIN_GATE_FAILED` (after P1-B, or `gate-p1b`) |
| Run not complete | driver prints `run INVALID (… run_not_complete:<STATE> …)` or `run INVALID (… collection_invalid:post_boundary_growth)`; see "Run completion" below |
| C1-Small oracle | `oracle_report.json` verdicts O2 or O3 = FAIL (O1 is `NOT_APPLICABLE_PARTIAL_REPLAY` by design) |
| Parity | `compare` refuses with an O4 mismatch, or exits 3 with `--report-parity-mismatch` |
| Job crash | `run INVALID (…)`, `run.json.status` ≠ `complete`, or a job is FAILED in the UI |
| Digest mismatch | `sha256sum -c SHA256SUMS` fails, a manifest value differs from Phase 1, or `keyed partition plan differs from the prepared workload manifest` |
| Owner start timeout | `run INVALID (owner_start_timeout)`: the owner never started publishing; nothing was published |
| Production modification | any command would touch something outside G2: do not run it |
| Keyed semantics (D7) | a keyed runtime gate in Phase 3 fails: keep the runs; **do not fall back to a single partition** |

## Run completion (how the driver decides a run is finished)

After the replay, the driver waits for completion. It polls Flink REST and the Kafka output offsets every 5 s and appends every poll to `<run>/quiescence_trace.jsonl`.

A run is **COMPLETE** only when all of these hold, in this order:
1. **Source completion.** The source vertex (`Source: …`, which holds the fused `canonical-parse-and-validate`) has `pendingRecords` = 0.
2. **Event-time drain.** The output watermark of `managed-31-feature-state` (minimum over subtasks) is ≥ the drain watermark: drain-marker event time − 120 s − 1 ms. This value lies past every feature timer (event + 600 s + 1 ms), so every timer has fired.
3. **Output stabilization.** The end offsets of the five output topics (accepted, late, dlq, online, retry) stay unchanged for 30 s after the drain.
4. **Collection boundary.** A recorded sequential per-partition high-watermark cut of all six run topics (raw and the five outputs), captured after completion and checked for subsequent growth (`quiescence.json` `collection_boundary`). It is not an atomic cross-topic Kafka snapshot: Kafka offers none here, and a write that happened between two partition reads and stopped before the growth check would not be seen. Steps 1–3 make such a write unlikely. The formal output read stops exactly at the cut. Right after the read, every partition is checked again. If any grew, `outputs.py` writes only the diagnostic `collection_invalid.json` (no `outputs_summary.json`, dumps, `oracle_report.json`, `fault_receipts.json` or `window_demonstrations.json`) and exits 6. The driver then cancels the job and marks the run `INVALID (collection_invalid:post_boundary_growth)`, with no hold and no verdict.

| State in `quiescence.json` | Meaning | Driver action |
|---|---|---|
| `COMPLETE` | steps 1–4 hold | formal output read, oracle, hold, cancel |
| `STALLED` | no progress (output offsets, source counters, pending records, watermarks) for 300 s, or the job left RUNNING | diagnostics only, cancel, `run INVALID (run_not_complete:STALLED)` |
| `ACTIVE_BUT_INCOMPLETE` | still progressing at the 3,600 s safety cap (the "timeout" case) | same: `run INVALID (run_not_complete:ACTIVE_BUT_INCOMPLETE)` |

An INVALID run keeps its diagnostics: `quiescence.json`, `quiescence_trace.jsonl`, a metrics snapshot, `flink_exceptions.json` and `flink_logs.txt`. It gets no output read, no oracle verdict, no hold and no `compare`, because `outputs.py` refuses without a COMPLETE boundary (exit 5). **STOP the campaign and report.** Do not rerun without owner approval.

## Phase 0: Preflight

Prerequisites:
- The owner has reviewed and approved the simplified-remediation commit.
- The tree is clean and HEAD is that commit.

```bash
cd "$R"
git status --porcelain --untracked-files=all    # must be empty
git rev-parse HEAD                               # becomes SOURCE_SHA of the image
grep -E 'MemAvailable|SwapFree' /proc/meminfo; df -h /
docker ps --format '{{.Names}} {{.Status}}'      # inspect the existing stack; change nothing yet
ls -d "$FB"/bench-r2-correctness-baseline-*      # the failed C1-B run: keep it, never delete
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

The container caps are limits, not reservations, and sum to 21 GiB: Redpanda 4, JobManager 2, TaskManager 7, generator 3, sink-reader 5. The expected peak is about 14 GiB. The gate adds 4 GiB of host headroom. Offline, the sink-reader oracle peaked at 661 MiB for C1-Small and 1.2 GiB for P1.

**If `up` is blocked.** The two kind clusters use about 2 GiB together. Stop them **only with explicit owner approval**, and stop the containers; never delete them:

```bash
docker stop edai-cluster-control-plane llm-agent-local-control-plane     # kind-registry stays up
# ... campaign ...
docker start edai-cluster-control-plane llm-agent-local-control-plane
kubectl --context kind-edai-cluster get nodes; kubectl --context kind-llm-agent-local get nodes   # Ready
```

If the gate still fails: **STOP**. Report MemAvailable, SwapFree and `ps -eo rss,comm --sort=-rss | head` to the owner. Do not close owner applications or lower any threshold or `mem_limit`.

## Phase 1: Dataset, stack and Kafka timestamp contract

### 1a. Dataset (host, fintech env, reads canonical Delta only)

A new commit needs a new slice directory, because `prepare` refuses an existing one. Move the old one aside (never delete it) or set a new `R2_SLICE` name.

```bash
S="$FB/inputs/$R2_SLICE"
PATH=$PY:$PATH python -m data_platform.streaming.benchmark.canonical prepare \
  --silver-root ~/ewallet-canonical-ro/silver --features-root ~/ewallet-canonical-ro/features \
  --expect-rows 125378 --out "$S"
PATH=$PY:$PATH python -m data_platform.streaming.benchmark.canonical selfcheck \
  --slice-dir "$S" --out "$FB/inputs/$R2_SLICE.selfcheck.json"
(cd "$S" && sha256sum -c SHA256SUMS)
jq '{selection, replay_window, expected_counts, partition_distribution, keyed_source_watermark_model}' \
  "$S/correctness-small/manifest.json"
```

`prepare` takes about 1.5 minutes and peaks at about 3.9 GB RSS.

Expected values: Claude ran two independent prepares on 2026-12-08 at the simplified tree, and every file except `SLICE_MANIFEST.json` was byte-identical. **STOP if any value differs.**

| Item | Value |
|---|---|
| Silver v2 rows in slice | 125,378 (`rows_sha256` d41b5438…), Delta v2 |
| C1-Small selection | publish indexes 54000–56999; event time 2026-05-30T11:21:15.782515Z → 12:09:06.997545Z (2,871 s); 102 merchant 10-minute peers; first transaction e7fd24ef…, last bdea0e8a… |
| Selection rule | the block of 3,000 consecutive publish-order events, starting at a multiple of 100, spanning ≥ 45 min of event time, with the most merchant 10-minute peers; earliest block on a tie |
| `correctness-small/records.jsonl` | 3,023 records, sha256 07769c40… (payload 4f33f7eb…), 30 eps |
| `correctness-small/manifest.json` | sha256 ffc9d820…; `partitioning: keyed`; `keyed_source_watermark_model.passed: true` (0 bound violations, all 12 partitions active from record 25) |
| `correctness-small/injections.json` | sha256 687ac62c…; all 35 timing/duplicate injections are merchant-window-impacting (`window_impacting` LATE 10, TOO_LATE 5, DUPLICATE 20) |
| C1-Small expected | ON_TIME 2,985 · LATE_ACCEPTED 10 · TOO_LATE 5 · DUPLICATE 20 · DLQ 3 |
| C1-Small partitions | p0 250 · p1 250 · p2 244 · p3 261 · p4 280 · p5 234 · p6 245 · p7 248 · p8 266 · p9 250 · p10 232 · p11 263 |
| `performance-p1/records.jsonl` | 30,000 events, 100 eps, keyed, sha256 6fe61f65… (manifest a1dd8e3c…), unchanged |
| `performance-p2/records.jsonl` | 125,378 events, 500 eps, keyed, sha256 9fa5d0b9… (manifest 08669dad…), unchanged |
| `correctness/` (retired) | still written for traceability, unchanged: sha256 e945780b…, manifest 827b0cdb… |
| `dp3_expected.jsonl.gz` | 426,331 rows (DP3 features Delta v2), sha256 55360881… |
| selfcheck | `verdict: PASS` |

### 1b. Stack (owner approval required)

`up` force-recreates the benchmark containers, so ask the owner before running it. A new HEAD always needs `up`, because the image must carry HEAD.

```bash
scripts/streaming/flink_bench.sh up       # resource gate (18 GiB / 15 GiB), clean build, label check, new stack session
docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}} {{.Id}}' ewallet-flink-bench:local
```

The label must equal `git rev-parse HEAD`. `up` also prints the new stack session ID. `run.json.stack_session` and both gate receipts must carry it.

### 1c. Gate R2_KAFKA_TIMESTAMP_CONTRACT (CR-11)

```bash
scripts/streaming/flink_bench.sh tsprobe
jq '{verdict, passed, effective_config, readback, retention, produce_error}' "$FB/gates/R2_KAFKA_TIMESTAMP_CONTRACT.json"
```

The probe involves no Flink and uses its own namespace. On a fresh raw topic it checks the broker's effective configuration:
- `message.timestamp.type=CreateTime`;
- `retention.ms=-1`;
- `cleanup.policy=delete`;
- `retention.bytes` equal to -1 or ≥ 10 GiB.

It then publishes 2,000 P1 records with their May-2026 event-time timestamps, reads them back, and checks that no offset moved after 35 s. PASS: `verdict: PASS`. Otherwise `R2_KAFKA_TIMESTAMP_CONTRACT_FAILED`: STOP. **Never switch to LogAppendTime.**

## Owner-managed screenshot protocol (every run)

Every UI run uses two flags:
- `FLINK_BENCH_OWNER_START=1`: the job is submitted and RUNNING, but nothing is published until `touch <run>/START`. The wait is bounded by `FLINK_BENCH_START_MAX_S`, default 1,800 s. On timeout the job is cancelled and the run is INVALID (`owner_start_timeout`).
- `FLINK_BENCH_HOLD=1`: after the formal output read and the oracle, the job stays RUNNING until `touch <run>/RELEASE`. The hold is bounded by `FLINK_BENCH_HOLD_MAX_S`, default 2,700 s.

Claude runs the driver in the background, watches its output, and sends these messages to the owner:

| Message | When (driver output) | Content |
|---|---|---|
| `READY_FOR_OWNER_UI` | `== READY_FOR_OWNER_UI: job <id> …` (also `<run>/READY.txt`) | workload, profile, run ID, job ID, UI URL `http://localhost:18081/#/job/running/<job_id>/overview`, the publishing shots below, expected publishing duration. Claude then **waits**. Only after the owner confirms does Claude run `touch <run>/START`. |
| `PUBLISHING` | `== publish bounded replay ==` | actual job ID, navigation, "capture the publishing shots now" |
| `HOLD_READY` | `== HOLD: job <id> kept RUNNING …` (also `<run>/HOLD.txt`) | the hold shots below, oracle verdicts already known, hold deadline (`held_at` + 2,700 s), release command. Claude waits for the owner to say the shots are done, then runs `touch <run>/RELEASE`. |
| `RUN_COMPLETED` | `RUN_DIR=<run>` | `run.json` status/failures, oracle verdicts, `hold_released_by`, the screenshot list the owner reported, and the proposed next workload. Claude waits for the owner's authorization before the next run. |

**Hold timeout.** If the hold expires, the driver prints `== HOLD EXPIRED after <n>s: screenshot capture NOT confirmed by the owner ==`. It also writes `released_by=TIMEOUT` to `HOLD.txt` and `hold_released_by: TIMEOUT` to `run.json`. Claude reports this explicitly. **An expired hold is never evidence that the screenshots were taken.**

**Publishing windows are short.** C1-Small publishes for about 100 s (3,023 records at 30 eps), and P1 for about 300 s. The counters keep their final values during the hold, so a counter missed while publishing can still be captured in HOLD and labelled as a hold capture.

**Flink 1.19 UI navigation.** PyFlink fuses chained operators:
- `canonical-parse-and-validate` sits inside the **Source** vertex (`Source: …`). `dlq_total` is there.
- `transaction-dedup` has `duplicates_detected_total` and `duplicates_removed_total`.
- `event-time-disposition` has `on_time_total`, `late_accepted_total` and `too_late_total`.
- `managed-31-feature-state` has the feature timers, and its **Watermarks** tab shows the event-time progress.

Click a vertex in the job graph, then open the **Metrics** tab, **Add metric**, and search by the metric suffix. Optimized has 4 subtasks: show all 4 and sum them in the caption. If the UI does not offer a metric, capture the vertex and tab anyway, take the value from `metrics/snapshot_*.json` of the same job ID, and say so in the caption.

**Files.** The owner saves each screenshot as `$FB/screenshots/FR-XX-<B|O>-<c1small|p1>_<run ID>.png`. One JSON line per file goes to `$FB/screenshots/SCREENSHOTS.jsonl`; Claude may prepare the line from the owner's report:

```json
{"id":"FR-11-B-c1small","profile":"baseline","run_id":"<run ID>","job_id":"<32 hex from run.json>","source_sha":"<run.json git_sha>","input_sha256":"<manifest payload_sha256>","utc":"<capture time>","phase":"PUBLISHING|HOLD","raw_evidence":"<run ID>/fault_receipts.json","raw_sha256":"<sha256 of raw_evidence>","caption":"draft …","status":"CAPTURED_PENDING_OWNER"}
```

Status is always `CAPTURED_PENDING_OWNER`. The owner decides what is verified.

## Phase 2: P1-B — watermark prerequisite and P1 baseline

The pre-drain watermark gate is a safety gate: it proves that the physical Flink watermark advances with May-2026 event time on this stack session. Every other canonical run refuses to start without it. For this reason **P1-B runs first**, before C1-Small, and the same run is the P1 baseline. This changes the owner's requested order (C1-Small B, C1-Small O, P1-B, P1-O) only by moving P1-B to the front; no run is repeated.

```bash
FLINK_BENCH_OWNER_START=1 FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical baseline p1   # 30,000 @ 100 eps
#   READY_FOR_OWNER_UI -> owner confirms -> touch "$FB/<P1-B run>/START"
#   PUBLISHING -> owner: FR-01-B, FR-02-B, FR-04-B
#   HOLD_READY -> owner: FR-03-B -> owner confirms -> touch "$FB/<P1-B run>/RELEASE"
jq '{verdict, reasons, pre_drain_distinct_values, job_id}' "$FB/gates/P1_B_PRE_DRAIN_WATERMARK_GATE.json"
```

The driver evaluates **P1_B_PRE_DRAIN_WATERMARK_GATE** automatically after the run. To re-evaluate a finished run: `scripts/streaming/flink_bench.sh gate-p1b "$FB/<P1-B run>"`.

The gate classifies each metric snapshot by boundaries the run recorded itself: PUBLISHING (before `drain.started_at`), BOUNDARY, DRAINING, FINALIZED (after `quiescence.json` `quiesced_at`) and HOLD. PASS requires all of:
1. The Kafka timestamp contract passed.
2. No record loss.
3. The watermarks come from `managed-31-feature-state`.
4. That vertex shows ≥ 2 distinct values during PUBLISHING, each within the replayed May-2026 range and ≤ max event time − 120 s − 1 ms.
5. No sample anywhere is beyond event time, so there is no December value.

On failure: `WATERMARK_PRE_DRAIN_GATE_FAILED`. STOP; keep the run; never rerun P1-B for a PASS without owner approval.

## Phase 3: Correctness C1-Small B / O (FR-10..FR-15)

Run each profile, one at a time, with owner authorization between them:

```bash
FLINK_BENCH_OWNER_START=1 FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical baseline correctness-small   # 3,023 @ 30 eps
#   READY_FOR_OWNER_UI -> owner confirms -> touch "$FB/<C1S-B run>/START"
#   PUBLISHING (~100 s) -> owner: FR-01-B-c1small, FR-11-B (running), FR-10/FR-13-B (running), FR-14a-B
#   HOLD_READY -> owner: FR-10..FR-13-B final counters, FR-14b-B, FR-03-B-c1small -> touch "$FB/<C1S-B run>/RELEASE"
FLINK_BENCH_OWNER_START=1 FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical optimized correctness-small
#   same protocol, -O
scripts/streaming/flink_bench.sh compare "$FB/<C1S-B run>" "$FB/<C1S-O run>"
```

### What C1-Small proves, and how it is checked

| Check | Command | PASS |
|---|---|---|
| Run complete | `jq '{state, waited_seconds, collection_boundary}' <run>/quiescence.json`; `jq .collection <run>/outputs_summary.json` | `state: COMPLETE`; `collection.mode: FROZEN_BOUNDARY`, `consistent: true`; no `collection_invalid.json` |
| O3, every injection | `jq '[.[] \| {type, expected, observed, passed}] \| group_by(.type) \| map({type: .[0].type, n: length, pass: map(select(.passed)) \| length})' <run>/fault_receipts.json` | 38 receipts, all PASS: DUPLICATE 20, LATE_ACCEPTED 10, TOO_LATE 5, MALFORMED 3 |
| O2, independent features | `jq '.verdicts' <run>/oracle_report.json` | O2 `PASS`, O3 `PASS` |
| O1 (DP3) | same | `NOT_APPLICABLE_PARTIAL_REPLAY`: DP3 covers the whole slice, C1-Small replays 3,000 of 125,378 transactions. Not a pass and not a failure. |
| Window demonstrations | `jq '.[] \| {fault, view, peer: .peer.event_time, f: .features.merchant_tx_count_10m}' <run>/window_demonstrations.json` | three merchant windows, every feature `flink_equals_o2: true` (see below) |
| Partition plan (D7) | `jq '.functional_checks.raw_partition_distribution_matches_plan' <run>/outputs_summary.json` | `true`; distribution equals the Phase 1 table |
| Physical progression (D7) | `compare-*.md` rows `pre_drain_watermark_gate`, `pre_drain_distinct_watermarks` | `PASS` and ≥ 2 for both profiles |
| O4 parity | `compare` | same input sha256 B vs O; identical summary parity **and** `O4 record-level diff: identical=True` (normalized accepted, late, DLQ and online records). A record-level difference, or a missing output dump, fails O4. |

**Window demonstrations** (expected values from the offline simulation; Flink must equal O2, the independent recomputation):

| Fault | Window (merchant_behavior) | `merchant_tx_count_10m` O2 / DP3 | What it proves |
|---|---|---|---|
| LATE_ACCEPTED | peer at 11:32:45.176885Z | 1 / 1 | a late event inside the allowed lateness still enters the window |
| DUPLICATE | peer at 11:59:28Z | 1 / 1 | a re-delivered transaction is counted once |
| TOO_LATE | peer at 11:34:14.187435Z | **0** / 1 | the too-late event is excluded by contract. DP3 (batch) includes it, so here Flink must equal O2 and differ from DP3. |

Logical and physical watermarks stay separate:
- The **logical** watermark in each payload decides ON_TIME, LATE_ACCEPTED or TOO_LATE, exactly as the oracle does.
- The **physical** Flink watermark (the minimum over partitions) drives the feature timers.

They are not claimed equivalent. `keyed_source_watermark_model` proves only the upper bound offline. Physical advance is the runtime gate above.

**C1-Small run directory:** `quiescence.json`, `quiescence_trace.jsonl`, `oracle_report.json`, `fault_receipts.json`, `window_demonstrations.json`, `outputs/{accepted,late,dlq,online,retry}.jsonl.gz` (sha256 in `outputs_summary.json` `output_dumps`), `outputs_summary.json`, `metrics/snapshot_*.json`, `READY.txt`, `HOLD.txt`, `run.json`.

On an O4 mismatch, `compare` refuses. Rerun it with `--report-parity-mismatch`: it writes the report with a record-level diff and **exits 3**. STOP and report.

## Phase 4: Performance P1-O and compare (FR-01..FR-09)

```bash
FLINK_BENCH_OWNER_START=1 FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical optimized p1
#   PUBLISHING -> owner: FR-05-O, FR-06-O, FR-08-O ;  HOLD_READY -> owner: FR-07-O -> touch RELEASE
scripts/streaming/flink_bench.sh compare "$FB/<P1-B run>" "$FB/<P1-O run>"
```

**Valid comparisons.** Only P1-B vs P1-O (and P2-B vs P2-O, if approved), with the same digest, image, definitions and resources; `compare` refuses otherwise. Never compare P1 with P2 or with C1-Small.

**Oracles in P1.** O2 and O3 are reported, not gated, and are computed after the measured interval. O1 is `NOT_APPLICABLE_PARTIAL_REPLAY` (30,000 of 125,378). An O2 FAIL in P1 must be reported to the owner before the numbers are used.

**Timing.** Publishing shots are taken after `== publish bounded replay ==` and before `== wait for run completion … ==`. The hold starts after every snapshot, output read and oracle pass, so it does not change the reported numbers. Ignore `docker_stats.jsonl` samples after `held_at`.

### Metric semantics (CR-13)

Report each metric separately. Only the combined effect of a profile may be stated: the profiles differ in three knobs at once.

| Metric | Field | Meaning |
|---|---|---|
| Publish rate | `target_rate_eps`, `achieved_send_rate_eps` | what the replay producer sent |
| Completion rate | `end_to_end_completion_rate_eps` (deprecated alias `processing_throughput_eps`) | accepted outputs ÷ (last accepted − first raw send); not an operator throughput |
| Operator throughput | `max_source_rate_eps`, `max_sink_rate_eps`, `max_source_sink_rate_eps` | Flink numRecordsIn/OutPerSecond, steady-state snapshots |
| pendingRecords | `max_pending_records` | KafkaSource records not yet read |
| Committed lag | `max_committed_offset_lag` | advances only on a completed checkpoint, so depends on the interval |
| Processing latency | `latency_*` | accepted LogAppendTime − producer send time |
| Feature latency | `feature_latency_*` | online output − send time; **includes the event-time timer delay** (event + 600 s lateness) |
| Checkpoints | `checkpoint_*` | Flink checkpoint statistics |
| Backpressure | `max_busy_ms_per_s`, `max_backpressured_ms_per_s` | busiest vertex |

## Phase 5 (optional): P2 — owner approval only

Without explicit owner approval, P2 does not run. With approval: `FLINK_BENCH_OWNER_START=1 FLINK_BENCH_HOLD=1 scripts/streaming/flink_bench.sh canonical baseline p2`, then optimized, then `compare`. Same protocol and screenshot IDs, with suffix `-p2`.

## Screenshots (FR-01..FR-15, owner-captured)

There is no fixed count. Each row says what to capture; the owner may add shots. Common rules:
- UI root `http://localhost:18081`. Select the job whose ID equals `run.json.job_id`; the direct URL is `#/job/running/<job_id>/overview`.
- The job ID must be visible, and the capture time must lie inside the run (`READY.txt` `started_at` … `HOLD.txt` `released_at`).
- Event-level proof always comes from run outputs (`fault_receipts.json`, `outputs/*.jsonl.gz`, `window_demonstrations.json`), linked by run ID, job ID and sha256. **Never use `injections.json` (the plan) as proof of what happened.**

| ID | Run, phase | Navigation | Content | Success | RETAKE if |
|---|---|---|---|---|---|
| FR-01-B / FR-05-O (`-p1`, `-c1small`) | P1 and C1-Small, publishing | Overview (job graph) | job ID, RUNNING, the four vertices, parallelism 1 / 4 | IDs match; parallelism matches the profile | wrong job; graph cut off |
| FR-02-B / FR-06-O | P1, publishing | busiest vertex → **BackPressure** | per-subtask backpressured/idle/busy | values shown, not "Sampling" | taken after publishing |
| FR-03-B / FR-07-O (`-p1`, `-c1small`) | P1 and C1-Small, HOLD | **Checkpoints** → Overview, History, Configuration | completed count, duration, size; interval 120 s / 30 s; incremental off / on | ≥ 1 completed; interval matches the profile | 0 completed; wrong job |
| FR-04-B / FR-08-O | P1, publishing | `managed-31-feature-state` → **Watermarks**; Task Managers → TM → Metrics | per-subtask watermark (epoch ms in 2026-05-30/31); TM heap/CPU | May-2026 value on every subtask | "No Watermark" on an active subtask; **December value → STOP (G10)** |
| FR-09 | compare C1-Small and P1 | terminal output of `compare`, then `$FB/compare-*.md` | both job IDs, git sha, image, identical input sha, metrics, O1–O4, gates | all present; input sha identical | input sha differs |
| FR-10-B / -O | C1-Small, publishing (running) and HOLD (final) | `transaction-dedup` → **Metrics** | `duplicates_detected_total`, `duplicates_removed_total` | final 20 / 20 | final ≠ 20 |
| FR-11-B / -O | C1-Small, publishing and HOLD | `event-time-disposition` → **Metrics** | `on_time_total`, `late_accepted_total` | final 2,985 / 10 | final ≠ expected |
| FR-12-B / -O | C1-Small, HOLD | `event-time-disposition` → **Metrics** | `too_late_total` | 5 | ≠ 5 |
| FR-13-B / -O | C1-Small, publishing and HOLD | Source vertex (`canonical-parse-and-validate`) → **Metrics** | `dlq_total` | 3 | ≠ 3 |
| FR-14-B / -O | C1-Small: (a) publishing, (b) HOLD | `managed-31-feature-state` → **Watermarks** (and Metrics for the feature-state operator) | (a) May-2026 value increasing between two refreshes; (b) one May-2026 value ≥ the drain watermark | as stated | (a) "No Watermark" mid-publish is a D7 gate failure: STOP, do not retake to hide it |
| FR-15-B / -O | C1-Small, after the run | terminal: `jq '.[] \| select(.fault=="TOO_LATE")' <run>/window_demonstrations.json` (and LATE_ACCEPTED, DUPLICATE) | input events → window → features | `flink_equals_o2: true` for every feature shown | Flink ≠ O2 |
| FR-16 | not approved | checkpoint recovery needs failure injection; do not crash any job | — | — | — |

## Phase 6: Review and cleanup

**Review.** Claude reports; the owner decides.

```bash
for r in "$FB"/bench-r2-*; do jq -c '{run: input_filename, status, failures, git_sha, git_dirty, image_revision, job_id, hold_released_by}' "$r/run.json"; done
jq '.raw_timestamp_contract.passed, .functional_checks, .feature_oracle.verdicts, .collection' "$FB/<run>/outputs_summary.json"
jq '{verdict, git_sha}' "$FB"/gates/*.json
```

Report `R2_RUNS_COMPLETE_PENDING_OWNER` with every gate and its value. Never write `BENCHMARK_ACCEPTED`.

**Cleanup.** Only benchmark-owned resources, and only after the owner has reviewed and approved:

```bash
scripts/streaming/flink_bench.sh down          # compose project only; no -v, so volumes stay
docker ps -a --filter label=com.docker.compose.project=ewallet-flink-bench
```

Only if the owner asks, and only these two volumes by exact name: `docker volume rm ewallet-flink-bench_redpanda-data ewallet-flink-bench_flink-data`.

Keep:
- the `ewallet-flink-bench:local` image;
- all of `$FB/`, including the failed original C1 runs;
- the kind clusters (restart them if they were stopped);
- every other image and volume.

Record `free -g`, `df -h /` and `docker ps` in `$FB/CLEANUP_RECEIPT.txt`.
