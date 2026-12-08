#!/usr/bin/env bash
# Local Flink baseline/optimized benchmark driver (Linux or WSL2 shell, inside any
# clone of the repository).
#
#   scripts/streaming/flink_bench.sh prereq
#   scripts/streaming/flink_bench.sh up            # builds from a clean HEAD, labels the image
#   scripts/streaming/flink_bench.sh functional baseline|optimized
#   scripts/streaming/flink_bench.sh perf baseline|optimized <100|500|1000|2000> [duration_s]
#   scripts/streaming/flink_bench.sh tsprobe        # gate R2_KAFKA_TIMESTAMP_CONTRACT (broker)
#   scripts/streaming/flink_bench.sh canonical baseline|optimized correctness-small|p1|p2   (p2: owner approval)
#   scripts/streaming/flink_bench.sh gate-p1b <P1-B run dir>   # re-evaluate the pre-drain gate
#   scripts/streaming/flink_bench.sh compare [--report-parity-mismatch] <baseline_run_dir> <optimized_run_dir>
#   scripts/streaming/flink_bench.sh down
#
# Every run is bounded (fixed event count), uses a fresh namespace (topics,
# consumer group, checkpoint dir) and restarts the Flink cluster first so no
# JVM/Python-worker warm state carries over between profiles.
#
# R2 canonical runs read a slice prepared on the host (canonical.py prepare) under
# evidence/flink-benchmark/inputs/$R2_SLICE. FLINK_BENCH_HOLD=1 keeps the job RUNNING
# after all evidence is collected, until "$run/RELEASE" exists (web UI capture window;
# FLINK_BENCH_HOLD_MAX_S, default 2700 s), then cancels it as usual.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/infra/docker/flink-benchmark/compose.yml")
EVIDENCE="$ROOT/evidence/flink-benchmark"
FLINK_URL="http://localhost:18081"
R2_SLICE="${R2_SLICE:-r2-silver-v2-20260530T0000Z-20260531T0200Z}"

die() { echo "ERROR: $*" >&2; exit 1; }

# Host resource STOP gates (R2 runbook, CR-05); below a gate the command stops (nothing is
# pruned or worked around). Container caps (limits, not reservations) sum to 21 GiB: redpanda 4,
# jobmanager 2, taskmanager 7, generator 3, sink-reader 5. Expected peak use is about 14 GiB:
# redpanda --memory=3G, taskmanager process 6 GiB, jobmanager 1.6 GiB, sink-reader oracle
# 3.2 GiB (measured offline, after publishing), generator < 1 GiB; plus 4 GiB host headroom.
UP_MIN_MEM_GIB=18
RUN_MIN_MEM_GIB=10
UP_MIN_DISK_GIB=15
RUN_MIN_DISK_GIB=6

resource_gate() {
  local need_mem="$1" need_disk="$2" mem disk
  mem=$(awk '/^MemAvailable:/ {printf "%d", $2 / 1048576}' /proc/meminfo)
  disk=$(df -Pk "$ROOT" | awk 'NR == 2 {printf "%d", $4 / 1048576}')
  echo "resource gate: MemAvailable=${mem}GiB (need ${need_mem}), disk free=${disk}GiB (need ${need_disk})"
  [[ "$mem" -ge "$need_mem" && "$disk" -ge "$need_disk" ]] \
    || die "RESOURCE_GATE_BLOCKED: insufficient host resources; do not prune, stop unrelated services or lower the thresholds (R2 runbook, Phase 0)"
}

# INT-01: the image copies whole source directories (Dockerfile COPY data_platform/streaming),
# so untracked files count as dirty too. .gitignore'd paths (evidence/) are not reported.
source_tree_status() { git -C "$ROOT" status --porcelain --untracked-files=all; }
require_clean_tree() {
  [[ -z "$(source_tree_status)" ]] \
    || die "STOP: working tree not clean (tracked or untracked changes); the image must be built from a committed revision"
}

# INT-02: every `up` opens a new stack session; gate receipts are bound to HEAD and to it.
GATES="$EVIDENCE/gates"
STACK_SESSION_FILE="$EVIDENCE/stack_session.json"
current_session() {
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["stack_session"])' "$STACK_SESSION_FILE" 2>/dev/null \
    || die "STOP: no stack session; run: flink_bench.sh up"
}
# Archive (never delete) the active receipts of the previous session, then record the new one.
start_stack_session() {
  local session archive f
  session="$(date -u +%Y%m%dT%H%M%SZ)-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
  mkdir -p "$GATES"
  archive="$GATES/archive/superseded-by-$session"
  for f in "$GATES"/*.json; do
    [[ -e "$f" ]] || continue
    mkdir -p "$archive"
    mv -n "$f" "$archive/" && [[ ! -e "$f" ]] || die "could not archive $f"
  done
  printf '{"stack_session": "%s", "git_sha": "%s", "started_at": "%s"}\n' \
    "$session" "$(git -C "$ROOT" rev-parse HEAD)" "$(date -u +%FT%TZ)" >"$STACK_SESSION_FILE"
  echo "stack session $session (previous gate receipts archived: ${archive#"$EVIDENCE"/})"
}
# Fail-closed: passed, for the current HEAD and the current stack session.
require_gate() {
  local gate="$1" head session
  head=$(git -C "$ROOT" rev-parse HEAD)
  session=$(current_session)
  python3 - "$GATES/$gate.json" "$head" "$session" <<'PYEOF' || die "STOP: no PASS receipt of $gate for HEAD $head and stack session $session in $GATES"
import json, sys
try:
    data = json.load(open(sys.argv[1]))
except (OSError, ValueError):
    sys.exit(1)
sys.exit(0 if data.get("passed") is True and data.get("git_sha") == sys.argv[2]
         and data.get("stack_session") == sys.argv[3] else 1)
PYEOF
}

flink_get() { curl -fsS "$FLINK_URL$1"; }

running_jobs() {
  flink_get /jobs/overview | python3 -c 'import json,sys; print(" ".join(j["jid"] for j in json.load(sys.stdin)["jobs"] if j["state"] in ("RUNNING","CREATED","RESTARTING","INITIALIZING")))'
}

wait_flink() {
  for _ in $(seq 1 60); do
    slots=$(flink_get /overview 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["slots-available"])' 2>/dev/null || echo 0)
    [[ "$slots" -ge 4 ]] && return 0
    sleep 5
  done
  die "Flink did not report 4 free task slots"
}

cmd_prereq() {
  docker version --format 'docker client={{.Client.Version}} server={{.Server.Version}}'
  docker compose version
  docker info --format 'docker cpus={{.NCPU}} mem_bytes={{.MemTotal}} os={{.OperatingSystem}}'
  command -v python3 >/dev/null || die "python3 is required on the host (WSL2) for JSON parsing"
  command -v curl >/dev/null || die "curl is required on the host (WSL2)"
  mem=$(docker info --format '{{.MemTotal}}')
  [[ "$mem" -ge $((14 * 1024 * 1024 * 1024)) ]] || echo "WARN: Docker has <14 GiB; raise memory in %UserProfile%\\.wslconfig"
  for port in 18081 19092 19644; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "WARN: port $port already in use"; fi
  done
  if command -v uv >/dev/null; then
    uv --version
    uv lock --check --project "$ROOT/infra/docker/flink-benchmark"
  else
    echo "INFO: uv not on host PATH; containers install from the committed uv.lock"
  fi
  "${COMPOSE[@]}" config --quiet && echo "compose config OK"
}

cmd_up() {
  resource_gate "$UP_MIN_MEM_GIB" "$UP_MIN_DISK_GIB"
  mkdir -p "$EVIDENCE"
  require_clean_tree
  start_stack_session  # before the build: a failed up still invalidates the old receipts
  SOURCE_SHA="$(git -C "$ROOT" rev-parse HEAD)"
  export SOURCE_SHA
  "${COMPOSE[@]}" build jobmanager
  [[ "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' ewallet-flink-bench:local)" == "$SOURCE_SHA" ]] \
    || die "built image revision label is not $SOURCE_SHA"
  "${COMPOSE[@]}" up -d redpanda jobmanager taskmanager
  wait_flink
  echo "Flink UI: $FLINK_URL   Redpanda (host): localhost:19092"
}

cmd_down() { "${COMPOSE[@]}" --profile tools down; }

image_ref() {
  docker image inspect --format '{{.Id}}' "$1" 2>/dev/null || echo unavailable
}

image_revision() {
  docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$1" 2>/dev/null || echo unavailable
}

# Keep the job RUNNING for web UI capture after evidence collection (no effect on the
# measured interval, which has ended). Bounded; Codex releases with: touch "$run/RELEASE".
hold_for_capture() {
  local run="$1" job_id="$2"
  [[ "${FLINK_BENCH_HOLD:-0}" == 1 ]] || return 0
  local max="${FLINK_BENCH_HOLD_MAX_S:-2700}" waited=0
  printf 'job_id=%s\nui=%s/#/job/running/%s/overview\nrelease=touch %s/RELEASE\nheld_at=%s\n' \
    "$job_id" "$FLINK_URL" "$job_id" "$run" "$(date -u +%FT%TZ)" >"$run/HOLD.txt"
  echo "== HOLD: job $job_id kept RUNNING for capture; release with: touch $run/RELEASE (max ${max}s) =="
  until [[ -e "$run/RELEASE" || "$waited" -ge "$max" ]]; do sleep 5; waited=$((waited + 5)); done
  local by=OWNER
  [[ -e "$run/RELEASE" ]] || by=TIMEOUT
  echo "released_at=$(date -u +%FT%TZ) waited_s=$waited released_by=$by" >>"$run/HOLD.txt"
  set_run_field "$run" hold_released_by "$by"
  # A timed-out hold never counts as completed screenshot capture.
  [[ "$by" == OWNER ]] || echo "== HOLD EXPIRED after ${max}s: screenshot capture NOT confirmed by the owner =="
}

# Owner-managed screenshots: with FLINK_BENCH_OWNER_START=1 the job is RUNNING but nothing is
# published until the owner has opened the UI and runs: touch "$run/START" (bounded).
wait_for_owner_start() {
  local run="$1" job_id="$2"
  [[ "${FLINK_BENCH_OWNER_START:-0}" == 1 ]] || return 0
  local max="${FLINK_BENCH_START_MAX_S:-1800}" waited=0
  printf 'job_id=%s\nui=%s/#/job/running/%s/overview\nstart=touch %s/START\nready_at=%s\n' \
    "$job_id" "$FLINK_URL" "$job_id" "$run" "$(date -u +%FT%TZ)" >"$run/READY.txt"
  echo "== READY_FOR_OWNER_UI: job $job_id RUNNING, nothing published; start with: touch $run/START (max ${max}s) =="
  until [[ -e "$run/START" || "$waited" -ge "$max" ]]; do sleep 2; waited=$((waited + 2)); done
  if [[ -e "$run/START" ]]; then
    echo "started_at=$(date -u +%FT%TZ) waited_s=$waited" >>"$run/READY.txt"
    return 0
  fi
  echo "start_timeout_at=$(date -u +%FT%TZ) waited_s=$waited" >>"$run/READY.txt"
  curl -fsS -X PATCH "$FLINK_URL/jobs/$job_id?mode=cancel" >/dev/null || true
  finalize_run "$run" "owner_start_timeout"
}

set_run_field() {
  python3 - "$1/run.json" "$2" "$3" <<'PYEOF'
import json, sys
path, key, value = sys.argv[1:4]
data = json.load(open(path)); data[key] = value; json.dump(data, open(path, "w"), indent=2)
PYEOF
}

run_benchmark() {
  local profile="$1" mode="$2" rate="${3:-}" duration="${4:-120}" workload="${5:-}"
  [[ "$profile" == baseline || "$profile" == optimized ]] || die "profile must be baseline|optimized"
  [[ -z "$(running_jobs)" ]] || die "a Flink job is already running; benchmarks run sequentially"
  resource_gate "$RUN_MIN_MEM_GIB" "$RUN_MIN_DISK_GIB"
  local stamp ns run replay_args
  stamp=$(date -u +%Y%m%dt%H%M%Sz)
  case "$mode" in
    functional)
      ns="bench-func-${profile}-${stamp}"
      replay_args=(--mode functional) ;;
    performance)
      ns="bench-perf-${profile}-${rate}-${stamp}"
      replay_args=(--mode performance --rate "$rate" --duration-seconds "$duration") ;;
    canonical-correctness|canonical-performance)
      ns="bench-r2-${workload}-${profile}-${stamp}"
      replay_args=(--mode canonical --workload "/evidence/inputs/$R2_SLICE/$workload" --rate "$rate") ;;
    *) die "unknown mode $mode" ;;
  esac
  run="$EVIDENCE/$ns"
  mkdir -p "$run/input"
  local failures=()

  echo "== recreate Flink cluster from recorded image (no warm state) =="
  "${COMPOSE[@]}" up -d --force-recreate jobmanager taskmanager
  wait_flink

  local config_sha
  config_sha=$("${COMPOSE[@]}" exec -T jobmanager python -c "from data_platform.streaming.config.settings import profile_by_name; print(profile_by_name('$profile').config_sha256)")
  local stack_session
  stack_session=$(current_session)
  python3 - "$run/run.json" <<EOF
import json, subprocess, sys
def sh(*a):
    try: return subprocess.run(a, capture_output=True, text=True, check=True, cwd="$ROOT").stdout.strip()
    except Exception as e: return f"unavailable: {e}"
json.dump({
  "namespace": "$ns", "profile": "$profile", "mode": "$mode", "target_rate_eps": "${rate}" or None,
  "git_sha": sh("git", "rev-parse", "HEAD"),
  "git_dirty": bool(sh("git", "status", "--porcelain", "--untracked-files=all")),
  "git_dirty_check": "git status --porcelain --untracked-files=all",
  "stack_session": "$stack_session",
  "config_sha256": "$config_sha",
  "workload": "${workload}" or None, "r2_slice": "${R2_SLICE}" if "${workload}" else None,
  "image_revision": "$(image_revision ewallet-flink-bench:local)",
  "images": {"flink_bench": "$(image_ref ewallet-flink-bench:local)",
             "redpanda": "$(image_ref docker.redpanda.com/redpandadata/redpanda@sha256:3387a7ac6b2307129032562bf957653de13373a2748f82de7ab588a39d50b88d)"},
  "compose_sha256": sh("sha256sum", "infra/docker/flink-benchmark/compose.yml").split()[0],
  "uv_lock_sha256": sh("sha256sum", "infra/docker/flink-benchmark/uv.lock").split()[0],
}, open(sys.argv[1], "w"), indent=2)
EOF

  echo "== create isolated topics for $ns =="
  "${COMPOSE[@]}" run --rm -T generator "${replay_args[@]}" --namespace "$ns" \
    --out "/evidence/$ns/input" --create-topics-only

  echo "== submit $profile job =="
  local submit job_id
  submit=$("${COMPOSE[@]}" exec -T jobmanager flink run -d \
    -py /opt/ewallet/data_platform/streaming/flink/job.py \
    --mode BENCHMARK_REPLAY --profile "$profile" --namespace "$ns" \
    --bootstrap-servers redpanda:29092 \
    --checkpoint-storage "file:///flink-data/checkpoints/$ns" 2>&1 | tee "$run/flink_submit.log")
  job_id=$(grep -oE 'JobID [0-9a-f]{32}' <<<"$submit" | awk '{print $2}' | tail -1)
  [[ -n "$job_id" ]] || die "could not parse JobID; see $run/flink_submit.log"
  python3 - "$run/run.json" "$job_id" <<'EOF'
import json, sys
path, job = sys.argv[1], sys.argv[2]
data = json.load(open(path)); data["job_id"] = job; json.dump(data, open(path, "w"), indent=2)
EOF
  for _ in $(seq 1 60); do
    state=$(flink_get "/jobs/$job_id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"])')
    [[ "$state" == RUNNING ]] && break
    [[ "$state" == FAILED ]] && die "job $job_id failed during startup"
    sleep 2
  done

  wait_for_owner_start "$run" "$job_id"

  echo "== sample container CPU/RAM on host =="
  ( while :; do docker stats --no-stream --format '{{json .}}' | sed "s/^/{\"ts\":\"$(date -u +%FT%TZ)\",\"stat\":/; s/\$/}/"; sleep 5; done ) \
    >"$run/docker_stats.jsonl" 2>/dev/null &
  local stats_pid=$!
  local telemetry_pid=""
  # EXIT too: die() exits without running RETURN traps, which leaked samplers.
  trap 'kill ${stats_pid:-} ${telemetry_pid:-} 2>/dev/null || true' RETURN EXIT

  if [[ "$mode" != functional ]]; then
    echo "== sample Flink/Kafka telemetry during replay =="
    local telemetry_samples=$((duration / 5 + 1))
    "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.metrics \
      --flink-url http://jobmanager:8081 --namespace "$ns" --job-id "$job_id" \
      --run-dir "/evidence/$ns" --interval-seconds 5 --samples "$telemetry_samples" \
      >"$run/inflight_metrics.log" 2>&1 &
    telemetry_pid=$!
  fi

  echo "== publish bounded replay =="
  "${COMPOSE[@]}" run --rm -T generator "${replay_args[@]}" --namespace "$ns" \
    --out "/evidence/$ns/input" --skip-create-topics
  if [[ -n "$telemetry_pid" ]]; then
    wait "$telemetry_pid" || failures+=("inflight_metrics_failed")
    telemetry_pid=""
  fi

  echo "== wait for run completion (source drained, feature timers fired, outputs stable) =="
  # quiescence.json: COMPLETE | STALLED | ACTIVE_BUT_INCOMPLETE; quiescence_trace.jsonl: every poll.
  if ! "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.outputs \
      --namespace "$ns" --run-dir "/evidence/$ns" --wait-only --job-id "$job_id" \
      --flink-url http://jobmanager:8081; then
    # Not complete: keep diagnostics only. No formal output read, oracle, hold or next run.
    echo "== run NOT COMPLETE: collect diagnostics, cancel, stop =="
    "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.metrics \
      --flink-url http://jobmanager:8081 --namespace "$ns" --job-id "$job_id" --run-dir "/evidence/$ns" || true
    flink_get "/jobs/$job_id/exceptions" >"$run/flink_exceptions.json" || true
    curl -fsS -X PATCH "$FLINK_URL/jobs/$job_id?mode=cancel" >/dev/null || true
    "${COMPOSE[@]}" logs --no-color jobmanager taskmanager >"$run/flink_logs.txt" 2>&1 || true
    finalize_run "$run" "${failures[@]}" "run_not_complete:$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("state","UNKNOWN"))' "$run/quiescence.json" 2>/dev/null || echo UNKNOWN)"
  fi

  echo "== wait for >=1 completed checkpoint (max 300 s) =="
  local done_cp=0
  for _ in $(seq 1 60); do
    done_cp=$(flink_get "/jobs/$job_id/checkpoints" | python3 -c 'import json,sys; print(json.load(sys.stdin)["counts"]["completed"])')
    [[ "$done_cp" -ge 1 ]] && break
    sleep 5
  done
  [[ "$done_cp" -ge 1 ]] || failures+=("no_completed_checkpoint")

  echo "== collect Flink REST metrics =="
  "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.metrics \
    --flink-url http://jobmanager:8081 --namespace "$ns" --job-id "$job_id" --run-dir "/evidence/$ns" || failures+=("metrics_collection_failed")
  flink_get "/jobs/$job_id/exceptions" >"$run/flink_exceptions.json" || true

  echo "== read isolated output topics =="
  local oracle=()
  [[ "$mode" == functional ]] && oracle=(--oracle)
  # Correctness: O1-O3 gate the run. Performance: reported only (after the measured interval).
  [[ "$mode" == canonical-* ]] && oracle=(--canonical-oracle "/evidence/inputs/$R2_SLICE/$workload"
                                          --dp3 "/evidence/inputs/$R2_SLICE/dp3_expected.jsonl.gz")
  local outputs_rc=0
  "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.outputs \
    --namespace "$ns" --run-dir "/evidence/$ns" "${oracle[@]}" || outputs_rc=$?
  if [[ "$outputs_rc" -eq 6 ]]; then
    # Output grew after the frozen boundary: no summary or oracle was written (see
    # collection_invalid.json). INVALID now: no hold, no verdict.
    curl -fsS -X PATCH "$FLINK_URL/jobs/$job_id?mode=cancel" >/dev/null || true
    "${COMPOSE[@]}" logs --no-color jobmanager taskmanager >"$run/flink_logs.txt" 2>&1 || true
    finalize_run "$run" "${failures[@]}" "collection_invalid:post_boundary_growth"
  fi
  [[ "$outputs_rc" -eq 0 ]] || failures+=("functional_checks_failed")

  hold_for_capture "$run" "$job_id"

  echo "== cancel job =="
  curl -fsS -X PATCH "$FLINK_URL/jobs/$job_id?mode=cancel" >/dev/null || true
  "${COMPOSE[@]}" logs --no-color jobmanager taskmanager >"$run/flink_logs.txt" 2>&1 || true
  finalize_run "$run" "${failures[@]}"
}

# Record run validity in run.json; compare refuses anything not "complete".
finalize_run() {
  local run="$1"; shift
  python3 - "$run/run.json" "$@" <<'PYEOF'
import json, sys
path, failures = sys.argv[1], sys.argv[2:]
data = json.load(open(path))
data["status"] = "invalid" if failures else "complete"
data["failures"] = failures
json.dump(data, open(path, "w"), indent=2)
PYEOF
  echo "RUN_DIR=$run"
  LAST_RUN="$run"
  [[ $# -eq 0 ]] || die "run INVALID ($*); partial evidence kept in $run"
}

# R2_KAFKA_TIMESTAMP_CONTRACT, broker part: historical CreateTime timestamps survive the
# benchmark Redpanda unchanged. Own probe namespace; no Flink job involved.
cmd_tsprobe() {
  [[ -f "$EVIDENCE/inputs/$R2_SLICE/SLICE_MANIFEST.json" ]] || die "no prepared slice (canonical.py prepare)"
  local head ns session status=0
  head=$(git -C "$ROOT" rev-parse HEAD)
  session=$(current_session)
  [[ "$(image_revision ewallet-flink-bench:local)" == "$head" ]] || die "STOP: image revision is not HEAD $head (run up)"
  ns="bench-r2-tsprobe-$(date -u +%Y%m%dt%H%M%Sz)"
  mkdir -p "$EVIDENCE/$ns" "$GATES"
  "${COMPOSE[@]}" run --rm -T generator --mode canonical --workload "/evidence/inputs/$R2_SLICE/performance-p1" \
    --namespace "$ns" --out "/evidence/$ns" --timestamp-probe || status=$?
  python3 - "$EVIDENCE/$ns/timestamp_probe.json" "$GATES/R2_KAFKA_TIMESTAMP_CONTRACT.json" "$head" "$ns" "$session" <<'PYEOF' || true
import json, sys
try:
    probe = json.load(open(sys.argv[1]))
except (OSError, ValueError):
    probe = {"passed": False, "verdict": "R2_KAFKA_TIMESTAMP_CONTRACT_FAILED", "reason": "no probe result"}
json.dump({**probe, "gate": "R2_KAFKA_TIMESTAMP_CONTRACT", "git_sha": sys.argv[3], "probe_namespace": sys.argv[4],
           "stack_session": sys.argv[5]},
          open(sys.argv[2], "w"), indent=2, sort_keys=True)
PYEOF
  [[ "$status" -eq 0 ]] || die "R2_KAFKA_TIMESTAMP_CONTRACT_FAILED: see $EVIDENCE/$ns/timestamp_probe.json; no C1/P1/P2, no LogAppendTime fallback"
  require_gate R2_KAFKA_TIMESTAMP_CONTRACT
  echo "R2_KAFKA_TIMESTAMP_CONTRACT (broker part) PASS: $GATES/R2_KAFKA_TIMESTAMP_CONTRACT.json"
}

# P1_B_PRE_DRAIN_WATERMARK_GATE: physical feature-state watermark advances in May-2026 event
# time before the drain starts (compare.run_pre_drain_gate). Required before C1, P1-O, P2.
cmd_gate_p1b() {
  local run
  run="$(cd "${1:?P1-B run dir}" && pwd)"
  [[ "$run" == "$EVIDENCE"/bench-r2-performance-p1-baseline-* ]] || die "not a P1-B run dir: $run"
  local session run_session
  session=$(current_session)
  run_session=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("stack_session") or "")' "$run/run.json" 2>/dev/null || true)
  [[ "$run_session" == "$session" ]] \
    || die "WATERMARK_PRE_DRAIN_GATE_FAILED: P1-B run is from stack session '${run_session}', not the current '$session'; rerun P1-B"
  mkdir -p "$GATES"
  "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.compare \
    --pre-drain-gate "/evidence/${run#"$EVIDENCE"/}" --out /evidence/gates/P1_B_PRE_DRAIN_WATERMARK_GATE.json \
    || die "WATERMARK_PRE_DRAIN_GATE_FAILED: see $GATES/P1_B_PRE_DRAIN_WATERMARK_GATE.json; STOP before C1/P2"
  require_gate P1_B_PRE_DRAIN_WATERMARK_GATE
  echo "P1_B_PRE_DRAIN_WATERMARK_GATE PASS: $GATES/P1_B_PRE_DRAIN_WATERMARK_GATE.json"
}

cmd_compare() {
  local extra=()
  if [[ "${1:-}" == --report-parity-mismatch ]]; then extra=(--report-parity-mismatch); shift; fi
  [[ $# -eq 2 ]] || die "usage: compare [--report-parity-mismatch] <baseline_run_dir> <optimized_run_dir>"
  local b o
  b="$(cd "$1" && pwd)"; o="$(cd "$2" && pwd)"
  [[ "$b" == "$EVIDENCE"/* && "$o" == "$EVIDENCE"/* ]] || die "run dirs must be under $EVIDENCE"
  "${COMPOSE[@]}" run --rm -T sink-reader data_platform.streaming.benchmark.compare \
    --baseline "/evidence/${b#"$EVIDENCE"/}" --optimized "/evidence/${o#"$EVIDENCE"/}" "${extra[@]}" \
    --out "/evidence/compare-$(basename "$b")-vs-$(basename "$o").md"
}

case "${1:-}" in
  prereq) cmd_prereq ;;
  up) cmd_up ;;
  down) cmd_down ;;
  tsprobe) cmd_tsprobe ;;
  gate-p1b) cmd_gate_p1b "${2:-}" ;;
  functional) run_benchmark "${2:?profile}" functional ;;
  perf)
    case "${3:-}" in 100|500|1000|2000) ;; *) die "rate must be one of 100 500 1000 2000" ;; esac
    run_benchmark "${2:?profile}" performance "$3" "${4:-120}" ;;
  canonical)
    profile="${2:?profile}"
    slice_dir="$EVIDENCE/inputs/$R2_SLICE"
    [[ -f "$slice_dir/SLICE_MANIFEST.json" ]] || die "no prepared slice at $slice_dir (canonical.py prepare)"
    case "${3:-}" in
      correctness-small) workload=correctness-small; mode=canonical-correctness ;;
      correctness) die "the 125,681-record C1 is retired (R2 simplification); use correctness-small" ;;
      p1) workload=performance-p1; mode=canonical-performance ;;
      p2) workload=performance-p2; mode=canonical-performance ;;
      *) die "workload must be correctness-small|p1|p2" ;;
    esac
    read -r rate duration < <(python3 -c 'import json,sys; m=json.load(open(sys.argv[1])); r=m["default_rate_eps"]; print(r, int(m["emitted_records"]/r)+30)' "$slice_dir/$workload/manifest.json")
    (( duration <= 3600 )) || die "planned replay longer than one hour"
    require_gate R2_KAFKA_TIMESTAMP_CONTRACT
    p1b=0; [[ "$profile" == baseline && "$workload" == performance-p1 ]] && p1b=1
    [[ "$p1b" -eq 1 ]] || require_gate P1_B_PRE_DRAIN_WATERMARK_GATE
    run_benchmark "$profile" "$mode" "$rate" "$duration" "$workload"
    if [[ "$p1b" -eq 1 ]]; then cmd_gate_p1b "$LAST_RUN"; fi
    ;;
  compare) shift; cmd_compare "$@" ;;
  *) sed -n '2,15p' "$0"; exit 1 ;;
esac
