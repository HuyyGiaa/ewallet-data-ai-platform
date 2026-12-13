#!/usr/bin/env bash
# Streaming feature jobs release for Jenkinsfile.streaming (rubric row 36), in namespace ml-platform.
#
#   scripts/ci/streaming_release.sh identity <kubeconfig-out>    1 h token for ewallet-ci/ewallet-cicd-streaming-release
#   scripts/ci/streaming_release.sh release --flink-image REF --writer-image REF --git-sha SHA --evidence-dir DIR
#   scripts/ci/streaming_release.sh stop  --label NAME          [operator, before GKE sleeps] both jobs stopped
#                                                                with savepoints; prints the resume command
#   scripts/ci/streaming_release.sh resume FEATURES_SP CDC_SP   [operator, after GKE wakes] both jobs submitted
#                                                                from those savepoints and verified
#
# Order, each step only when its image changed:
#   1. Feature Writer (Kafka -> Delta offline store + Redis online store): set image, rollout, then it must
#      be the one member of its consumer group again. Failure: previous image back.
#   2. Flink session cluster (feature-state job -> online topic, CDC landing job -> Delta bronze): stop both
#      jobs with a savepoint (never drain), set the JobManager and TaskManager image, submit both jobs
#      from exactly those savepoints, then each must be RUNNING, restored from its savepoint, with a
#      completed checkpoint. Failure after the stop: new jobs cancelled, previous image back, the same
#      savepoints resubmitted (Flink state is never lost or reset).
# The JobManager REST port admits no network peer, so Flink is driven from inside the JobManager Pod
# (scripts/ci/streaming_probe.py on stdin, the flink CLI for submit).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NS=ml-platform
SA=ewallet-cicd-streaming-release
JM=streaming-flink-jobmanager-0
BOOTSTRAP=streaming-redpanda-0.streaming-redpanda.ml-platform.svc.cluster.local:29092
WRITER_GROUP=ewallet-feature-writer-v1
DIGEST_RE='^[^@[:space:]]+@sha256:[0-9a-f]{64}$'
die() { echo "STREAMING_RELEASE FAIL: $*" >&2; exit 2; }
log() { echo "STREAMING_RELEASE $*"; }

# The two jobs, in stop/submit order: key, pipeline name, flink run arguments ({savepoint} {checkpoints}).
JOBS=(features cdc-landing)
declare -A NAME=([features]=ewallet-feature-state [cdc-landing]=ewallet-cdc-landing)
declare -A SUBMIT=(
  [features]="-D pipeline.name=ewallet-feature-state -py /opt/ewallet/data_platform/streaming/flink/job.py --mode NORMAL_STREAMING --profile-config /opt/ewallet/configs/streaming/flink-optimized-shared.yaml --bootstrap-servers ${BOOTSTRAP} --checkpoint-storage {checkpoints}/features --savepoint-path {savepoint} --cdc-barrier-lsn 26658704"
  [cdc-landing]="-s {savepoint} -py /opt/ewallet/data_platform/streaming/flink/cdc_landing_job.py --bootstrap-servers ${BOOTSTRAP} --landing-path gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/bronze/transactions_cdc --starting-offsets earliest-offset --checkpoint-storage {checkpoints}/cdc-landing"
)

source "${ROOT}/scripts/ci/identity.sh"

k() { kubectl -n "${NS}" "$@"; }
image_of() { k get "$1" -o jsonpath="{.spec.template.spec.containers[?(@.name=='$2')].image}"; }
probe() {   # <command> [json] -> one JSON object (fails on an error object)
  local out
  out=$(k exec -i "${JM}" -c jobmanager -- /opt/venv/bin/python - "$1" "${2:-{\}}" < "${ROOT}/scripts/ci/streaming_probe.py" | tail -n 1)
  python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(1 if "error" in d else 0)' "${out}" \
    || { echo "probe $1: ${out}" >&2; return 1; }
  echo "${out}"
}
field() { python3 -c "import json,sys; d=json.loads(sys.argv[1]); print($2)" "$1"; }
running_job() {   # <overview json> <pipeline name> -> job id of the one RUNNING job with that name
  field "$1" "' '.join(j['id'] for j in d['jobs'] if j['state']=='RUNNING' and j['name']=='$2')"
}

writer_release() {   # <image>
  local previous; previous=$(image_of deployment/feature-writer feature-writer)
  [[ "${previous}" == "$1" ]] && { log "WRITER_ALREADY_CURRENT ${1##*@}"; return 0; }
  log "writer ${previous##*@} -> ${1##*@}"
  k set image deployment/feature-writer "feature-writer=$1" >/dev/null
  if k rollout status deployment/feature-writer --timeout=600s && writer_consuming; then
    log "WRITER_VERIFIED ${1##*@}"; return 0
  fi
  log "writer failed: restoring ${previous##*@}"
  k set image deployment/feature-writer "feature-writer=${previous}" >/dev/null
  k rollout status deployment/feature-writer --timeout=600s || true
  die "Feature Writer release failed (previous image restored)"
}

writer_consuming() {   # the writer is the one member of its group again (it consumes the online topic)
  local deadline=$((SECONDS + 180)) out
  while (( SECONDS < deadline )); do
    out=$(probe kafka "{\"bootstrap\": \"${BOOTSTRAP}\", \"topics\": [\"ewallet.features.online.v1\"], \"groups\": [\"${WRITER_GROUP}\"]}") || true
    [[ -n "${out}" && "$(field "${out}" "len(d['members']['${WRITER_GROUP}'])")" == 1 ]] && return 0
    sleep 10
  done
  return 1
}

flink_set_image() {   # <image>
  k set image statefulset/streaming-flink-jobmanager "jobmanager=$1" >/dev/null
  k set image deployment/streaming-flink-taskmanager "taskmanager=$1" >/dev/null
  k rollout status statefulset/streaming-flink-jobmanager --timeout=600s
  k rollout status deployment/streaming-flink-taskmanager --timeout=600s
  local deadline=$((SECONDS + 300)) slots
  until slots=$(probe overview 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["slots_total"] or 0)') \
        && (( slots >= 4 )); do
    (( SECONDS < deadline )) || return 1
    sleep 10
  done
}

submit() {   # <key> <savepoint> <checkpoints dir> -> new job id
  local args=${SUBMIT[$1]//\{savepoint\}/$2}; args=${args//\{checkpoints\}/$3}
  # shellcheck disable=SC2086  # the argument list is word-split on purpose (no value contains a space)
  k exec "${JM}" -c jobmanager -- env "JVM_ARGS=-Xmx256m -XX:MaxMetaspaceSize=192m" /opt/flink/bin/flink run -d ${args} 2>&1 \
    | tee -a "${EVIDENCE}/submit-$1.txt" | grep -oE 'JobID [0-9a-f]{32}' | tail -n 1 | cut -d' ' -f2
}

jobs_healthy() {   # <key=jobid>...: RUNNING, restored from this release's savepoint, one completed checkpoint
  local deadline=$((SECONDS + 300)) out ok pair
  while (( SECONDS < deadline )); do
    out=$(probe overview) || { sleep 10; continue; }
    ok=1
    for pair in "$@"; do
      field "${out}" "next((j for j in d['jobs'] if j['id']=='${pair#*=}' and j['state']=='RUNNING'
        and (j['checkpoints']['completed'] or 0) >= 1 and j['checkpoints']['restored']['path']=='${SAVEPOINT[${pair%%=*}]}'), None) is not None" \
        | grep -qx True || ok=0
    done
    (( ok )) && { echo "${out}" > "${EVIDENCE}/flink-after.json"; return 0; }
    sleep 10
  done
  return 1
}

flink_release() {   # <image>
  local previous; previous=$(image_of statefulset/streaming-flink-jobmanager jobmanager)
  [[ "${previous}" == "$1" ]] && { log "FLINK_ALREADY_CURRENT ${1##*@}"; return 0; }
  [[ "$(image_of deployment/streaming-flink-taskmanager taskmanager)" == "${previous}" ]] \
    || die "JobManager and TaskManager run different images; fix that first (nothing changed)"
  local before key id
  before=$(probe overview) || die "Flink overview failed (nothing changed)"
  echo "${before}" > "${EVIDENCE}/flink-before.json"
  declare -gA SAVEPOINT=() NEW=()
  local -A OLD=()
  for key in "${JOBS[@]}"; do
    id=$(running_job "${before}" "${NAME[$key]}")
    [[ "${id}" =~ ^[0-9a-f]{32}$ ]] || die "expected exactly one RUNNING job ${NAME[$key]}, found '${id}' (nothing changed)"
    OLD[$key]=${id}
  done
  local root checkpoints
  root=$(field "${before}" "d['savepoints_dir']"); checkpoints=$(field "${before}" "d['checkpoints_dir']")
  [[ "${root}" == gs://* && "${checkpoints}" == gs://* ]] || die "savepoint/checkpoint dirs are not on GCS (nothing changed)"

  # 1. stop with savepoints; a failed second stop resumes the first job from its savepoint
  for key in "${JOBS[@]}"; do
    local result
    result=$(probe stop "{\"job\": \"${OLD[$key]}\", \"directory\": \"${root}/release-${SHA:0:12}/${key}\", \"timeout\": 600}") || result='{}'
    if [[ "$(field "${result}" "d.get('status')")" != COMPLETED ]]; then
      for done_key in "${!SAVEPOINT[@]}"; do submit "${done_key}" "${SAVEPOINT[$done_key]}" "${checkpoints}" >/dev/null || true; done
      die "stop with savepoint of ${NAME[$key]} failed: ${result} (stopped jobs resumed on the previous image)"
    fi
    SAVEPOINT[$key]=$(field "${result}" "d['location']")
    log "stopped ${NAME[$key]} savepoint ${SAVEPOINT[$key]}"
  done

  # 2. new image, 3. submit from those savepoints, 4. verify
  local status=0 pairs=()
  if flink_set_image "$1"; then
    for key in "${JOBS[@]}"; do
      NEW[$key]=$(submit "${key}" "${SAVEPOINT[$key]}" "${checkpoints}") || true
      [[ "${NEW[$key]}" =~ ^[0-9a-f]{32}$ ]] || { status=1; break; }
      pairs+=("${key}=${NEW[$key]}")
    done
    (( status == 0 )) && jobs_healthy "${pairs[@]}" || status=1
  else
    status=1
  fi
  if (( status == 0 )); then log "FLINK_VERIFIED ${1##*@} jobs ${pairs[*]}"; return 0; fi

  # rollback: cancel what the new image started, previous image, same savepoints
  log "Flink release failed: rolling back to ${previous##*@} from the release savepoints"
  for key in "${!NEW[@]}"; do [[ -n "${NEW[$key]}" ]] && probe cancel "{\"job\": \"${NEW[$key]}\", \"timeout\": 120}" >/dev/null || true; done
  flink_set_image "${previous}" || die "ROLLBACK_FAILED: previous image did not come back; savepoints ${SAVEPOINT[*]}"
  pairs=()
  for key in "${JOBS[@]}"; do
    NEW[$key]=$(submit "${key}" "${SAVEPOINT[$key]}" "${checkpoints}") || true
    pairs+=("${key}=${NEW[$key]}")
  done
  jobs_healthy "${pairs[@]}" || die "ROLLBACK_FAILED: jobs not healthy on the previous image; savepoints ${SAVEPOINT[*]}"
  die "Flink release failed; ROLLED_BACK to ${previous##*@} from the release savepoints"
}

release() {
  local flink="" writer=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --flink-image) flink="$2"; shift 2 ;;
      --writer-image) writer="$2"; shift 2 ;;
      --git-sha) SHA="$2"; shift 2 ;;
      --evidence-dir) EVIDENCE="$2"; shift 2 ;;
      *) die "unknown argument $1" ;;
    esac
  done
  [[ "${flink}" =~ ${DIGEST_RE} && "${writer}" =~ ${DIGEST_RE} ]] || die "images must be pinned by digest"
  [[ "${SHA:-}" =~ ^[0-9a-f]{40}$ && -n "${EVIDENCE:-}" ]] || die "--git-sha and --evidence-dir are required"
  mkdir -p "${EVIDENCE}"
  writer_release "${writer}"
  flink_release "${flink}"
  log "RELEASE_VERIFIED ${SHA:0:12} writer ${writer##*@} flink ${flink##*@}"
}

operator_stop() {   # --label NAME
  [[ "${1:-}" == --label && "${2:-}" =~ ^[a-z0-9-]+$ ]] || die "stop --label <name>"
  local out root key id result sp=()
  out=$(probe overview) || die "Flink overview failed"
  root=$(field "${out}" "d['savepoints_dir']")
  for key in "${JOBS[@]}"; do
    id=$(running_job "${out}" "${NAME[$key]}")
    [[ "${id}" =~ ^[0-9a-f]{32}$ ]] || die "${NAME[$key]} is not running (found '${id}')"
    result=$(probe stop "{\"job\": \"${id}\", \"directory\": \"${root}/$2/${key}\", \"timeout\": 600}") || die "stop ${NAME[$key]} failed"
    [[ "$(field "${result}" "d.get('status')")" == COMPLETED ]] || die "stop ${NAME[$key]}: ${result}"
    sp+=("$(field "${result}" "d['location']")")
  done
  log "STOPPED; resume with: scripts/ci/streaming_release.sh resume ${sp[0]} ${sp[1]}"
}

operator_resume() {   # FEATURES_SP CDC_SP
  [[ "${1:-}" == gs://* && "${2:-}" == gs://* ]] || die "resume <features savepoint> <cdc-landing savepoint>"
  EVIDENCE=$(mktemp -d)
  local out checkpoints pairs=() key id
  out=$(probe overview) || die "Flink overview failed"
  for key in "${JOBS[@]}"; do
    [[ -z "$(running_job "${out}" "${NAME[$key]}")" ]] || die "${NAME[$key]} is already running"
  done
  checkpoints=$(field "${out}" "d['checkpoints_dir']")
  declare -gA SAVEPOINT=([features]="$1" [cdc-landing]="$2")
  for key in "${JOBS[@]}"; do
    id=$(submit "${key}" "${SAVEPOINT[$key]}" "${checkpoints}")
    [[ "${id}" =~ ^[0-9a-f]{32}$ ]] || { cat "${EVIDENCE}/submit-${key}.txt" >&2; die "submit ${NAME[$key]} failed"; }
    pairs+=("${key}=${id}")
  done
  jobs_healthy "${pairs[@]}" || die "jobs not healthy after resume: ${pairs[*]}"
  log "RESUMED ${pairs[*]}"
}

case "${1:-}" in
  stop) shift; operator_stop "$@" ;;
  resume) shift; operator_resume "$@" ;;
  identity) ci_identity "${SA}" "${2:?kubeconfig path}" ;;
  release) shift; release "$@" ;;
  *) sed -n 2,20p "$0"; exit 2 ;;
esac
