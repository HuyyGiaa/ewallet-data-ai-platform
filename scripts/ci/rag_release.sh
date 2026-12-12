#!/usr/bin/env bash
# RAG-V2 automated release (Jenkinsfile.rag): MCP (llm-agent-mcp Helm release) + the RAG DAG release on the
# shared Airflow (Deployment ewallet-airflow/airflow) + RAG ingestion, with ordered, verified compensations.
#
#   scripts/ci/rag_release.sh identity <kubeconfig-out>     mint a 1 h token for ewallet-ci/ewallet-cicd-rag-release
#   scripts/ci/rag_release.sh release --mcp-image REF --rag-image REF --airflow-image REF --git-sha SHA
#                                     --evidence-dir DIR [--ingest-corpus gs://...] [--min-recall 1.0]
#
# release:
#   0. record previous Helm revision/MCP image, Airflow image/release SHA, and (smoke) the active index revision
#   1. DAG validation Job: the new Airflow image parses the DAG (7 tasks, tag release:<sha12>, no import errors)
#   2. MCP: helm upgrade + rollout + digest readback + smoke                   (fail: helm rollback)
#   3. Airflow: no RAG run in flight -> new image -> Airflow API reports release:<sha12>
#   4. (--ingest-corpus) trigger rag_fraud_policy_ingestion, wait for a terminal state, read build/activate
#   5. MCP smoke expects the run's revision (a no-op run: ALREADY_ACTIVE on the same revision)
#   Any failure after a change undoes, in order: index (rollback Job to the recorded revision, only if it
#   moved) -> Airflow image -> Helm, each verified. Never deletes a candidate or data. Not atomic.
# Exit 0 = RELEASE_VERIFIED; 1 = FAILED_ROLLED_BACK (or failed before any change); 2 = ROLLBACK_UNVERIFIED.
# Uses KUBECONFIG as given (the restricted identity in Jenkins); never prints a credential.
set -euo pipefail
shopt -s inherit_errexit

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RELEASE=llm-agent-mcp
MCP_NS=ewallet-mcp
RAG_NS=ewallet-rag
AIRFLOW_NS=ewallet-airflow
SA=ewallet-cicd-rag-release
DIGEST_RE='^[^@[:space:]]+@sha256:[0-9a-f]{64}$'
die() { echo "RAG_RELEASE FAIL: $*" >&2; exit 2; }
log() { echo "RAG_RELEASE $*"; }

identity() {
  local out="${1:?kubeconfig path}" token server ca
  token=$(kubectl -n ewallet-ci create token "${SA}" --duration=1h)
  server="https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT}"
  ca=/var/run/secrets/kubernetes.io/serviceaccount/ca.crt
  umask 077
  KUBECONFIG="${out}" kubectl config set-cluster in-cluster --server="${server}" --certificate-authority="${ca}" --embed-certs >/dev/null
  KUBECONFIG="${out}" kubectl config set-credentials "${SA}" --token="${token}" >/dev/null
  KUBECONFIG="${out}" kubectl config set-context "${SA}" --cluster=in-cluster --user="${SA}" >/dev/null
  KUBECONFIG="${out}" kubectl config use-context "${SA}" >/dev/null
  [[ "$(KUBECONFIG="${out}" kubectl auth whoami -o jsonpath='{.status.userInfo.username}')" == "system:serviceaccount:ewallet-ci:${SA}" ]] \
    || die "kubeconfig does not authenticate as ${SA}"
  log "identity system:serviceaccount:ewallet-ci:${SA}"
}

deployed_image() {
  kubectl -n "${MCP_NS}" get deployment feature-rag-mcp -o jsonpath='{.spec.template.spec.containers[0].image}'
}

verify() {   # <expected mcp image> <rag image> <evidence file prefix>
  local image="$1" rag_image="$2" prefix="$3"
  # Helm keeps the live replica count; a Deployment scaled to 0 (cloud-lab sleep) cannot be verified.
  [[ "$(kubectl -n "${MCP_NS}" get deployment feature-rag-mcp -o jsonpath='{.spec.replicas}')" -ge 1 ]] \
    || { log "feature-rag-mcp has 0 replicas; scale it to 1 before releasing"; return 1; }
  kubectl -n "${MCP_NS}" rollout status deployment/feature-rag-mcp --timeout=600s
  [[ "$(deployed_image)" == "${image}" ]] || { log "deployed image differs from ${image}"; return 1; }
  # every live pod is ready and runs the expected digest (readiness includes the active-revision check)
  kubectl -n "${MCP_NS}" get pods -l app.kubernetes.io/name=feature-rag-mcp -o json > "${prefix}-pods.json"
  python3 - "${prefix}-pods.json" "${image#*@}" <<'EOF' || { log "running pods do not all report ${image#*@}"; return 1; }
import json, sys
pods = [p for p in json.load(open(sys.argv[1]))["items"] if not p["metadata"].get("deletionTimestamp")]
ok = [all(c.get("ready") and c.get("imageID", "").endswith(sys.argv[2]) for c in p["status"].get("containerStatuses", []))
      and p["status"].get("containerStatuses") for p in pods]
print(f"pods={len(pods)} ready_on_digest={sum(map(bool, ok))}")
sys.exit(0 if pods and all(ok) else 1)
EOF
  RAG_KUBE_CONTEXT="$(kubectl config current-context)" RAG_STATE_DIR="$(dirname "${prefix}")" \
    "${ROOT}/scripts/llm_agent/rag_v2_gke.sh" smoke "${rag_image}" > "${prefix}-smoke.txt" 2>&1 \
    || { cat "${prefix}-smoke.txt"; return 1; }
  cat "${prefix}-smoke.txt"
}

smoke() {   # <rag image> <evidence prefix> [--expect-revision ID]; prints the summary line
  local image="$1" prefix="$2"; shift 2
  RAG_KUBE_CONTEXT="$(kubectl config current-context)" RAG_STATE_DIR="${prefix%/*}" \
    "${ROOT}/scripts/llm_agent/rag_v2_gke.sh" smoke "${image}" "$@" > "${prefix}-smoke.txt" 2>&1
}

summary_field() { sed -n 's/^RAG_SMOKE_SUMMARY //p' "$1" | python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$2"; }

job() {   # <namespace> <name> <image> <evidence file> -- <args...>: run to completion, keep its log
  local ns="$1" name="$2-$(date +%s)" image="$3" out="$4"; shift 5
  local labels='{app.kubernetes.io/name: rag-release}' env='[]' user=10001
  if [[ "${ns}" == "${RAG_NS}" ]]; then   # pgvector egress + writer DSN (index rollback)
    labels='{app.kubernetes.io/name: rag-release, ewallet.io/rag-client: "true"}'
    env='[{name: EWALLET_RAG_PG_DSN, valueFrom: {secretKeyRef: {name: rag-pgvector-writer, key: dsn}}}]'
  else user=50000; fi
  kubectl -n "${ns}" apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: ${name}, namespace: ${ns}, labels: {app.kubernetes.io/name: rag-release}}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 3600
  activeDeadlineSeconds: 600
  template:
    metadata: {labels: ${labels}}
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: ${user}, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: main
          image: ${image}
          command: $(python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@")
          env: ${env}
          resources: {requests: {cpu: 200m, memory: 512Mi}, limits: {cpu: "1", memory: 1536Mi}}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
EOF
  local end=$((SECONDS + 600))   # stop at Complete or Failed, whichever comes first
  until [[ -n "$(kubectl -n "${ns}" get job "${name}" -o jsonpath='{.status.succeeded}{.status.failed}')" ]] || (( SECONDS > end )); do sleep 5; done
  kubectl -n "${ns}" logs "job/${name}" > "${out}" 2>&1 || true
  [[ "$(kubectl -n "${ns}" get job "${name}" -o jsonpath='{.status.succeeded}')" == 1 ]]
}

airflow_image() { kubectl -n "${AIRFLOW_NS}" get deployment airflow -o jsonpath='{.spec.template.spec.containers[0].image}'; }
airflow_sha() { kubectl -n "${AIRFLOW_NS}" get deployment airflow -o jsonpath='{.metadata.annotations.ewallet\.io/release-sha}'; }

airflow_api() { AIRFLOW_PASSWORD="${AIRFLOW_PASSWORD}" python3 -m scripts.ci.airflow_api "$@"; }

airflow_idle() {   # no RAG DAG run in flight (code is never switched under a running ingestion)
  local deadline=$((SECONDS + 1800)) n
  while (( SECONDS < deadline )); do
    n=$(cd "${ROOT}" && airflow_api active-runs 2>/dev/null) || n=unknown
    [[ "${n}" == 0 ]] && return 0
    log "waiting for ${n} RAG DAG run(s) to finish"; sleep 30
  done
  return 1
}

airflow_deploy() {   # <image> <release sha>: switch the whole pod (DAG + modules) at once, then read back
  local image="$1" sha="$2"
  kubectl -n "${AIRFLOW_NS}" patch deployment airflow --type=json -p "$(python3 - "${image}" "${sha}" <<'EOF'
import json, sys
image, sha = sys.argv[1:]
ops = [{"op": "replace", "path": "/metadata/annotations/ewallet.io~1release-sha", "value": sha},
       *({"op": "replace", "path": f"/spec/template/spec/initContainers/{i}/image", "value": image} for i in range(2)),
       *({"op": "replace", "path": f"/spec/template/spec/containers/{i}/image", "value": image} for i in range(3))]
print(json.dumps(ops))
EOF
)" >/dev/null
  kubectl -n "${AIRFLOW_NS}" rollout status deployment/airflow --timeout=600s || return 1
  [[ "${sha}" =~ ^[0-9a-f]{40}$ ]] || return 0   # bootstrap release: no DAG to read back
  (cd "${ROOT}" && airflow_api release --sha "${sha}" --timeout 300)
}

restore() {   # <evidence> <index target or ""> <airflow image or ""> <airflow sha> <helm revision or "">
  local evidence="$1" index="$2" af_image="$3" af_sha="$4" helm_rev="$5" rag_image="${RAG_IMAGE}"
  mkdir -p "${evidence}/restore"
  if [[ -n "${index}" ]]; then
    log "restoring active index revision ${index}"
    job "${RAG_NS}" rag-index-rollback "${rag_image}" "${evidence}/restore/index-rollback.log" -- \
      python -m ops.llm_agent.rag_ingest rollback --to "${index}" || return 1
    smoke "${rag_image}" "${evidence}/restore/index" --expect-revision "${index}" || return 1
  fi
  if [[ -n "${af_image}" ]]; then
    log "restoring Airflow release ${af_sha}"
    airflow_idle && airflow_deploy "${af_image}" "${af_sha}" > "${evidence}/restore/airflow.txt" 2>&1 || return 1
  fi
  if [[ -n "${helm_rev}" ]]; then
    log "restoring ${RELEASE} revision ${helm_rev}"
    helm rollback "${RELEASE}" "${helm_rev}" -n "${MCP_NS}" --history-max 0 --wait --timeout 10m \
      > "${evidence}/restore/helm-rollback.txt" 2>&1 || return 1
    verify "${PREV_MCP_IMAGE}" "${rag_image}" "${evidence}/restore/mcp" || return 1
  fi
}

fail() {   # <reason> <restore args...>: compensate in order, then exit 1, or 2 if unverified
  log "FAILED: $1"; shift
  restore "$@" || die "ROLLBACK_UNVERIFIED"
  log "FAILED_ROLLED_BACK"
  exit 1
}

release() {
  local mcp_image="" airflow_image_ref="" sha="" evidence="" corpus="" min_recall="1.0"
  RAG_IMAGE=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --mcp-image) mcp_image="$2"; shift 2 ;;
      --rag-image) RAG_IMAGE="$2"; shift 2 ;;
      --airflow-image) airflow_image_ref="$2"; shift 2 ;;
      --git-sha) sha="$2"; shift 2 ;;
      --evidence-dir) evidence="$2"; shift 2 ;;
      --ingest-corpus) corpus="$2"; shift 2 ;;
      --min-recall) min_recall="$2"; shift 2 ;;
      *) die "unknown argument $1" ;;
    esac
  done
  for ref in "${mcp_image}" "${RAG_IMAGE}" "${airflow_image_ref}"; do
    [[ "${ref}" =~ ${DIGEST_RE} ]] || die "images must be pinned by digest"
  done
  [[ "${sha}" =~ ^[0-9a-f]{40}$ && -n "${evidence}" ]] || die "--git-sha and --evidence-dir are required"
  mkdir -p "${evidence}"
  AIRFLOW_PASSWORD=$(kubectl -n "${AIRFLOW_NS}" get secret airflow-users -o jsonpath='{.data.jenkins-password}' | base64 -d)
  [[ -n "${AIRFLOW_PASSWORD}" ]] || die "no Airflow release credential"

  # 0. previous state
  local prev_helm prev_af_image prev_af_sha prev_active
  prev_helm=$(helm -n "${MCP_NS}" history "${RELEASE}" --max 1 -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[-1]["revision"])')
  PREV_MCP_IMAGE=$(deployed_image)
  prev_af_image=$(airflow_image); prev_af_sha=$(airflow_sha)
  smoke "${RAG_IMAGE}" "${evidence}/before" || { cat "${evidence}/before-smoke.txt"; log "FAILED: pre-release smoke (nothing changed)"; exit 1; }
  prev_active=$(summary_field "${evidence}/before-smoke.txt" active_revision)
  printf 'previous_helm_revision=%s\nprevious_mcp_image=%s\nprevious_airflow_image=%s\nprevious_airflow_release=%s\nprevious_active_revision=%s\nnew_mcp_image=%s\nnew_airflow_image=%s\ngit_sha=%s\ningest_corpus=%s\n' \
    "${prev_helm}" "${PREV_MCP_IMAGE}" "${prev_af_image}" "${prev_af_sha}" "${prev_active}" "${mcp_image}" \
    "${airflow_image_ref}" "${sha}" "${corpus:-none}" > "${evidence}/release.env"
  log "previous: helm ${prev_helm}, airflow ${prev_af_sha}, active index ${prev_active}"

  # 1. DAG validation with the exact image, before anything changes
  job "${AIRFLOW_NS}" rag-dag-validate "${airflow_image_ref}" "${evidence}/dag-validation.txt" -- python -c '
import json, os, sys
try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:
    from airflow.models.dagbag import DagBag
bag = DagBag(dag_folder=os.environ["AIRFLOW__CORE__DAGS_FOLDER"])
dag = bag.dags.get("rag_fraud_policy_ingestion")
result = {"import_errors": {k: str(v)[:300] for k, v in bag.import_errors.items()},
          "tasks": [t.task_id for t in dag.tasks] if dag else [], "tags": sorted(dag.tags) if dag else []}
print("DAG_VALIDATION " + json.dumps(result))
want = "release:" + os.environ["EWALLET_RELEASE_SHA"][:12]
sys.exit(0 if dag and not bag.import_errors and len(result["tasks"]) == 7 and want in result["tags"] else 1)' \
    || { cat "${evidence}/dag-validation.txt"; log "FAILED: DAG validation (nothing changed)"; exit 1; }
  grep '^DAG_VALIDATION' "${evidence}/dag-validation.txt"
  grep -q "release:${sha:0:12}" "${evidence}/dag-validation.txt" || { log "FAILED: image is not release ${sha:0:12}"; exit 1; }

  # 2. MCP
  local status=0
  helm upgrade "${RELEASE}" "${ROOT}/infra/helm/llm-agent-platform" -n "${MCP_NS}" --reuse-values \
    -f "${ROOT}/infra/helm/llm-agent-platform/rag-v2/mcp.yaml" \
    --set "mcpServices.image=${mcp_image}" --set "mcpServices.identity.imageDigest=${mcp_image#*@}" \
    --set "mcpServices.identity.gitSha=${sha}" --history-max 0 --timeout 10m > "${evidence}/helm-upgrade.txt" 2>&1 || status=$?
  cat "${evidence}/helm-upgrade.txt"
  [[ ${status} -eq 0 ]] && verify "${mcp_image}" "${RAG_IMAGE}" "${evidence}/mcp" \
    || fail "MCP release" "${evidence}" "" "" "" "${prev_helm}"
  log "MCP_VERIFIED image ${mcp_image##*@}"

  # 3. Airflow DAG release
  airflow_idle || fail "a RAG DAG run is still in flight" "${evidence}" "" "" "" "${prev_helm}"
  airflow_deploy "${airflow_image_ref}" "${sha}" > "${evidence}/airflow-deploy.txt" 2>&1 \
    || { cat "${evidence}/airflow-deploy.txt"; fail "Airflow DAG release" "${evidence}" "" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"; }
  grep '^AIRFLOW_RELEASE' "${evidence}/airflow-deploy.txt"
  log "AIRFLOW_VERIFIED release ${sha:0:12} ($(kubectl -n "${AIRFLOW_NS}" get deployment airflow -o jsonpath='{.metadata.generation}'))"

  # 4-5. ingestion and the served revision
  if [[ -n "${corpus}" ]]; then
    local run_id="rag-release-${sha:0:12}-$(date -u +%Y%m%dt%H%M%S)" expected
    (cd "${ROOT}" && airflow_api trigger --run-id "${run_id}" \
       --conf "{\"source_location\": \"${corpus}\", \"min_recall\": \"${min_recall}\", \"datahub_mode\": \"publish\"}") \
      || fail "trigger" "${evidence}" "" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
    if ! (cd "${ROOT}" && airflow_api wait --run-id "${run_id}" --evidence-dir "${evidence}/dag-run" --timeout 2700); then
      # nothing was activated unless activate_revision succeeded; prove the index did not move
      smoke "${RAG_IMAGE}" "${evidence}/after-failed-run" --expect-revision "${prev_active}" \
        && log "active index unchanged: ${prev_active}" \
        || fail "DAG run failed and the index moved" "${evidence}" "${prev_active}" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
      fail "DAG run ${run_id} did not succeed" "${evidence}" "" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
    fi
    expected=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["revision_id"] or "")' "${evidence}/dag-run/dag-run.json")
    [[ "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["datahub"])' "${evidence}/dag-run/dag-run.json")" == PUBLISHED_AND_READ_BACK ]] \
      || fail "DataHub lineage was not published and read back" "${evidence}" "" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
    [[ -n "${expected}" ]] || fail "no revision in the DAG run" "${evidence}" "" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
    if ! smoke "${RAG_IMAGE}" "${evidence}/after" --expect-revision "${expected}"; then
      cat "${evidence}/after-smoke.txt"
      local index=""; [[ "${expected}" != "${prev_active}" ]] && index="${prev_active}"
      fail "MCP smoke on ${expected}" "${evidence}" "${index}" "${prev_af_image}" "${prev_af_sha}" "${prev_helm}"
    fi
    cat "${evidence}/after-smoke.txt" | cut -c1-400
    log "INGESTION_VERIFIED run ${run_id} revision ${expected} ($(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["activation"])' "${evidence}/dag-run/dag-run.json"))"
  else
    log "INGESTION_SKIPPED (no RAG pipeline change in this release)"
  fi
  log "RELEASE_VERIFIED helm $(helm -n "${MCP_NS}" history "${RELEASE}" --max 1 -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[-1]["revision"])') airflow ${sha:0:12}"
}

case "${1:-}" in
  identity) shift; identity "$@" ;;
  release) shift; release "$@" ;;
  *) sed -n 2,13p "$0"; exit 2 ;;
esac
