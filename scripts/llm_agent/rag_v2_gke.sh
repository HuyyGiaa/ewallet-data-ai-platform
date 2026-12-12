#!/usr/bin/env bash
# RAG-V2 on GKE: PostgreSQL + pgvector, its Secrets, the operator port-forward and the corpus upload.
#
#   scripts/llm_agent/rag_v2_gke.sh apply                 namespace, auth Secret (generated once), pgvector, wait
#   scripts/llm_agent/rag_v2_gke.sh secrets               rag-pgvector-mcp (ewallet-mcp) + rag-pgvector-client
#                                                         (ewallet-rag): read-only rag_mcp DSN, never printed
#   scripts/llm_agent/rag_v2_gke.sh forward start|stop    this script's own port-forward 127.0.0.1:${RAG_PG_LOCAL_PORT}
#   scripts/llm_agent/rag_v2_gke.sh env                   write ${RAG_ENV_FILE} (writer DSN via the forward, 0600)
#   scripts/llm_agent/rag_v2_gke.sh upload <corpus-dir>   copy a corpus to ${RAG_GCS}/corpora/<name>, source_uri -> gs://
#   scripts/llm_agent/rag_v2_gke.sh smoke <image> [--expect-revision ID]
#                                                         Job in ewallet-rag (rag_mcp role): RAG_SMOKE_SUMMARY
#   scripts/llm_agent/rag_v2_gke.sh status                pods, PVC, active revision (read-only role)
#   scripts/llm_agent/rag_v2_gke.sh retain-pv             patch the PVs behind the RAG and Airflow PVCs to Retain
#                                                         (idempotent, API readback; never deletes anything)
#   scripts/llm_agent/rag_v2_gke.sh airflow-iam           one-time: rag-v2/ managed folder + Workload Identity
#                                                         binding for ewallet-airflow/airflow (objectUser)
#   scripts/llm_agent/rag_v2_gke.sh airflow-apply [IMAGE] shared Airflow: namespace, generated Secrets, manifest,
#                                                         rollout, retain-pv (IMAGE default: running or bootstrap)
#   scripts/llm_agent/rag_v2_gke.sh airflow-ui start|stop port-forward 127.0.0.1:${AIRFLOW_LOCAL_PORT} (login: admin)
#   scripts/llm_agent/rag_v2_gke.sh datahub-apply         DataHub (same design as the local quickstart): Secret,
#                                                         MySQL/OpenSearch/Kafka, SystemUpdate Job, GMS/UI/actions
#   scripts/llm_agent/rag_v2_gke.sh datahub-ui start|stop port-forward 127.0.0.1:${DATAHUB_LOCAL_PORT} (login: datahub)
#
# Nothing here deletes the PVC, the database or GCS objects. Passwords live only in Kubernetes Secrets
# and in the 0600 env file outside the checkout.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CTX="${RAG_KUBE_CONTEXT:-gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev}"
NS=ewallet-rag
MCP_NS=ewallet-mcp
SERVICE_DNS="rag-pgvector.${NS}.svc.cluster.local"
RAG_GCS="${RAG_GCS:-gs://ewallet-data-ai-platform-hg26-data/rag-v2}"
RAG_PG_LOCAL_PORT="${RAG_PG_LOCAL_PORT:-15434}"
RAG_ENV_FILE="${RAG_ENV_FILE:-$HOME/.config/ewallet-rag/runtime-v2-gke.env}"
STATE_DIR="${RAG_STATE_DIR:-$HOME/.cache/ewallet-rag-v2}"
AIRFLOW_NS=ewallet-airflow
AIRFLOW_LOCAL_PORT="${AIRFLOW_LOCAL_PORT:-18095}"
DATAHUB_NS=ewallet-datahub
DATAHUB_LOCAL_PORT="${DATAHUB_LOCAL_PORT:-19002}"
# Bootstrap image (no DAG): the official base of the airflow build target; Jenkins replaces it.
AIRFLOW_BOOTSTRAP_IMAGE="apache/airflow:3.3.1-python3.11@sha256:9417c2bba39de23e375f1fe98f284aee1561cedafd521edf1171b26c3b1e46e5"
GCP_PROJECT="${GCP_PROJECT:-ewallet-data-ai-platform-hg26}"
GCP_PROJECT_NUMBER="${GCP_PROJECT_NUMBER:-198818809719}"
kc() { kubectl --context "${CTX}" "$@"; }
die() { echo "FAIL: $*" >&2; exit 1; }
secret_value() { kc -n "${NS}" get secret rag-pgvector-auth -o "jsonpath={.data.$1}" | base64 -d; }
pw() { python3 -c 'import secrets; print(secrets.token_urlsafe(24))'; }

apply() {
  kc apply -f - <<< "$(python3 -c 'import sys,yaml; d=[x for x in yaml.safe_load_all(open(sys.argv[1])) if x["kind"]=="Namespace"]; print(yaml.safe_dump(d[0]))' "${ROOT}/infra/kubernetes/rag-v2/pgvector.yaml")"
  if ! kc -n "${NS}" get secret rag-pgvector-auth >/dev/null 2>&1; then
    kc -n "${NS}" create secret generic rag-pgvector-auth \
      --from-literal=postgres-password="$(pw)" --from-literal=writer-password="$(pw)" \
      --from-literal=mcp-password="$(pw)" >/dev/null
    echo "created Secret ${NS}/rag-pgvector-auth"
  fi
  kc apply -f "${ROOT}/infra/kubernetes/rag-v2/pgvector.yaml"
  kc -n "${NS}" rollout status statefulset/rag-pgvector --timeout=300s
  retain_pv
}

secrets() {
  local dsn
  dsn="postgresql://rag_mcp:$(secret_value mcp-password)@${SERVICE_DNS}:5432/rag"
  local targets=("${MCP_NS}/rag-pgvector-mcp" "${NS}/rag-pgvector-client")
  # Agent staging (llm-agent-staging) reads the same read-only role when its namespace exists.
  kc get namespace ewallet-agents-staging >/dev/null 2>&1 && targets+=("ewallet-agents-staging/rag-pgvector-mcp-staging")
  for target in "${targets[@]}"; do
    kc -n "${target%%/*}" create secret generic "${target##*/}" --from-literal=dsn="${dsn}" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    echo "applied Secret ${target} (key dsn, role rag_mcp)"
  done
  # Writer DSN: the Airflow tasks, and the CD index-rollback Job in ewallet-rag.
  dsn="postgresql://rag_writer:$(secret_value writer-password)@${SERVICE_DNS}:5432/rag"
  for target in "${NS}/rag-pgvector-writer" "${AIRFLOW_NS}/rag-pgvector-writer"; do
    kc get namespace "${target%%/*}" >/dev/null 2>&1 || continue
    kc -n "${target%%/*}" create secret generic "${target##*/}" --from-literal=dsn="${dsn}" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    echo "applied Secret ${target} (key dsn, role rag_writer)"
  done
}

retain_pv() {   # ns/pvc ... : Retain on the bound PV only; the StorageClass and the PVC are untouched
  local item ns pvc pv phase before after
  for item in "${NS}/data-rag-pgvector-0" "${AIRFLOW_NS}/data-airflow-postgres-0" "${AIRFLOW_NS}/airflow-data" \
              "${DATAHUB_NS}/data-datahub-mysql-0" "${DATAHUB_NS}/data-datahub-opensearch-0" "${DATAHUB_NS}/data-datahub-broker-0"; do
    ns="${item%%/*}"; pvc="${item##*/}"
    pv=$(kc -n "${ns}" get pvc "${pvc}" -o jsonpath='{.spec.volumeName}' 2>/dev/null) || { echo "skip ${item} (no PVC)"; continue; }
    phase=$(kc -n "${ns}" get pvc "${pvc}" -o jsonpath='{.status.phase}')
    [[ -n "${pv}" && "${phase}" == Bound ]] || die "${item} is not Bound (phase ${phase})"
    [[ "$(kc get pv "${pv}" -o jsonpath='{.spec.claimRef.namespace}/{.spec.claimRef.name}')" == "${item}" ]] \
      || die "PV ${pv} is not claimed by ${item}"
    before=$(kc get pv "${pv}" -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')
    [[ "${before}" == Retain ]] || kc patch pv "${pv}" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}' >/dev/null
    after=$(kc get pv "${pv}" -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')
    phase=$(kc -n "${ns}" get pvc "${pvc}" -o jsonpath='{.status.phase}')
    echo "PV_RETAIN pvc=${item} pv=${pv} before=${before} after=${after} pvc_phase=${phase}"
    [[ "${after}" == Retain && "${phase}" == Bound ]] || die "Retain readback failed for ${item}"
  done
}

airflow_iam() {
  local folder="${RAG_GCS%/}/" member
  member="principal://iam.googleapis.com/projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/${GCP_PROJECT}.svc.id.goog/subject/ns/${AIRFLOW_NS}/sa/airflow"
  gcloud storage managed-folders describe "${folder}" >/dev/null 2>&1 || gcloud storage managed-folders create "${folder}"
  gcloud storage managed-folders add-iam-policy-binding "${folder}" --member="${member}" \
    --role=roles/storage.objectUser >/dev/null
  echo "granted roles/storage.objectUser on ${folder} to ${AIRFLOW_NS}/airflow (Workload Identity)"
}

airflow_apply() {
  local image="${1:-}" manifest="${ROOT}/infra/kubernetes/airflow/shared-airflow.yaml"
  [[ -n "${image}" ]] || image=$(kc -n "${AIRFLOW_NS}" get deployment airflow \
    -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
  image="${image:-${AIRFLOW_BOOTSTRAP_IMAGE}}"
  # keep the live release record (rag_release.sh restores to it); "bootstrap" only for the first apply
  local sha; sha=$(kc -n "${AIRFLOW_NS}" get deployment airflow -o jsonpath='{.metadata.annotations.ewallet\.io/release-sha}' 2>/dev/null || true)
  kc apply -f - <<< "$(python3 -c 'import sys,yaml; print(yaml.safe_dump(next(d for d in yaml.safe_load_all(open(sys.argv[1])) if d["kind"]=="Namespace")))' "${manifest}")"
  if ! kc -n "${AIRFLOW_NS}" get secret airflow-core >/dev/null 2>&1; then
    local pg; pg="$(pw)"
    kc -n "${AIRFLOW_NS}" create secret generic airflow-core --from-literal=postgres-password="${pg}" \
      --from-literal=sql-alchemy-conn="postgresql+psycopg2://airflow:${pg}@airflow-postgres:5432/airflow" \
      --from-literal=jwt-secret="$(pw)" --from-literal=api-secret-key="$(pw)" \
      --from-literal=fernet-key="$(python3 -c 'import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')" >/dev/null
    echo "created Secret ${AIRFLOW_NS}/airflow-core"
  fi
  if ! kc -n "${AIRFLOW_NS}" get secret airflow-users >/dev/null 2>&1; then
    local admin jenkins; admin="$(pw)"; jenkins="$(pw)"
    kc -n "${AIRFLOW_NS}" create secret generic airflow-users \
      --from-literal=passwords.json="{\"admin\": \"${admin}\", \"jenkins\": \"${jenkins}\"}" \
      --from-literal=jenkins-password="${jenkins}" >/dev/null
    echo "created Secret ${AIRFLOW_NS}/airflow-users"
  fi
  secrets
  sed -e "s|image: IMAGE|image: ${image}|" -e "s|ewallet.io/release-sha: bootstrap|ewallet.io/release-sha: ${sha:-bootstrap}|" "${manifest}" | kc apply -f -
  kc -n "${AIRFLOW_NS}" rollout status statefulset/airflow-postgres --timeout=300s
  kc -n "${AIRFLOW_NS}" rollout status deployment/airflow --timeout=900s
  retain_pv
}

datahub_apply() {   # order of the local quickstart: storage -> SystemUpdate -> GMS -> frontend/actions
  local manifest="${ROOT}/infra/kubernetes/datahub/datahub.yaml" job
  split() { python3 -c 'import sys,yaml; d=[x for x in yaml.safe_load_all(open(sys.argv[1])) if x]; dep=sys.argv[2]=="deployments"
print(yaml.safe_dump_all([x for x in d if (x["kind"]=="Deployment")==dep]))' "${manifest}" "$1"; }
  kc apply -f - <<< "$(python3 -c 'import sys,yaml; print(yaml.safe_dump(next(d for d in yaml.safe_load_all(open(sys.argv[1])) if d["kind"]=="Namespace")))' "${manifest}")"
  if ! kc -n "${DATAHUB_NS}" get secret datahub-core >/dev/null 2>&1; then
    local ui; ui="$(pw)"
    kc -n "${DATAHUB_NS}" create secret generic datahub-core --from-literal=mysql-root-password="$(pw)" \
      --from-literal=system-client-secret="$(pw)" --from-literal=frontend-secret="$(python3 -c 'import secrets; print(secrets.token_hex(32))')" \
      --from-literal=token-signing-key="$(python3 -c 'import base64,os; print(base64.b64encode(os.urandom(32)).decode())')" \
      --from-literal=token-salt="$(python3 -c 'import base64,os; print(base64.b64encode(os.urandom(32)).decode())')" \
      --from-literal=user.props="datahub:${ui}" --from-literal=ui-password="${ui}" >/dev/null
    echo "created Secret ${DATAHUB_NS}/datahub-core"
  fi
  split other | kc apply -f -
  for sts in datahub-mysql datahub-opensearch datahub-broker; do kc -n "${DATAHUB_NS}" rollout status "statefulset/${sts}" --timeout=600s; done
  job="datahub-system-update-$(date +%s)"
  kc -n "${DATAHUB_NS}" get configmap datahub-system-update-template -o jsonpath='{.data.job\.yaml}' | sed "s/name: NAME/name: ${job}/" | kc apply -f -
  kc -n "${DATAHUB_NS}" wait --for=condition=complete "job/${job}" --timeout=1200s || { kc -n "${DATAHUB_NS}" logs "job/${job}" --tail=40; die "SystemUpdate failed"; }
  echo "SystemUpdate ${job} complete"
  split deployments | kc apply -f -
  for d in datahub-gms datahub-frontend datahub-actions; do kc -n "${DATAHUB_NS}" rollout status "deployment/${d}" --timeout=900s; done
  retain_pv
}

datahub_ui() {
  local pidfile="${STATE_DIR}/datahub-ui.pid"
  case "${1:-}" in
    start)
      kc -n "${DATAHUB_NS}" port-forward svc/datahub-frontend --address 127.0.0.1 "${DATAHUB_LOCAL_PORT}:9002" \
        > "${STATE_DIR}/datahub-ui.log" 2>&1 & echo $! > "${pidfile}"
      echo "DataHub UI http://127.0.0.1:${DATAHUB_LOCAL_PORT} (user datahub; password: kubectl -n ${DATAHUB_NS} get secret datahub-core -o jsonpath='{.data.ui-password}' | base64 -d)" ;;
    stop) [[ -f "${pidfile}" ]] && kill "$(cat "${pidfile}")" 2>/dev/null; rm -f "${pidfile}"; echo "datahub-ui stopped" ;;
    *) die "datahub-ui start|stop" ;;
  esac
}

airflow_ui() {
  local pidfile="${STATE_DIR}/airflow-ui.pid"
  case "${1:-}" in
    start)
      kc -n "${AIRFLOW_NS}" port-forward svc/airflow-api --address 127.0.0.1 "${AIRFLOW_LOCAL_PORT}:8080" \
        > "${STATE_DIR}/airflow-ui.log" 2>&1 & echo $! > "${pidfile}"
      echo "Airflow UI http://127.0.0.1:${AIRFLOW_LOCAL_PORT} (user admin; password: kubectl -n ${AIRFLOW_NS} get secret airflow-users -o jsonpath='{.data.passwords\.json}' | base64 -d)" ;;
    stop) [[ -f "${pidfile}" ]] && kill "$(cat "${pidfile}")" 2>/dev/null; rm -f "${pidfile}"; echo "airflow-ui stopped" ;;
    *) die "airflow-ui start|stop" ;;
  esac
}

forward() {
  mkdir -p "${STATE_DIR}"
  local pidfile="${STATE_DIR}/forward.pid"
  case "${1:-}" in
    start)
      if [[ -f "${pidfile}" ]] && kill -0 "$(cat "${pidfile}")" 2>/dev/null; then echo "forward already running"; return; fi
      kc -n "${NS}" port-forward svc/rag-pgvector --address 127.0.0.1 "${RAG_PG_LOCAL_PORT}:5432" > "${STATE_DIR}/forward.log" 2>&1 &
      echo $! > "${pidfile}"
      for _ in $(seq 30); do
        python3 -c "import socket,sys; socket.create_connection(('127.0.0.1', int(sys.argv[1])), 1)" \
          "${RAG_PG_LOCAL_PORT}" 2>/dev/null && { echo "forward 127.0.0.1:${RAG_PG_LOCAL_PORT} ready"; return; }
        sleep 1
      done
      die "port-forward did not become ready (see ${STATE_DIR}/forward.log)" ;;
    stop)
      [[ -f "${pidfile}" ]] && kill "$(cat "${pidfile}")" 2>/dev/null || true
      rm -f "${pidfile}"; echo "forward stopped" ;;
    *) die "forward start|stop" ;;
  esac
}

env_file() {
  mkdir -p "$(dirname "${RAG_ENV_FILE}")"
  umask 077
  {
    echo "EWALLET_RAG_PG_DSN=postgresql://rag_writer:$(secret_value writer-password)@127.0.0.1:${RAG_PG_LOCAL_PORT}/rag"
    echo "EWALLET_RAG_PUBLICATION_BASE=${RAG_GCS}/publications"
    echo "DATAHUB_GMS_URL=${DATAHUB_GMS_URL:-http://127.0.0.1:18080}"
  } > "${RAG_ENV_FILE}"
  chmod 600 "${RAG_ENV_FILE}"
  echo "wrote ${RAG_ENV_FILE} (0600)"
}

upload() {
  local corpus="${1:?corpus directory}" name work
  name="$(basename "${corpus}")"
  work="$(mktemp -d)"; trap 'rm -rf "${work}"' RETURN
  cp -r "${corpus}/." "${work}/"
  python3 - "${work}/manifest.json" "${RAG_GCS}/corpora/${name}" <<'PY'
import json, sys
path, prefix = sys.argv[1], sys.argv[2]
manifest = json.load(open(path))
for document in manifest["documents"]:
    document["source_uri"] = f"{prefix}/{document['path']}"
json.dump(manifest, open(path, "w"), indent=2)
PY
  gcloud storage cp -r "${work}/*" "${RAG_GCS}/corpora/${name}/" --quiet
  echo "uploaded ${RAG_GCS}/corpora/${name}"
}

smoke() {
  local image="${1:?image reference}"; shift
  local name="rag-smoke-$(date +%s)"
  kc -n "${NS}" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: ${name}, namespace: ${NS}, labels: {app.kubernetes.io/name: rag-smoke}}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 3600
  activeDeadlineSeconds: 600
  template:
    metadata: {labels: {app.kubernetes.io/name: rag-smoke, ewallet.io/rag-client: "true"}}
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: smoke
          image: ${image}
          args: $(python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@")
          env:
            - name: EWALLET_RAG_PG_DSN
              valueFrom: {secretKeyRef: {name: rag-pgvector-client, key: dsn}}
          resources: {requests: {cpu: 200m, memory: 512Mi}, limits: {cpu: "1", memory: 1Gi}}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
EOF
  kc -n "${NS}" wait --for=condition=complete "job/${name}" --timeout=600s \
    || kc -n "${NS}" wait --for=condition=failed "job/${name}" --timeout=5s || true
  kc -n "${NS}" logs "job/${name}" | grep '^RAG_SMOKE_SUMMARY ' | tail -1 | tee "${STATE_DIR:-/tmp}/last-smoke.txt"
  grep -q '"verdict": "PASS"' "${STATE_DIR:-/tmp}/last-smoke.txt"
}

status() {
  kc -n "${NS}" get statefulset,pods,pvc,svc -o wide
  kc -n "${NS}" exec rag-pgvector-0 -- env PGPASSWORD="$(secret_value mcp-password)" \
    psql -h 127.0.0.1 -U rag_mcp -d rag -c \
    "SELECT a.corpus_id, a.revision_id, a.previous_revision_id, a.activated_at FROM rag_active_revision a" \
    -c "SELECT revision_id, status, created_at FROM rag_index_revision ORDER BY created_at" \
    -c "SELECT action, from_revision, to_revision, at FROM rag_activation_log ORDER BY id"
}

mkdir -p "${STATE_DIR}"
case "${1:-}" in
  apply) apply ;;
  secrets) secrets ;;
  forward) shift; forward "$@" ;;
  env) env_file ;;
  upload) shift; upload "$@" ;;
  smoke) shift; smoke "$@" ;;
  status) status ;;
  retain-pv) retain_pv ;;
  airflow-iam) airflow_iam ;;
  airflow-apply) shift; airflow_apply "$@" ;;
  airflow-ui) shift; airflow_ui "$@" ;;
  datahub-apply) datahub_apply ;;
  datahub-ui) shift; datahub_ui "$@" ;;
  *) sed -n 2,27p "$0"; exit 2 ;;
esac
