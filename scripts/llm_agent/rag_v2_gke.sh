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
  *) sed -n 2,16p "$0"; exit 2 ;;
esac
