#!/usr/bin/env bash
# RAG-V2 automated release (Jenkinsfile.rag): deploy the mcp-tools image to the live llm-agent-mcp
# release, verify pgvector + feature-rag-mcp, and roll back the Helm release on any failure.
#
#   scripts/ci/rag_release.sh identity <kubeconfig-out>     mint a 1 h token for ewallet-ci/ewallet-cicd-rag-release
#   scripts/ci/rag_release.sh release --mcp-image REF --rag-image REF --git-sha SHA --evidence-dir DIR
#
# release = record the current Helm revision -> helm upgrade --reuse-values -f rag-v2/mcp.yaml with the new
# image -> rollout + digest readback -> RAG smoke Job (rag-ingestion image, read-only role) -> on any
# failure: helm rollback to the recorded revision and a second smoke against it. Exit 0 only when the new
# release is verified; exit 1 after a verified rollback; exit 2 if the rollback itself fails.
# Uses KUBECONFIG as given (the restricted identity in Jenkins); never prints a credential.
set -euo pipefail
shopt -s inherit_errexit

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RELEASE=llm-agent-mcp
MCP_NS=ewallet-mcp
RAG_NS=ewallet-rag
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

release() {
  local mcp_image="" rag_image="" sha="" evidence=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --mcp-image) mcp_image="$2"; shift 2 ;;
      --rag-image) rag_image="$2"; shift 2 ;;
      --git-sha) sha="$2"; shift 2 ;;
      --evidence-dir) evidence="$2"; shift 2 ;;
      *) die "unknown argument $1" ;;
    esac
  done
  [[ "${mcp_image}" =~ ${DIGEST_RE} && "${rag_image}" =~ ${DIGEST_RE} ]] || die "images must be pinned by digest"
  [[ "${sha}" =~ ^[0-9a-f]{40}$ && -n "${evidence}" ]] || die "--git-sha and --evidence-dir are required"
  mkdir -p "${evidence}"
  local previous previous_image
  previous=$(helm -n "${MCP_NS}" history "${RELEASE}" --max 1 -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[-1]["revision"])')
  previous_image=$(deployed_image)
  printf 'previous_revision=%s\nprevious_image=%s\nnew_image=%s\ngit_sha=%s\n' \
    "${previous}" "${previous_image}" "${mcp_image}" "${sha}" > "${evidence}/release.env"
  log "previous ${RELEASE} revision ${previous} (${previous_image##*@})"

  local status=0
  helm upgrade "${RELEASE}" "${ROOT}/infra/helm/llm-agent-platform" -n "${MCP_NS}" --reuse-values \
    -f "${ROOT}/infra/helm/llm-agent-platform/rag-v2/mcp.yaml" \
    --set "mcpServices.image=${mcp_image}" --set "mcpServices.identity.imageDigest=${mcp_image#*@}" \
    --set "mcpServices.identity.gitSha=${sha}" --history-max 0 --timeout 10m > "${evidence}/helm-upgrade.txt" 2>&1 || status=$?
  cat "${evidence}/helm-upgrade.txt"
  if [[ ${status} -eq 0 ]] && verify "${mcp_image}" "${rag_image}" "${evidence}/new"; then
    log "RELEASE_VERIFIED revision $(helm -n "${MCP_NS}" history "${RELEASE}" --max 1 -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[-1]["revision"])') image ${mcp_image##*@}"
    return 0
  fi

  log "verification failed; rolling back ${RELEASE} to revision ${previous}"
  helm rollback "${RELEASE}" "${previous}" -n "${MCP_NS}" --history-max 0 --wait --timeout 10m > "${evidence}/helm-rollback.txt" 2>&1 \
    || { cat "${evidence}/helm-rollback.txt"; die "ROLLBACK_FAILED"; }
  cat "${evidence}/helm-rollback.txt"
  verify "${previous_image}" "${rag_image}" "${evidence}/rollback" || die "ROLLBACK_UNVERIFIED"
  log "FAILED_ROLLED_BACK to revision ${previous}"
  return 1
}

case "${1:-}" in
  identity) shift; identity "$@" ;;
  release) shift; release "$@" ;;
  *) sed -n 2,13p "$0"; exit 2 ;;
esac
