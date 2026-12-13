#!/usr/bin/env bash
# MCP servers + data Specialists release for Jenkinsfile.agents (rubric row 34).
#
#   scripts/ci/agents_release.sh identity <kubeconfig-out>   1 h token for ewallet-ci/ewallet-cicd-agents-release
#   scripts/ci/agents_release.sh release --mcp-image REF --agent-image REF --git-sha SHA --evidence-dir DIR
#
#   1. MCP servers: helm upgrade llm-agent-mcp (ewallet-mcp) with the new mcp-tools digest, --wait.
#   2. Specialists: the two SandboxAgents in ewallet-sandbox (feature-rag-specialist, drift-specialist)
#      get the new BYO image (JSON patch that first tests the previous image), then must be Ready at
#      the new generation.
#   3. Smoke: one A2A task per Specialist through the kagent controller (port-forward) with a typed
#      fixture and pinned known answers (scripts/ci/specialist_e2e.py); this also exercises the MCP tools.
#   Failure after any change: Specialists patched back, then helm rollback to the recorded revision.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SA=ewallet-cicd-agents-release
MCP_NS=ewallet-mcp
RELEASE=llm-agent-mcp
SANDBOX_NS=ewallet-sandbox
AGENTS=(feature-rag-specialist drift-specialist)
DIGEST_RE='^[^@[:space:]]+@sha256:[0-9a-f]{64}$'
source "${ROOT}/scripts/ci/identity.sh"
die() { echo "AGENTS_RELEASE FAIL: $*" >&2; exit 2; }
log() { echo "AGENTS_RELEASE $*"; }

agent_image() { kubectl -n "${SANDBOX_NS}" get sandboxagent "$1" -o jsonpath='{.spec.byo.deployment.image}'; }

set_agent_image() {   # <agent> <from> <to>: patch only if the object still declares <from>, then wait Ready
  local gen
  kubectl -n "${SANDBOX_NS}" patch sandboxagent "$1" --type json -p "[
    {\"op\": \"test\", \"path\": \"/spec/byo/deployment/image\", \"value\": \"$2\"},
    {\"op\": \"replace\", \"path\": \"/spec/byo/deployment/image\", \"value\": \"$3\"}]" >/dev/null || return 1
  gen=$(kubectl -n "${SANDBOX_NS}" get sandboxagent "$1" -o jsonpath='{.metadata.generation}')
  kubectl -n "${SANDBOX_NS}" wait sandboxagent "$1" --for=jsonpath='{.status.observedGeneration}'="${gen}" --timeout=900s >/dev/null \
    && kubectl -n "${SANDBOX_NS}" wait sandboxagent "$1" --for=condition=Ready --timeout=900s >/dev/null
}

smoke() {   # <evidence file> <image>
  local port=18083 pf status=0
  kubectl -n kagent port-forward svc/kagent-controller "${port}:8083" > "${EVIDENCE}/port-forward.log" 2>&1 & pf=$!
  for _ in $(seq 30); do (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && break; sleep 1; done
  (cd "${ROOT}" && python3 -m scripts.ci.specialist_e2e --endpoint "http://127.0.0.1:${port}" --git-sha "${SHA}" \
    --image "$2" --output "$1") || status=$?
  kill "${pf}" 2>/dev/null || true
  return "${status}"
}

release() {
  local mcp="" agent=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --mcp-image) mcp="$2"; shift 2 ;;
      --agent-image) agent="$2"; shift 2 ;;
      --git-sha) SHA="$2"; shift 2 ;;
      --evidence-dir) EVIDENCE="$2"; shift 2 ;;
      *) die "unknown argument $1" ;;
    esac
  done
  [[ "${mcp}" =~ ${DIGEST_RE} && "${agent}" =~ ${DIGEST_RE} ]] || die "images must be pinned by digest"
  [[ "${SHA:-}" =~ ^[0-9a-f]{40}$ && -n "${EVIDENCE:-}" ]] || die "--git-sha and --evidence-dir are required"
  mkdir -p "${EVIDENCE}"

  local prev_rev name; declare -A PREV=() PATCHED=()
  prev_rev=$(helm -n "${MCP_NS}" history "${RELEASE}" --max 20 -o json | python3 -c 'import json,sys; print([r for r in json.load(sys.stdin) if r["status"]=="deployed"][-1]["revision"])')   # the live revision (Helm marks failed upgrades "superseded" too)
  for name in "${AGENTS[@]}"; do PREV[$name]=$(agent_image "${name}"); done
  log "previous: ${RELEASE} revision ${prev_rev}; ${AGENTS[0]} ${PREV[${AGENTS[0]}]##*@}; ${AGENTS[1]} ${PREV[${AGENTS[1]}]##*@}"

  rollback() {
    local failed=0
    for name in "${!PATCHED[@]}"; do   # only if it still declares this release's image (never overwrite others)
      [[ "$(agent_image "${name}")" == "${PREV[$name]}" ]] && continue
      set_agent_image "${name}" "${agent}" "${PREV[$name]}" || { failed=1; log "ROLLBACK_FAILED ${name}"; }
    done
    helm rollback "${RELEASE}" "${prev_rev}" -n "${MCP_NS}" --history-max 0 --wait --timeout 10m > "${EVIDENCE}/helm-rollback.txt" 2>&1 \
      || { failed=1; log "ROLLBACK_FAILED helm (see helm-rollback.txt)"; }
    (( failed == 0 )) && die "$1; ROLLED_BACK (MCP revision ${prev_rev}, previous Specialist images)"
    die "$1; ROLLBACK_FAILED: operator action needed"
  }

  helm upgrade "${RELEASE}" "${ROOT}/infra/helm/llm-agent-platform" -n "${MCP_NS}" --reuse-values \
    -f "${ROOT}/infra/helm/llm-agent-platform/rag-v2/mcp.yaml" --set "mcpServices.image=${mcp}" \
    --set "mcpServices.identity.imageDigest=${mcp#*@}" \
    --set "mcpServices.identity.gitSha=${SHA}" --history-max 0 --wait --timeout 10m > "${EVIDENCE}/helm-upgrade.txt" 2>&1 \
    || rollback "MCP helm upgrade failed (see helm-upgrade.txt)"
  log "MCP_DEPLOYED ${mcp##*@}"
  for name in "${AGENTS[@]}"; do
    [[ "${PREV[$name]}" == "${agent}" ]] && { log "${name} ALREADY_CURRENT"; continue; }
    PATCHED[$name]=1
    set_agent_image "${name}" "${PREV[$name]}" "${agent}" || rollback "${name} did not become Ready on the new image"
    log "${name} READY ${agent##*@}"
  done
  smoke "${EVIDENCE}/specialist-smoke.json" "${agent}" || rollback "Specialist A2A smoke failed (see specialist-smoke.json)"
  log "RELEASE_VERIFIED ${SHA:0:12} mcp ${mcp##*@} specialists ${agent##*@}"
}

case "${1:-}" in
  identity) ci_identity "${SA}" "${2:?kubeconfig path}" ;;
  release) shift; release "$@" ;;
  *) sed -n 2,15p "$0"; exit 2 ;;
esac
