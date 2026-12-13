#!/usr/bin/env bash
# Coordinator release for Jenkinsfile.coordinator (rubric row 35): new image and/or new system prompt.
#
#   scripts/ci/coordinator_release.sh identity <kubeconfig-out>   1 h token for ewallet-ci/ewallet-cicd-coordinator-release
#   scripts/ci/coordinator_release.sh prompt --out FILE           Langfuse production prompt -> ConfigMap JSON,
#                                                                 prints "PROMPT <name> <vN> <sha256>"
#   scripts/ci/coordinator_release.sh release --image REF --prompt-configmap FILE --git-sha SHA --evidence-dir DIR
#
#   1. The prompt ConfigMap fraud-coordinator-intake-prompt-managed is applied (running pods read their
#      prompt only at startup, and refuse a prompt whose version/sha256 differs from their pod spec).
#   2. helm upgrade llm-agent (release namespace default) --reuse-values with the Coordinator image and
#      managedPrompt {enabled, version, sha256}; then the fraud-coordinator Deployment must roll out.
#   3. Smoke: one natural-language fraud request through the A2A Gateway (Coordinator -> LLM intake with
#      the Langfuse prompt -> Specialists -> MCP), judged by ops/llm_agent/replay_verdict.py e2e nl-fraud.
#   Failure after any change: helm rollback to the recorded revision and the previous ConfigMap back.
# Langfuse is reached with a port-forward; its API keys come from Vault (Secret langfuse-api-vault,
# mounted in the Jenkins controller at /var/run/ewallet-ci/langfuse).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SA=ewallet-cicd-coordinator-release
RELEASE=llm-agent
RELEASE_NS=default
NS=ewallet-agents
PROMPT=fraud-coordinator-intake
CM=${PROMPT}-prompt-managed
VALUES=agents.coordinator.byo
DIGEST_RE='^[^@[:space:]]+@sha256:[0-9a-f]{64}$'
NL_FRAUD="Hãy đánh giá rủi ro gian lận cho giao dịch payment dc58ff4e-b5f7-4486-b1f8-4c31383741a9 (user 55561d92-d042-401c-b02a-b03e3ed280f7, account 2d48f147-f98c-4819-b183-f94ca049c175, device e7765b81-c9f9-4147-aa00-46f34de1d7da, merchant e3e4aced-6b0d-40af-be5c-eef9255204c9, amount 275465.53 VND, channel app, event_timestamp 2026-06-01T00:00:00Z): lấy feature của user/account, gọi mô hình dự đoán gian lận, giải thích mức rủi ro và trích dẫn chính sách liên quan."
source "${ROOT}/scripts/ci/identity.sh"
die() { echo "COORDINATOR_RELEASE FAIL: $*" >&2; exit 2; }
log() { echo "COORDINATOR_RELEASE $*"; }

forward() {   # <namespace> <service> <local:remote>; sets PF to the pid, waits for the port
  kubectl -n "$1" port-forward "svc/$2" "$3" >/dev/null 2>&1 & PF=$!
  for _ in $(seq 30); do (exec 3<>"/dev/tcp/127.0.0.1/${3%%:*}") 2>/dev/null && return 0; sleep 1; done
  return 1
}

prompt() {   # --out FILE
  [[ "${1:-}" == --out && -n "${2:-}" ]] || die "prompt --out FILE"
  forward langfuse langfuse-web 13000:3000 || die "Langfuse port-forward failed"
  local status=0
  (cd "${ROOT}" && python3 -m ops.llm_agent.prompt_langfuse fetch --host http://127.0.0.1:13000 --name "${PROMPT}" \
    --namespace "${NS}" --out "$2") || status=$?
  kill "${PF}" 2>/dev/null || true
  return "${status}"
}

smoke() {   # <evidence dir>
  local id="cicd-coordinator-${SHA:0:12}" status=0
  forward "${NS}" a2a-gateway 18083:8083 || return 1
  python3 - "$1" "${id}" "${NL_FRAUD}" <<'PY' || status=$?
import json, sys, time, urllib.error, urllib.request, uuid
out, mid, text = sys.argv[1:4]
url = "http://127.0.0.1:18083/api/a2a/ewallet-agents/fraud-coordinator/"
req = {"jsonrpc": "2.0", "id": mid, "method": "message/send", "params": {"message": {
    "role": "user", "messageId": mid, "contextId": str(uuid.uuid4()), "parts": [{"kind": "text", "text": text}]}}}
start, status, body = time.time(), None, None
try:
    with urllib.request.urlopen(urllib.request.Request(url, data=json.dumps(req).encode(), method="POST",
                                headers={"Content-Type": "application/json"}), timeout=650) as response:
        status, body = response.status, json.loads(response.read())
except urllib.error.HTTPError as exc:
    status, body = exc.code, {"error": {"http_status": exc.code}}
except (OSError, ValueError) as exc:
    body = {"error": {"transport": type(exc).__name__}}
state = ((body.get("result") or {}).get("status") or {}).get("state") if isinstance(body, dict) else None
json.dump(body, open(f"{out}/smoke-task.json", "w"), ensure_ascii=False, indent=1)
json.dump({"http_status": status, "elapsed_seconds": round(time.time() - start, 3), "terminal_state": state},
          open(f"{out}/smoke-timing.json", "w"))
PY
  kill "${PF}" 2>/dev/null || true
  (( status == 0 )) || return 1
  (cd "${ROOT}" && python3 -m ops.llm_agent.replay_verdict e2e --case nl-fraud --task "$1/smoke-task.json" \
    --timing "$1/smoke-timing.json" --request-id "${id}" --out "$1/smoke-verdict.json")
}

release() {
  local image="" cmfile=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --image) image="$2"; shift 2 ;;
      --prompt-configmap) cmfile="$2"; shift 2 ;;
      --git-sha) SHA="$2"; shift 2 ;;
      --evidence-dir) EVIDENCE="$2"; shift 2 ;;
      *) die "unknown argument $1" ;;
    esac
  done
  [[ "${image}" =~ ${DIGEST_RE} && -f "${cmfile}" ]] || die "--image (by digest) and --prompt-configmap are required"
  [[ "${SHA:-}" =~ ^[0-9a-f]{40}$ && -n "${EVIDENCE:-}" ]] || die "--git-sha and --evidence-dir are required"
  mkdir -p "${EVIDENCE}"
  local version sha prev_rev
  read -r version sha < <(python3 -c 'import json,sys; m=json.loads(json.load(open(sys.argv[1]))["data"]["prompt.json"]); print(m["agent"]+"/"+m["version"], m["sha256"])' "${cmfile}")
  prev_rev=$(helm -n "${RELEASE_NS}" history "${RELEASE}" --max 20 -o json | python3 -c 'import json,sys; print([r for r in json.load(sys.stdin) if r["status"]=="deployed"][-1]["revision"])')   # the live revision (Helm marks failed upgrades "superseded" too)
  kubectl -n "${NS}" get configmap "${CM}" -o json > "${EVIDENCE}/previous-configmap.json" 2>/dev/null || rm -f "${EVIDENCE}/previous-configmap.json"
  log "previous: ${RELEASE} revision ${prev_rev}; new: image ${image##*@}, prompt ${version} ${sha:0:12}"

  rollback() {
    local failed=0
    helm rollback "${RELEASE}" "${prev_rev}" -n "${RELEASE_NS}" --history-max 0 --wait --timeout 10m > "${EVIDENCE}/helm-rollback.txt" 2>&1 || failed=1
    if [[ -f "${EVIDENCE}/previous-configmap.json" ]]; then   # the prompt the restored pods were pinned to
      python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); m=d["metadata"]; [m.pop(k,None) for k in ("resourceVersion","uid","creationTimestamp","managedFields")]; print(json.dumps(d))' \
        "${EVIDENCE}/previous-configmap.json" | kubectl apply -f - >/dev/null || failed=1
    fi
    kubectl -n "${NS}" rollout status deployment/fraud-coordinator --timeout=10m >/dev/null || failed=1
    (( failed == 0 )) && die "$1; ROLLED_BACK (revision ${prev_rev}, previous prompt)"
    die "$1; ROLLBACK_FAILED: operator action needed"
  }

  kubectl apply -f "${cmfile}" > "${EVIDENCE}/configmap-apply.txt" || die "prompt ConfigMap apply failed (nothing changed)"
  helm upgrade "${RELEASE}" "${ROOT}/infra/helm/llm-agent-platform" -n "${RELEASE_NS}" --reuse-values \
    --set "${VALUES}.image=${image}" \
    --set "${VALUES}.naturalLanguageIntake.managedPrompt.enabled=true" \
    --set "${VALUES}.naturalLanguageIntake.managedPrompt.version=${version}" \
    --set "${VALUES}.naturalLanguageIntake.managedPrompt.sha256=${sha}" \
    --history-max 0 --wait --timeout 10m > "${EVIDENCE}/helm-upgrade.txt" 2>&1 || rollback "helm upgrade failed (see helm-upgrade.txt)"
  kubectl -n "${NS}" rollout status deployment/fraud-coordinator --timeout=10m || rollback "Coordinator did not roll out"
  log "DEPLOYED image ${image##*@} prompt ${version}"
  smoke "${EVIDENCE}" || rollback "natural-language smoke failed (see smoke-verdict.json)"
  log "RELEASE_VERIFIED ${SHA:0:12} image ${image##*@} prompt ${version} ${sha:0:12}"
}

case "${1:-}" in
  identity) ci_identity "${SA}" "${2:?kubeconfig path}" ;;
  prompt) shift; prompt "$@" ;;
  release) shift; release "$@" ;;
  *) sed -n 2,18p "$0"; exit 2 ;;
esac
