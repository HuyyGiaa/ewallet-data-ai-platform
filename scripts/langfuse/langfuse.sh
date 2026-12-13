#!/usr/bin/env bash
# Langfuse on GKE (Prompt Management for the Coordinator). Owner-run; every command names its context.
#
#   scripts/langfuse/langfuse.sh gcp       [GCP]   bucket ewallet-data-ai-platform-hg26-langfuse, GSA
#                                                   ewallet-langfuse, its object access and the Workload
#                                                   Identity binding of KSA langfuse/langfuse (idempotent)
#   scripts/langfuse/langfuse.sh install   [GKE]   namespace + NetworkPolicy, ExternalSecrets (Vault),
#                                                   ClickHouse, then the pinned chart; waits until Ready
#   scripts/langfuse/langfuse.sh status    [READ]  pods, Helm release, Secret presence (never values)
#
# Env: KUBE_CONTEXT (required for install/status). Vault must already hold the records of
# scripts/vault/seed_langfuse.sh. Runbook: docs/runbooks/edai2/CICD_SIMPLE_RUNBOOK.md.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PROJECT=ewallet-data-ai-platform-hg26
REGION=asia-southeast1
BUCKET=${PROJECT}-langfuse
GSA=ewallet-langfuse@${PROJECT}.iam.gserviceaccount.com
NS=langfuse
CHART_REPO=https://langfuse.github.io/langfuse-k8s
CHART_VERSION=2.4.0
log() { echo "LANGFUSE $*"; }
die() { echo "LANGFUSE FAIL: $*" >&2; exit 1; }

gcp() {
  gcloud storage buckets describe "gs://${BUCKET}" --project "${PROJECT}" >/dev/null 2>&1 \
    || gcloud storage buckets create "gs://${BUCKET}" --project "${PROJECT}" --location "${REGION}" \
         --uniform-bucket-level-access --public-access-prevention
  gcloud iam service-accounts describe "${GSA}" --project "${PROJECT}" >/dev/null 2>&1 \
    || gcloud iam service-accounts create ewallet-langfuse --project "${PROJECT}" \
         --display-name "Langfuse uploads (GKE langfuse/langfuse)"
  local i   # a just-created GSA takes a few seconds to become visible to IAM ("does not exist")
  for i in 1 2 3 4 5 6; do
    gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" --member "serviceAccount:${GSA}" \
      --role roles/storage.objectAdmin >/dev/null 2>&1 && break
    (( i < 6 )) || die "bucket binding for ${GSA} failed"; sleep 10
  done
  gcloud iam service-accounts add-iam-policy-binding "${GSA}" --project "${PROJECT}" \
    --member "serviceAccount:${PROJECT}.svc.id.goog[${NS}/langfuse]" --role roles/iam.workloadIdentityUser >/dev/null
  log "GCP_READY bucket gs://${BUCKET}, ${GSA} (objectAdmin on the bucket only, Workload Identity ${NS}/langfuse)"
}

k() { kubectl --context "${KUBE_CONTEXT:?set KUBE_CONTEXT}" "$@"; }

install() {
  k apply -f "${ROOT}/infra/kubernetes/langfuse/namespace.yaml"
  k apply -f "${ROOT}/infra/kubernetes/external-secrets/langfuse.yaml"
  for target in "${NS}/langfuse-vault" "ewallet-ci/langfuse-api-vault"; do   # ESO wrote them from Vault
    local deadline=$((SECONDS + 300))
    until k -n "${target%/*}" get secret "${target#*/}" >/dev/null 2>&1; do
      (( SECONDS < deadline )) || die "Secret ${target} not synced from Vault (kubectl describe externalsecret; ESO controller log)"
      sleep 5
    done
  done
  k apply -f "${ROOT}/infra/kubernetes/langfuse/clickhouse.yaml"
  k -n "${NS}" rollout status statefulset/langfuse-clickhouse --timeout=600s
  helm --kube-context "${KUBE_CONTEXT}" upgrade --install langfuse langfuse --repo "${CHART_REPO}" \
    --version "${CHART_VERSION}" -n "${NS}" -f "${ROOT}/infra/helm/langfuse/values-gke.yaml" --wait --timeout 15m
  k -n "${NS}" rollout status deployment/langfuse-web --timeout=600s
  log "INSTALLED chart ${CHART_VERSION}; UI: kubectl --context ${KUBE_CONTEXT} -n ${NS} port-forward svc/langfuse-web 3000:3000"
}

status() {
  k -n "${NS}" get pods -o wide
  helm --kube-context "${KUBE_CONTEXT:?}" -n "${NS}" status langfuse --show-resources=false | sed -n 1,6p
  for target in "${NS}/langfuse-vault" "ewallet-ci/langfuse-api-vault"; do
    k -n "${target%/*}" get secret "${target#*/}" -o jsonpath='{.metadata.name}: {range .data}{"*"}{end}{"\n"}' \
      || echo "${target}: missing"
  done
}

case "${1:-}" in
  gcp) gcp ;;
  install) install ;;
  status) status ;;
  *) sed -n 2,13p "$0"; exit 2 ;;
esac
