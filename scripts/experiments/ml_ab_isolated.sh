#!/usr/bin/env bash
# Isolated RF/HGB A/B beside the production Fraud API (ops/experiments/ml_ab_isolated.py).
# Production (Deployment fraud-api, ConfigMap fraud-api-ab) is only read, never written.
#
# usage:
#   ml_ab_isolated.sh up     <experiment-STAGE.json> <evidence-dir>   render from live fraud-api, check, apply
#   ml_ab_isolated.sh stage  <experiment-STAGE.json> <evidence-dir>   new router config + restart (fresh counters)
#   ml_ab_isolated.sh status <evidence-dir>
#   ml_ab_isolated.sh down   <evidence-dir>                           delete every ewallet.io/temporary=ml-ab-isolated object
# Traffic: FRAUD_URL=http://fraud-api-exp.ml-platform.svc.cluster.local/v1/fraud/predict ml_ab_incluster.sh traffic ...
# Env: KUBE_CONTEXT (the ewallet-dev context), EXP_APPROVED=yes.
set -euo pipefail
action=${1:?action required: up, stage, status or down}
root=$(cd "$(dirname "$0")/../.." && pwd)
EXPECTED=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
LABEL=ewallet.io/temporary=ml-ab-isolated
die() { echo "ml_ab_isolated: $*" >&2; exit 1; }
[ "${EXP_APPROVED:-}" = yes ] || die "EXP_APPROVED=yes is required"
[ "${KUBE_CONTEXT:-}" = "$EXPECTED" ] || die "KUBE_CONTEXT must be $EXPECTED"
k() { kubectl --context "$KUBE_CONTEXT" "$@"; }
py() { (cd "$root" && ai_platform/inference/.venv/bin/python -m ops.experiments.ml_ab_isolated "$@"); }

production_readback() {  # <dir>: what production looks like right now (read only)
  k -n ml-platform get deployment fraud-api -o json > "$1/fraud-api-live.json"
  k -n ml-platform get configmap fraud-api-ab -o jsonpath='{.data.experiment\.json}' > "$1/production-router.json"
}

render_checked() {  # <config> <dir>
  production_readback "$2"
  py render --live "$2/fraud-api-live.json" --config "$1" --out "$2/manifests.yaml"
  py check --live "$2/fraud-api-live.json" --production-router "$2/production-router.json" \
    --manifests "$2/manifests.yaml" | tee "$2/isolation-check.json"
}

case "$action" in
  up|stage)
    config=${2:?experiment config required} evidence=${3:?evidence dir required}
    mkdir -p "$evidence"
    render_checked "$config" "$evidence"
    before=$(k -n ml-platform get deployment fraud-api -o jsonpath='{.metadata.generation}')
    k apply -f "$evidence/manifests.yaml" | tee "$evidence/apply.log"
    # a new router config needs a new process; the new pod also starts every counter at 0
    [ "$action" = stage ] && k -n ml-platform rollout restart deployment/fraud-api-exp
    k -n ml-platform rollout status deployment/fraud-api-exp --timeout=600s
    after=$(k -n ml-platform get deployment fraud-api -o jsonpath='{.metadata.generation}')
    [ "$before" = "$after" ] || die "production fraud-api generation changed ($before -> $after)"
    k -n ml-platform get pods -l app.kubernetes.io/name=fraud-api-exp -o wide | tee "$evidence/pods.txt"
    date -u +%Y-%m-%dT%H:%M:%SZ > "$evidence/ready-at.txt"
    ;;
  status)
    evidence=${2:?evidence dir required}; mkdir -p "$evidence"
    production_readback "$evidence"
    k get deploy,svc,cm,netpol -A -l "$LABEL" -o wide | tee "$evidence/experiment-objects.txt"
    ;;
  down)
    evidence=${2:?evidence dir required}; mkdir -p "$evidence"
    before=$(k -n ml-platform get deployment fraud-api -o jsonpath='{.metadata.generation}')
    for ns in ml-platform feature-store fraud-serving; do
      k -n "$ns" delete deploy,svc,cm,netpol -l "$LABEL" --ignore-not-found --wait=true | tee -a "$evidence/down.log"
    done
    left=$(k get deploy,svc,cm,netpol,pod -A -l "$LABEL" -o name)
    [ -z "$left" ] || die "experiment objects remain: $left"
    after=$(k -n ml-platform get deployment fraud-api -o jsonpath='{.metadata.generation}')
    [ "$before" = "$after" ] || die "production fraud-api generation changed ($before -> $after)"
    production_readback "$evidence"
    echo '{"experiment_objects_remaining": 0}' > "$evidence/cleanup.json"
    ;;
  *) die "unknown action $action" ;;
esac
