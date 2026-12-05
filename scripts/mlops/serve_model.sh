#!/usr/bin/env bash
# Owner-run model serving promotion and rollback in the acceptance slot
# fraud-detector-v2 (ML-R1, package B). The production fraud-detector and the
# Fraud API are never touched. Every action but `plan` needs SERVE_APPROVED=yes.
#
# usage: serve_model.sh plan <image@sha256:..> <model-version>   render only, no cluster
#        serve_model.sh deploy <image@sha256:..> <model-version>  remember current, apply, wait Ready
#        serve_model.sh status                                    image digest, model version, Ready
#        serve_model.sh rollback                                  restore the remembered image/version
#        serve_model.sh predict <model-version> <split parquet>   one inference via port-forward
#        serve_model.sh remove                                    delete the acceptance slot
# Env: KUBE_CONTEXT (the ewallet-dev context), STATE_DIR (default ~/ewallet-evidence/ml-r1/serving).
set -euo pipefail
action=${1:-}
root=$(cd "$(dirname "$0")/../.." && pwd)
serving=$root/infra/kubernetes/fraud-serving
EXPECTED=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
SLOT=fraud-detector-v2 NS=fraud-serving
state=${STATE_DIR:-$HOME/ewallet-evidence/ml-r1/serving}/$SLOT.previous
die() { echo "serve_model: $*" >&2; exit 1; }
k() { kubectl --context "$KUBE_CONTEXT" "$@"; }

render() {
  [[ "$1" == *@sha256:* ]] || die "image must be pinned by digest"
  [[ "$2" =~ ^[0-9]+$ ]] || die "model version must be a number"
  CANDIDATE_IMAGE=$1 CANDIDATE_MODEL_VERSION=$2 \
    envsubst '${CANDIDATE_IMAGE} ${CANDIDATE_MODEL_VERSION}' < "$serving/inferenceservice-candidate.yaml.tmpl"
}
current() {  # "<image> <version>" of the slot, or nothing
  k -n "$NS" get inferenceservice "$SLOT" --ignore-not-found \
    -o jsonpath='{.spec.predictor.containers[0].image} {.metadata.labels.ewallet\.io/model-version}'
}
status() {
  echo "spec:      $(current)"
  echo "ready:     $(k -n "$NS" get inferenceservice "$SLOT" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
  echo "image_id:  $(k -n "$NS" get pod -l serving.kserve.io/inferenceservice=$SLOT \
    -o jsonpath='{.items[0].status.containerStatuses[?(@.name=="kserve-container")].imageID}')"
}
apply() {
  render "$1" "$2" | k apply -f -
  k apply -f "$serving/network-policy-candidate.yaml"
  k -n "$NS" wait --for=condition=Ready "inferenceservice/$SLOT" --timeout=600s
  status
}

case "$action" in
  plan) render "${2:?image required}" "${3:?model version required}"; exit 0 ;;
  deploy|status|rollback|predict|remove) ;;
  *) die "unknown action '${action}'" ;;
esac
[ "${SERVE_APPROVED:-}" = yes ] || die "SERVE_APPROVED=yes is required"
[ "${KUBE_CONTEXT:-}" = "$EXPECTED" ] || die "KUBE_CONTEXT must be $EXPECTED"
case "$action" in
  deploy)
    mkdir -p "$(dirname "$state")"
    current > "$state"  # empty when the slot did not exist
    echo "previous: $(cat "$state")"
    apply "${2:?image required}" "${3:?model version required}"
    ;;
  status) status ;;
  rollback)
    [ -f "$state" ] || die "no remembered state in $state"
    read -r image version < "$state" || true
    if [ -z "${image:-}" ]; then
      k -n "$NS" delete inferenceservice "$SLOT" --ignore-not-found
      echo "rollback: slot did not exist before; removed"
    else
      apply "$image" "$version"
    fi
    ;;
  predict)
    version=${2:?model version required} rows=${3:?split parquet required}
    k -n "$NS" port-forward "service/$SLOT-predictor" 18081:80 >/dev/null 2>&1 &
    pf=$!; trap 'kill $pf 2>/dev/null' EXIT; sleep 3
    (cd "$root" && PYTHONPATH=$root uv run --locked --project ai_platform/inference \
      python ops/mlops/predict_row.py --url http://127.0.0.1:18081 --model-version "$version" --rows "$rows")
    ;;
  remove)
    k -n "$NS" delete inferenceservice "$SLOT" --ignore-not-found
    k delete -f "$serving/network-policy-candidate.yaml" --ignore-not-found
    ;;
esac
