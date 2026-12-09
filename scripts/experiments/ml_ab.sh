#!/usr/bin/env bash
# Owner-run ML A/B on GKE (package P8). Every action but `plan` needs EXP_APPROVED=yes.
# usage: ml_ab.sh plan
#        ml_ab.sh deploy                  candidate InferenceService, then the router at 100/0
#        ml_ab.sh split <split-90-10|split-50-50|rollback-100-0>
#        ml_ab.sh traffic <entities.jsonl> <split-name|experiment.json> <evidence-dir>   needs a port-forward
#        ml_ab.sh remove                  router off, candidate deleted
# P4 RF control / HGB candidate (ops/experiments/ml_ab_stage.py):
#        ml_ab.sh deploy-arm <rf|hgb>     predictor fraud-detector-<arm>; ARM_IMAGE (digest), ARM_MODEL_VERSION
#        ml_ab.sh stage <BASELINE|CANARY|AB|VERIFY100|ROLLBACK> <ab_pair.json> <evidence-dir>
#                                         render the stage from the pair evidence, router on, apply
#        ml_ab.sh remove-arm <rf|hgb>
# Env: KUBE_CONTEXT (must be the ewallet-dev context), CANDIDATE_IMAGE (digest),
#      CANDIDATE_MODEL_VERSION (default 2), FRAUD_API_URL (default http://127.0.0.1:18080),
#      PRE_AB_REVISION (fraud-api revision before the router, for `remove`; see stage evidence).
set -euo pipefail
action=${1:-plan}
root=$(cd "$(dirname "$0")/../.." && pwd)
EXPECTED=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
configs=$root/configs/experiments/ml-ab serving=$root/infra/kubernetes/fraud-serving
die() { echo "ml_ab: $*" >&2; exit 1; }
k() { kubectl --context "$KUBE_CONTEXT" "$@"; }
export CANDIDATE_MODEL_VERSION=${CANDIDATE_MODEL_VERSION:-2} ISVC_NAME=fraud-detector-v2
arm_url() { echo "http://fraud-detector-$1-predictor.fraud-serving.svc.cluster.local"; }

render_candidate() {
  [[ "${CANDIDATE_IMAGE:-}" == *@sha256:* ]] || die "CANDIDATE_IMAGE must be pinned by digest"
  envsubst '${CANDIDATE_IMAGE} ${CANDIDATE_MODEL_VERSION} ${ISVC_NAME}' < "$serving/inferenceservice-candidate.yaml.tmpl"
}
render_policy() { sed "s/fraud-detector-v2/$ISVC_NAME/g" "$serving/network-policy-candidate.yaml"; }
apply_config() {
  k -n ml-platform create configmap fraud-api-ab --from-file=experiment.json="$1" \
    --dry-run=client -o yaml | k apply -f -
  k -n ml-platform rollout restart deployment/fraud-api
  k -n ml-platform rollout status deployment/fraud-api --timeout=300s
}
apply_split() {
  [ -f "$configs/$1.json" ] || die "unknown split $1"
  apply_config "$configs/$1.json"
}
p4_arm() {
  case "${1:-}" in rf|hgb) ISVC_NAME=fraud-detector-$1 ;; *) die "arm must be rf or hgb" ;; esac
}
stage_render() {  # <stage> <pair> <output>
  uv run --locked --project "$root/ai_platform/inference" --directory "$root" python -m ops.experiments.ml_ab_stage \
    render --stage "$1" --pair "$2" --control-url "$(arm_url rf)" --candidate-url "$(arm_url hgb)" --output "$3"
}
if [ "$action" = plan ]; then
  echo "ml_ab plan: no cluster access"
  ls "$configs"
  CANDIDATE_IMAGE=${CANDIDATE_IMAGE:-example.invalid/fraud@sha256:0000} render_candidate
  if [ -n "${2:-}" ]; then  # ml_ab.sh plan <ab_pair.json>: render every P4 stage, no cluster access
    out=$(mktemp -d)
    for st in BASELINE CANARY AB VERIFY100 ROLLBACK; do stage_render "$st" "$2" "$out/experiment-$st.json"; done
    echo "P4 stages rendered in $out"
  fi
  exit 0
fi
[ "${EXP_APPROVED:-}" = yes ] || die "EXP_APPROVED=yes is required"
[ "${KUBE_CONTEXT:-}" = "$EXPECTED" ] || die "KUBE_CONTEXT must be $EXPECTED"
case "$action" in
  deploy)
    render_candidate | k apply -f -
    k apply -f "$serving/network-policy-candidate.yaml"
    k -n fraud-serving wait --for=condition=Ready inferenceservice/fraud-detector-v2 --timeout=600s
    k -n ml-platform create configmap fraud-api-ab \
      --from-file=experiment.json="$configs/rollback-100-0.json" --dry-run=client -o yaml | k apply -f -
    k -n ml-platform patch deployment fraud-api --type=strategic --patch-file "$serving/fraud-api-ab.patch.yaml"
    k -n ml-platform rollout status deployment/fraud-api --timeout=300s
    ;;
  split) apply_split "${2:?split name required}" ;;
  deploy-arm)
    p4_arm "${2:-}"
    [[ "${ARM_IMAGE:-}" == *@sha256:* ]] || die "ARM_IMAGE must be pinned by digest"
    [[ "${ARM_MODEL_VERSION:-}" =~ ^[0-9]+$ ]] || die "ARM_MODEL_VERSION must be a registered version"
    CANDIDATE_IMAGE=$ARM_IMAGE CANDIDATE_MODEL_VERSION=$ARM_MODEL_VERSION render_candidate | k apply -f -
    render_policy | k apply -f -
    k -n fraud-serving wait --for=condition=Ready "inferenceservice/$ISVC_NAME" --timeout=600s
    ;;
  stage)
    st=${2:?stage required} pair=${3:?ab_pair.json required} evidence=${4:?evidence dir required}
    mkdir -p "$evidence"
    stage_render "$st" "$pair" "$evidence/experiment-$st.json"
    if ! k -n ml-platform get deployment fraud-api -o jsonpath='{.spec.template.spec.volumes[*].name}' | grep -qw ab-config; then
      k -n ml-platform get deployment fraud-api -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}' \
        > "$evidence/pre-ab-revision.txt"
      k -n ml-platform create configmap fraud-api-ab --from-file=experiment.json="$evidence/experiment-$st.json" \
        --dry-run=client -o yaml | k apply -f -
      k -n ml-platform patch deployment fraud-api --type=strategic --patch-file "$serving/fraud-api-ab.patch.yaml"
      k -n ml-platform rollout status deployment/fraud-api --timeout=300s
    else
      apply_config "$evidence/experiment-$st.json"
    fi
    ;;
  remove-arm)
    p4_arm "${2:-}"
    k -n fraud-serving delete inferenceservice "$ISVC_NAME" --ignore-not-found
    render_policy | k delete -f - --ignore-not-found
    ;;
  traffic)
    entities=${2:?entities file required} name=${3:?split name required} evidence=${4:?evidence dir required}
    config=$configs/$name.json
    if [ -f "$name" ]; then config=$name name=$(basename "$name" .json); fi
    PYTHONPATH=$root python3 -m ops.experiments.ml_ab_traffic \
      --url "${FRAUD_API_URL:-http://127.0.0.1:18080}/v1/fraud/predict" \
      --entities "$entities" --config "$config" --out "$evidence/$name" \
      --repeat "${TRAFFIC_REPEAT:-2}" --workers "${TRAFFIC_WORKERS:-1}"
    ;;
  remove)
    k -n ml-platform rollout undo deployment/fraud-api ${PRE_AB_REVISION:+--to-revision=$PRE_AB_REVISION}
    k -n ml-platform rollout status deployment/fraud-api --timeout=300s
    k -n ml-platform delete configmap fraud-api-ab --ignore-not-found
    k -n fraud-serving delete inferenceservice fraud-detector-v2 --ignore-not-found
    k delete -f "$serving/network-policy-candidate.yaml" --ignore-not-found
    ;;
  *) die "unknown action $action" ;;
esac
