#!/usr/bin/env bash
# ML A/B traffic from a temporary pod inside the cluster: requests go to the Service DNS
# names, so a laptop port-forward is not in the measured path (a dropped forward would
# otherwise appear as failed requests of the control arm).
#
# usage:
#   ml_ab_incluster.sh up
#   ml_ab_incluster.sh refit   <entities.jsonl> <out.jsonl>               # fraud_entities prepare
#   ml_ab_incluster.sh traffic <entities.jsonl> <experiment-STAGE.json> <evidence-dir>
#   ml_ab_incluster.sh oracle-collect <entities.jsonl> <limit> <out.jsonl>    # serving_oracle collect
#   ml_ab_incluster.sh down
#
# Env: KUBE_CONTEXT (required), EXP_APPROVED=yes, FRAUD_URL (default: production fraud-api), TRAFFIC_REPEAT (default 2),
#      TRAFFIC_WORKERS (default 1), REFIT_WORKERS (default 8).
# The run is detached inside the pod and polled with short execs, so a dropped exec
# stream does not lose the run. Output: <evidence-dir>/<config name>/{requests.jsonl,summary.json}.
set -euo pipefail
action=${1:?action required: up, refit, traffic or down}
root=$(cd "$(dirname "$0")/../.." && pwd)
ns=ml-platform pod=ml-ab-traffic-runner
[ "${EXP_APPROVED:-}" = yes ] || { echo "set EXP_APPROVED=yes" >&2; exit 2; }
ctx=${KUBE_CONTEXT:?KUBE_CONTEXT required}
k() { kubectl --context "$ctx" "$@"; }
retry() {  # retry <command...>: the laptop link to the API server can reset; short calls are retried
  local attempt
  for attempt in 1 2 3 4 5 6; do "$@" && return 0; sleep $((attempt * 5)); done
  return 1
}
# FRAUD_URL selects another router, e.g. the isolated experiment (ml_ab_isolated.sh).
fraud_url=${FRAUD_URL:-http://fraud-api.ml-platform.svc.cluster.local/v1/fraud/predict}
feature_url=http://feature-api.ml-platform.svc.cluster.local

push() {  # push <local file> <pod path>, verified by sha256
  local want; want=$(sha256sum "$1" | cut -d' ' -f1)
  retry sh -c "kubectl --context '$ctx' -n $ns exec -i $pod -- sh -c 'cat > $2' < '$1' && \
    [ \"\$(kubectl --context '$ctx' -n $ns exec $pod -- sha256sum $2 | cut -d' ' -f1)\" = $want ]"
}
fetch() {  # fetch <pod path> <local file>, verified by sha256
  retry sh -c "kubectl --context '$ctx' -n $ns exec $pod -- cat $1 > '$2' && \
    [ \"\$(kubectl --context '$ctx' -n $ns exec $pod -- sha256sum $1 | cut -d' ' -f1)\" = \"\$(sha256sum '$2' | cut -d' ' -f1)\" ]"
}
detached() {  # detached <name> <command>: run inside the pod, wait for its exit file
  retry k -n "$ns" exec "$pod" -- rm -f "/tmp/$1.exit" "/tmp/$1.started"
  # the launch is retried, so it starts the command only once (guard file)
  retry k -n "$ns" exec "$pod" -- sh -c "[ -f /tmp/$1.started ] || { touch /tmp/$1.started; (cd /work && $2 > /tmp/$1.log 2>&1; echo \$? > /tmp/$1.exit) >/dev/null 2>&1 & }"
  until k -n "$ns" exec "$pod" -- test -f "/tmp/$1.exit" 2>/dev/null; do sleep 15; done
  retry k -n "$ns" exec "$pod" -- cat "/tmp/$1.log"
  return "$(retry k -n "$ns" exec "$pod" -- cat "/tmp/$1.exit")"
}

case "$action" in
  up)
    k -n "$ns" create configmap ml-ab-traffic-code \
      --from-file="$root/ops/experiments/__init__.py" --from-file="$root/ops/experiments/ab_stats.py" \
      --from-file="$root/ops/experiments/ml_ab_traffic.py" --from-file="$root/ops/experiments/fraud_entities.py" \
      --from-file="$root/ops/experiments/serving_oracle.py" \
      --from-file=ops_init.py="$root/ops/__init__.py"
    k -n "$ns" label configmap ml-ab-traffic-code ewallet.io/temporary=ml-ab-traffic
    k apply -f "$root/infra/kubernetes/load-test/ml-ab-traffic-runner.yaml"
    k -n "$ns" wait "pod/$pod" --for=condition=Ready --timeout=300s
    k -n "$ns" get pod "$pod" -o wide
    ;;
  refit)
    push "${2:?entities required}" /tmp/refit-in.jsonl
    detached refit "python -m ops.experiments.fraud_entities prepare --workers ${REFIT_WORKERS:-8} \
      --entities /tmp/refit-in.jsonl --feature-api $feature_url --out /tmp/refit-out.jsonl" || true
    fetch /tmp/refit-out.jsonl "${3:?out required}"
    fetch /tmp/refit-out.manifest.json "${3%.jsonl}.manifest.json"
    ;;
  traffic)
    entities=${2:?entities required} config=${3:?experiment config required} evidence=${4:?evidence dir required}
    name=$(basename "$config" .json)
    push "$entities" /tmp/entities.jsonl
    push "$config" "/tmp/$name.json"
    mkdir -p "$evidence/$name"
    status=0
    detached "traffic-$name" "python -m ops.experiments.ml_ab_traffic --url $fraud_url \
      --entities /tmp/entities.jsonl --config /tmp/$name.json --out /tmp/out-$name \
      --repeat ${TRAFFIC_REPEAT:-2} --workers ${TRAFFIC_WORKERS:-1}" || status=$?
    fetch "/tmp/out-$name/requests.jsonl" "$evidence/$name/requests.jsonl"
    fetch "/tmp/out-$name/summary.json" "$evidence/$name/summary.json"
    exit "$status"
    ;;
  oracle-collect)
    names=$(mktemp)
    (cd "$root" && "${PYTHON:-ai_platform/inference/.venv/bin/python}" -c \
      'import json; from ai_platform.inference.contracts import HISTORICAL_FEATURE_COLUMNS as c; print(json.dumps(list(c)))') > "$names"
    push "${2:?entities required}" /tmp/oracle-in.jsonl
    push "$names" /tmp/feature-names.json
    detached oracle "python -m ops.experiments.serving_oracle collect --entities /tmp/oracle-in.jsonl \
      --limit ${3:?limit required} --fraud-api http://fraud-api.ml-platform.svc.cluster.local \
      --feature-api $feature_url --feature-names /tmp/feature-names.json --out /tmp/oracle-out.jsonl"
    fetch /tmp/oracle-out.jsonl "${4:?out required}"
    ;;
  down)
    k -n "$ns" delete pod "$pod" --ignore-not-found
    k -n "$ns" delete configmap ml-ab-traffic-code --ignore-not-found
    ;;
  *) echo "unknown action $action" >&2; exit 2 ;;
esac
