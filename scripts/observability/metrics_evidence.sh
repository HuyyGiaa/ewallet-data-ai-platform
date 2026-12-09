#!/usr/bin/env bash
# Keep the observed Prometheus time series after GKE sleeps (OD-6).
#
# The in-cluster Prometheus stores its TSDB in an emptyDir (/tmp/prometheus, 24 h): a
# sleep deletes the pod and its data. `export` copies the TSDB as it is (blocks, head
# chunks, WAL) together with the dashboards and Prometheus config that were live.
# `replay` serves that copy on this workstation with the same Prometheus and Grafana
# images and the same dashboards: the panels show the recorded samples, nothing is
# regenerated. Both ports bind to 127.0.0.1 only; Grafana allows anonymous Viewer access.
#
# usage:
#   metrics_evidence.sh export <evidence-dir>      needs KUBE_CONTEXT (cluster awake)
#   metrics_evidence.sh replay <evidence-dir>      Prometheus :19090, Grafana :13000
#   metrics_evidence.sh stop
set -euo pipefail
action=${1:?action required: export, replay or stop}
root=$(cd "$(dirname "$0")/../.." && pwd)
ns=ewallet-agents
values=$root/infra/helm/llm-agent-platform/values.yaml
die() { echo "metrics_evidence: $*" >&2; exit 1; }
image() { python3 -c "import yaml,sys; print(yaml.safe_load(open('$values'))['observabilityStack'][sys.argv[1]]['image'])" "$1"; }

case "$action" in
  export)
    out=${2:?evidence dir required}; ctx=${KUBE_CONTEXT:?KUBE_CONTEXT required}
    mkdir -p "$out"
    k() { kubectl --context "$ctx" -n "$ns" "$@"; }
    pod=$(k get pod -l app.kubernetes.io/name=prometheus -o jsonpath='{.items[0].metadata.name}')
    k get pod "$pod" -o json > "$out/prometheus-pod.json"
    k exec "$pod" -- tar -C /tmp -cf - prometheus | gzip > "$out/prometheus-tsdb.tar.gz"
    gzip -t "$out/prometheus-tsdb.tar.gz"
    k get configmap llm-agent-dashboards -o json > "$out/llm-agent-dashboards.json"
    k get configmap observability-config -o jsonpath='{.data.prometheus\.yaml}' > "$out/prometheus.yaml"
    date -u +%Y-%m-%dT%H:%M:%SZ > "$out/exported-at.txt"
    (cd "$out" && sha256sum prometheus-tsdb.tar.gz llm-agent-dashboards.json prometheus.yaml prometheus-pod.json > SHA256SUMS)
    ls -l "$out"
    ;;
  replay)
    src=${2:?evidence dir required}
    (cd "$src" && sha256sum -c SHA256SUMS) || die "evidence checksum mismatch"
    work=$(mktemp -d "${TMPDIR:-/tmp}/metrics-replay.XXXXXX")
    mkdir -p "$work/tsdb" "$work/dashboards" "$work/provisioning/datasources" "$work/provisioning/dashboards"
    tar -C "$work/tsdb" -xzf "$src/prometheus-tsdb.tar.gz"   # a working copy: the evidence file stays untouched
    rm -f "$work/tsdb/prometheus/lock"
    python3 - "$src/llm-agent-dashboards.json" "$work/dashboards" <<'EOF'
import json, sys, pathlib
for name, body in json.load(open(sys.argv[1]))["data"].items():
    pathlib.Path(sys.argv[2], name).write_text(body)
EOF
    cat > "$work/provisioning/datasources/datasources.yaml" <<'EOF'
apiVersion: 1
datasources:
  - {name: Prometheus, uid: prometheus, type: prometheus, access: proxy, url: 'http://127.0.0.1:19090', isDefault: true}
EOF
    cat > "$work/provisioning/dashboards/dashboards.yaml" <<'EOF'
apiVersion: 1
providers:
  - {name: ewallet, folder: E-Wallet, type: file, options: {path: /var/lib/grafana/dashboards}}
EOF
    printf 'global: {}\n' > "$work/prometheus.yaml"   # no scrape job: only the recorded samples are served
    chmod -R a+rwX "$work"
    docker run -d --name ewallet-metrics-replay-prometheus --network host --user 65534:65534 \
      -v "$work/tsdb/prometheus:/prometheus" -v "$work/prometheus.yaml:/etc/replay/prometheus.yaml:ro" "$(image prometheus)" \
      --storage.tsdb.path=/prometheus --storage.tsdb.retention.time=10y --config.file=/etc/replay/prometheus.yaml \
      --web.listen-address=127.0.0.1:19090 >/dev/null
    docker run -d --name ewallet-metrics-replay-grafana --network host \
      -e GF_SERVER_HTTP_ADDR=127.0.0.1 -e GF_SERVER_HTTP_PORT=13000 \
      -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer -e GF_AUTH_DISABLE_LOGIN_FORM=false \
      -v "$work/provisioning:/etc/grafana/provisioning:ro" -v "$work/dashboards:/var/lib/grafana/dashboards:ro" \
      "$(image grafana)" >/dev/null
    echo "$work" > "${TMPDIR:-/tmp}/ewallet-metrics-replay.path"
    echo "Prometheus http://127.0.0.1:19090  Grafana http://127.0.0.1:13000 (working copy $work)"
    ;;
  stop)
    docker rm -f ewallet-metrics-replay-prometheus ewallet-metrics-replay-grafana >/dev/null 2>&1 || true
    path=${TMPDIR:-/tmp}/ewallet-metrics-replay.path
    if [ -f "$path" ]; then rm -rf "$(cat "$path")"; rm -f "$path"; fi
    ;;
  *) die "unknown action $action" ;;
esac
