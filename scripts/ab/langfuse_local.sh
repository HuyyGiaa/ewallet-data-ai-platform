#!/usr/bin/env bash
# AB-1 local Langfuse (infra/docker/langfuse-local/compose.yaml). Laptop only; never targets GKE.
#
#   langfuse_local.sh up       generate secrets once (mode 600, outside the repo), start, wait for the API
#   langfuse_local.sh status   container state and API health
#   langfuse_local.sh down     stop the containers, keep the volumes (prompt versions survive)
#   langfuse_local.sh purge    stop and delete the volumes and the env file
#
# The env file holds LANGFUSE_BASE_URL, LANGFUSE_PUBLIC_KEY, LANGFUSE_SECRET_KEY and the UI login.
# Load it with:  set -a; . "$(scripts/ab/langfuse_local.sh env-file)"; set +a
# Nothing secret is printed. Needs ~4.8 GiB free memory at the caps in the compose file.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
COMPOSE=$ROOT/infra/docker/langfuse-local/compose.yaml
STATE=${EWALLET_AB1_STATE:-$HOME/.local/state/ewallet-ab1}
ENV_FILE=$STATE/langfuse.env
URL=http://127.0.0.1:13000

compose() { docker compose --env-file "$ENV_FILE" -f "$COMPOSE" "$@"; }

ensure_env() {
  [[ -f $ENV_FILE ]] && return
  mkdir -p "$STATE" && chmod 700 "$STATE"
  umask 077
  rand() { openssl rand -hex "$1"; }
  cat >"$ENV_FILE" <<EOF
LANGFUSE_BASE_URL=$URL
LANGFUSE_PUBLIC_KEY=pk-lf-$(rand 16)
LANGFUSE_SECRET_KEY=sk-lf-$(rand 24)
LF_UI_EMAIL=ab1-owner@ewallet.local
LF_UI_PASSWORD=$(rand 12)
LF_POSTGRES_PASSWORD=$(rand 16)
LF_CLICKHOUSE_PASSWORD=$(rand 16)
LF_MINIO_PASSWORD=$(rand 16)
LF_REDIS_PASSWORD=$(rand 16)
LF_SALT=$(rand 16)
LF_ENCRYPTION_KEY=$(rand 32)
LF_NEXTAUTH_SECRET=$(rand 32)
EOF
  echo "langfuse_local: wrote secrets to $ENV_FILE (mode 600)"
}

wait_api() {
  for _ in $(seq 1 90); do
    if curl -fsS "$URL/api/public/health" >/dev/null 2>&1; then
      echo "langfuse_local: API healthy at $URL"; return 0
    fi
    sleep 5
  done
  echo "langfuse_local: API not healthy after 450 s" >&2; return 1
}

avail_gib() { awk '/MemAvailable/ {printf "%d", $2/1048576}' /proc/meminfo; }

case ${1:-} in
  up)
    if (( $(avail_gib) < 6 )); then
      echo "langfuse_local: only $(avail_gib) GiB available; need 6 (caps total ~4.8 GiB). Refusing." >&2; exit 1
    fi
    ensure_env
    compose up -d
    wait_api
    ;;
  status)
    [[ -f $ENV_FILE ]] || { echo "langfuse_local: not initialised"; exit 1; }
    compose ps --format 'table {{.Service}}\t{{.State}}\t{{.Status}}'
    curl -fsS "$URL/api/public/health" && echo
    ;;
  down)
    compose down
    ;;
  purge)
    [[ -f $ENV_FILE ]] && compose down -v
    rm -f "$ENV_FILE"
    echo "langfuse_local: volumes and env file removed"
    ;;
  env-file)
    echo "$ENV_FILE"
    ;;
  *)
    sed -n '2,12p' "$0"; exit 2
    ;;
esac
