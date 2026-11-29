#!/usr/bin/env bash
# AB-2.2 disposable PostgreSQL 17 for tests/abtest/test_store_pg.py. Laptop only, never production.
#
#   pg_local.sh up      start container ewallet-ab2-pg (data on tmpfs, no volume, loopback port only)
#   pg_local.sh test    up, run the AB-2.2 store tests, always remove the container afterwards
#   pg_local.sh down    remove only the container this script created (name AND label must match)
#   pg_local.sh env-file
#
# The superuser password is random per start and lives in an env file outside the repository (mode 600);
# the tests create a throw-away database per test case and log in as the ab_* roles. No other container,
# volume or database is read or changed.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NAME=ewallet-ab2-pg
LABEL=ewallet.io/ab2-pg=disposable
IMAGE=docker.io/library/postgres:17
STATE=${EWALLET_AB2_STATE:-$HOME/.local/state/ewallet-ab2}
ENV_FILE=$STATE/pg.env

ours() { [[ "$(docker inspect -f '{{index .Config.Labels "ewallet.io/ab2-pg"}}' "$NAME" 2>/dev/null)" == disposable ]]; }

up() {
  if docker inspect "$NAME" >/dev/null 2>&1; then
    ours || { echo "pg_local: a container named $NAME exists without our label; refusing to touch it" >&2; exit 1; }
    echo "pg_local: $NAME is already running"; return
  fi
  mkdir -p "$STATE" && chmod 700 "$STATE"
  local password; password=$(openssl rand -hex 24)
  docker run -d --rm --name "$NAME" --label "$LABEL" -e POSTGRES_PASSWORD="$password" \
    --tmpfs /var/lib/postgresql/data:rw,size=512m -p 127.0.0.1::5432 "$IMAGE" >/dev/null
  for _ in $(seq 1 60); do
    docker exec "$NAME" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 && break
    sleep 1
  done
  docker exec "$NAME" pg_isready -U postgres -h 127.0.0.1 >/dev/null
  local port; port=$(docker port "$NAME" 5432/tcp | head -1 | awk -F: '{print $NF}')
  ( umask 077; printf 'AB_PG_TEST_DSN=postgresql://postgres:%s@127.0.0.1:%s/postgres\n' "$password" "$port" >"$ENV_FILE" )
  echo "pg_local: $NAME ready on 127.0.0.1:$port (DSN in $ENV_FILE)"
}

down() {
  if docker inspect "$NAME" >/dev/null 2>&1; then
    ours || { echo "pg_local: $NAME is not ours; leaving it alone" >&2; exit 1; }
    docker rm -f "$NAME" >/dev/null
    echo "pg_local: removed $NAME"
  fi
  rm -f "$ENV_FILE"
}

case ${1:-} in
  up) up ;;
  down) down ;;
  env-file) echo "$ENV_FILE" ;;
  test)
    up
    trap down EXIT
    set -a; . "$ENV_FILE"; set +a
    cd "$ROOT"
    uv run --locked --project infra/docker/llm-agent-tooling --group test python -m pytest -q tests/abtest/test_store_pg.py
    ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
