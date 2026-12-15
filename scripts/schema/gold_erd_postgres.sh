#!/usr/bin/env bash
# Local PostgreSQL holding only the Silver and Gold DDL (no data), for the DBeaver ER diagrams.
#
#   scripts/schema/gold_erd_postgres.sh up     # start, then load silver_postgres.sql and gold_postgres.sql
#   scripts/schema/gold_erd_postgres.sh down   # stop and remove the container
#
# DBeaver: host localhost, port 55433, database gold_erd, user postgres, password postgres
# (local-only container bound to 127.0.0.1). Open schema silver_zone or gold_zone > View Diagram.
# Regenerate the DDL first with: python -m data_platform.schema.render_gold_erd
set -euo pipefail

name=edai1-gold-erd-postgres
port=${GOLD_ERD_PORT:-55433}
erd=data_platform/schema/generated/erd

case ${1:-} in
  up)
    docker run -d --name "$name" -p "127.0.0.1:${port}:5432" \
      -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=gold_erd pgvector/pgvector:0.8.1-pg17 >/dev/null
    until docker exec "$name" pg_isready -U postgres -d gold_erd >/dev/null 2>&1; do sleep 1; done
    sleep 2  # the image restarts once after init
    until docker exec "$name" pg_isready -U postgres -d gold_erd >/dev/null 2>&1; do sleep 1; done
    for ddl in "$erd/silver_postgres.sql" "$erd/gold_postgres.sql"; do
      docker exec -i "$name" psql -v ON_ERROR_STOP=1 -q -U postgres -d gold_erd < "$ddl"
    done
    docker exec "$name" psql -U postgres -d gold_erd -Atc \
      "select table_schema || ': ' || count(*) || ' tables' from information_schema.tables
       where table_schema in ('silver_zone', 'gold_zone') group by table_schema"
    ;;
  down)
    docker rm -f "$name" >/dev/null && echo "removed $name"
    ;;
  *)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
