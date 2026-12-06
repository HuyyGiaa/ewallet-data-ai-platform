#!/bin/bash
# Init script of cdc-postgres (runs once, on an empty data directory, after
# 01-transactions.sql). Least-privilege Debezium role and the publication it reads.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -v pw="$REPLICATOR_PASSWORD" -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
CREATE ROLE cdc_replicator WITH LOGIN REPLICATION PASSWORD :'pw';
GRANT SELECT ON transactions TO cdc_replicator;
CREATE PUBLICATION ewallet_cdc FOR TABLE transactions;
SQL
