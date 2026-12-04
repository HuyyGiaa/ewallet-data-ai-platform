-- CDC source table of the e-wallet application (local / GKE CDC Postgres).
-- Debezium reads its WAL; contract: data_platform/streaming/contracts/cdc.py.
--
-- Columns are the canonical V2 transaction columns, unchanged:
--   * IDs are TEXT: copied from the canonical source as-is (no UUID re-encoding);
--   * amounts/balances are DOUBLE PRECISION: bit-identical to the float64
--     canonical Parquet columns (NUMERIC would round, and Debezium would encode it);
--   * "timestamp" is the business event time and ingested_at the ingestion time,
--     both TIMESTAMPTZ so Debezium emits unambiguous UTC ISO-8601 strings.
-- REPLICA IDENTITY FULL makes deletes carry the full before image, which is
-- the only place the affected user/account/device/merchant can be read from.

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    type VARCHAR(20) NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    currency VARCHAR(10) NOT NULL DEFAULT 'VND',
    status VARCHAR(20) NOT NULL,
    channel VARCHAR(20) NOT NULL,
    old_balance DOUBLE PRECISION NOT NULL,
    new_balance DOUBLE PRECISION NOT NULL,
    merchant_id TEXT,
    counterparty_account_id TEXT,
    "timestamp" TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE transactions REPLICA IDENTITY FULL;
