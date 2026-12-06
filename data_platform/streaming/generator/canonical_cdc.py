"""SQL for bounded new CDC-source transactions that reference canonical entities.

``new`` reads canonical Silver ``transactions`` (read-only, newest ``event_date``
partition only) and takes the newest successful merchant payment: its user,
account, device and merchant are real canonical entities, and its ``new_balance``
is the account's latest balance. It prints INSERTs for ``--count`` new payments of
that same tuple, ``--spacing-seconds`` apart from now, with fresh transaction ids,
so the balances chain and no replacement entity is invented. New rows are told
apart from history by event time (after the cutover T0) and, in Bronze, by their
``_cdc_op``/``_cdc_version``.

``fail`` prints the UPDATE of a legitimate source correction: one transaction
becomes ``failed`` (its balance unchanged). Debezium emits it as an update; DP3
then corrects every later feature row whose window contained it.

    python -m data_platform.streaming.generator.canonical_cdc new \\
        --silver-uri gs://<bucket>/lakehouse-v2/silver/transactions --count 2 --amount 125000
    python -m data_platform.streaming.generator.canonical_cdc fail --transaction-id <id>
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone

COLUMNS = ("transaction_id", "account_id", "user_id", "device_id", "type", "amount", "currency", "status",
           "channel", "old_balance", "new_balance", "merchant_id", "counterparty_account_id", "timestamp",
           "ingested_at")


def latest_payment(silver_uri: str, storage_options=None) -> dict:
    """Newest successful merchant payment of the newest Silver ``event_date``."""
    import pyarrow.dataset as ds
    from deltalake import DeltaTable

    table = DeltaTable(silver_uri, storage_options=dict(storage_options or {}))
    newest = max(table.get_add_actions(flatten=True).column("partition.event_date").to_pylist())
    rows = table.to_pyarrow_dataset().to_table(
        columns=list(COLUMNS),
        filter=(ds.field("event_date") == newest) & (ds.field("status") == "success")
        & (ds.field("type") == "payment") & ds.field("merchant_id").is_valid(),
    ).to_pylist()
    if not rows:
        raise SystemExit(f"no successful merchant payment on {newest}")
    return max(rows, key=lambda row: (row["timestamp"], row["transaction_id"]))


def new_payments(source: dict, *, count: int, amount: float, spacing_seconds: float, now: datetime) -> list[dict]:
    if count < 1 or amount <= 0 or spacing_seconds <= 0:
        raise ValueError("count, amount and spacing must be positive")
    balance, rows = source["new_balance"], []
    for index in range(count):
        at = now + timedelta(seconds=spacing_seconds * index)
        rows.append({**{name: source[name] for name in ("account_id", "user_id", "device_id", "currency",
                                                         "channel", "merchant_id")},
                     "transaction_id": str(uuid.uuid4()), "type": "payment", "amount": amount,
                     "status": "success", "old_balance": balance, "new_balance": balance - amount,
                     "counterparty_account_id": None, "timestamp": at, "ingested_at": at})
        balance -= amount
    return rows


def _literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, datetime):
        return f"'{value.astimezone(timezone.utc).isoformat()}'"
    if isinstance(value, (int, float)):
        return repr(float(value))
    return "'" + str(value).replace("'", "''") + "'"


def insert_sql(row: dict) -> str:
    names = ", ".join(f'"{name}"' for name in COLUMNS)
    return f"INSERT INTO transactions ({names}) VALUES ({', '.join(_literal(row[name]) for name in COLUMNS)});"


def fail_sql(transaction_id: str) -> str:
    return (f"UPDATE transactions SET status = 'failed', new_balance = old_balance "
            f"WHERE transaction_id = {_literal(transaction_id)};")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    new = commands.add_parser("new")
    new.add_argument("--silver-uri", required=True)
    new.add_argument("--count", type=int, default=2)
    new.add_argument("--amount", type=float, default=125000.0)
    new.add_argument("--spacing-seconds", type=float, default=5.0)
    fail = commands.add_parser("fail")
    fail.add_argument("--transaction-id", required=True)
    args = parser.parse_args(argv)
    if args.command == "fail":
        print(fail_sql(args.transaction_id))
        return 0
    source = latest_payment(args.silver_uri)
    rows = new_payments(source, count=args.count, amount=args.amount, spacing_seconds=args.spacing_seconds,
                        now=datetime.now(timezone.utc))
    for row in rows:
        print(insert_sql(row))
    print(json.dumps({"source_transaction_id": source["transaction_id"], "source_timestamp": str(source["timestamp"]),
                      "entities": {name: source[name] for name in ("user_id", "account_id", "device_id", "merchant_id")},
                      "new_transaction_ids": [row["transaction_id"] for row in rows],
                      "timestamps": [row["timestamp"].isoformat() for row in rows]}), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
