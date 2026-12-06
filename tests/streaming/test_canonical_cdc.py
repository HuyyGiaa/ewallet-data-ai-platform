"""New CDC-source transactions reuse a canonical entity tuple and chain its balance."""

from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, timezone

from data_platform.streaming.generator.canonical_cdc import fail_sql, insert_sql, latest_payment, new_payments

try:
    import pyarrow as pa
    from deltalake import write_deltalake
except ImportError:  # pragma: no cover - environment dependent
    write_deltalake = None

UTC = timezone.utc


def _row(tx, day, hour, status="success", kind="payment", merchant="m1", balance=1000.0):
    at = datetime(2026, 5, day, hour, tzinfo=UTC)
    return {"transaction_id": tx, "account_id": f"a-{tx}", "user_id": f"u-{tx}", "device_id": f"d-{tx}",
            "type": kind, "amount": 10.0, "currency": "VND", "status": status, "channel": "app",
            "old_balance": balance + 10.0, "new_balance": balance, "merchant_id": merchant,
            "counterparty_account_id": None, "timestamp": at, "ingested_at": at, "event_date": date(2026, 5, day)}


@unittest.skipIf(write_deltalake is None, "deltalake not installed")
class CanonicalCdcTest(unittest.TestCase):
    def test_newest_day_payment_is_reused_and_balances_chain(self):
        rows = [{**_row("old", 30, 23), "counterparty_account_id": "a-x"}, _row("pick", 31, 10, balance=500.0),
                _row("failed", 31, 11, status="failed"), _row("deposit", 31, 12, kind="deposit"),
                _row("no-merchant", 31, 13, merchant=None)]
        with tempfile.TemporaryDirectory() as root:
            write_deltalake(root, pa.Table.from_pylist(rows), partition_by=["event_date"])
            source = latest_payment(root)
        self.assertEqual(source["transaction_id"], "pick")
        now = datetime(2026, 12, 5, 9, tzinfo=UTC)
        new = new_payments(source, count=2, amount=100.0, spacing_seconds=5, now=now)
        self.assertEqual([(r["old_balance"], r["new_balance"]) for r in new], [(500.0, 400.0), (400.0, 300.0)])
        self.assertEqual({(r["user_id"], r["account_id"], r["device_id"], r["merchant_id"]) for r in new},
                         {("u-pick", "a-pick", "d-pick", "m1")})
        self.assertNotIn("pick", {r["transaction_id"] for r in new})
        self.assertIn("'2026-12-05T09:00:05+00:00'", insert_sql(new[1]))
        self.assertIn("status = 'failed'", fail_sql("x'y"))
        self.assertIn("'x''y'", fail_sql("x'y"))


if __name__ == "__main__":
    unittest.main()
