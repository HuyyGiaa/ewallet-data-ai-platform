"""Small canonical-shaped Delta lakehouse for ML-R1 local tests and the local E2E run.

Writes ``features/feat_*`` (entity key, ``event_timestamp``, the 31 features,
``created``) and ``silver/{transactions,fraud_labels}`` with the column names
the canonical tables use. Values are synthetic: fraud rows get larger amounts
and higher velocity so the existing candidates learn something.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

from ai_platform.features.feast.schema import FEATURE_SPECS

START = pd.Timestamp("2026-01-01", tz="UTC")
END = pd.Timestamp("2026-05-31 23:59:59", tz="UTC")


def build_fixture(
    root: Path, transactions: int = 300_000, seed: int = 7, users: int = 3_000, merchants: int = 60
) -> dict[str, str]:
    """Synthetic canonical-shaped lakehouse. The 5 GB dataset has about 8
    transactions per user and 270 per merchant; pass ``users`` and
    ``merchants`` to match that density for a memory test."""
    rng = np.random.default_rng(seed)
    span_us = (END - START).value // 1000
    micros = np.sort(rng.integers(0, span_us, transactions)) + START.value // 1000
    timestamps = pd.to_datetime(micros, unit="us", utc=True)
    fraud = rng.random(transactions) < 0.08
    users = rng.integers(0, users, transactions)
    merchant = np.where(rng.random(transactions) < 0.8, rng.integers(0, merchants, transactions), -1)
    tx = pd.DataFrame(
        {
            "transaction_id": [f"tx-{i:07d}" for i in range(transactions)],
            "user_id": [f"u-{u}" for u in users],
            "account_id": [f"a-{u}-{u % 2}" for u in users],
            "device_id": [f"d-{u}" for u in users],
            "merchant_id": [f"m-{m}" if m >= 0 else None for m in merchant],
            "amount": np.round(rng.gamma(2.0, 50.0, transactions) * np.where(fraud, 4.0, 1.0), 2),
            "type": np.where(merchant >= 0, "payment", "transfer"),
            "channel": rng.choice(["app", "web", "qr"], transactions),
            "timestamp": timestamps,
        }
    )
    labels = pd.DataFrame(
        {
            "transaction_id": tx["transaction_id"],
            "label": fraud.astype("int32"),
            "fraud_type": np.where(
                fraud, rng.choice(["velocity", "amount_anomaly", "account_takeover", "merchant_burst"], transactions), None
            ),
        }
    )
    paths = {"root": str(root)}
    silver = root / "silver"
    write_deltalake(str(silver / "transactions"), pa.Table.from_pandas(tx, preserve_index=False))
    write_deltalake(str(silver / "fraud_labels"), pa.Table.from_pandas(labels, preserve_index=False))
    paths["transactions"] = str(silver / "transactions")
    paths["labels"] = str(silver / "fraud_labels")

    signal = np.where(fraud, 3.0, 1.0)
    for view, spec in FEATURE_SPECS.items():
        key = spec["entity_key"]
        rows = tx if view != "merchant_behavior" else tx[tx["merchant_id"].notna()]
        n = len(rows)
        scale = signal[rows.index.to_numpy()]
        frame = pd.DataFrame({key: rows[key].to_numpy(), "event_timestamp": rows["timestamp"].to_numpy()})
        for feature in spec["features"]:
            if feature in spec["integer_features"]:
                frame[feature] = rng.poisson(2.0 * scale, n).astype("int64")
            else:
                values = rng.gamma(2.0, 20.0, n) * scale
                if "_avg_amount_" in feature or "_std_amount_" in feature:
                    values[rng.random(n) < 0.02] = np.nan  # present-but-null, as in DP3
                frame[feature] = values
        frame["created"] = frame["event_timestamp"]
        target = root / "features" / spec["table"]
        write_deltalake(str(target), pa.Table.from_pandas(frame, preserve_index=False))
    paths["features"] = str(root / "features")
    return paths


if __name__ == "__main__":
    import sys

    sizes = [int(value) for value in sys.argv[2:]]  # transactions [users merchants]
    print(build_fixture(Path(sys.argv[1]), *sizes[:1], 7, *sizes[1:3]))
