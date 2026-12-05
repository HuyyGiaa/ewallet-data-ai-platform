"""Send one canonical training-set row to a KServe fraud predictor (V2).

Reuses the Fraud API client: metadata and signature check, ``/ready``, one
inference, and the response must carry ``--model-version``. Used by
``scripts/mlops/serve_model.sh predict`` (through a port-forward on GKE) and by
the local container check.

    uv run --locked --project ai_platform/inference python ops/mlops/predict_row.py \\
      --url http://127.0.0.1:18081 --model-version 2 --rows <split=test/part-00000.parquet>
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
from datetime import timezone
from pathlib import Path

import pandas as pd

from ai_platform.inference.assembler import ModelInputVector
from ai_platform.inference.contracts import MODEL_INPUT_COLUMNS
from ai_platform.inference.kserve import KServeV2Client
from ai_platform.inference.wire import FraudV2WireContract


def row_vector(row: pd.Series) -> ModelInputVector:
    values = tuple(
        None if isinstance(row[c], float) and math.isnan(row[c]) else row[c].item()
        if hasattr(row[c], "item") else row[c]
        for c in MODEL_INPUT_COLUMNS
    )
    timestamp = pd.Timestamp(row["event_timestamp"]).to_pydatetime().astimezone(timezone.utc)
    return ModelInputVector(columns=MODEL_INPUT_COLUMNS, values=values, feature_timestamp=timestamp)


async def predict(url: str, model_version: str, row: pd.Series) -> dict[str, object]:
    client = KServeV2Client(
        base_url=url, model_name="fraud-detector", model_version=model_version,
        timeout_seconds=10, wire_contract=FraudV2WireContract(),
    )
    ready = await client.ready()
    prediction = await client.predict(row_vector(row), correlation_id="ml-r1-acceptance")
    return {
        "ready": ready,
        "transaction_id": str(row["transaction_id"]),
        "label": int(row["label"]),
        "fraud_probability": prediction.fraud_probability,
        "fraud_prediction": prediction.fraud_prediction,
        "model_version": prediction.model_version,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--rows", type=Path, required=True, help="training-set split parquet")
    parser.add_argument("--index", type=int, default=0)
    args = parser.parse_args(argv)
    row = pd.read_parquet(args.rows).iloc[args.index]
    print(json.dumps(asyncio.run(predict(args.url, args.model_version, row)), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
