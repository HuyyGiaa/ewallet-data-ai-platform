"""Independent Delta oracle for the Fraud API -> Redis -> KServe path.

Three steps, each in the environment that has its dependencies:

``collect`` (stdlib, any env): send each fitted entity to the Fraud API and read the same
entity's 31 online features back through the Feature API (same Redis DB 0, same registry).

``delta-rows`` (feast_prep env, DuckDB): for every entity key, the point-in-time row of
the canonical feature table (latest ``event_timestamp`` <= the request time). Read-only.

``compare`` (ml env, MLflow): online values must equal the Delta values; the Delta values
go through the serving assembler and the baked model locally, and that score must equal
the score the Fraud API returned. Verified on GKE 2026-12-07 (300 entities, 0 mismatches,
max |diff| 0.0).
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any, Mapping

from ops.experiments.ml_ab_traffic import http_sender

KEYS = {"user": "user_id", "account": "account_id", "device": "device_id", "merchant": "merchant_id"}


def same_value(online: Any, delta: Any) -> bool:
    """Equal values, with nulls equal only to nulls and floats compared to 1e-9."""
    if online is None or delta is None:
        return online is None and delta is None
    return math.isclose(float(online), float(delta), rel_tol=1e-9, abs_tol=1e-9)


def collect(entities: list[Mapping[str, Any]], fraud_api: str, feature_api: str, out: Path,
            feature_names: list[str] | None = None) -> dict:
    """``feature_names`` (the 31 historical columns) lets this step run with the standard library only."""
    if feature_names is None:
        from ai_platform.inference.contracts import HISTORICAL_FEATURE_COLUMNS as feature_names

    predict = http_sender(f"{fraud_api}/v1/fraud/predict")
    lookup = http_sender(f"{feature_api}/v1/features/lookup")
    statuses: dict[str, int] = {}
    with out.open("w", encoding="utf-8") as handle:
        for entity in entities:
            served_status, served = predict(entity)
            names = [c for c in feature_names if entity.get("merchant_id") or not c.startswith("merchant_")]
            request = {key: entity.get(key) for key in (*KEYS.values(), "event_timestamp")}
            online_status, online = lookup({**request, "feature_names": names})
            key = f"{served_status}/{online_status}"
            statuses[key] = statuses.get(key, 0) + 1
            handle.write(json.dumps({"entity": entity, "predict_status": served_status, "served": served,
                                     "lookup_status": online_status, "online": online}) + "\n")
    return {"entities": len(entities), "statuses": statuses}


def delta_rows(collected: list[Mapping[str, Any]], features_root: Path, out: Path) -> dict:
    import duckdb

    connection = duckdb.connect()
    connection.sql("LOAD delta")
    result: dict[str, dict[str, Any]] = {}
    for view, key in KEYS.items():
        wanted = [(row["entity"][key], row["entity"]["event_timestamp"]) for row in collected if row["entity"].get(key)]
        connection.execute("create or replace temp table wanted(k varchar, ts timestamptz)")
        connection.executemany("insert into wanted values (?, ?)", wanted)
        frame = connection.execute(
            f"""select * exclude (rn) from (
                  select wanted.k as _k, t.*, row_number() over (partition by wanted.k, wanted.ts
                         order by t.event_timestamp desc, t.created desc) rn
                  from wanted join delta_scan(?) t on t.{key} = wanted.k and t.event_timestamp <= wanted.ts)
                where rn = 1""",
            [str(features_root / f"feat_{view}_behavior")],
        ).df()
        for record in frame.astype(object).where(frame.notna(), None).to_dict("records"):
            result.setdefault(view, {})[record["_k"]] = {
                name: value.isoformat() if hasattr(value, "isoformat") else value
                for name, value in record.items() if not name.startswith("_")
            }
    out.write_text(json.dumps(result), encoding="utf-8")
    return {view: len(rows) for view, rows in result.items()}


def compare(collected: list[Mapping[str, Any]], delta: Mapping[str, Mapping[str, Any]], model_dir: Path) -> dict:
    from datetime import datetime

    import mlflow.pyfunc
    import numpy as np
    import pandas as pd

    from ai_platform.inference.assembler import CanonicalFeatureAssembler, HistoricalFeatureSet
    from ai_platform.inference.contracts import HISTORICAL_FEATURE_COLUMNS, MODEL_INPUT_COLUMNS
    from ai_platform.inference.schemas import FraudPredictionRequest

    assembler = CanonicalFeatureAssembler()
    vectors, mismatches = [], []
    for row in collected:
        entity, online = row["entity"], row["online"]["features"]
        values, stamps = {}, {}
        for column in HISTORICAL_FEATURE_COLUMNS:
            view_name, feature = column.split("__")
            view = view_name.split("_")[0]
            if view == "merchant" and not entity.get("merchant_id"):
                values[column], stamps[column] = None, None
                continue
            source = delta[view][entity[KEYS[view]]]
            values[column] = source[feature]
            stamps[column] = datetime.fromisoformat(source["event_timestamp"])
            if not same_value(online.get(column), source[feature]):
                mismatches.append({"transaction_id": entity["transaction_id"], "column": column,
                                   "online": online.get(column), "delta": source[feature]})
        vector = assembler.assemble(FraudPredictionRequest(**entity), HistoricalFeatureSet(values, stamps))
        vectors.append(vector.as_dict())
    frame = pd.DataFrame(vectors)[list(MODEL_INPUT_COLUMNS)]
    for column in frame.columns:  # the dtypes the V2 wire sends (signature: double, string, boolean)
        if column in ("type", "channel"):
            continue
        frame[column] = frame[column].astype(bool if column == "merchant_present" else "float64")
    local = mlflow.pyfunc.load_model(str(model_dir)).predict(frame)["fraud_probability"].to_numpy()
    served = np.array([row["served"]["fraud_probability"] for row in collected])
    difference = np.abs(local - served)
    return {"entities": len(collected), "served_versions": sorted({str(r["served"].get("model_version")) for r in collected}),
            "online_vs_delta_value_mismatches": len(mismatches), "mismatch_examples": mismatches[:10],
            "oracle_vs_served_max_abs_prob_diff": float(difference.max()) if len(difference) else None,
            "verdict": "PASS" if collected and not mismatches and float(difference.max()) <= 1e-9 else "FAIL"}


def _jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    step = sub.add_parser("collect")
    step.add_argument("--entities", type=Path, required=True)
    step.add_argument("--limit", type=int, default=300)
    step.add_argument("--fraud-api", default="http://127.0.0.1:18080")
    step.add_argument("--feature-api", default="http://127.0.0.1:18081")
    step.add_argument("--feature-names", type=Path, help="JSON list of the 31 historical columns")
    step.add_argument("--out", type=Path, required=True)
    step = sub.add_parser("delta-rows")
    step.add_argument("--collected", type=Path, required=True)
    step.add_argument("--features-root", type=Path, required=True)
    step.add_argument("--out", type=Path, required=True)
    step = sub.add_parser("compare")
    step.add_argument("--collected", type=Path, required=True)
    step.add_argument("--delta", type=Path, required=True)
    step.add_argument("--model-dir", type=Path, required=True, help="<bake dir>/models/fraud/model")
    step.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "collect":
        names = json.loads(args.feature_names.read_text()) if args.feature_names else None
        result = collect(_jsonl(args.entities)[: args.limit], args.fraud_api, args.feature_api, args.out, names)
    elif args.command == "delta-rows":
        result = delta_rows(_jsonl(args.collected), args.features_root, args.out)
    else:
        result = compare(_jsonl(args.collected), json.loads(args.delta.read_text(encoding="utf-8")), args.model_dir)
        args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))
    return 0 if result.get("verdict", "PASS") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
