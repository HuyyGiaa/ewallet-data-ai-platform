"""Batch monitoring of one canonical data window with one registered model.

This is batch monitoring: the window is rebuilt from the canonical lakehouse by
the same preparation code as training (``ai_platform.ml.training.canonical``)
and scored with the model. It is not monitoring of live prediction traffic,
which needs a prediction log the platform does not have yet.

Writes ``decision.json`` and one MLflow run in the ``fraud-monitoring``
experiment (PSI per input and score, PR-AUC and recall at 1% FPR when the
window has both label classes, the decision and the window).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import mlflow
import pandas as pd

from ai_platform.ml.modeling.evaluation import gate_metrics
from ai_platform.ml.monitoring.drift import evaluate_drift
from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS
from ai_platform.ml.training.derived import add_derived_features

MONITORING_EXPERIMENT = "fraud-monitoring"


def resolve_version(client: mlflow.MlflowClient, model_name: str, alias: str):
    """An alias, or ``latest`` (MLflow's reserved name for the newest version)."""
    if alias != "latest":
        return client.get_model_version_by_alias(model_name, alias)
    versions = client.search_model_versions(f"name='{model_name}'")
    return max(versions, key=lambda v: int(v.version))


def load_window(path: Path) -> pd.DataFrame:
    parts = sorted(path.glob("split=*/*.parquet"))
    if not parts:
        raise ValueError(f"no window rows under {path}")
    return pd.concat((pd.read_parquet(part) for part in parts), ignore_index=True)


def apply_synthetic_shift(frame: pd.DataFrame, amount_factor: float) -> pd.DataFrame:
    """Demonstration only: scale ``amount`` and recompute the derived inputs."""
    shifted = frame.copy()
    shifted["amount"] = shifted["amount"] * amount_factor
    return add_derived_features(shifted)


def monitor(
    *,
    window: Path,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    window_start: str,
    window_end: str,
    synthetic_amount_factor: float = 1.0,
) -> dict[str, object]:
    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.MlflowClient()
    version = resolve_version(client, model_name, model_alias)
    baseline = mlflow.artifacts.load_dict(f"runs:/{version.run_id}/monitoring/baseline.json")
    manifest = json.loads((window / "manifest.json").read_text(encoding="utf-8"))
    frame = load_window(window)
    synthetic = synthetic_amount_factor != 1.0
    if synthetic:
        frame = apply_synthetic_shift(frame, synthetic_amount_factor)
    model = mlflow.pyfunc.load_model(f"models:/{model_name}/{version.version}")
    scores = model.predict(frame[list(MODEL_FEATURE_COLUMNS)])["fraud_probability"].to_numpy()
    drift = evaluate_drift(baseline, frame, scores)
    labels = frame["label"].to_numpy()
    performance = gate_metrics(labels, scores) if len(set(labels)) == 2 else None
    decision = {
        "status": drift["status"],
        "retrain": drift["status"] == "BREACH",
        "window_start": window_start,
        "window_end": window_end,
        "rows": int(len(frame)),
        "model_name": model_name,
        "model_alias": model_alias,
        "model_version": str(version.version),
        "synthetic_amount_factor": synthetic_amount_factor,
        "synthetic_shift": synthetic,
        "window_source_versions": manifest["source_versions"],
        "window_feature_table_versions": manifest["feature_table_versions"],
        "drift": drift,
        "performance": performance,
    }
    mlflow.set_experiment(MONITORING_EXPERIMENT)
    with mlflow.start_run(run_name=f"monitor-{window_start}-{window_end}") as run:
        mlflow.set_tags({
            "monitoring_type": "batch",
            "decision": drift["status"],
            "window_start": window_start,
            "window_end": window_end,
            "model_version": str(version.version),
            "synthetic_shift": str(synthetic).lower(),
        })
        mlflow.log_metrics({"max_psi": drift["max_psi"], "rows": len(frame),
                            **({"score_psi": drift["score_psi"]} if drift["score_psi"] is not None else {}),
                            **({f"window_{k}": v for k, v in performance.items()} if performance else {})})
        mlflow.log_dict(decision, "monitoring/decision.json")
        decision["mlflow_run_id"] = run.info.run_id
    return decision


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--window", type=Path, required=True)
    parser.add_argument("--tracking-uri", required=True)
    parser.add_argument("--model-name", default="fraud-detector")
    parser.add_argument("--model-alias", default="latest")
    parser.add_argument("--window-start", required=True)
    parser.add_argument("--window-end", required=True)
    parser.add_argument("--synthetic-amount-factor", type=float, default=1.0)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    decision = monitor(
        window=args.window, tracking_uri=args.tracking_uri, model_name=args.model_name,
        model_alias=args.model_alias, window_start=args.window_start, window_end=args.window_end,
        synthetic_amount_factor=args.synthetic_amount_factor,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(decision, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({k: decision[k] for k in ("status", "retrain", "model_version", "rows")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
