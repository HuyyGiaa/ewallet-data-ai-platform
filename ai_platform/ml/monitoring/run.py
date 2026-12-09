"""Batch monitoring of one canonical data window with one registered model.

This is batch monitoring: the window is rebuilt from the canonical lakehouse by
the same preparation code as training (``ai_platform.ml.training.canonical``,
``purpose=monitoring``) and re-scored with the model. It is not monitoring of
live prediction traffic, which needs a prediction log the platform does not
have yet.

Three contracts are kept apart:

* drift: PSI of the inputs and score against the model's own training
  baseline; runs on every row, labelled or not, and makes no quality claim;
* supervised evaluation: PR-AUC and recall at 1% FPR on the matured,
  labelled rows only, and only above a minimum label count;
* retraining recommendation: a decisive drift BREACH *and* a supervised
  evaluation *and* real (not synthetic) data *and* explicit split boundaries.
  It submits the approved F9 pipeline at most; nothing is promoted.

The monitored model is an exact registered version. ``latest`` and aliases are
refused. With a deployed identity (the ``model_identity.json`` baked into the
serving image) the version, run and name must agree with MLflow and with the
``production`` alias if one exists; when it is required and missing, the run
fails closed.

Writes ``decision.json`` and one MLflow run in the ``fraud-monitoring``
experiment.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import mlflow
import pandas as pd

from ai_platform.ml.modeling.evaluation import gate_metrics
from ai_platform.ml.monitoring.drift import MONITORED_INPUTS, SCORE, evaluate_drift
from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS
from ai_platform.ml.training.derived import add_derived_features

MONITORING_EXPERIMENT = "fraud-monitoring"
PRODUCTION_ALIAS = "production"
# Initial floors for a supervised evaluation; report-only, owner review pending.
MIN_LABELED_ROWS = 1000
MIN_LABELED_POSITIVES = 30


class MonitoringContractError(ValueError):
    """The monitored model, its baseline or the window cannot be trusted."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason


def resolve_version(client: mlflow.MlflowClient, model_name: str, model_version: str):
    """The exact registered version; never ``latest`` or an alias."""
    if not str(model_version).isdigit():
        raise MonitoringContractError(
            "MODEL_VERSION_NOT_EXACT", f"{model_version!r} is not a registered version number"
        )
    try:
        return client.get_model_version(model_name, str(model_version))
    except mlflow.exceptions.MlflowException as exc:
        raise MonitoringContractError("MODEL_VERSION_NOT_FOUND", f"{model_name} v{model_version}") from exc


def verify_identity(client, version, model_name: str, deployed: dict | None, required: bool) -> dict:
    """Compare the registry version with the deployed identity and ``production``."""
    try:
        production = str(client.get_model_version_by_alias(model_name, PRODUCTION_ALIAS).version)
    except mlflow.exceptions.MlflowException:
        production = None
    identity = {"model_name": model_name, "model_version": str(version.version),
                "run_id": version.run_id, "production_alias_version": production}
    if deployed is None:
        if required:
            raise MonitoringContractError("DEPLOYED_IDENTITY_MISSING", "no deployed model identity given")
        return {**identity, "verification": "EXPLICIT_VERSION_NOT_DEPLOYMENT_VERIFIED"}
    expected = {"registered_model_name": model_name, "registered_model_version": str(version.version),
                "run_id": version.run_id}
    conflicts = {key: deployed.get(key) for key, value in expected.items() if str(deployed.get(key)) != value}
    if production is not None and production != str(version.version):
        conflicts["production_alias_version"] = production
    if conflicts:
        raise MonitoringContractError("IDENTITY_CONFLICT", json.dumps(conflicts, sort_keys=True))
    return {**identity, "verification": "DEPLOYED_IDENTITY_MATCHES_REGISTRY",
            "model_tree_sha256": deployed.get("model_tree_sha256")}


def load_run_document(run_id: str, path: str, reason: str) -> dict:
    try:
        return mlflow.artifacts.load_dict(f"runs:/{run_id}/{path}")
    except Exception as exc:  # MLflow raises several types for a missing artifact
        raise MonitoringContractError(reason, f"runs:/{run_id}/{path} is not readable") from exc


def validate_baseline(baseline: dict, training: dict, window: dict, input_names, version_tags: dict) -> None:
    """The baseline belongs to this model's training set and fits this window."""
    features = set(baseline.get("features", {}))
    allowed = set(MONITORED_INPUTS) | {SCORE}
    if not features or not features <= allowed:
        raise MonitoringContractError("BASELINE_SCHEMA_MISMATCH", f"unexpected inputs {sorted(features - allowed)}")
    if tuple(input_names or ()) != MODEL_FEATURE_COLUMNS:
        raise MonitoringContractError("MODEL_SCHEMA_MISMATCH", "model signature is not the 41 model inputs")
    for key in ("feature_schema_sha256", "dataset_version"):
        if training.get(key) != window.get(key):
            raise MonitoringContractError(
                "BASELINE_LINEAGE_MISMATCH", f"{key}: training {training.get(key)!r} window {window.get(key)!r}"
            )
    tagged = version_tags.get("training_set_sha256")
    trained = training.get("files_sha256", {}).get("split=train/part-00000.parquet")
    if tagged is not None and tagged != trained:
        raise MonitoringContractError("BASELINE_LINEAGE_MISMATCH", "training_set_sha256 tag differs from the run")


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


def supervised_evaluation(labels: pd.Series, scores) -> dict[str, object]:
    """Metrics on the matured, labelled rows only; never on unlabeled rows."""
    known = labels.notna().to_numpy()
    y = labels[known].astype(int).to_numpy()
    counts = {"labeled_rows": int(known.sum()), "unlabeled_rows": int((~known).sum()),
              "labeled_positives": int(y.sum()), "labeled_negatives": int(len(y) - y.sum())}
    if not counts["labeled_rows"]:
        return {"status": "NO_LABELS", **counts, "metrics": None}
    if (counts["labeled_rows"] < MIN_LABELED_ROWS or counts["labeled_positives"] < MIN_LABELED_POSITIVES
            or not counts["labeled_negatives"]):
        return {"status": "INSUFFICIENT_LABELS", **counts, "metrics": None}
    return {"status": "EVALUATED", **counts, "metrics": gate_metrics(y, scores[known])}


def retraining_request(window: dict, validation_start: str, test_start: str) -> tuple[dict, list[str]]:
    """F9 parameters for a retraining of this window's data; blockers if unusable."""
    labels = window["labels"]
    parameters = {
        "dataset_version": window["dataset_version"],
        "label_as_of": labels["label_as_of"],
        "maturity_days": int(labels["maturity_days"]),
        "sample_modulus": int(window["sampling"]["modulus"]),
        "validation_start": validation_start,
        "test_start": test_start,
    }
    blockers = []
    if not validation_start or not test_start:
        return parameters, ["RETRAIN_SPLIT_NOT_SET"]
    try:
        matured = pd.Timestamp(labels["matured_until"])
        if not (pd.Timestamp(validation_start) < pd.Timestamp(test_start) < matured):
            blockers.append("RETRAIN_SPLIT_NOT_BEFORE_MATURITY")
    except (TypeError, ValueError):
        blockers.append("RETRAIN_SPLIT_NOT_SET")
    return parameters, blockers


def monitor(
    *,
    window: Path,
    tracking_uri: str,
    model_name: str,
    model_version: str,
    window_start: str,
    window_end: str,
    deployed_identity: dict | None = None,
    require_deployed_identity: bool = False,
    retrain_validation_start: str = "",
    retrain_test_start: str = "",
    synthetic_amount_factor: float = 1.0,
) -> dict[str, object]:
    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.MlflowClient()
    version = resolve_version(client, model_name, model_version)
    identity = verify_identity(client, version, model_name, deployed_identity, require_deployed_identity)
    manifest = json.loads((window / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("purpose") != "monitoring":
        raise MonitoringContractError("WINDOW_NOT_MONITORING", f"{window} was not prepared for monitoring")
    baseline = load_run_document(version.run_id, "monitoring/baseline.json", "BASELINE_MISSING")
    training = load_run_document(version.run_id, "reports/training_set_manifest.json", "BASELINE_LINEAGE_MISSING")
    model = mlflow.pyfunc.load_model(f"models:/{model_name}/{version.version}")
    schema = model.metadata.get_input_schema()
    validate_baseline(baseline, training, manifest, schema.input_names() if schema else None, dict(version.tags))

    frame = load_window(window)
    synthetic = synthetic_amount_factor != 1.0
    if synthetic:
        frame = apply_synthetic_shift(frame, synthetic_amount_factor)
    scores = model.predict(frame[list(MODEL_FEATURE_COLUMNS)])["fraud_probability"].to_numpy()
    drift = evaluate_drift(baseline, frame, scores)
    performance = supervised_evaluation(frame["label"], scores)
    parameters, blockers = retraining_request(manifest, retrain_validation_start, retrain_test_start)
    if drift["status"] != "BREACH":
        blockers.insert(0, "NO_DECISIVE_DRIFT_BREACH")
    if synthetic:
        blockers.append("SYNTHETIC_SHIFT")
    if performance["status"] != "EVALUATED":
        blockers.append(f"SUPERVISED_{performance['status']}")
    retrain = not blockers
    decision = {
        "status": drift["status"],
        "retrain": retrain,
        "retrain_blockers": blockers,
        "retraining_request": {"pipeline": "f9-canonical-bounded-experiment", "parameters": parameters,
                               "promotion": "NONE (new version is a candidate; promotion is an owner step)"}
        if retrain else None,
        "monitoring_type": "batch_rescoring_of_canonical_window",
        "served_traffic": False,
        "window_start": window_start,
        "window_end": window_end,
        "rows": int(len(frame)),
        "model_identity": identity,
        "model_name": model_name,
        "model_version": str(version.version),
        "baseline_run_id": version.run_id,
        "synthetic_amount_factor": synthetic_amount_factor,
        "synthetic_shift": synthetic,
        "window_dataset_version": manifest["dataset_version"],
        "window_labels": manifest["labels"],
        "window_label_coverage": manifest.get("label_coverage"),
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
            "retrain": str(retrain).lower(),
            "window_start": window_start,
            "window_end": window_end,
            "model_version": str(version.version),
            "identity_verification": identity["verification"],
            "synthetic_shift": str(synthetic).lower(),
        })
        metrics = performance["metrics"] or {}
        mlflow.log_metrics({"max_psi": drift["max_psi"], "rows": len(frame),
                            "labeled_rows": performance["labeled_rows"],
                            **({"score_psi": drift["score_psi"]} if drift["score_psi"] is not None else {}),
                            **{f"window_{k}": v for k, v in metrics.items()}})
        mlflow.log_dict(decision, "monitoring/decision.json")
        decision["mlflow_run_id"] = run.info.run_id
    return decision


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--window", type=Path, required=True)
    parser.add_argument("--tracking-uri", required=True)
    parser.add_argument("--model-name", default="fraud-detector")
    parser.add_argument("--model-version", required=True, help="exact registered version number")
    parser.add_argument("--deployed-identity", type=Path,
                        help="model_identity.json of the deployed serving image (or bake evidence)")
    parser.add_argument("--require-deployed-identity", action="store_true")
    parser.add_argument("--window-start", required=True)
    parser.add_argument("--window-end", required=True)
    parser.add_argument("--retrain-validation-start", default="")
    parser.add_argument("--retrain-test-start", default="")
    parser.add_argument("--synthetic-amount-factor", type=float, default=1.0)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    deployed = None
    if args.deployed_identity:
        deployed = json.loads(args.deployed_identity.read_text(encoding="utf-8"))
        deployed = deployed.get("identity", deployed)  # bake evidence wraps the identity
    args.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        decision = monitor(
            window=args.window, tracking_uri=args.tracking_uri, model_name=args.model_name,
            model_version=args.model_version, window_start=args.window_start,
            window_end=args.window_end, deployed_identity=deployed,
            require_deployed_identity=args.require_deployed_identity,
            retrain_validation_start=args.retrain_validation_start,
            retrain_test_start=args.retrain_test_start,
            synthetic_amount_factor=args.synthetic_amount_factor,
        )
    except MonitoringContractError as error:
        blocked = {"status": "BLOCKED", "reason": error.reason, "detail": str(error), "retrain": False,
                   "model_name": args.model_name, "model_version": args.model_version}
        args.output.write_text(json.dumps(blocked, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps(blocked), file=sys.stderr)
        return 2
    args.output.write_text(json.dumps(decision, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({k: decision[k] for k in ("status", "retrain", "retrain_blockers", "model_version", "rows")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
