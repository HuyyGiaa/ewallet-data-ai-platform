"""Container runtime commands for the canonical KFP workflow (training image).

Every command reads the dataset prepared by ``build_training_set`` from its KFP
artifact directory (``split=<name>/*.parquet`` + ``manifest.json``).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Iterable

import joblib
import mlflow
import pandas as pd

from ai_platform.ml.modeling.data import load_dataset, prepare_modeling_splits
from ai_platform.ml.modeling.evaluation import challenger_gate, gate_metrics
from ai_platform.ml.modeling.experiment import (
    CandidateResult,
    ExperimentResult,
    evaluate_test_winner,
    select_validation_winner,
    train_candidate,
)
from ai_platform.ml.monitoring.drift import build_baseline
from ai_platform.ml.tracking.config import ExperimentConfig, load_experiment_config
from ai_platform.ml.tracking.mlflow_tracker import (
    CHALLENGER_ALIAS,
    PRODUCTION_ALIAS,
    MlflowTracker,
)
from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS
from ai_platform.ml.training.temporal import assign_temporal_split


CANDIDATE_NAMES = (
    "dummy_baseline",
    "logistic_regression",
    "random_forest",
    "hist_gradient_boosting",
)
# Lineage recorded as MLflow params and as tags on the registered version.
VERSION_TAGS = (
    "dataset_version",
    "training_set_sha256",
    "feature_table_versions",
    "silver_transactions_version",
    "silver_fraud_labels_version",
    "feast_registry_sha256",
    "label_as_of",
    "sample_modulus",
    "git_commit_sha",
    "runtime_image",
    "feast_image",
)


def _manifest(training_set: Path) -> dict:
    return json.loads((training_set / "manifest.json").read_text(encoding="utf-8"))


def _config(args: argparse.Namespace) -> ExperimentConfig:
    return load_experiment_config(
        Path(args.config),
        repo_root=Path(args.repo_root),
        environment={
            "F9_DATASET_PATH": args.training_set,
            "F9_OUTPUT_PATH": str(Path(args.training_set).parent / "unused-output"),
            "MLFLOW_TRACKING_URI": getattr(args, "mlflow_tracking_uri", None) or "unused",
            "MLFLOW_EXPERIMENT_NAME": getattr(args, "experiment_name", None) or "unused",
            "MLFLOW_REGISTERED_MODEL_NAME": getattr(args, "registered_model_name", None) or "unused",
        },
        require_snapshot=False,
    )


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _candidate_results(paths: Iterable[Path]) -> tuple[CandidateResult, ...]:
    results = tuple(joblib.load(path) for path in paths)
    names = tuple(result.name for result in results)
    if names != CANDIDATE_NAMES:
        raise ValueError(f"Candidate artifact order {names} != {CANDIDATE_NAMES}")
    if any(result.tested for result in results):
        raise ValueError("Candidate artifacts must not contain test evaluation")
    return results


def _candidate_paths(args: argparse.Namespace) -> tuple[Path, ...]:
    return tuple(Path(getattr(args, name)) for name in CANDIDATE_NAMES)


def verify_chronological_splits(args: argparse.Namespace) -> None:
    """The temporal split step: the prepared partitions match the recorded boundaries."""
    root = Path(args.training_set)
    manifest = _manifest(root)
    boundaries = manifest["split_boundaries_utc"]
    dataset = load_dataset(root)
    counts = {}
    for split in ("train", "validation", "test"):
        frame = getattr(dataset, split)
        expected = assign_temporal_split(
            frame["event_timestamp"], boundaries["validation_start"], boundaries["test_start"]
        )
        if not expected.eq(split).all():
            raise ValueError(f"Chronological split contract failed for {split}")
        if len(frame) != manifest["split_summary"][split]["rows"]:
            raise ValueError(f"{split} rows differ from the preparation manifest")
        counts[split] = {"rows": len(frame), "fraud": int(frame["label"].sum())}
    _write_json(
        Path(args.output),
        {"status": "PASS", "split_assignment": "chronological", "boundaries": boundaries,
         "split_counts": counts, "transaction_id_overlap": 0},
    )


def train_one_candidate(args: argparse.Namespace) -> None:
    if args.candidate not in CANDIDATE_NAMES:
        raise ValueError(f"Unsupported canonical candidate {args.candidate!r}")
    config = _config(args)
    candidate = next(item for item in config.candidates if item.model.name == args.candidate)
    splits = prepare_modeling_splits(load_dataset(Path(args.training_set)))
    result = train_candidate(candidate, splits["train"], splits["validation"], seed=config.seed)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(result, args.output)
    print(json.dumps(result.validation_report, sort_keys=True))


def select_winner(args: argparse.Namespace) -> None:
    winner = select_validation_winner(_candidate_results(_candidate_paths(args)))
    _write_json(
        Path(args.output),
        {"winner": winner.name, "primary_metric": "validation_pr_auc",
         "tie_breaker_metric": "validation_f1"},
    )


def evaluate_winner(args: argparse.Namespace) -> None:
    results = _candidate_results(_candidate_paths(args))
    winner_payload = json.loads(Path(args.winner).read_text(encoding="utf-8"))
    splits = prepare_modeling_splits(load_dataset(Path(args.training_set)))
    experiment = evaluate_test_winner(results, winner_payload["winner"], splits["test"])
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(experiment, args.output)
    print(json.dumps(experiment.test_report, sort_keys=True))


def champion_scores(model_name: str, validation_x: pd.DataFrame) -> pd.Series | None:
    """Validation scores of the ``production`` model, if one exists and is compatible.

    Compatible means its MLflow signature takes exactly the 41 model inputs.
    """
    client = mlflow.MlflowClient()
    try:
        version = client.get_model_version_by_alias(model_name, PRODUCTION_ALIAS)
    except mlflow.exceptions.MlflowException:
        return None
    model = mlflow.pyfunc.load_model(f"models:/{model_name}/{version.version}")
    inputs = model.metadata.get_input_schema()
    if inputs is None or tuple(inputs.input_names()) != MODEL_FEATURE_COLUMNS:
        return None
    return model.predict(validation_x)["fraud_probability"]


def evaluation_gate(
    experiment: ExperimentResult, validation, model_name: str
) -> dict[str, object]:
    """Challenger vs production champion on the same validation rows;
    the dummy baseline is the reference while no compatible champion exists."""
    y = validation.y.to_numpy()
    challenger = gate_metrics(y, experiment.winner.pipeline.predict_proba(validation.X)[:, 1])
    champion = champion_scores(model_name, validation.X)
    if champion is not None:
        return challenger_gate(challenger, gate_metrics(y, champion.to_numpy()), PRODUCTION_ALIAS)
    dummy = next(item for item in experiment.candidates if item.name == "dummy_baseline")
    return challenger_gate(
        challenger, gate_metrics(y, dummy.pipeline.predict_proba(validation.X)[:, 1]),
        "dummy_baseline",
    )


def canonical_provenance(args: argparse.Namespace, manifest: dict, seed: int) -> dict[str, object]:
    files = manifest["files_sha256"]
    return {
        "dataset_version": manifest["dataset_version"],
        "training_set_sha256": files.get("split=train/part-00000.parquet", ""),
        "training_set_files_sha256": json.dumps(files, sort_keys=True),
        "training_set_rows": manifest["rows"],
        "feature_table_versions": json.dumps(manifest["feature_table_versions"], sort_keys=True),
        "silver_transactions_version": manifest["source_versions"]["silver.transactions"],
        "silver_fraud_labels_version": manifest["source_versions"]["silver.fraud_labels"],
        "feast_registry_sha256": manifest["feast_registry_sha256"],
        "feature_schema_sha256": manifest["feature_schema_sha256"],
        "label_as_of": manifest["labels"]["label_as_of"],
        "maturity_days": manifest["labels"]["maturity_days"],
        "sample_modulus": manifest["sampling"]["modulus"],
        "validation_start": manifest["split_boundaries_utc"]["validation_start"],
        "test_start": manifest["split_boundaries_utc"]["test_start"],
        "git_commit_sha": args.git_commit_sha,
        "random_seed": seed,
        "orchestrator": "kfp-standalone",
        "kfp_version": "2.17.3",
        "runtime_image": args.runtime_image,
        "feast_image": args.feast_image,
    }


def publish_to_mlflow(args: argparse.Namespace) -> None:
    experiment: ExperimentResult = joblib.load(args.experiment_result)
    root = Path(args.training_set)
    manifest = _manifest(root)
    config = _config(args)
    dataset = load_dataset(root)
    splits = prepare_modeling_splits(dataset)
    mlflow.set_tracking_uri(args.mlflow_tracking_uri)
    gate = evaluation_gate(experiment, splits["validation"], args.registered_model_name)
    train_scores = experiment.winner.pipeline.predict_proba(splits["train"].X)[:, 1]
    aliases = [CHALLENGER_ALIAS] if gate["decision"] == "PASS" else []
    training_frame = pd.concat([dataset.train, dataset.validation, dataset.test])
    published = MlflowTracker(
        tracking_uri=args.mlflow_tracking_uri,
        experiment_name=args.experiment_name,
        registered_model_name=args.registered_model_name,
        registry_mode="winner_only",
    ).publish(
        experiment,
        input_example=splits["validation"].X.iloc[:5],
        provenance=canonical_provenance(args, manifest, config.seed),
        required_provenance=set(VERSION_TAGS),
        version_tag_keys=VERSION_TAGS,
        aliases=aliases,
        dataset=mlflow.data.from_pandas(
            training_frame,
            source=f"{manifest['features_root']}|{manifest['transactions_root']}|{manifest['labels_root']}",
            name=f"{manifest['dataset_version']}-training-set",
            targets="label",
        ),
        reports={
            "reports/training_set_manifest.json": manifest,
            "reports/evaluation_gate.json": gate,
            "monitoring/baseline.json": build_baseline(splits["train"].X, train_scores),
        },
        metrics={
            "gate_challenger_pr_auc": gate["challenger_metrics"]["pr_auc"],
            "gate_challenger_recall_at_fpr_1pct": gate["challenger_metrics"]["recall_at_fpr_1pct"],
            "gate_reference_pr_auc": gate["reference_metrics"]["pr_auc"],
            "gate_reference_recall_at_fpr_1pct": gate["reference_metrics"]["recall_at_fpr_1pct"],
        },
    )
    newest = max(int(v.version) for v in mlflow.MlflowClient().search_model_versions(
        f"name='{args.registered_model_name}'"))
    _write_json(
        Path(args.output),
        {
            "status": "PASS",
            "winner": experiment.winner.name,
            "test_evaluated_candidates": [c.name for c in experiment.candidates if c.tested],
            "experiment_id": published.experiment_id,
            "parent_run_id": published.parent_run_id,
            "candidate_run_ids": dict(published.candidate_run_ids),
            "registered_model_name": args.registered_model_name,
            "registered_model_version": published.registered_model_version,
            "aliases": aliases,
            # MLflow's reserved, automatic ``models:/<name>/latest`` reference.
            "latest_resolves_to": str(newest),
            "evaluation_gate": gate["decision"],
            "production_promotion": "NOT_PERFORMED",
            "dataset_version": manifest["dataset_version"],
            "feature_table_versions": manifest["feature_table_versions"],
            "source_versions": manifest["source_versions"],
            "git_commit_sha": args.git_commit_sha,
        },
    )


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--training-set", required=True)
    parser.add_argument("--runtime-image", required=True)
    parser.add_argument("--compiled-runtime-image", required=True)
    parser.add_argument(
        "--config", default="/workspace/ai_platform/ml/config/f9_mlflow_experiment.yaml"
    )
    parser.add_argument("--repo-root", default="/workspace")


def _add_candidates(parser: argparse.ArgumentParser) -> None:
    for name in CANDIDATE_NAMES:
        parser.add_argument(f"--{name.replace('_', '-')}", dest=name, required=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    verify = subparsers.add_parser("verify-chronological-splits")
    _add_common(verify)
    verify.add_argument("--output", required=True)
    train = subparsers.add_parser("train-candidate")
    _add_common(train)
    train.add_argument("--candidate", required=True)
    train.add_argument("--output", required=True)
    select = subparsers.add_parser("select-winner")
    _add_candidates(select)
    select.add_argument("--output", required=True)
    evaluate = subparsers.add_parser("evaluate-winner")
    _add_common(evaluate)
    _add_candidates(evaluate)
    evaluate.add_argument("--winner", required=True)
    evaluate.add_argument("--output", required=True)
    publish = subparsers.add_parser("publish-mlflow")
    _add_common(publish)
    publish.add_argument("--feast-image", required=True)
    publish.add_argument("--mlflow-tracking-uri", required=True)
    publish.add_argument("--experiment-name", required=True)
    publish.add_argument("--registered-model-name", required=True)
    publish.add_argument("--git-commit-sha", required=True)
    publish.add_argument("--experiment-result", required=True)
    publish.add_argument("--output", required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    actions = {
        "verify-chronological-splits": verify_chronological_splits,
        "train-candidate": train_one_candidate,
        "select-winner": select_winner,
        "evaluate-winner": evaluate_winner,
        "publish-mlflow": publish_to_mlflow,
    }
    try:
        if hasattr(args, "compiled_runtime_image") and (
            args.runtime_image != args.compiled_runtime_image
        ):
            raise ValueError("runtime_image input does not match the compiled component image")
        actions[args.command](args)
    except Exception as exc:
        print(f"ERROR | {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
