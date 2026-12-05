"""ML-R1 lifecycle checks in the training environment (``ai_platform/ml``):
evaluation gate, aliases (training never moves ``production``), PSI parity
with the agent drift tool, and the monitoring breach decision."""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd

from ai_platform.llm_agent.tools.drift import DriftBaseline, population_stability_index
from ai_platform.ml.modeling.config import ModelConfig
from ai_platform.ml.modeling.data import load_dataset, prepare_modeling_splits
from ai_platform.ml.modeling.evaluation import challenger_gate, gate_metrics, recall_at_fpr
from ai_platform.ml.modeling.experiment import ExperimentRunner
from ai_platform.ml.monitoring.drift import (
    MONITORED_INPUTS,
    build_baseline,
    evaluate_drift,
    proportions,
    psi,
    quantile_cut_points,
)
from ai_platform.ml.tracking.config import CandidateConfig
from ai_platform.ml.tracking.mlflow_tracker import MlflowTracker
from tests.test_fraud_modeling import write_large_modeling_dataset


class EvaluationGateTest(unittest.TestCase):
    def test_recall_at_one_percent_fpr(self) -> None:
        labels = np.array([0] * 100 + [1] * 10)
        scores = np.concatenate([np.linspace(0, 0.5, 100), np.linspace(0.6, 1, 10)])
        self.assertEqual(1.0, recall_at_fpr(labels, scores))
        self.assertEqual(0.0, recall_at_fpr(labels, scores[::-1]))

    def test_gate_passes_only_when_strictly_better(self) -> None:
        reference = {"pr_auc": 0.30, "recall_at_fpr_1pct": 0.20}
        better = {"pr_auc": 0.40, "recall_at_fpr_1pct": 0.20}
        self.assertEqual("PASS", challenger_gate(better, reference, "dummy_baseline")["decision"])
        self.assertEqual("FAIL", challenger_gate(reference, reference, "dummy_baseline")["decision"])
        worse_recall = {"pr_auc": 0.50, "recall_at_fpr_1pct": 0.10}
        self.assertEqual("FAIL", challenger_gate(worse_recall, reference, "production")["decision"])

    def test_gate_metrics_names(self) -> None:
        metrics = gate_metrics(np.array([0, 1, 0, 1]), np.array([0.1, 0.9, 0.2, 0.8]))
        self.assertEqual({"pr_auc", "recall_at_fpr_1pct"}, set(metrics))


class AliasTest(unittest.TestCase):
    """Retraining registers a version and may set challenger; production stays put."""

    def test_publish_never_moves_production(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_large_modeling_dataset(root / "dataset", rows=32)
            splits = prepare_modeling_splits(load_dataset(root / "dataset"))
            experiment = ExperimentRunner(
                (CandidateConfig(ModelConfig("dummy", "dummy", "full", {"strategy": "prior"}),
                                 selection_eligible=True),),
                seed=42,
            ).run(splits)
            uri = f"sqlite:///{root / 'mlflow.db'}"
            client = mlflow.MlflowClient(tracking_uri=uri)
            client.create_experiment("t", artifact_location=(root / "artifacts").as_uri())
            tracker = MlflowTracker(tracking_uri=uri, experiment_name="t",
                                    registered_model_name="m", registry_mode="winner_only")
            provenance = {"git_commit_sha": "c" * 40}

            def publish(aliases):
                return tracker.publish(
                    experiment, input_example=splits["validation"].X.iloc[:2],
                    provenance=provenance, required_provenance=frozenset(provenance),
                    version_tag_keys=("git_commit_sha",), aliases=aliases,
                )

            first = publish(())
            client.set_registered_model_alias("m", "production", first.registered_model_version)
            retrained = publish(("challenger",))
            with self.assertRaisesRegex(ValueError, "production"):
                publish(("production",))

            self.assertEqual(str(first.registered_model_version),
                             str(client.get_model_version_by_alias("m", "production").version))
            self.assertEqual(str(retrained.registered_model_version),
                             str(client.get_model_version_by_alias("m", "challenger").version))
            # The refused request registered nothing; MLflow's reserved, automatic
            # ``latest`` reference is the retrained version.
            newest = max(int(v.version) for v in client.search_model_versions("name='m'"))
            self.assertEqual(int(retrained.registered_model_version), newest)


def _frame(rows: int, seed: int, amount_factor: float = 1.0) -> tuple[pd.DataFrame, np.ndarray]:
    random = np.random.default_rng(seed)
    frame = pd.DataFrame({name: random.normal(10, 2, rows) for name in MONITORED_INPUTS if name != "score"})
    frame["amount"] = frame["amount"] * amount_factor
    return frame, random.uniform(0, 1, rows)


class DriftTest(unittest.TestCase):
    def test_psi_matches_agent_drift_tool(self) -> None:
        random = np.random.default_rng(3)
        reference, current = random.normal(0, 1, 2000), random.normal(0.4, 1.2, 700)
        cuts = quantile_cut_points(reference)
        expected = psi(proportions(reference, cuts), proportions(current, cuts))
        stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
        agent_baseline = DriftBaseline(
            baseline_id="b", feature_name="amount", method="psi", cut_points=cuts,
            reference_proportions=proportions(reference, cuts), smoothing=1e-4,
            min_current_count=1, reference_start=stamp, reference_end=stamp.replace(month=2),
            dataset_revision="r",
        )
        agent_psi, _ = population_stability_index(agent_baseline, tuple(current))
        self.assertAlmostEqual(agent_psi, expected, places=12)

    def test_no_drift_is_ok_and_shift_is_breach(self) -> None:
        baseline = build_baseline(*_frame(5000, 1))
        same = evaluate_drift(baseline, *_frame(2000, 2))
        shifted = evaluate_drift(baseline, *_frame(2000, 2, amount_factor=3.0))
        self.assertEqual("OK", same["status"])
        self.assertLess(same["max_psi"], 0.1)
        self.assertEqual("BREACH", shifted["status"])
        self.assertEqual("amount", shifted["max_psi_feature"])
        self.assertGreaterEqual(shifted["max_psi"], 0.2)


if __name__ == "__main__":
    unittest.main()
