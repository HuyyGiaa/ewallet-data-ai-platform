"""P4 RF control / HGB candidate registration through the F9 runtime.

    uv run --locked --project ai_platform/ml python -m unittest tests.unit.test_ml_p4_ab_pair

Software contract on a small deterministic fixture (metrics here mean nothing):
both models come from the same training set, are scored on the same test
split, registered as two versions with their own baseline and lineage, no
alias moves, the legacy 100 GB dataset is refused, and M3 monitoring accepts
each registered arm by exact version.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd

from ai_platform.ml.monitoring.run import monitor
from ai_platform.ml.pipelines.runtime import main as runtime
from ai_platform.ml.training.contract import OUTPUT_COLUMNS
from tests.test_fraud_modeling import write_large_modeling_dataset

IMAGE = "example.invalid/f9-runtime@sha256:" + "0" * 64
COMMON = ["--runtime-image", IMAGE, "--compiled-runtime-image", IMAGE,
          "--config", "ai_platform/ml/config/f9_mlflow_experiment.yaml", "--repo-root", "."]


def canonical_manifest(dataset_version: str) -> dict:
    return {
        "dataset_version": dataset_version, "rows": 1800,
        "files_sha256": {"split=train/part-00000.parquet": "train-sha"},
        "feature_table_versions": {"feat_user_behavior": 0},
        "source_versions": {"silver.transactions": 0, "silver.fraud_labels": 0},
        "feast_registry_sha256": "registry-sha", "feature_schema_sha256": "schema-sha",
        "labels": {"label_as_of": "2026-05-31T23:59:59+00:00", "maturity_days": 7,
                   "matured_until": "2026-05-24T23:59:59+00:00"},
        "sampling": {"modulus": 100},
        "split_boundaries_utc": {"validation_start": "2026-04-16T12:14:11+00:00",
                                 "test_start": "2026-05-09T02:38:44+00:00"},
    }


class AbPairRegistrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        root = Path(cls.temporary.name)
        cls.dataset = root / "training_set"
        write_large_modeling_dataset(cls.dataset, rows=600)
        (cls.dataset / "manifest.json").write_text(json.dumps(canonical_manifest("rehearsal-5gb-v1")))
        cls.models = {}
        for name in ("random_forest", "hist_gradient_boosting"):
            cls.models[name] = root / f"{name}.joblib"
            assert runtime(["train-candidate", "--training-set", str(cls.dataset), *COMMON,
                            "--candidate", name, "--output", str(cls.models[name])]) == 0
        cls.uri = f"sqlite:///{root / 'mlflow.db'}"
        cls.client = mlflow.MlflowClient(tracking_uri=cls.uri)
        cls.client.create_experiment("f9-ab", artifact_location=(root / "artifacts").as_uri())
        cls.evidence = root / "ab_pair.json"
        cls.root = root
        cls.status = runtime(cls.pair_arguments(cls.dataset, cls.models["random_forest"],
                                                cls.models["hist_gradient_boosting"], cls.evidence))
        cls.pair = json.loads(cls.evidence.read_text())

    @classmethod
    def pair_arguments(cls, dataset, control, candidate, output):
        return ["publish-ab-pair", "--training-set", str(dataset), *COMMON,
                "--random-forest", str(control), "--hist-gradient-boosting", str(candidate),
                "--feast-image", "example.invalid/feast@sha256:" + "1" * 64, "--mlflow-tracking-uri", cls.uri,
                "--experiment-name", "f9-ab", "--registered-model-name", "fraud-detector",
                "--git-commit-sha", "c" * 40, "--output", str(output)]

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def test_two_versions_from_one_training_set_without_aliases(self) -> None:
        self.assertEqual(0, self.status)
        arms = self.pair["arms"]
        self.assertEqual(("random_forest", "hist_gradient_boosting"),
                         (arms["control"]["model_family"], arms["candidate"]["model_family"]))
        versions = {arm["registered_model_version"] for arm in arms.values()}
        self.assertEqual(2, len(versions))
        tags = [self.client.get_model_version("fraud-detector", v).tags for v in sorted(versions)]
        self.assertEqual({"control", "candidate"}, {t["ab_role"] for t in tags})
        for key in ("training_set_sha256", "dataset_version", "label_as_of", "feature_table_versions"):
            self.assertEqual(1, len({t[key] for t in tags}), key)
        self.assertEqual({}, dict(self.client.get_registered_model("fraud-detector").aliases))
        self.assertEqual(([], "NOT_PERFORMED", False),
                         (self.pair["aliases_set"], self.pair["production_promotion"], self.pair["selection_on_test"]))

    def test_both_arms_are_scored_on_the_same_test_rows(self) -> None:
        arms = self.pair["arms"].values()
        self.assertEqual({self.pair["split_sizes"]["test"]["rows"]}, {a["test_metrics"]["rows"] for a in arms})
        for arm in arms:
            self.assertEqual({"pr_auc", "recall_at_fpr_1pct"} <= set(arm["test_metrics"]), True)

    def test_each_arm_has_its_own_baseline_and_lineage(self) -> None:
        for arm in self.pair["arms"].values():
            run_id = self.client.get_model_version("fraud-detector", arm["registered_model_version"]).run_id
            self.assertEqual(arm["run_id"], run_id)
            mlflow.set_tracking_uri(self.uri)
            baseline = mlflow.artifacts.load_dict(f"runs:/{run_id}/monitoring/baseline.json")
            manifest = mlflow.artifacts.load_dict(f"runs:/{run_id}/reports/training_set_manifest.json")
            self.assertTrue(baseline["features"])
            self.assertEqual("rehearsal-5gb-v1", manifest["dataset_version"])

    def test_m3_monitoring_accepts_each_arm_by_exact_version(self) -> None:
        window = self.root / "window"
        (window / "split=test").mkdir(parents=True)
        frame = pd.read_parquet(next((self.dataset / "split=test").glob("*.parquet")))
        frame = frame[list(OUTPUT_COLUMNS)].assign(label=lambda f: f["label"].astype(float))
        frame.loc[frame.index[::2], "label"] = np.nan
        frame.to_parquet(window / "split=test" / "part-00000.parquet", index=False)
        manifest = {**canonical_manifest("rehearsal-5gb-v1"), "purpose": "monitoring", "label_coverage": {}}
        (window / "manifest.json").write_text(json.dumps(manifest))
        for role, arm in self.pair["arms"].items():
            with self.subTest(role):
                decision = monitor(window=window, tracking_uri=self.uri, model_name="fraud-detector",
                                   model_version=arm["registered_model_version"],
                                   window_start="2026-05-09T02:38:44Z", window_end="2026-05-24T23:59:59Z")
                self.assertEqual(arm["run_id"], decision["baseline_run_id"])
                self.assertEqual(300, decision["performance"]["unlabeled_rows"])

    def test_legacy_dataset_and_swapped_arms_are_refused(self) -> None:
        legacy = self.root / "legacy"
        write_large_modeling_dataset(legacy, rows=60)
        (legacy / "manifest.json").write_text(json.dumps(canonical_manifest("canonical-100gb-v1")))
        self.assertEqual(1, runtime(self.pair_arguments(legacy, self.models["random_forest"],
                                                        self.models["hist_gradient_boosting"], self.root / "x.json")))
        self.assertEqual(1, runtime(self.pair_arguments(self.dataset, self.models["hist_gradient_boosting"],
                                                        self.models["random_forest"], self.root / "y.json")))
        self.assertFalse((self.root / "x.json").exists() or (self.root / "y.json").exists())


if __name__ == "__main__":
    unittest.main()
