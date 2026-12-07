"""P3 M3 monitoring and retraining contracts in the training environment.

    uv run --locked --project ai_platform/ml python -m unittest \\
      tests.unit.test_ml_m3_monitoring_contract

Exact model identity (F01), baseline lineage (F02), age-only drift (F03),
unlabeled vs supervised windows (F04), dynamic label cut-off and split (F05),
no automatic retraining or promotion. KFP run identity (F07) is in
``test_ml_m3_retraining_identity`` (KFP environment).
Small deterministic fixtures and a throwaway sqlite MLflow.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd

from ai_platform.ml.modeling.config import ModelConfig
from ai_platform.ml.modeling.data import load_dataset, prepare_modeling_splits
from ai_platform.ml.modeling.experiment import ExperimentRunner
from ai_platform.ml.monitoring.drift import BREACH_PSI, build_baseline, evaluate_drift
from ai_platform.ml.monitoring.run import monitor, MonitoringContractError
from ai_platform.ml.tracking.config import CandidateConfig
from ai_platform.ml.tracking.mlflow_tracker import MlflowTracker
from ai_platform.ml.training.contract import OUTPUT_COLUMNS
from ai_platform.ml.training.derived import add_derived_features
from tests.test_fraud_modeling import write_large_modeling_dataset

AGE = "device_behavior__device_age_seconds"
SCHEMA_SHA = "schema-sha"
TRAIN_SHA = "train-sha"
LABELS = {"label_as_of": "2026-07-31T23:59:59+00:00", "maturity_days": 7,
          "matured_until": "2026-07-24T23:59:59+00:00"}


def training_manifest(dataset_version: str = "unit-5gb") -> dict:
    return {"dataset_version": dataset_version, "feature_schema_sha256": SCHEMA_SHA,
            "files_sha256": {"split=train/part-00000.parquet": TRAIN_SHA}}


class MonitoringContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        root = Path(cls.temporary.name)
        write_large_modeling_dataset(root / "dataset", rows=2400)
        cls.dataset = load_dataset(root / "dataset")
        splits = prepare_modeling_splits(cls.dataset)
        experiment = ExperimentRunner(
            (CandidateConfig(ModelConfig("random_forest", "random_forest", "full",
                                         {"n_estimators": 10, "max_depth": 4, "n_jobs": 1}),
                             selection_eligible=True),),
            seed=42,
        ).run(splits)
        cls.uri = f"sqlite:///{root / 'mlflow.db'}"
        cls.client = mlflow.MlflowClient(tracking_uri=cls.uri)
        cls.client.create_experiment("t", artifact_location=(root / "artifacts").as_uri())
        tracker = MlflowTracker(tracking_uri=cls.uri, experiment_name="t",
                                registered_model_name="m", registry_mode="winner_only")
        scores = experiment.winner.pipeline.predict_proba(splits["train"].X)[:, 1]
        provenance = {"training_set_sha256": TRAIN_SHA}

        def publish(reports):
            return tracker.publish(
                experiment, input_example=splits["validation"].X.iloc[:2], provenance=provenance,
                required_provenance=frozenset(provenance), version_tag_keys=("training_set_sha256",),
                aliases=(), reports=reports,
            ).registered_model_version

        baseline = build_baseline(splits["train"].X, scores)
        cls.v_ok = publish({"reports/training_set_manifest.json": training_manifest(),
                            "monitoring/baseline.json": baseline})
        cls.v_no_baseline = publish({"reports/training_set_manifest.json": training_manifest()})
        cls.v_other_data = publish({"reports/training_set_manifest.json": training_manifest("canonical-100gb-v1"),
                                    "monitoring/baseline.json": baseline})
        cls.root = root

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def window(self, name: str, *, labels: str = "all", amount_factor: float = 1.0,
               age_factor: float = 1.0) -> Path:
        frame = self.dataset.test.copy()
        frame["amount"] = frame["amount"] * amount_factor
        frame[AGE] = frame[AGE] * age_factor
        if amount_factor != 1.0:  # the fixture's own derived values are not formula-consistent
            frame = add_derived_features(frame)
        frame = frame[list(OUTPUT_COLUMNS)]
        frame["label"] = frame["label"].astype(float)
        if labels == "none":
            frame["label"] = np.nan
        elif labels == "few":
            frame.loc[frame.index[20:], "label"] = np.nan
        path = self.root / "windows" / name
        (path / "split=test").mkdir(parents=True)
        frame.to_parquet(path / "split=test" / "part-00000.parquet", index=False)
        manifest = {"purpose": "monitoring", "dataset_version": "unit-5gb", "feature_schema_sha256": SCHEMA_SHA,
                    "labels": LABELS, "sampling": {"modulus": 1}, "label_coverage": {},
                    "source_versions": {"silver.transactions": 3}, "feature_table_versions": {}}
        (path / "manifest.json").write_text(json.dumps(manifest))
        return path

    def run_monitor(self, window: Path, version: str, **kwargs) -> dict:
        return monitor(window=window, tracking_uri=self.uri, model_name="m", model_version=version,
                       window_start="2026-07-01T00:00:00Z", window_end="2026-07-14T23:59:59Z", **kwargs)

    def deployed(self, version: str) -> dict:
        record = self.client.get_model_version("m", version)
        return {"registered_model_name": "m", "registered_model_version": version, "run_id": record.run_id}

    # 1. correct identity
    def test_exact_version_and_matching_deployed_identity(self) -> None:
        window = self.window("identity")
        explicit = self.run_monitor(window, self.v_ok)
        self.assertEqual("EXPLICIT_VERSION_NOT_DEPLOYMENT_VERIFIED", explicit["model_identity"]["verification"])
        self.assertEqual(self.v_ok, explicit["model_version"])
        deployed = self.run_monitor(window, self.v_ok, deployed_identity=self.deployed(self.v_ok),
                                    require_deployed_identity=True)
        self.assertEqual("DEPLOYED_IDENTITY_MATCHES_REGISTRY", deployed["model_identity"]["verification"])
        self.assertEqual(self.client.get_model_version("m", self.v_ok).run_id, deployed["baseline_run_id"])

    # 2. wrong model or identity conflict
    def test_wrong_or_unverifiable_identity_fails_closed(self) -> None:
        window = self.window("conflict")
        cases = {
            "MODEL_VERSION_NOT_EXACT": dict(version="latest"),
            "MODEL_VERSION_NOT_FOUND": dict(version="999"),
            "IDENTITY_CONFLICT": dict(version=self.v_ok, deployed_identity=self.deployed(self.v_other_data)),
            "DEPLOYED_IDENTITY_MISSING": dict(version=self.v_ok, require_deployed_identity=True),
        }
        for reason, case in cases.items():
            with self.subTest(reason), self.assertRaises(MonitoringContractError) as raised:
                self.run_monitor(window, case.pop("version"), **case)
            self.assertEqual(reason, raised.exception.reason)

    def test_production_alias_pointing_elsewhere_is_a_conflict(self) -> None:
        window = self.window("production-alias")
        self.client.set_registered_model_alias("m", "production", self.v_other_data)
        try:
            with self.assertRaises(MonitoringContractError) as raised:
                self.run_monitor(window, self.v_ok, deployed_identity=self.deployed(self.v_ok))
            self.assertEqual("IDENTITY_CONFLICT", raised.exception.reason)
        finally:
            self.client.delete_registered_model_alias("m", "production")

    # 3. missing baseline / baseline of other data
    def test_missing_or_foreign_baseline_fails_closed(self) -> None:
        window = self.window("baseline")
        for version, reason in ((self.v_no_baseline, "BASELINE_MISSING"),
                                (self.v_other_data, "BASELINE_LINEAGE_MISMATCH")):
            with self.subTest(reason), self.assertRaises(MonitoringContractError) as raised:
                self.run_monitor(window, version)
            self.assertEqual(reason, raised.exception.reason)

    # 4. drift-only unlabeled window
    def test_unlabeled_breach_reports_drift_but_never_retrains(self) -> None:
        decision = self.run_monitor(self.window("unlabeled", labels="none", amount_factor=5.0), self.v_ok,
                                    retrain_validation_start="2026-06-01T00:00:00Z",
                                    retrain_test_start="2026-07-01T00:00:00Z")
        self.assertEqual("BREACH", decision["status"])
        self.assertEqual("NO_LABELS", decision["performance"]["status"])
        self.assertIsNone(decision["performance"]["metrics"])
        self.assertFalse(decision["retrain"])
        self.assertIn("SUPERVISED_NO_LABELS", decision["retrain_blockers"])
        self.assertFalse(decision["served_traffic"])

    # 5. labeled mature window with a real breach
    def test_labeled_breach_recommends_f9_retraining_with_window_lineage(self) -> None:
        decision = self.run_monitor(self.window("labeled", amount_factor=5.0), self.v_ok,
                                    retrain_validation_start="2026-06-01T00:00:00Z",
                                    retrain_test_start="2026-07-01T00:00:00Z")
        self.assertEqual("EVALUATED", decision["performance"]["status"])
        self.assertEqual({"pr_auc", "recall_at_fpr_1pct"}, set(decision["performance"]["metrics"]))
        self.assertTrue(decision["retrain"], decision["retrain_blockers"])
        parameters = decision["retraining_request"]["parameters"]
        self.assertEqual("2026-07-31T23:59:59+00:00", parameters["label_as_of"])
        self.assertEqual(("unit-5gb", 7, 1), (parameters["dataset_version"], parameters["maturity_days"],
                                              parameters["sample_modulus"]))

    # 6. insufficient labels
    def test_too_few_labels_give_no_quality_claim(self) -> None:
        decision = self.run_monitor(self.window("few", labels="few", amount_factor=5.0), self.v_ok,
                                    retrain_validation_start="2026-06-01T00:00:00Z",
                                    retrain_test_start="2026-07-01T00:00:00Z")
        self.assertEqual("INSUFFICIENT_LABELS", decision["performance"]["status"])
        self.assertEqual(20, decision["performance"]["labeled_rows"])
        self.assertFalse(decision["retrain"])

    # 7./8. age-only vs non-age breach (end to end; drift unit cases below)
    def test_age_only_breach_does_not_breach_the_decision(self) -> None:
        decision = self.run_monitor(self.window("age", age_factor=50.0), self.v_ok)
        self.assertNotEqual("BREACH", decision["status"])
        self.assertEqual([AGE], decision["drift"]["excluded_breach"])
        self.assertGreaterEqual(decision["drift"]["psi"][AGE], BREACH_PSI)
        self.assertFalse(decision["retrain"])

    # 11. dynamic cut-off: no boundaries or boundaries after maturity block retraining
    def test_retraining_needs_split_boundaries_before_maturity(self) -> None:
        window = self.window("split", amount_factor=5.0)
        for start, test, blocker in (("", "", "RETRAIN_SPLIT_NOT_SET"),
                                     ("2026-07-01T00:00:00Z", "2026-07-30T00:00:00Z",
                                      "RETRAIN_SPLIT_NOT_BEFORE_MATURITY")):
            with self.subTest(blocker):
                decision = self.run_monitor(window, self.v_ok, retrain_validation_start=start,
                                            retrain_test_start=test)
                self.assertFalse(decision["retrain"])
                self.assertIn(blocker, decision["retrain_blockers"])

    # 12. no unintended retraining or promotion
    def test_synthetic_breach_never_retrains_and_aliases_never_move(self) -> None:
        before = {v.version: sorted(v.aliases) for v in self.client.search_model_versions("name='m'")}
        decision = self.run_monitor(self.window("synthetic"), self.v_ok, synthetic_amount_factor=5.0,
                                    retrain_validation_start="2026-06-01T00:00:00Z",
                                    retrain_test_start="2026-07-01T00:00:00Z")
        self.assertEqual("BREACH", decision["status"])
        self.assertEqual(["SYNTHETIC_SHIFT"], decision["retrain_blockers"])
        self.assertFalse(decision["retrain"])
        after = {v.version: sorted(v.aliases) for v in self.client.search_model_versions("name='m'")}
        self.assertEqual(before, after)

    def test_window_not_prepared_for_monitoring_is_refused(self) -> None:
        window = self.window("training-purpose")
        manifest = json.loads((window / "manifest.json").read_text())
        manifest["purpose"] = "training"
        (window / "manifest.json").write_text(json.dumps(manifest))
        with self.assertRaises(MonitoringContractError) as raised:
            self.run_monitor(window, self.v_ok)
        self.assertEqual("WINDOW_NOT_MONITORING", raised.exception.reason)


def _frame(rows: int, seed: int, shift: dict[str, float]) -> tuple[pd.DataFrame, np.ndarray]:
    random = np.random.default_rng(seed)
    from ai_platform.ml.monitoring.drift import MONITORED_INPUTS
    frame = pd.DataFrame({name: random.normal(10, 2, rows) for name in MONITORED_INPUTS})
    for name, factor in shift.items():
        frame[name] = frame[name] * factor
    return frame, random.uniform(0, 1, rows)


class DriftDecisionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.baseline = build_baseline(*_frame(5000, 1, {}))

    def test_age_only_psi_breach_is_reported_not_decisive(self) -> None:
        result = evaluate_drift(self.baseline, *_frame(2000, 2, {AGE: 3.0}))
        self.assertEqual("OK", result["status"])
        self.assertGreaterEqual(result["psi"][AGE], BREACH_PSI)
        self.assertEqual([AGE], result["excluded_breach"])
        self.assertNotEqual(AGE, result["max_psi_feature"])

    def test_other_breach_is_still_detected_with_age_drift(self) -> None:
        result = evaluate_drift(self.baseline, *_frame(2000, 2, {AGE: 3.0, "amount": 3.0}))
        self.assertEqual("BREACH", result["status"])
        self.assertEqual("amount", result["max_psi_feature"])


class MonitoringDagContractTest(unittest.TestCase):
    """The DAG passes the exact version, the cut-off and the decision; nothing deploys."""

    def setUp(self) -> None:
        self.text = Path("data_platform/orchestration/airflow/dags/model_monitoring.py").read_text()

    def test_dag_passes_identity_cutoff_and_window_identity(self) -> None:
        for fragment in ('"model_version": Param("", type="string", pattern=r"^[0-9]+$")',
                         '"label_as_of": Param("", type="string", pattern=_INSTANT)',
                         "--purpose monitoring --reuse-if-identical",
                         '--label-as-of "{{ params.label_as_of }}"',
                         '--model-version "{{ params.model_version }}"',
                         "--require-deployed-identity", '--decision "$RUN_DIR/decision.json"',
                         "_asof{{ params.label_as_of"):
            self.assertIn(fragment, self.text)
        for gone in ("model_alias", '"latest"', 'mv "$WINDOW_DIR.partial"'):
            self.assertNotIn(gone, self.text)

    def test_dag_never_deploys_or_promotes(self) -> None:
        for forbidden in ("kubectl", "bake_serving_image", "set_registered_model_alias", "production\"",
                          "gcloud"):
            self.assertNotIn(forbidden, self.text)


if __name__ == "__main__":
    unittest.main()
