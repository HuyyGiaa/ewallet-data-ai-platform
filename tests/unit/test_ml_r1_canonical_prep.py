"""KFP step 1 (``ai_platform.ml.training.canonical``) in the Feast 0.68 environment.

    uv run --locked --project ai_platform/ml/feast_prep python -m unittest \\
      tests.unit.test_ml_r1_canonical_prep
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
from deltalake import DeltaTable

from ai_platform.ml.training.canonical import build_training_set, sample_mask, xxhash64_long
from tests.ml_r1_fixture import build_fixture

# Spark 3.5 ``xxhash64(CAST(v AS BIGINT))`` (seed 42), computed with PySpark SQL.
SPARK_XXHASH64 = {
    0: -5252525462095825812,
    1: -7001672635703045582,
    -1: 3858142552250413010,
    1767225600123456: -2860574442035808603,
    1780000000000001: -8097884402673809991,
    2**63 - 1: -3246596055638297850,
    -(2**63): -8619748838626508300,
    123456789: 3415128141240069951,
}


class SparkCompatibleSamplingTest(unittest.TestCase):
    def test_xxhash64_matches_spark(self) -> None:
        values = np.array(list(SPARK_XXHASH64), dtype=np.int64)
        self.assertEqual(list(SPARK_XXHASH64.values()), xxhash64_long(values).tolist())

    def test_sample_is_spark_pmod(self) -> None:
        values = np.array(list(SPARK_XXHASH64), dtype=np.int64)
        hashes = np.array(list(SPARK_XXHASH64.values()), dtype=np.int64)
        self.assertEqual((np.mod(hashes, 100) == 0).tolist(), sample_mask(values, 100).tolist())


class BuildTrainingSetTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        root = Path(cls.temporary.name)
        cls.paths = build_fixture(root / "lake", transactions=30_000)

        def build(output: str) -> dict:
            return build_training_set(
                features_root=cls.paths["features"], transactions_root=cls.paths["transactions"],
                labels_root=cls.paths["labels"], output=root / output,
                dataset_version="unit-fixture", label_as_of="2026-05-31T23:59:59Z",
                maturity_days=7, sample_modulus=10, validation_start=None, test_start=None,
                window_start=None, window_end=None,
            )

        build("first")
        build("second")
        cls.root = root
        cls.manifest = json.loads((root / "first/manifest.json").read_text())
        cls.frame = pd.concat(
            pd.read_parquet(path) for path in sorted((root / "first").glob("split=*/*.parquet"))
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def test_label_maturity_and_chronological_splits(self) -> None:
        matured_until = pd.Timestamp(self.manifest["labels"]["matured_until"])
        self.assertLessEqual(self.frame["event_timestamp"].max(), matured_until)
        boundaries = {k: pd.Timestamp(v) for k, v in self.manifest["split_boundaries_utc"].items()}
        by_split = self.frame.groupby("split")["event_timestamp"]
        self.assertLess(by_split.max()["train"], boundaries["validation_start"])
        self.assertGreaterEqual(by_split.min()["validation"], boundaries["validation_start"])
        self.assertGreaterEqual(by_split.min()["test"], boundaries["test_start"])
        for split, summary in self.manifest["split_summary"].items():
            self.assertGreater(summary["fraud"], 0, split)
        self.assertFalse(self.manifest["labels_passed_to_feast"])

    def test_features_are_point_in_time(self) -> None:
        """Each user feature is the latest canonical row at or before the transaction."""
        table = DeltaTable(f"{self.paths['features']}/feat_user_behavior").to_pandas()
        feature = next(c for c in self.frame.columns if c.startswith("user_behavior__"))
        name = feature.split("__", 1)[1]
        for row in self.frame.sample(25, random_state=1).itertuples():
            history = table[(table["user_id"] == row.user_id)
                            & (table["event_timestamp"] <= row.event_timestamp)]
            expected = history.sort_values(["event_timestamp", "created"]).iloc[-1][name]
            self.assertAlmostEqual(float(expected), float(getattr(row, feature)))

    def test_provenance_is_reproducible(self) -> None:
        second = json.loads((self.root / "second/manifest.json").read_text())
        for key in ("feast_registry_sha256", "files_sha256", "feature_schema_sha256",
                    "feature_table_versions", "source_versions"):
            self.assertEqual(self.manifest[key], second[key], key)
        self.assertEqual(41, len([c for c in self.manifest["output_columns"]
                                      if c not in ("transaction_id", "event_timestamp", "user_id",
                                                   "account_id", "device_id", "merchant_id",
                                                   "label", "fraud_type", "split")]))


if __name__ == "__main__":
    unittest.main()
