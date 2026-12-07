"""P3 M3 monitoring windows from the canonical lakehouse (Feast 0.68 environment).

    uv run --locked --project ai_platform/ml/feast_prep python -m unittest \\
      tests.unit.test_ml_m3_canonical_window

F04: live transactions without a label stay in a drift window with a null label
(never 0) and immature labels are withheld; training keeps the strict join.
F05: a cut-off older than the window is refused; empty training splits are refused.
F06: a prepared window is reused only for the same request and Delta versions.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from ai_platform.ml.training.canonical import build_training_set, main
from tests.ml_r1_fixture import build_fixture

LIVE_FROM = pd.Timestamp("2026-05-27", tz="UTC")  # later transactions have no label yet; cut-off is 05-24


class MonitoringWindowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.paths = build_fixture(cls.root / "lake", transactions=20_000)
        labels = DeltaTable(cls.paths["labels"]).to_pandas()
        timestamps = DeltaTable(cls.paths["transactions"]).to_pandas()[["transaction_id", "timestamp"]]
        live = set(timestamps.loc[pd.to_datetime(timestamps["timestamp"], utc=True) > LIVE_FROM, "transaction_id"])
        cls.live_labels = str(cls.root / "lake" / "silver" / "fraud_labels_live")
        write_deltalake(cls.live_labels, pa.Table.from_pandas(
            labels[~labels["transaction_id"].isin(live)], preserve_index=False))

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def arguments(self, output: Path, **overrides) -> list[str]:
        values = {"features-root": self.paths["features"], "transactions-root": self.paths["transactions"],
                  "labels-root": self.live_labels, "dataset-version": "unit-fixture",
                  "label-as-of": "2026-05-31T23:59:59Z", "maturity-days": "7", "sample-modulus": "10",
                  "window-start": "2026-05-01T00:00:00Z", "window-end": "2026-05-31T23:59:59Z",
                  "output": str(output), **overrides}
        return ["--purpose", "monitoring", "--reuse-if-identical",
                *[item for key, value in values.items() for item in (f"--{key}", value)]]

    def test_unlabeled_and_immature_rows_stay_null_never_zero(self) -> None:
        output = self.root / "window-labels"
        self.assertEqual(0, main(self.arguments(output)))
        manifest = json.loads((output / "manifest.json").read_text())
        frame = pd.concat(pd.read_parquet(p) for p in output.glob("split=*/*.parquet"))
        coverage = manifest["label_coverage"]
        matured_until = pd.Timestamp(manifest["labels"]["matured_until"])
        self.assertEqual("monitoring", manifest["purpose"])
        self.assertGreater(coverage["unlabeled"], 0)
        self.assertGreater(coverage["immature_label_withheld"], 0)
        self.assertEqual(len(frame), sum(coverage.values()))
        self.assertGreater(frame["event_timestamp"].max(), matured_until)  # window keeps its end
        self.assertTrue(frame.loc[frame["event_timestamp"] > matured_until, "label"].isna().all())
        self.assertEqual(coverage["matured_labeled"], int(frame["label"].notna().sum()))
        self.assertTrue(frame["label"].dropna().isin([0, 1]).all())

    def test_training_keeps_the_strict_label_join(self) -> None:
        with self.assertRaisesRegex(ValueError, "Label key mismatch"):
            build_training_set(
                features_root=self.paths["features"], transactions_root=self.paths["transactions"],
                labels_root=self.live_labels, output=self.root / "strict", dataset_version="unit-fixture",
                label_as_of="2026-06-30T23:59:59Z", sample_modulus=10,  # matured range reaches live rows
            )

    def test_cutoff_older_than_the_window_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "precedes the window end"):
            main(self.arguments(self.root / "stale-cutoff", **{"label-as-of": "2026-05-15T00:00:00Z"}))

    def test_training_split_left_empty_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "temporal split leaves"):
            build_training_set(
                features_root=self.paths["features"], transactions_root=self.paths["transactions"],
                labels_root=self.paths["labels"], output=self.root / "empty-split",
                dataset_version="unit-fixture", label_as_of="2026-03-31T23:59:59Z", sample_modulus=10,
            )  # default test_start 2026-05-09 is after the maturity cut-off

    def test_window_reuse_requires_identical_request_and_delta_versions(self) -> None:
        output = self.root / "window-reuse"
        self.assertEqual(0, main(self.arguments(output)))
        files = {p: p.stat().st_mtime_ns for p in output.rglob("*.parquet")}
        self.assertEqual(0, main(self.arguments(output)))  # identical: reused, not rebuilt
        self.assertEqual(files, {p: p.stat().st_mtime_ns for p in output.rglob("*.parquet")})
        for change in ({"sample-modulus": "5"}, {"dataset-version": "other"}, {"maturity-days": "14"},
                       {"label-as-of": "2026-06-30T23:59:59Z"}):
            with self.subTest(change), self.assertRaisesRegex(ValueError, "different request"):
                main(self.arguments(output, **change))
        labels = DeltaTable(self.live_labels).to_pandas()
        write_deltalake(self.live_labels, pa.Table.from_pandas(labels, preserve_index=False), mode="overwrite")
        with self.assertRaisesRegex(ValueError, "other Delta versions"):
            main(self.arguments(output))


if __name__ == "__main__":
    unittest.main()
