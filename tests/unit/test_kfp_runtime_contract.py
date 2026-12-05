from __future__ import annotations

import json
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

from ai_platform.ml.pipelines.runtime import main, verify_chronological_splits

BOUNDARIES = {"validation_start": "2026-04-16T12:14:11.022705+00:00",
              "test_start": "2026-05-09T02:38:44.058669+00:00"}


def _frame(timestamp: str, labels: list[int]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "transaction_id": [f"tx-{timestamp}-{index}" for index in range(len(labels))],
            "event_timestamp": [pd.Timestamp(timestamp, tz="UTC")] * len(labels),
            "label": labels,
        }
    )


def _training_set(root: Path, train_rows: int) -> Path:
    """The KFP training_set artifact: only its manifest matters here."""
    root.mkdir(parents=True, exist_ok=True)
    summary = {"train": {"rows": train_rows}, "validation": {"rows": 2}, "test": {"rows": 2}}
    (root / "manifest.json").write_text(
        json.dumps({"split_boundaries_utc": BOUNDARIES, "split_summary": summary}), encoding="utf-8"
    )
    return root


DATASET = SimpleNamespace(
    train=_frame("2026-01-01", [0, 1]),
    validation=_frame("2026-04-20", [0, 1]),
    test=_frame("2026-05-20", [0, 1]),
)


class KfpRuntimeGateTest(unittest.TestCase):
    def test_runtime_rejects_image_input_that_differs_from_compiled_image(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            args = [
                "verify-chronological-splits",
                "--training-set", str(_training_set(Path(temporary) / "ts", 2)),
                "--runtime-image", "registry/f9:declared",
                "--compiled-runtime-image", "registry/f9:compiled",
                "--output", str(Path(temporary) / "gate.json"),
            ]
            self.assertEqual(1, main(args))

    def test_split_gate_matches_actual_rows_classes_and_chronology(self) -> None:
        with tempfile.TemporaryDirectory() as temporary, patch(
            "ai_platform.ml.pipelines.runtime.load_dataset", return_value=DATASET
        ):
            output = Path(temporary) / "gate.json"
            verify_chronological_splits(
                Namespace(training_set=str(_training_set(Path(temporary) / "ts", 2)), output=output)
            )
            gate = json.loads(output.read_text())
        self.assertEqual("PASS", gate["status"])
        self.assertEqual({"rows": 2, "fraud": 1}, gate["split_counts"]["test"])

    def test_split_gate_fails_when_actual_rows_differ_from_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as temporary, patch(
            "ai_platform.ml.pipelines.runtime.load_dataset", return_value=DATASET
        ):
            with self.assertRaisesRegex(ValueError, "train rows differ"):
                verify_chronological_splits(
                    Namespace(training_set=str(_training_set(Path(temporary) / "ts", 3)),
                              output=Path(temporary) / "gate.json")
                )

    def test_split_gate_fails_when_a_row_is_on_the_wrong_side_of_a_boundary(self) -> None:
        late_train = SimpleNamespace(
            train=_frame("2026-04-20", [0, 1]), validation=DATASET.validation, test=DATASET.test
        )
        with tempfile.TemporaryDirectory() as temporary, patch(
            "ai_platform.ml.pipelines.runtime.load_dataset", return_value=late_train
        ):
            with self.assertRaisesRegex(ValueError, "Chronological split contract failed for train"):
                verify_chronological_splits(
                    Namespace(training_set=str(_training_set(Path(temporary) / "ts", 2)),
                              output=Path(temporary) / "gate.json")
                )


if __name__ == "__main__":
    unittest.main()
