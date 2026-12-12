"""verify_dataset_properties reads shards and judges them against the generator config."""
from pathlib import Path
import tempfile
import unittest

import pandas as pd
import yaml

from ops.gcp import verify_dataset_properties as v

ROOT = Path(__file__).resolve().parents[2]
CFG = yaml.safe_load((ROOT / "data_platform/generation/config/settings_merchant_history.yaml").read_text())


def write_shard(root: Path, *, v1_late: bool = False) -> None:
    shard = root / "shard-00000"
    shard.mkdir(parents=True)
    ts = pd.Timestamp("2026-02-01 08:00")
    v1 = pd.DataFrame({"transaction_id": ["a", "b", "b"], "merchant_id": ["m1", "m1", "m1"],
                       "amount": [1.0, 2.0, 2.0],
                       "timestamp": [ts, pd.Timestamp("2026-04-01") if v1_late else ts, ts]})
    v1.assign(ingested_at=ts).to_parquet(shard / "transactions_v1.parquet")
    pd.DataFrame({"transaction_id": ["c"], "merchant_id": ["m2"], "amount": [3.0], "channel": ["app"],
                  "timestamp": [pd.Timestamp("2026-04-01 09:00")]}).to_parquet(shard / "transactions_v2.parquet")
    pd.DataFrame({"label": pd.Series([0, 1, 0], dtype="int8")}).to_parquet(shard / "fraud_labels.parquet")
    pd.DataFrame({"merchant_id": ["m1", "m1", "m2"], "merchant_name": ["x", "y", "z"],
                  "category": ["c", "c", "c"]}).to_parquet(shard / "merchant_history.parquet")


class VerifyDatasetPropertiesTest(unittest.TestCase):
    def test_counts_duplicates_schema_and_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_shard(Path(tmp))
            total = v.merge([v.profile_shard(tmp, 0, 1)])
        self.assertEqual((4, 3, 1), (total["physical"], total["logical"], total["duplicates"]))
        self.assertTrue(total["duplicates_identical"])
        self.assertFalse(total["v1_has_channel"])
        self.assertEqual({2: 1, 1: 1}, total["history_versions"])
        checks = v.evaluate(total, CFG, transactions_per_shard=50)
        self.assertTrue(checks["duplicate_rows"]["pass"])
        self.assertTrue(checks["schema_cutover"]["pass"])

    def test_a_v1_row_after_the_cutover_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_shard(Path(tmp), v1_late=True)
            total = v.merge([v.profile_shard(tmp, 0, 1)])
        self.assertFalse(v.evaluate(total, CFG, transactions_per_shard=50)["schema_cutover"]["pass"])


if __name__ == "__main__":
    unittest.main()
