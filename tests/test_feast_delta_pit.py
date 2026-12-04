"""Feast DuckDB offline store reading the canonical offline Delta tables in place.

Builds the four feature tables with deltalake the way the platform writes them
(DP3 rows, streaming-writer appends, a DP3 correction MERGE, an exact delete of
a vanished key, and a same-key duplicate) and checks point-in-time retrieval
against expected values written out by hand. Local filesystem only: G-FEAST-1
(GCS identity) is not covered.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ai_platform.features.feast.schema import FEATURE_SPECS

UTC = timezone.utc
T0 = datetime(2026, 5, 31, 22, 0, 0, 646499, tzinfo=UTC)
T1, T2 = T0 + timedelta(minutes=10), T0 + timedelta(minutes=20)
C0, C1, C2, C3 = (T0 + timedelta(hours=h) for h in (1, 2, 3, 4))

try:
    import duckdb  # noqa: F401
    import pandas as pd
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    from feast import FeatureStore  # noqa: F401
except ImportError:  # pragma: no cover - environment dependent
    duckdb = None


def schema(view):
    spec = FEATURE_SPECS[view]
    ts = pa.timestamp("us", tz="UTC")
    return pa.schema([(spec["entity_key"], pa.string()), ("event_timestamp", ts)] + [
        (f, pa.int64() if f in spec["integer_features"] else pa.float64()) for f in spec["features"]
    ] + [("created", ts)])


def row(view, entity, at, created, value):
    spec = FEATURE_SPECS[view]
    return {spec["entity_key"]: entity, "event_timestamp": at, "created": created,
            **{f: (value if f in spec["integer_features"] else float(value)) for f in spec["features"]}}


@unittest.skipIf(duckdb is None, "NOT_EXECUTED: feast[duckdb] / deltalake not installed")
class FeastDeltaPitTest(unittest.TestCase):
    VIEW = "device_behavior"

    @classmethod
    def setUpClass(cls):
        from feast import FeatureStore

        from ai_platform.features.feast.feature_repo.feature_definitions import build_feature_objects

        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        features = root / "lakehouse-v2" / "features"
        for view, spec in FEATURE_SPECS.items():
            uri = str(features / spec["table"])
            write_deltalake(uri, pa.Table.from_pylist([row(view, "e1", T0, C0, 1)], schema=schema(view)),
                            configuration={"delta.enableChangeDataFeed": "true"}, engine="rust")
        uri = str(features / FEATURE_SPECS[cls.VIEW]["table"])
        rows = lambda items: pa.Table.from_pylist([row(cls.VIEW, *i) for i in items], schema=schema(cls.VIEW))  # noqa: E731
        write_deltalake(uri, rows([("d1", T0, C0, 1), ("d1", T1, C0, 2), ("d2", T0, C0, 5)]), mode="append", engine="rust")  # DP3
        write_deltalake(uri, rows([("d1", T2, C1, 3), ("d2", T1, C1, 6), ("d3", T0, C0, 1)]), mode="append", engine="rust")  # stream
        write_deltalake(uri, rows([("d3", T0, C3, 9)]), mode="append", engine="rust")  # same-key duplicate written later
        table = DeltaTable(uri)
        (table.merge(rows([("d2", T1, C2, 7)]), "t.device_id = s.device_id AND t.event_timestamp = s.event_timestamp",
                     source_alias="s", target_alias="t")
         .when_matched_update_all().when_not_matched_insert_all().execute())  # DP3 correction
        table.delete(f"device_id = 'd1' AND event_timestamp = '{T1.isoformat()}'")  # vanished key

        repo = root / "repo"
        repo.mkdir()
        (repo / "feature_store.yaml").write_text(
            "project: ewallet_fraud\nregistry: registry.db\nprovider: local\n"
            "offline_store:\n  type: duckdb\nonline_store: null\nentity_key_serialization_version: 3\n"
            "auth:\n  type: no_auth\n")
        entities, _sources, views = build_feature_objects(str(features), source_format="delta")
        cls.store = FeatureStore(repo_path=str(repo))
        cls.store.apply([*entities.values(), *views.values()])

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def retrieve(self, cases):
        frame = pd.DataFrame({"device_id": [c[0] for c in cases], "event_timestamp": [c[1] for c in cases]})
        result = self.store.get_historical_features(
            entity_df=frame, features=[f"{self.VIEW}:device_tx_count_1h", f"{self.VIEW}:device_amount_sum_24h"],
        ).to_df()
        result["event_timestamp"] = pd.to_datetime(result["event_timestamp"], utc=True)
        return {(r.device_id, r.event_timestamp.to_pydatetime()): r for r in result.itertuples()}

    def test_point_in_time_reads_corrections_deletes_streaming_rows_and_ties(self):
        cases = [
            ("d1", T1 + timedelta(seconds=1)),  # T1 row deleted -> T0 value 1
            ("d1", T2),                          # streaming row at T2 -> 3 (inclusive)
            ("d2", T1 + timedelta(seconds=1)),  # DP3 corrected 6 -> 7
            ("d2", T0 - timedelta(seconds=1)),  # nothing at or before -> null
            ("d3", T0),                          # same key twice -> later created wins: 9
        ]
        got = self.retrieve(cases)
        expected = [1, 3, 7, None, 9]
        for (entity, at), value in zip(cases, expected):
            with self.subTest(entity=entity, at=at):
                actual = got[(entity, at)].device_tx_count_1h
                if value is None:
                    self.assertTrue(pd.isna(actual))
                else:
                    self.assertEqual(int(actual), value)
                    self.assertEqual(float(got[(entity, at)].device_amount_sum_24h), float(value))

    def test_all_four_views_resolve_against_delta(self):
        for view, spec in FEATURE_SPECS.items():
            frame = pd.DataFrame({spec["entity_key"]: ["e1"], "event_timestamp": [T0 + timedelta(seconds=1)]})
            result = self.store.get_historical_features(
                entity_df=frame, features=[f"{view}:{f}" for f in spec["features"]]).to_df()
            self.assertEqual(len(result), 1)
            self.assertEqual(int(result[spec["integer_features"][0]].iloc[0]), 1, view)


if __name__ == "__main__":
    unittest.main()
