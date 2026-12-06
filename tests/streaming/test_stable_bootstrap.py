"""Stable-layout Silver bootstrap and the T0 cutover contract on real local Delta.

Builds a bounded ``lakehouse-v2``-shaped root with deltalake: Silver
``transactions`` in two versions (the second adds a row after the pinned
snapshot), ``devices``, and ``_control/progress`` rows for DP2/DP3. The reader
must replay exactly the pinned snapshot and the contract must refuse a Silver
version that DP3 did not consume.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from data_platform.streaming.bootstrap.silver import (
    BootstrapProvenance,
    CanonicalSilverBootstrapSource,
    CutoverContract,
    CutoverDecision,
    DeltaSilverBootstrapReader,
)

UTC = timezone.utc
BASE = datetime(2026, 5, 31, 22, 0, 0, 646499, tzinfo=UTC)

try:
    import pyarrow as pa
    from deltalake import write_deltalake
except ImportError:  # pragma: no cover - environment dependent
    write_deltalake = None


def tx(index: int, at: datetime):
    return {
        "transaction_id": f"tx-{index}", "account_id": "acc-1", "user_id": "user-1", "device_id": "dev-1",
        "type": "deposit", "amount": 100.25 * index, "currency": "VND", "status": "success", "channel": "app",
        "old_balance": 0.0, "new_balance": 100.25 * index, "merchant_id": None, "counterparty_account_id": None,
        "timestamp": at, "ingested_at": at + timedelta(seconds=1),
    }



@unittest.skipIf(write_deltalake is None, "NOT_EXECUTED: deltalake not installed")
class StableBootstrapTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "lakehouse-v2"
        ts = pa.timestamp("us", tz="UTC")
        schema = pa.schema([
            ("transaction_id", pa.string()), ("account_id", pa.string()), ("user_id", pa.string()),
            ("device_id", pa.string()), ("type", pa.string()), ("amount", pa.float64()), ("currency", pa.string()),
            ("status", pa.string()), ("channel", pa.string()), ("old_balance", pa.float64()),
            ("new_balance", pa.float64()), ("merchant_id", pa.string()), ("counterparty_account_id", pa.string()),
            ("timestamp", ts), ("ingested_at", ts),
        ])
        silver = self.root / "silver"
        rows = [tx(1, BASE - timedelta(days=40)), tx(2, BASE - timedelta(days=2)), tx(3, BASE)]
        write_deltalake(str(silver / "transactions"), pa.Table.from_pylist(rows, schema=schema))       # v0
        write_deltalake(str(silver / "transactions"),
                        pa.Table.from_pylist([tx(4, BASE + timedelta(hours=1))], schema=schema), mode="append")  # v1
        write_deltalake(str(silver / "devices"), pa.Table.from_pylist(
            [{"device_id": "dev-1", "first_seen_at": BASE - timedelta(days=90)}],
            schema=pa.schema([("device_id", pa.string()), ("first_seen_at", ts)])))
        progress = pa.schema([
            ("stage", pa.string()), ("run_id", pa.string()), ("completed_at", ts),
            ("source_versions", pa.map_(pa.string(), pa.int64())),
            ("output_versions", pa.map_(pa.string(), pa.int64())),
        ])
        write_deltalake(str(self.root / "_control" / "progress"), pa.Table.from_pylist([
            {"stage": "dp2", "run_id": "lh-dp2", "completed_at": BASE, "source_versions": [],
             "output_versions": [("silver.transactions", 0), ("silver.devices", 0)]},
            {"stage": "dp3", "run_id": "lh-dp3", "completed_at": BASE + timedelta(minutes=1),
             "source_versions": [("silver.transactions", 0), ("silver.devices", 0)], "output_versions": []},
        ], schema=progress))
        manifest = Path(self.tmp.name) / "bootstrap-manifest.json"
        manifest.write_text(json.dumps({"dataset_version": "rehearsal-5gb-v1", "source_run_id": "lh-dp2",
                                        "silver_root": f"file://{silver}", "status": "PASS",
                                        "silver_versions": {"transactions": 0, "devices": 0}}))
        self.source = CanonicalSilverBootstrapSource(
            f"file://{silver}", "lh-dp2", "rehearsal-5gb-v1", manifest_uri=f"file://{manifest}",
            silver_versions={"transactions": 0, "devices": 0}, allow_local=True)

    def tearDown(self):
        self.tmp.cleanup()

    def test_stable_layout_is_accepted_and_run_scoped_rules_still_apply(self):
        self.assertTrue(self.source.stable)
        with self.assertRaisesRegex(ValueError, "pinned versions"):
            CanonicalSilverBootstrapSource(self.source.silver_root, "lh-dp2", "rehearsal-5gb-v1",
                                           manifest_uri=self.source.manifest_uri, allow_local=True)
        with self.assertRaisesRegex(ValueError, "gs://"):
            CanonicalSilverBootstrapSource(self.source.silver_root, "lh-dp2", "rehearsal-5gb-v1",
                                           manifest_uri=self.source.manifest_uri,
                                           silver_versions={"transactions": 0, "devices": 0})
        legacy = CanonicalSilverBootstrapSource("gs://b/lakehouse/runs/r1/silver", "r1", "rehearsal-5gb-v1",
                                                manifest_uri="gs://b/m.json")
        self.assertFalse(legacy.stable)
        self.assertIsNone(legacy.version_of("transactions"))

    def test_reader_replays_exactly_the_pinned_snapshot_and_t0_follows_it(self):
        from data_platform.streaming.bootstrap.service import _manifest, latest_progress

        _manifest(self.source)  # provenance incl. pinned versions
        reader = DeltaSilverBootstrapReader(self.source)
        latest = reader.latest_event_time()
        self.assertEqual(latest, BASE)  # v1's later row is invisible at version 0
        contract = CutoverContract.from_snapshot(
            dataset_version="rehearsal-5gb-v1", silver_root=self.source.silver_root,
            silver_versions={"transactions": 0, "devices": 0}, latest_event_time=latest, cdc_barrier_lsn=5000)
        self.assertEqual(contract.t0, BASE + timedelta(microseconds=1))
        replayed = [row["transaction_id"] for row in reader.transaction_rows(contract.replay_start, contract.t0)]
        self.assertEqual(sorted(replayed), ["tx-2", "tx-3"])  # tx-1 is pre-window, tx-4 after the snapshot
        anchors = reader.adapter.account_anchors(reader.pre_window_rows(contract.replay_start), contract.replay_start)
        self.assertEqual(anchors["acc-1"], BASE - timedelta(days=40))
        contract.require_consistent_snapshot(latest_progress(str(self.root)))
        self.assertEqual(CutoverContract.from_json(contract.to_json()), contract)

    def test_cutover_orders_by_lsn_and_routes_late_live_changes(self):
        contract = CutoverContract("rehearsal-5gb-v1", "file:///x/silver", {"transactions": 0, "devices": 0},
                                   BASE, cdc_barrier_lsn=5000)
        self.assertIs(contract.decide(4999, BASE + timedelta(days=1)), CutoverDecision.IN_SNAPSHOT)
        self.assertIs(contract.decide(5001, BASE), CutoverDecision.LIVE)
        self.assertIs(contract.decide(5001, BASE - timedelta(days=3)), CutoverDecision.LIVE_LATE)

    def test_cutover_refuses_a_snapshot_dp3_did_not_consume(self):
        contract = CutoverContract("rehearsal-5gb-v1", "file:///x/silver", {"transactions": 1, "devices": 0},
                                   BASE, cdc_barrier_lsn=1)
        with self.assertRaisesRegex(ValueError, "differs"):
            contract.require_consistent_snapshot({"dp2": {"output_versions": {"silver.transactions": 1}},
                                                  "dp3": {"source_versions": {"silver.transactions": 0}}})

    def test_provenance_rejects_different_pinned_versions(self):
        with self.assertRaisesRegex(ValueError, "versions mismatch"):
            BootstrapProvenance.validate({"dataset_version": "rehearsal-5gb-v1", "source_run_id": "lh-dp2",
                                          "silver_root": self.source.silver_root, "status": "PASS",
                                          "silver_versions": {"transactions": 1, "devices": 0}}, self.source)


if __name__ == "__main__":
    unittest.main()


@unittest.skipIf(write_deltalake is None, "NOT_EXECUTED: deltalake not installed")
class CompactBootstrapTest(unittest.TestCase):
    """May history + December CDC in one pinned snapshot (the P1 GKE shape)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name) / "lakehouse-v2"
        ts = pa.timestamp("us", tz="UTC")
        live = BASE + timedelta(days=188)  # 2026-12-05
        history = [tx(1, BASE - timedelta(days=40)), tx(2, BASE - timedelta(days=3)), tx(3, BASE)]
        history[2]["account_id"] = "acc-2"
        rows = history + [tx(4, live)]
        schema = pa.schema([(name, pa.float64() if name in {"amount", "old_balance", "new_balance"}
                             else ts if name in {"timestamp", "ingested_at"} else pa.string())
                            for name in rows[0]])
        write_deltalake(str(root / "silver" / "transactions"), pa.Table.from_pylist(rows, schema=schema))
        write_deltalake(str(root / "silver" / "devices"), pa.Table.from_pylist(
            [{"device_id": "dev-1", "first_seen_at": BASE - timedelta(days=90)}],
            schema=pa.schema([("device_id", pa.string()), ("first_seen_at", ts)])))
        write_deltalake(str(root / "bronze" / "transactions"), pa.Table.from_pylist(
            [{"transaction_id": "tx-1", "_cdc_version": None}, {"transaction_id": "tx-4", "_cdc_version": 7005}],
            schema=pa.schema([("transaction_id", pa.string()), ("_cdc_version", pa.int64())])))
        self.progress = {"dp2": {"source_versions": {"bronze.transactions": 0},
                                 "output_versions": {"silver.transactions": 0}}}
        self.live = live
        self.root = root
        silver = root / "silver"
        self.source = CanonicalSilverBootstrapSource(
            f"file://{silver}", "lh-dp2-inc", "rehearsal-5gb-v1", manifest_uri="file:///unused.json",
            silver_versions={"transactions": 0, "devices": 0}, allow_local=True)

    def tearDown(self):
        self.tmp.cleanup()

    def test_only_live_window_events_replay_and_history_becomes_anchors(self):
        from data_platform.streaming.bootstrap.service import cdc_barrier_lsn

        reader = DeltaSilverBootstrapReader(self.source)
        barrier = cdc_barrier_lsn(str(self.root), self.progress)
        self.assertEqual(7005, barrier)
        contract = CutoverContract.from_snapshot(
            dataset_version="rehearsal-5gb-v1", silver_root=self.source.silver_root,
            silver_versions={"transactions": 0, "devices": 0}, latest_event_time=reader.latest_event_time(),
            cdc_barrier_lsn=barrier)
        self.assertEqual(self.live + timedelta(microseconds=1), contract.t0)
        self.assertEqual(timedelta(days=30, minutes=10), contract.history_window)  # 30 d semantics unchanged
        replayed = [r["transaction_id"] for r in reader.transaction_rows(contract.replay_start, contract.t0)]
        self.assertEqual(["tx-4"], replayed)  # the expired May events are not replayed
        anchors = reader.pre_window_account_anchors(contract.replay_start)
        self.assertEqual({"acc-1": BASE - timedelta(days=3), "acc-2": BASE}, anchors)
        self.assertEqual(anchors, reader.adapter.account_anchors(reader.pre_window_rows(contract.replay_start),
                                                                 contract.replay_start))
        self.assertIs(CutoverDecision.IN_SNAPSHOT, contract.decide(7005, self.live))  # no double count
        self.assertIs(CutoverDecision.LIVE, contract.decide(7006, self.live + timedelta(minutes=1)))  # no gap

    def test_anchor_merge_over_many_small_files_matches_the_row_path(self):
        from unittest import mock

        from data_platform.streaming.bootstrap import silver as silver_module

        uri = Path(self.tmp.name) / "many" / "silver" / "transactions"
        ts = pa.timestamp("us", tz="UTC")
        rows = [tx(i, BASE - timedelta(days=40 - i)) for i in range(1, 8)]
        for i, row in enumerate(rows):
            row["account_id"] = f"acc-{i % 3}"
        schema = pa.schema([(name, pa.float64() if name in {"amount", "old_balance", "new_balance"}
                             else ts if name in {"timestamp", "ingested_at"} else pa.string()) for name in rows[0]])
        for row in rows:  # one file per row, as the 5 GB table has one small file per partition
            write_deltalake(str(uri), pa.Table.from_pylist([row], schema=schema), mode="append")
        source = CanonicalSilverBootstrapSource(
            f"file://{uri.parent}", "lh-dp2-inc", "rehearsal-5gb-v1", manifest_uri="file:///unused.json",
            silver_versions={"transactions": len(rows) - 1, "devices": 0}, allow_local=True)
        reader = DeltaSilverBootstrapReader(source)
        start = BASE
        with mock.patch.object(silver_module, "ANCHOR_MERGE_ROWS", 2):  # several merges
            anchors = reader.pre_window_account_anchors(start)
        self.assertEqual(anchors, reader.adapter.account_anchors(reader.pre_window_rows(start), start))
        self.assertEqual({"acc-0", "acc-1", "acc-2"}, set(anchors))

    def test_barrier_needs_dp2_progress(self):
        from data_platform.streaming.bootstrap.service import cdc_barrier_lsn

        with self.assertRaisesRegex(ValueError, "bronze.transactions"):
            cdc_barrier_lsn(str(self.root), {"dp2": {"source_versions": {}}})
