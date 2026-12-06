"""CDC change semantics: envelope parsing, version dedup, corrections, restart.

Covers the ten required cases on both the dependency-free processor (oracle)
and the production PyFlink operators, driven through in-memory Flink state
(no cluster). Expected values are written out by hand from the fixture, not
computed by the code under test.
"""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timedelta, timezone

from data_platform.streaming.config.settings import BASELINE
from data_platform.streaming.contracts.cdc import CdcContractError, CdcOperation, debezium_change, parse_debezium
from data_platform.streaming.flink.dedup import ChangeKind, ChangeVersionState, classify_change
from data_platform.streaming.flink.processor import BlockAProcessor

UTC = timezone.utc
T0 = datetime(2026, 5, 31, 22, 0, 0, 646499, tzinfo=UTC)


def row(transaction_id: str, at: datetime, *, status: str = "success", amount: float = 157144.59, **extra):
    """A canonical V2 transaction row as stored in the CDC Postgres table."""
    values = {
        "transaction_id": transaction_id,
        "account_id": "acc-1",
        "user_id": "user-1",
        "device_id": "dev-1",
        "type": "payment",
        "amount": amount,
        "currency": "VND",
        "status": status,
        "channel": "app",
        "old_balance": 500000.0,
        "new_balance": 500000.0 - amount if status == "success" else 500000.0,
        "merchant_id": "mer-1",
        "counterparty_account_id": None,
        "timestamp": at,
        "ingested_at": at + timedelta(seconds=1),
    }
    values.update(extra)
    return values


def change(op: str, transaction_id: str, at: datetime, lsn: int, **kwargs):
    return parse_debezium(debezium_change(op, row(transaction_id, at, **kwargs), lsn=lsn, ts_ms=1))


class EnvelopeTest(unittest.TestCase):
    def test_insert_update_delete_and_snapshot_parse_with_metadata(self):
        parsed = parse_debezium(
            debezium_change("c", row("tx-1", T0), lsn=100, ts_ms=7), topic="cdc", partition=3, offset=42
        )
        self.assertEqual(parsed.operation, CdcOperation.CREATE)
        self.assertEqual(parsed.change_id, "tx-1:100")
        self.assertEqual(parsed.metadata(), {"op": "c", "version": 100, "source_ts_ms": 7,
                                             "topic": "cdc", "partition": 3, "offset": 42})
        event = parsed.to_event()
        self.assertEqual(event.transaction_id, "tx-1")
        self.assertEqual(event.event_time, T0)  # microseconds preserved
        self.assertEqual(event.amount, 157144.59)
        deleted = parse_debezium(debezium_change("d", row("tx-1", T0), lsn=200))
        self.assertEqual(deleted.operation, CdcOperation.DELETE)
        self.assertEqual(deleted.to_event().transaction_id, "tx-1")
        self.assertTrue(parse_debezium(debezium_change("r", row("tx-2", T0), lsn=5)).operation.is_insert)

    def test_schema_envelope_and_micro_timestamp_encoding(self):
        image = row("tx-1", T0)
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        image["timestamp"] = (T0 - epoch) // timedelta(microseconds=1)
        image["ingested_at"] = image["timestamp"] + 1_000_000
        value = json.dumps({"schema": {}, "payload": {"op": "c", "before": None, "after": image,
                                                      "source": {"lsn": 9, "ts_ms": 1}}})
        self.assertEqual(parse_debezium(value).to_event().event_time, T0)

    def test_tombstone_is_not_a_malformed_transaction(self):
        for tombstone in (None, b"", "  ", "null"):
            self.assertIsNone(parse_debezium(tombstone))

    def test_missing_ordering_metadata_and_unsupported_ops_are_rejected(self):
        payload = json.loads(debezium_change("c", row("tx-1", T0), lsn=1))
        del payload["source"]["lsn"]
        with self.assertRaisesRegex(CdcContractError, "lsn"):
            parse_debezium(json.dumps(payload))
        payload["source"]["lsn"] = 1
        payload["op"] = "t"
        with self.assertRaisesRegex(CdcContractError, "unsupported"):
            parse_debezium(json.dumps(payload))
        delete = json.loads(debezium_change("d", row("tx-1", T0), lsn=2))
        delete["before"] = None
        with self.assertRaisesRegex(CdcContractError, "REPLICA IDENTITY FULL"):
            parse_debezium(json.dumps(delete))

    def test_naive_timestamp_is_not_silently_interpreted(self):
        payload = json.loads(debezium_change("c", row("tx-1", T0), lsn=1))
        payload["after"]["timestamp"] = "2026-05-31T22:00:00.646499"
        with self.assertRaisesRegex(CdcContractError, "UTC offset"):
            parse_debezium(json.dumps(payload)).to_event()

    def test_v2_change_with_malformed_channel_is_invalid(self):
        with self.assertRaises(ValueError):
            change("c", "tx-1", T0, 1, channel="").to_event()


class VersionClassificationTest(unittest.TestCase):
    CASES = (
        (None, 10, "c", ChangeKind.NEW),
        (None, 10, "r", ChangeKind.NEW),
        (10, 10, "c", ChangeKind.DUPLICATE),
        (10, 10, "u", ChangeKind.DUPLICATE),
        (20, 10, "u", ChangeKind.STALE),
        (20, 10, "d", ChangeKind.STALE),
        (10, 20, "u", ChangeKind.UPDATE),
        (10, 20, "d", ChangeKind.DELETE),
        (10, 20, "c", ChangeKind.UPDATE),
        (None, 20, "u", ChangeKind.UPDATE),
        (None, 20, "d", ChangeKind.DELETE),
    )

    def test_cases(self):
        for last, version, op, expected in self.CASES:
            with self.subTest(last=last, version=version, op=op):
                self.assertIs(classify_change(last, version, op), expected)

    def test_state_remembers_only_applied_versions(self):
        state = ChangeVersionState()
        self.assertIs(state.classify("tx", 20, "u"), ChangeKind.UPDATE)
        self.assertIs(state.classify("tx", 10, "c"), ChangeKind.STALE)
        self.assertIs(state.classify("tx", 20, "u"), ChangeKind.DUPLICATE)


class ProcessorCdcTest(unittest.TestCase):
    """Oracle: CDC corrections change later features exactly once."""

    def setUp(self):
        self.processor = BlockAProcessor(BASELINE)

    def user_failed_rate_after(self, at):
        result = self.processor.process_changes([change("c", "probe", at, 10_000)])
        return {u.view_name: u.values for u in result.online_updates}["user_behavior"]

    def test_pending_to_failed_update_is_a_correction_not_a_second_transaction(self):
        first = self.processor.process_changes([change("c", "tx-1", T0, 100, status="pending")])
        self.assertEqual(len(first.online_updates), 4)  # user, account, device, merchant
        update = self.processor.process_changes([change("u", "tx-1", T0, 101, status="failed")])
        self.assertEqual(update.online_updates, [])
        self.assertEqual([kind for kind, _ in update.corrections], ["UPDATE"])
        self.assertEqual(update.historical_records[0].change["op"], "u")
        values = self.user_failed_rate_after(T0 + timedelta(minutes=1))
        # One transaction in the 24 h window, now failed: count 1, rate 1.0.
        self.assertEqual(values["user_tx_count_24h"], 1)
        self.assertEqual(values["user_failed_rate_24h"], 1.0)

    def test_duplicate_replay_and_stale_change_are_dropped(self):
        self.processor.process_changes([change("c", "tx-1", T0, 100)])
        self.processor.process_changes([change("u", "tx-1", T0, 102, status="failed")])
        replay = self.processor.process_changes([change("u", "tx-1", T0, 102, status="failed")])
        self.assertEqual(replay.duplicate_transaction_ids, ["tx-1"])
        stale = self.processor.process_changes([change("u", "tx-1", T0, 101, status="success")])
        self.assertEqual(stale.stale_change_ids, ["tx-1:101"])
        self.assertEqual(stale.historical_records, [])
        self.assertEqual(self.user_failed_rate_after(T0 + timedelta(minutes=1))["user_failed_rate_24h"], 1.0)

    def test_delete_removes_the_transaction_from_later_windows(self):
        self.processor.process_changes([change("c", "tx-1", T0, 100, amount=1000.25)])
        self.processor.process_changes([change("c", "tx-2", T0 + timedelta(seconds=1), 110, amount=10.5)])
        deleted = self.processor.process_changes([change("d", "tx-1", T0, 120, amount=1000.25)])
        self.assertEqual([kind for kind, _ in deleted.corrections], ["DELETE"])
        values = self.user_failed_rate_after(T0 + timedelta(minutes=1))
        self.assertEqual(values["user_tx_count_5m"], 1)
        self.assertEqual(values["user_amount_sum_1h"], 10.5)

    def test_too_late_change_still_reaches_durable_history(self):
        self.processor.process_changes([change("c", "tx-now", T0 + timedelta(hours=2), 100)])
        late = self.processor.process_changes([change("c", "tx-old", T0, 101)])
        self.assertEqual(late.online_updates, [])
        self.assertEqual(len(late.late_records), 1)
        self.assertEqual(late.historical_records[0].disposition, "TOO_LATE")
        self.assertEqual(late.historical_records[0].change["version"], 101)


class _ValueState:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def value(self):
        return self.store.get(self.name)

    def update(self, value):
        self.store[self.name] = value


class _MapState:
    def __init__(self, data):
        self.data = data

    def put(self, key, value):
        self.data[key] = value

    def get(self, key):
        return self.data.get(key)

    def contains(self, key):
        return key in self.data

    def remove(self, key):
        self.data.pop(key, None)

    def keys(self):
        return list(self.data.keys())

    def items(self):
        return list(self.data.items())


class _Counter:
    def inc(self, value=1):
        pass


class _Group:
    def counter(self, _name):
        return _Counter()


class FakeKeyedContext:
    """Keyed state for one key; ``backend`` survives a 'restart' (restore)."""

    def __init__(self, backend=None):
        self.backend = backend if backend is not None else {"values": {}, "maps": {}}
        self.timers = []

    def get_state(self, descriptor):
        return _ValueState(self.backend["values"], descriptor.get_name())

    def get_map_state(self, descriptor):
        return _MapState(self.backend["maps"].setdefault(descriptor.get_name(), {}))

    def get_metrics_group(self):
        return _Group()

    def timer_service(self):
        return self

    def register_event_time_timer(self, timestamp):
        self.timers.append(timestamp)

    def current_watermark(self):
        return -1


try:
    import pyflink  # noqa: F401
except ImportError:  # pragma: no cover - environment dependent
    pyflink = None


@unittest.skipIf(pyflink is None, "NOT_EXECUTED: pyflink not installed (uv extra 'flink')")
class OperatorCdcTest(unittest.TestCase):
    """The deployed operators, fed Debezium payloads, with restart via restored state."""

    def setUp(self):
        from data_platform.streaming.flink.operators import ManagedDeduplicate, ParseAndValidate

        self.parse = ParseAndValidate(cdc_barrier_lsn=50)
        self.parse.open(FakeKeyedContext())
        self.backend = {"values": {}, "maps": {}}
        self.dedup_class = ManagedDeduplicate
        self.dedup = self.new_dedup()

    def new_dedup(self):
        operator = self.dedup_class(172800)
        operator.open(FakeKeyedContext(self.backend))
        return operator

    def run_change(self, op, lsn, **kwargs):
        from data_platform.streaming.flink.records import RuntimeEvent

        parsed = RuntimeEvent.from_json(self.parse.map(debezium_change(op, row("tx-1", T0, **kwargs), lsn=lsn)))
        if parsed.route != "VALID":
            return parsed
        return RuntimeEvent.from_json(next(iter(self.dedup.process_element(parsed.to_json(), None))))

    def test_required_cases(self):
        from data_platform.streaming.flink.records import RuntimeEvent

        self.assertEqual(self.run_change("c", 100).change["kind"], "NEW")          # 1 insert
        self.assertEqual(self.run_change("c", 100).route, "DUPLICATE")             # 2 exact replay
        updated = self.run_change("u", 101, status="failed")                       # 3 update
        self.assertEqual((updated.route, updated.change["kind"]), ("VALID", "UPDATE"))
        self.assertEqual(self.run_change("u", 99).route, "STALE")                  # 6 older after newer
        self.dedup = self.new_dedup()                                              # 8 restart (restored state)
        self.assertEqual(self.run_change("u", 101, status="failed").route, "DUPLICATE")
        self.assertEqual(self.run_change("d", 102).change["kind"], "DELETE")       # 4 delete
        self.assertEqual(RuntimeEvent.from_json(self.parse.map(None)).route, "TOMBSTONE")  # 5 tombstone
        self.assertEqual(self.run_change("c", 40).route, "BEFORE_CUTOVER")         # bootstrap barrier
        invalid = RuntimeEvent.from_json(self.parse.map('{"op":"c","source":{},"after":{}}'))
        self.assertEqual(invalid.route, "DLQ")                                     # 9/10 invalid, no LSN
        late = self.run_change("c", 103, timestamp=T0 - timedelta(days=3))         # 7 late business event
        self.assertEqual(late.route, "VALID")  # never dropped here; disposition decides online use

    def test_bootstrap_skips_in_snapshot_cdc_and_stops_on_a_later_change(self):
        from data_platform.streaming.flink.operators import BootstrapCutoverError, ParseAndValidate
        from data_platform.streaming.flink.records import RuntimeEvent

        boot = ParseAndValidate("rehearsal-5gb-v1", "run-1", T0.isoformat(), bootstrap_only=True, cdc_barrier_lsn=50)
        boot.open(FakeKeyedContext())
        skipped = RuntimeEvent.from_json(boot.map(debezium_change("c", row("tx-1", T0), lsn=50)))
        self.assertEqual("BEFORE_CUTOVER", skipped.route)  # already in the pinned Silver snapshot
        with self.assertRaises(BootstrapCutoverError):     # live after the barrier: never in bootstrap
            boot.map(debezium_change("c", row("tx-2", T0), lsn=51))
        legacy = ParseAndValidate("rehearsal-5gb-v1", "run-1", T0.isoformat(), bootstrap_only=True)
        legacy.open(FakeKeyedContext())
        with self.assertRaises(BootstrapCutoverError):     # no barrier: any CDC stops the bootstrap
            legacy.map(debezium_change("c", row("tx-1", T0), lsn=40))


if __name__ == "__main__":
    unittest.main()


class SourceMappingContractTest(unittest.TestCase):
    """One field mapping: canonical V2 -> Silver -> CDC table -> TransactionEvent."""

    def test_cdc_table_silver_fields_and_event_offline_record_agree(self):
        import re
        from pathlib import Path

        from data_platform.streaming.bootstrap.silver import SILVER_TRANSACTION_FIELDS

        root = Path(__file__).resolve().parents[2]
        sql = (root / "data_platform/storage/scripts/init_postgres.sql").read_text()
        start = sql.index("CREATE TABLE")
        body = sql[start:sql.index(");", start)]
        columns = {re.match(r'\s*"?([a-z_]+)"?\s', line).group(1)
                   for line in body.splitlines()[1:] if re.match(r'\s*"?[a-z_]+"?\s+[A-Z]', line)}
        self.assertEqual(columns, set(SILVER_TRANSACTION_FIELDS))
        self.assertIn("REPLICA IDENTITY FULL", sql)
        event = change("c", "tx-1", T0, 1).to_event()
        self.assertEqual(set(event.to_offline_record()), set(SILVER_TRANSACTION_FIELDS))
        config = json.loads((root / "data_platform/ingestion/debezium/connector-config.json").read_text())["config"]
        from data_platform.streaming.contracts.topics import TOPICS

        self.assertEqual(config["transforms.route.replacement"], TOPICS["raw"].name)
        self.assertEqual(config["tombstones.on.delete"], "false")
        self.assertEqual(config["value.converter.schemas.enable"], "false")

    def test_round_trip_preserves_identity_amount_and_microseconds(self):
        original = row("00d90ef8-701f-4658-9ae3-c361e1793745", T0, amount=157144.59,
                       counterparty_account_id=None, merchant_id="9843ebb3-5716-4453-b1ce-71f43e481cc2")
        record = parse_debezium(debezium_change("c", original, lsn=1)).to_event().to_offline_record()
        for name in ("transaction_id", "merchant_id", "amount", "old_balance", "new_balance", "type", "status"):
            self.assertEqual(record[name], original[name], name)
        self.assertEqual(record["timestamp"], T0)
        self.assertEqual(record["ingested_at"], original["ingested_at"])

    def test_v1_row_without_channel_maps_to_unknown_only_when_column_is_absent(self):
        legacy = row("tx-v1", T0)
        del legacy["channel"]
        self.assertEqual(parse_debezium(debezium_change("c", legacy, lsn=1)).to_event().channel, "UNKNOWN")
