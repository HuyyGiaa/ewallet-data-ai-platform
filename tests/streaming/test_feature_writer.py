"""Single-pod dual-sink feature writer: recovery converges, offsets never run ahead.

Unit cases drive the real ``FeatureWriter`` loop with in-memory stores that
model the two idempotency rules (Delta app transaction per table; Redis keeps
the newest timestamp). ``OfflineDeltaSinkTest`` exercises the real deltalake
sink on a local Delta table shaped like a DP3 feature table.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.streaming.messaging.consumer_loop import StopSignal
from data_platform.streaming.sinks.feature_writer import FeatureWriter, OfflineDeltaFeatureSink, run_feature_writer
from data_platform.streaming.sinks.online import OnlineFeatureUpdate

UTC = timezone.utc
T = datetime(2026, 5, 31, 22, 0, 0, 646499, tzinfo=UTC)
TOPIC = "ewallet.features.online.v1"


def update(entity: str, at: datetime, count: int = 1, view: str = "device_behavior") -> OnlineFeatureUpdate:
    spec = FEATURE_SPECS[view]
    values = {name: (count if name in spec["integer_features"] else float(count)) for name in spec["features"]}
    return OnlineFeatureUpdate(view, spec["entity_name"], spec["entity_key"], entity, at, values, f"e-{entity}-{count}")


class Message:
    def __init__(self, offset, payload, partition=0):
        self._offset, self._payload, self._partition = offset, payload, partition

    def topic(self):
        return TOPIC

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._payload

    def error(self):
        return None


class FakeConsumer:
    """Kafka semantics that matter here: replay from the committed offset."""

    def __init__(self, messages):
        self.log = list(messages)
        self.committed = {}
        self.position = 0

    def restart(self):
        start = self.committed.get((TOPIC, 0), 0)
        self.position = next((i for i, m in enumerate(self.log) if m.offset() >= start), len(self.log))

    def poll(self, _timeout):
        if self.position >= len(self.log):
            return None
        message = self.log[self.position]
        self.position += 1
        return message

    def commit(self, offsets, asynchronous):
        for item in offsets:
            self.committed[(item.topic, item.partition)] = item.offset


class FakeOffline:
    """Per-table recorded app-transaction version; rows appended at most once per version."""

    def __init__(self):
        self.rows, self.versions, self.fail_next = [], {}, 0

    def write(self, app_id, version, updates):
        if self.fail_next:
            self.fail_next -= 1
            raise OSError("GCS unavailable")
        outcome = {}
        for view in sorted({u.view_name for u in updates}):
            if self.versions.get((view, app_id), -1) >= version:
                outcome[view] = "ALREADY_COMMITTED"
                continue
            self.rows.extend((u.view_name, u.entity_value, u.feature_timestamp) for u in updates if u.view_name == view)
            self.versions[(view, app_id)] = version
            outcome[view] = "WRITTEN"
        return outcome


class FakeRedis:
    """Feast Redis rule: keep the newest event timestamp per entity/view."""

    def __init__(self):
        self.store, self.fail_next = {}, 0

    def write(self, item):
        if self.fail_next:
            self.fail_next -= 1
            raise ConnectionError("Redis unavailable")
        key = (item.view_name, item.entity_value)
        current = self.store.get(key)
        if current is None or item.feature_timestamp > current.feature_timestamp:
            self.store[key] = item


class WriterRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.updates = [update("d1", T, 1), update("d2", T, 1), update("d1", T + timedelta(seconds=1), 2)]
        self.consumer = FakeConsumer([Message(i, u.to_json().encode()) for i, u in enumerate(self.updates)])
        self.offline, self.redis, self.dlq = FakeOffline(), FakeRedis(), []

    def run_writer(self, batch_size=10):
        writer = FeatureWriter(self.consumer, self.offline, self.redis, self.dlq.append,
                               group="g", batch_size=batch_size, flush_seconds=60)
        return run_feature_writer(self.consumer, writer, StopSignal(), max_idle_seconds=0)

    def assert_converged(self):
        self.assertEqual(sorted(self.offline.rows), sorted((u.view_name, u.entity_value, u.feature_timestamp)
                                                           for u in self.updates))  # once each
        self.assertEqual(self.redis.store[("device_behavior", "d1")].values["device_tx_count_1h"], 2)
        self.assertEqual(self.consumer.committed[(TOPIC, 0)], 3)

    def test_1_both_sinks_succeed_then_offset_commits(self):
        stats = self.run_writer()
        self.assert_converged()
        self.assertEqual(stats["rows_offline"], 3)

    def test_2_offline_succeeds_redis_fails_no_commit_then_converges(self):
        self.redis.fail_next = 1
        with self.assertRaises(ConnectionError):
            self.run_writer()
        self.assertNotIn((TOPIC, 0), self.consumer.committed)
        self.consumer.restart()
        stats = self.run_writer()
        self.assertEqual(stats["batches_already_offline"], 1)  # replay skipped offline
        self.assert_converged()

    def test_3_offline_fails_redis_untouched_no_commit_then_converges(self):
        self.offline.fail_next = 1
        with self.assertRaises(OSError):
            self.run_writer()
        self.assertEqual(self.redis.store, {})
        self.assertNotIn((TOPIC, 0), self.consumer.committed)
        self.consumer.restart()
        self.run_writer()
        self.assert_converged()

    def test_4_5_6_crash_points_replay_from_committed_offset(self):
        for crash in ("before_offline", "after_offline", "after_both"):
            with self.subTest(crash):
                self.setUp()
                original_commit = self.consumer.commit
                if crash == "before_offline":
                    self.offline.fail_next = 1
                elif crash == "after_offline":
                    self.redis.fail_next = 1
                else:
                    self.consumer.commit = lambda **_: (_ for _ in ()).throw(SystemExit("killed"))
                with self.assertRaises(BaseException):
                    self.run_writer()
                self.consumer.commit = original_commit
                self.consumer.restart()
                self.run_writer()
                self.assert_converged()

    def test_7_duplicate_kafka_delivery_is_idempotent(self):
        self.run_writer()
        self.consumer.committed.clear()  # e.g. offsets lost: full redelivery
        self.consumer.restart()
        self.run_writer()
        self.assert_converged()

    def test_8_older_feature_timestamp_never_overwrites_redis(self):
        self.consumer.log.append(Message(3, update("d1", T - timedelta(hours=1), 9).to_json().encode()))
        self.updates.append(update("d1", T - timedelta(hours=1), 9))
        self.run_writer()
        self.assertEqual(self.redis.store[("device_behavior", "d1")].values["device_tx_count_1h"], 2)

    def test_9_partition_revoke_drops_uncommitted_batch_for_the_new_owner(self):
        writer = FeatureWriter(self.consumer, self.offline, self.redis, self.dlq.append,
                               group="g", batch_size=10, flush_seconds=60)
        writer.add(self.consumer.poll(1))
        writer.revoke([SimpleNamespace(topic=TOPIC, partition=0)])
        writer.flush_all()
        self.assertEqual((self.offline.rows, self.consumer.committed), ([], {}))
        self.consumer.restart()  # the new owner starts at the committed offset
        self.run_writer()
        self.assert_converged()

    def test_10_transient_failure_retried_and_malformed_record_dead_lettered(self):
        self.consumer.log.insert(1, Message(1, b'{"not":"an update"}'))
        for i, message in enumerate(self.consumer.log):
            message._offset = i
        self.offline.fail_next = 1
        with self.assertRaises(OSError):
            self.run_writer()
        self.consumer.restart()
        self.dlq.clear()
        self.run_writer()
        self.assertEqual(len(self.dlq), 1)
        self.assertEqual(self.consumer.committed[(TOPIC, 0)], 4)
        self.assertEqual(len(self.offline.rows), 3)

    def test_offset_commit_never_precedes_a_failed_flush_with_small_batches(self):
        self.redis.fail_next = 1
        with self.assertRaises(ConnectionError):
            self.run_writer(batch_size=1)
        self.assertNotIn((TOPIC, 0), self.consumer.committed)


try:
    import deltalake  # noqa: F401
    from deltalake import CommitProperties  # noqa: F401  (>= 0.19 app transactions)
except ImportError:  # pragma: no cover - environment dependent
    deltalake = None


@unittest.skipIf(deltalake is None, "NOT_EXECUTED: deltalake with app transactions not installed")
class OfflineDeltaSinkTest(unittest.TestCase):
    def test_appends_once_per_version_in_the_dp3_schema(self):
        import pyarrow as pa
        from deltalake import DeltaTable, write_deltalake

        spec = FEATURE_SPECS["device_behavior"]
        ts = pa.timestamp("us", tz="UTC")
        fields = [("device_id", pa.string()), ("event_timestamp", ts)] + [
            (name, pa.int64() if name in spec["integer_features"] else pa.float64()) for name in spec["features"]
        ] + [("created", ts)]
        with tempfile.TemporaryDirectory() as directory:
            root = f"{directory}/lakehouse-v2"
            uri = f"{root}/features/feat_device_behavior"
            write_deltalake(uri, pa.Table.from_pylist([], schema=pa.schema(fields)),
                            configuration={"delta.enableChangeDataFeed": "true"})
            sink = OfflineDeltaFeatureSink(root, clock=lambda: T + timedelta(minutes=5))
            rows = [update("d1", T, 1), update("d2", T, 3)]
            self.assertEqual(sink.write("g/t/0", 7, rows), {"device_behavior": "WRITTEN"})
            self.assertEqual(sink.write("g/t/0", 7, rows), {"device_behavior": "ALREADY_COMMITTED"})
            self.assertEqual(sink.write("g/t/0", 5, rows), {"device_behavior": "ALREADY_COMMITTED"})
            table = DeltaTable(uri)
            data = table.to_pyarrow_table().to_pylist()
            self.assertEqual(len(data), 2)
            self.assertEqual(table.schema().to_pyarrow(), pa.schema(fields))
            self.assertEqual({r["event_timestamp"] for r in data}, {T})
            self.assertEqual(table.transaction_versions()["g/t/0"].version, 7)
            # Spark parses commitInfo strictly: writer metadata must stay in userMetadata
            # (a top-level "version" string made Spark 3.5 unable to read the table).
            commit = table.history(1)[0]
            self.assertNotIsInstance(commit.get("version"), str)
            self.assertIn('"pipeline":"ewallet-feature-writer"', commit["userMetadata"])


if __name__ == "__main__":
    unittest.main()
