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
from data_platform.streaming.sinks.feature_writer import (
    FeatureWriter,
    OfflineDeltaFeatureSink,
    OfflineResult,
    run_feature_writer,
)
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
    """Per-table app-transaction version; absent keys inserted once; returns the stored rows."""

    def __init__(self):
        self.rows, self.versions, self.fail_next, self.stored = [], {}, 0, {}

    def write(self, app_id, version, updates):
        if self.fail_next:
            self.fail_next -= 1
            raise OSError("GCS unavailable")
        result = OfflineResult()
        for view in sorted({u.view_name for u in updates}):
            rows = [u for u in updates if u.view_name == view]
            if self.versions.get((view, app_id), -1) >= version:
                result.outcome[view] = "ALREADY_COMMITTED"
                result.online.extend(self.stored[(u.view_name, u.entity_value, u.feature_timestamp)] for u in rows)
                continue
            for u in rows:
                key = (u.view_name, u.entity_value, u.feature_timestamp)
                if key not in self.stored:
                    self.stored[key] = u
                    self.rows.append(key)
                    result.rows_written += 1
                result.online.append(self.stored[key])
            self.versions[(view, app_id)] = version
            result.outcome[view] = "WRITTEN"
        return result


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


class CorrectionGuardTest(unittest.TestCase):
    """DP3 corrections run only while this Pod owns every online partition."""

    def test_corrections_run_only_with_every_partition_and_at_most_once_per_interval(self):
        consumer, now = SimpleNamespace(owned=[0] * 12), [0.0]
        consumer.assignment = lambda: consumer.owned
        runs = []
        corrections = SimpleNamespace(run=lambda: runs.append(1) or {"entities_overwritten": 2})
        writer = FeatureWriter(consumer, FakeOffline(), FakeRedis(), [].append, group="g", clock=lambda: now[0],
                               corrections=corrections, correction_seconds=60, partitions=12)
        writer.correct_due()
        now[0] = 30.0
        writer.correct_due()  # inside the interval
        self.assertEqual((len(runs), writer.stats["entities_overwritten"]), (1, 2))
        consumer.owned, now[0] = [0] * 6, 61.0  # a second replica took half the partitions
        writer.correct_due()
        self.assertEqual((len(runs), writer.stats["correction_passes_skipped"]), (1, 1))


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
            self.assertEqual(sink.write("g/t/0", 7, rows).outcome, {"device_behavior": "WRITTEN"})
            self.assertEqual(sink.write("g/t/0", 7, rows).outcome, {"device_behavior": "ALREADY_COMMITTED"})
            self.assertEqual(sink.write("g/t/0", 5, rows).outcome, {"device_behavior": "ALREADY_COMMITTED"})
            table = DeltaTable(uri)
            data = table.to_pyarrow_table().to_pylist()
            self.assertEqual(len(data), 2)
            self.assertEqual(table.schema().to_pyarrow(), pa.schema(fields))
            self.assertEqual({r["event_timestamp"] for r in data}, {T})
            self.assertEqual(table.transaction_versions()["g/t/0"].version, 7)
            # A replayed batch at a new offset whose keys are all stored appends nothing
            # but still records its version.
            self.assertEqual(sink.write("g/t/0", 9, rows).rows_written, 0)
            self.assertEqual(DeltaTable(uri).transaction_versions()["g/t/0"].version, 9)
            self.assertEqual(len(DeltaTable(uri).to_pyarrow_table()), 2)
            # Spark parses commitInfo strictly: writer metadata must stay in userMetadata
            # (a top-level "version" string made Spark 3.5 unable to read the table).
            commit = DeltaTable(uri).history(1)[0]
            self.assertNotIsInstance(commit.get("version"), str)
            self.assertIn('"pipeline":"ewallet-feature-writer"', commit["userMetadata"])


    def test_stored_key_is_never_overwritten_and_redis_gets_the_canonical_row(self):
        """A DP3 correction already at the key wins over a lagging streaming update."""
        import pyarrow as pa
        from deltalake import DeltaTable, write_deltalake

        spec = FEATURE_SPECS["device_behavior"]
        ts = pa.timestamp("us", tz="UTC")
        schema = pa.schema([("device_id", pa.string()), ("event_timestamp", ts)] + [
            (name, pa.int64() if name in spec["integer_features"] else pa.float64()) for name in spec["features"]
        ] + [("created", ts)])
        corrected = update("d1", T, 7)  # what DP3 wrote at (d1, T)
        with tempfile.TemporaryDirectory() as directory:
            root = f"{directory}/lakehouse-v2"
            uri = f"{root}/features/feat_device_behavior"
            write_deltalake(uri, pa.Table.from_pylist(
                [{"device_id": "d1", "event_timestamp": T, "created": T, **corrected.values}], schema=schema))
            redis = FakeRedis()
            lagging = [update("d1", T, 1), update("d1", T + timedelta(seconds=1), 2)]
            consumer = FakeConsumer([Message(i, u.to_json().encode()) for i, u in enumerate(lagging)])
            writer = FeatureWriter(consumer, OfflineDeltaFeatureSink(root), redis, [].append,
                                   group="g", batch_size=10, flush_seconds=60)
            stats = run_feature_writer(consumer, writer, StopSignal(), max_idle_seconds=0)
            rows = DeltaTable(uri).to_pyarrow_table().to_pylist()
            at_t = [r for r in rows if r["event_timestamp"] == T]
            self.assertEqual(len(rows), 2)  # only the new key was appended
            self.assertEqual([r["device_tx_count_1h"] for r in at_t], [7])
            self.assertEqual(stats["rows_offline"], 1)
            self.assertEqual(redis.store[("device_behavior", "d1")].values["device_tx_count_1h"], 2)
            # Redis replay after Delta succeeded: the canonical rows are pushed, not the stream's.
            redis2 = FakeRedis()
            consumer.committed.clear()
            consumer.restart()
            writer = FeatureWriter(consumer, OfflineDeltaFeatureSink(root), redis2, [].append,
                                   group="g", batch_size=1, flush_seconds=60)
            run_feature_writer(consumer, writer, StopSignal(), max_idle_seconds=0)
            self.assertEqual(len(DeltaTable(uri).to_pyarrow_table()), 2)
            pushed = sorted(redis2.store.values(), key=lambda u: u.feature_timestamp)
            self.assertEqual(pushed[-1].values["device_tx_count_1h"], 2)


class FeatureWriterManifestTest(unittest.TestCase):
    def test_manifest_sets_every_variable_the_writer_needs_at_start(self):
        from pathlib import Path

        manifest = (Path(__file__).resolve().parents[2]
                    / "infra/kubernetes/streaming-block-a/feature-writer.yaml.tmpl").read_text()
        # online_operator._authorized_target and online_repo/feature_definitions.py
        for name in ("EWALLET_EXECUTION_POLICY", "EWALLET_ONLINE_STORE_ID", "EWALLET_REDIS_SECRET_NAME",
                     "EWALLET_DATASET_VERSION", "EWALLET_FEAST_REGISTRY", "EWALLET_REDIS_CONNECTION_STRING",
                     "EWALLET_FEAST_OFFLINE_DATA_ROOT"):
            self.assertIn(f"name: {name}", manifest)
        self.assertNotIn("serviceAccountName: training", manifest)


if __name__ == "__main__":
    unittest.main()
