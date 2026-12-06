"""Single logical feature writer: one consumer, both feature stores, one offset.

Every worker Pod runs this loop: it reads complete FeatureView updates from the
online topic and, per Kafka partition batch,

1. appends the rows to the **canonical offline Delta tables**
   (``<lakehouse root>/features/<feat_view>``, the same tables DP3 reconciles);
2. pushes the same rows to **Redis** through Feast's push boundary;
3. commits the partition offset, only after both stores accepted the batch.

Write authority on the canonical feature tables (shared with DP3):

* a feature row is keyed by ``(entity, event_timestamp)``; Flink emits one
  provisional row per key and never revises it (CDC updates/deletes change only
  its state: corrections of emitted rows are DP3's job);
* this writer only **inserts keys that are absent**. It never updates or deletes a
  row, so a replay, a stale or a lagging update cannot overwrite a row DP3 already
  corrected, and newer streaming rows are never touched by DP3 (its MERGE only
  matches keys it recomputes);
* Redis receives the **canonical row at each key** (the one just inserted, or the
  one already in Delta), so Online always mirrors Offline for the keys it writes.

Delivery is at-least-once with idempotent writes, never exactly-once across the
two stores (there is no cross-store transaction):

* offline: each table append carries a Delta application transaction
  ``(app_id = "<group>/<topic>/<partition>", version = last offset)``; a batch
  whose version is already recorded for that table appends nothing, and keys
  already present are skipped, so a replay after a crash between append and
  commit writes nothing twice. A key inserted concurrently by DP3 between the
  check and the append can still produce a duplicate; DP3 collapses duplicates
  of the keys it recomputes and its ``reconciled_keys_unique`` gate reports any
  other;
* online: Feast's Redis store keeps the newest ``event_timestamp`` per entity and
  view, so replays and older rows never overwrite a newer value.

DP3 corrections reach Redis through the same process (:class:`OnlineCorrections`).
Feast drops a write whose timestamp is not newer than the stored one, so a DP3
correction of the row Redis already holds (same key, same timestamp) would never
arrive by push. Between batches the writer reads the Change Data Feed of the DP3
commits made since its last recorded table version, and for every entity they
touched writes that entity's **current canonical latest row** with Feast's
``skip_dedup`` write (same keys and serialization, no timestamp check). This is
safe because Redis is never legitimately ahead of Delta: this writer inserts into
Delta before it pushes, and the bootstrap materializes from Delta. A Redis row
newer than the canonical latest can only be a key DP3 deleted, so it is replaced
too. An older correction cannot win, because the value written is read from the
current snapshot, not taken from the correction. Progress is a Delta application
transaction ``<group>/online-corrections`` on each table, recorded only after
Redis accepted the rows, so a crash replays the pass. It runs only while this Pod
owns every partition of the online topic (one replica): with more replicas
another Pod could push the same entity concurrently.

Malformed updates go to the dead-letter topic and are committed: retrying them
can never succeed. A sink failure raises without committing; the batch is
retried after restart and converges because both writes are idempotent.
Uncommitted batches of revoked partitions are dropped, so the new owner replays
them from the committed offset.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Protocol

from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.streaming.contracts.topics import consumer_group, topic_name
from data_platform.streaming.messaging.consumer_loop import StopSignal, poll_messages
from data_platform.streaming.sinks.online import OnlineFeatureUpdate

UTC = timezone.utc
WRITER_GROUP = "feature-writer"
WRITER_PIPELINE = "ewallet-feature-writer"


class OnlineSink(Protocol):
    def write(self, update: OnlineFeatureUpdate) -> None:
        """Push one complete row; must ignore rows older than the stored one."""


class OfflineDeltaFeatureSink:
    """Idempotent appends to the canonical offline feature tables (deltalake)."""

    def __init__(self, lakehouse_root: str, *, storage_options=None, clock: Callable[[], datetime] | None = None):
        self.root = lakehouse_root.rstrip("/")
        self.storage_options = dict(storage_options or {})
        self.clock = clock or (lambda: datetime.now(UTC))

    def table_uri(self, view_name: str) -> str:
        return f"{self.root}/features/{FEATURE_SPECS[view_name]['table']}"

    def write(self, app_id: str, version: int, updates: list[OnlineFeatureUpdate]) -> "OfflineResult":
        """Insert the absent keys of ``updates`` once per table for ``(app_id, version)``.

        The tables must exist (DP3 mode=full bootstraps them); their schema is
        authoritative and every row is cast to it. Returns per table ``WRITTEN``
        or ``ALREADY_COMMITTED`` and, for every distinct key, the canonical row
        now stored at it (what Redis must mirror).
        """
        import pyarrow as pa
        from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

        created = self.clock()
        by_view: dict[str, dict[tuple[str, datetime], OnlineFeatureUpdate]] = defaultdict(dict)
        for update in updates:  # the first delivery of a key wins inside a batch
            by_view[update.view_name].setdefault(_key(update), update)
        result = OfflineResult()
        for view_name, keyed in sorted(by_view.items()):
            uri = self.table_uri(view_name)
            table = DeltaTable(uri, storage_options=self.storage_options)
            stored = _stored_rows(table, view_name, list(keyed.values()))
            new = [update for key, update in keyed.items() if key not in stored]
            result.online.extend(stored.values())
            recorded = table.transaction_versions().get(app_id)
            if recorded is not None and recorded.version >= version:
                # Absent keys of a committed batch were removed by DP3 (a deleted or
                # moved transaction): they are not pushed online again.
                result.outcome[view_name] = "ALREADY_COMMITTED"
                continue
            if new:
                records = [{
                    update.entity_key: update.entity_value,
                    "event_timestamp": update.feature_timestamp.astimezone(UTC),
                    "created": created,
                    **update.values,
                } for update in new]
                data = pa.Table.from_pylist(records, schema=table.schema().to_pyarrow())
            else:  # every key is already stored: an empty commit still records the version
                data = pa.Table.from_pylist([], schema=table.schema().to_pyarrow())
            write_deltalake(
                uri, data, mode="append", storage_options=self.storage_options,
                commit_properties=CommitProperties(
                    app_transactions=[Transaction(app_id=app_id, version=version)],
                    # Only Delta's free-form userMetadata: delta-rs merges custom keys into
                    # commitInfo, and a reserved name (e.g. "version") breaks Spark readers.
                    custom_metadata={"userMetadata": json.dumps(
                        {"pipeline": WRITER_PIPELINE, "app_id": app_id, "offset": version,
                         "rows": len(new), "keys_already_stored": len(stored)},
                        sort_keys=True, separators=(",", ":"))},
                ),
            )
            result.outcome[view_name] = "WRITTEN"
            result.rows_written += len(new)
            result.online.extend(new)
        return result

    def record(self, view_name: str, app_id: str, version: int, metadata: dict) -> None:
        """Record ``(app_id, version)`` on one table with an empty append (no rows)."""
        import pyarrow as pa
        from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

        uri = self.table_uri(view_name)
        schema = DeltaTable(uri, storage_options=self.storage_options).schema().to_pyarrow()
        write_deltalake(
            uri, pa.Table.from_pylist([], schema=schema), mode="append", storage_options=self.storage_options,
            commit_properties=CommitProperties(
                app_transactions=[Transaction(app_id=app_id, version=version)],
                custom_metadata={"userMetadata": json.dumps(
                    {"pipeline": WRITER_PIPELINE, "app_id": app_id, **metadata}, sort_keys=True,
                    separators=(",", ":"))},
            ),
        )


class OnlineCorrections:
    """Mirror committed DP3 corrections to Redis (see the module docstring)."""

    def __init__(self, offline: OfflineDeltaFeatureSink, overwrite: OnlineSink, *, app_id: str) -> None:
        self.offline, self.overwrite, self.app_id = offline, overwrite, app_id

    def run(self) -> dict[str, int]:
        stats = {"entities_overwritten": 0, "entities_without_rows": 0, "tables_baselined": 0}
        for view_name in sorted(FEATURE_SPECS):
            self._table(view_name, stats)
        return stats

    def _table(self, view_name: str, stats: dict[str, int]) -> None:
        from deltalake import DeltaTable

        table = DeltaTable(self.offline.table_uri(view_name), storage_options=self.offline.storage_options)
        current = table.version()
        recorded = table.transaction_versions().get(self.app_id)
        if recorded is None:
            # First start: the bootstrap materialized Redis from this snapshot.
            self.offline.record(view_name, self.app_id, current, {"kind": "online-corrections", "baseline": True})
            stats["tables_baselined"] += 1
            return
        if current <= recorded.version:
            return
        corrections = sorted(item["version"] for item in table.history(current - recorded.version)
                             if item["version"] > recorded.version and not _writer_commit(item))
        if not corrections:  # only this writer's own appends since the last pass
            return
        entity_key = str(FEATURE_SPECS[view_name]["entity_key"])
        changes = [row for row in table.load_cdf(
            starting_version=corrections[0], ending_version=corrections[-1],
            columns=[entity_key, "event_timestamp", "_commit_version"]).read_all().to_pylist()
            if row["_commit_version"] in set(corrections)]
        entities = sorted({row[entity_key] for row in changes})
        latest = _latest_rows(table, view_name, entities, min(row["event_timestamp"] for row in changes)) \
            if changes else {}
        for entity in entities:
            if entity in latest:
                self.overwrite.write(latest[entity])
                stats["entities_overwritten"] += 1
            else:  # every canonical row of the entity was deleted; Feast has no per-entity delete
                stats["entities_without_rows"] += 1
        self.offline.record(view_name, self.app_id, current,
                            {"kind": "online-corrections", "dp3_versions": corrections, "entities": len(entities)})


def _writer_commit(commit: dict) -> bool:
    return f'"pipeline":"{WRITER_PIPELINE}"' in str(commit.get("userMetadata") or "")


def _latest_rows(table, view_name: str, entities: list[str], since: datetime) -> dict[str, OnlineFeatureUpdate]:
    """Each entity's canonical row with the greatest ``event_timestamp``.

    An entity with a row at or after ``since`` (the oldest changed key) has its
    latest row there, so the first read is bounded; only entities whose newer
    keys were all deleted are read again without the bound.
    """
    import pyarrow.dataset as ds

    spec = FEATURE_SPECS[view_name]
    entity_key = str(spec["entity_key"])
    columns = [entity_key, "event_timestamp", *spec["features"]]
    dataset = table.to_pyarrow_dataset()

    def read(names, condition):
        found = {}
        for row in dataset.to_table(columns=columns, filter=ds.field(entity_key).isin(names) & condition).to_pylist():
            best = found.get(row[entity_key])
            if best is None or row["event_timestamp"] > best["event_timestamp"]:
                found[row[entity_key]] = row
        return found

    rows = read(entities, ds.field("event_timestamp") >= since) if entities else {}
    missing = [name for name in entities if name not in rows]
    if missing:
        rows.update(read(missing, ds.scalar(True)))
    return {name: OnlineFeatureUpdate(view_name, spec["entity_name"], entity_key, name,
                                      row["event_timestamp"].astimezone(UTC),
                                      {feature: row[feature] for feature in spec["features"]}, "dp3-correction")
            for name, row in rows.items()}


def overwrite_store(store):
    """A copy of ``store`` whose Redis writes skip Feast's timestamp check (``skip_dedup``)."""
    from feast import FeatureStore

    config = store.config.model_copy(
        update={"online_config": store.config.online_store.model_copy(update={"skip_dedup": True})})
    config._online_store = None  # drop the copied cache so the property reads the new config
    return FeatureStore(config=config, repo_path=store.repo_path)


@dataclass
class OfflineResult:
    """Per-table outcome, rows appended, and the canonical rows Redis must mirror."""

    outcome: dict[str, str] = field(default_factory=dict)
    rows_written: int = 0
    online: list[OnlineFeatureUpdate] = field(default_factory=list)


def _key(update: OnlineFeatureUpdate) -> tuple[str, datetime]:
    return update.entity_value, update.feature_timestamp.astimezone(UTC)


def _stored_rows(table, view_name: str, updates: list[OnlineFeatureUpdate]) -> dict[tuple[str, datetime], OnlineFeatureUpdate]:
    """The rows already stored at the keys of ``updates``, as feature updates.

    Reads only the batch's entities inside its timestamp range, so Parquet
    statistics prune most files.
    """
    import pyarrow.dataset as ds

    spec = FEATURE_SPECS[view_name]
    entity_key = str(spec["entity_key"])
    times = [update.feature_timestamp.astimezone(UTC) for update in updates]
    found = table.to_pyarrow_dataset().to_table(
        columns=[entity_key, "event_timestamp", *spec["features"]],
        filter=(ds.field(entity_key).isin(sorted({u.entity_value for u in updates}))
                & (ds.field("event_timestamp") >= min(times)) & (ds.field("event_timestamp") <= max(times))),
    ).to_pylist()
    wanted = {_key(update): update for update in updates}
    stored = {}
    for row in found:
        key = (row[entity_key], row["event_timestamp"].astimezone(UTC))
        if key in wanted and key not in stored:
            source = wanted[key]
            stored[key] = OnlineFeatureUpdate(view_name, source.entity_name, entity_key, key[0], key[1],
                                              {name: row[name] for name in spec["features"]},
                                              source.source_event_id)
    return stored


@dataclass
class _PartitionBatch:
    topic: str
    partition: int
    updates: list[OnlineFeatureUpdate] = field(default_factory=list)
    last_offset: int = -1
    opened_at: float = 0.0


def _decode(payload: bytes) -> OnlineFeatureUpdate:
    try:
        return OnlineFeatureUpdate.from_json(payload)
    except (KeyError, TypeError, AttributeError, ValueError, json.JSONDecodeError) as error:
        raise ValueError(f"malformed feature update: {error}") from error


class FeatureWriter:
    """Batch per partition; offline insert of absent keys, online mirror, then offset commit."""

    def __init__(self, consumer, offline: OfflineDeltaFeatureSink, online: OnlineSink,
                 dead_letter: Callable[[str], None], *, group: str, batch_size: int = 500,
                 flush_seconds: float = 5.0, clock: Callable[[], float] = time.monotonic,
                 corrections: OnlineCorrections | None = None, correction_seconds: float = 60.0,
                 partitions: int | None = None) -> None:
        if batch_size < 1 or flush_seconds <= 0 or correction_seconds <= 0:
            raise ValueError("batch_size, flush_seconds and correction_seconds must be positive")
        self.consumer, self.offline, self.online, self.dead_letter = consumer, offline, online, dead_letter
        self.group, self.batch_size, self.flush_seconds, self.clock = group, batch_size, flush_seconds, clock
        self.corrections, self.correction_seconds, self.partitions = corrections, correction_seconds, partitions
        self.corrected_at: float | None = None
        self.batches: dict[tuple[str, int], _PartitionBatch] = {}
        self.stats = {"rows_offline": 0, "rows_online": 0, "dead_lettered": 0, "batches_committed": 0,
                      "batches_already_offline": 0, "correction_passes": 0, "correction_passes_skipped": 0,
                      "entities_overwritten": 0, "entities_without_rows": 0, "tables_baselined": 0}

    def add(self, message) -> None:
        key = (message.topic(), message.partition())
        batch = self.batches.get(key)
        if batch is None:
            batch = self.batches[key] = _PartitionBatch(key[0], key[1], opened_at=self.clock())
        try:
            batch.updates.append(_decode(message.value()))
        except ValueError as error:
            from data_platform.streaming.feast.service import dead_letter_envelope

            self.dead_letter(dead_letter_envelope(message.value(), str(error)))
            self.stats["dead_lettered"] += 1
        batch.last_offset = message.offset()
        if len(batch.updates) >= self.batch_size:
            self.flush(key)

    def flush_due(self) -> None:
        now = self.clock()
        for key, batch in list(self.batches.items()):
            if now - batch.opened_at >= self.flush_seconds:
                self.flush(key)

    def flush_all(self) -> None:
        for key in list(self.batches):
            self.flush(key)

    def flush(self, key: tuple[str, int]) -> None:
        """Write one partition batch to both stores, then commit its offset."""
        batch = self.batches.get(key)
        if batch is None or batch.last_offset < 0:
            return
        if batch.updates:
            app_id = f"{self.group}/{batch.topic}/{batch.partition}"
            result = self.offline.write(app_id, batch.last_offset, batch.updates)
            if result.outcome and all(value == "ALREADY_COMMITTED" for value in result.outcome.values()):
                self.stats["batches_already_offline"] += 1
            self.stats["rows_offline"] += result.rows_written
            for update in sorted(result.online, key=lambda item: item.feature_timestamp):
                self.online.write(update)
            self.stats["rows_online"] += len(result.online)
        self.consumer.commit(offsets=[_topic_partition(batch.topic, batch.partition, batch.last_offset + 1)],
                             asynchronous=False)
        self.stats["batches_committed"] += 1
        del self.batches[key]

    def correct_due(self) -> None:
        """Mirror DP3 corrections to Redis, at most every ``correction_seconds``."""
        if self.corrections is None:
            return
        now = self.clock()
        if self.corrected_at is not None and now - self.corrected_at < self.correction_seconds:
            return
        self.corrected_at = now
        owned = len(self.consumer.assignment())
        if self.partitions is None or owned != self.partitions:
            # Another replica may own some entities' partitions and push them concurrently.
            self.stats["correction_passes_skipped"] += 1
            return
        for name, value in self.corrections.run().items():
            self.stats[name] += value
        self.stats["correction_passes"] += 1

    def revoke(self, partitions) -> None:
        """Rebalance: drop uncommitted batches; the new owner replays them."""
        for item in partitions:
            self.batches.pop((item.topic, item.partition), None)


def _topic_partition(topic: str, partition: int, offset: int):
    try:
        from confluent_kafka import TopicPartition
    except ImportError:  # tests without confluent_kafka
        from types import SimpleNamespace

        return SimpleNamespace(topic=topic, partition=partition, offset=offset)
    return TopicPartition(topic, partition, offset)


def run_feature_writer(consumer, writer: FeatureWriter, stop: StopSignal,
                       max_idle_seconds: float | None = None) -> dict[str, int]:
    """Consume until stopped or idle; flush on size, on time and on exit."""
    try:
        for message in poll_messages(consumer, stop, max_idle_seconds=max_idle_seconds):
            if message is not None:
                writer.add(message)
            writer.flush_due()
            writer.correct_due()
        writer.flush_all()
    except BaseException:
        # Never commit after a failure: the uncommitted batches are replayed.
        writer.batches.clear()
        raise
    return dict(writer.stats)


def main(argv=None) -> int:
    """Run the feature writer worker (one Deployment; every Pod writes both stores)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--lakehouse-root", required=True, help="stable root, e.g. gs://<bucket>/lakehouse-v2")
    parser.add_argument("--feast-repo", required=True)
    parser.add_argument("--namespace")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--flush-seconds", type=float, default=5.0)
    parser.add_argument("--max-idle-seconds", type=float)
    parser.add_argument("--correction-seconds", type=float, default=60.0,
                        help="how often DP3 corrections are mirrored to Redis (single replica only)")
    args = parser.parse_args(argv)
    from data_platform.processing.spark.lakehouse.layout import LakehouseLayout

    LakehouseLayout(args.lakehouse_root)  # refuses lakehouse/runs and the legacy prefix
    from confluent_kafka import Consumer, Producer
    from feast import FeatureStore

    from data_platform.streaming.feast.online import FeastPushWriter
    from data_platform.streaming.feast.service import prepare_online_boundary

    prepare_online_boundary(args.namespace)
    group = consumer_group(WRITER_GROUP, args.namespace)
    consumer = Consumer({"bootstrap.servers": args.bootstrap_servers, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": args.bootstrap_servers})
    dlq_topic = topic_name("dlq", args.namespace)

    def dead_letter(envelope: str) -> None:
        producer.produce(dlq_topic, envelope.encode("utf-8"))
        if producer.flush(30) != 0:
            raise RuntimeError("dead-letter record was not delivered")

    store = FeatureStore(repo_path=args.feast_repo)
    offline = OfflineDeltaFeatureSink(args.lakehouse_root)
    online_topic = topic_name("online", args.namespace)
    partitions = len(consumer.list_topics(online_topic, timeout=30).topics[online_topic].partitions)
    writer = FeatureWriter(consumer, offline, FeastPushWriter(store), dead_letter,
                           group=group, batch_size=args.batch_size, flush_seconds=args.flush_seconds,
                           corrections=OnlineCorrections(offline, FeastPushWriter(overwrite_store(store)),
                                                         app_id=f"{group}/online-corrections"),
                           correction_seconds=args.correction_seconds, partitions=partitions)
    consumer.subscribe([online_topic], on_revoke=lambda _c, parts: writer.revoke(parts))
    try:
        summary = run_feature_writer(consumer, writer, StopSignal().install(), args.max_idle_seconds)
    finally:
        consumer.close()
    print(json.dumps({"service": "feature-writer", "pod": os.environ.get("HOSTNAME", ""), **summary},
                     sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
