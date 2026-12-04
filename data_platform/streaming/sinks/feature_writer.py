"""Single logical feature writer: one consumer, both feature stores, one offset.

Every worker Pod runs this loop: it reads complete FeatureView updates from the
online topic and, per Kafka partition batch,

1. appends the rows to the **canonical offline Delta tables**
   (``<lakehouse root>/features/<feat_view>``, the same tables DP3 reconciles);
2. pushes the same rows to **Redis** through Feast's push boundary;
3. commits the partition offset, only after both stores accepted the batch.

Delivery is at-least-once with idempotent writes, never exactly-once across the
two stores (there is no cross-store transaction):

* offline: each table append carries a Delta application transaction
  ``(app_id = "<group>/<topic>/<partition>", version = last offset)``; a batch
  whose version is already recorded for that table is skipped, so a replay after
  a crash between append and commit writes nothing twice. The check runs before
  each append and is exact for the partition's single owner; it is not a fence
  against a zombie consumer appending concurrently during a rebalance (that race
  can leave duplicate identical keys, which DP3's ``reconciled_keys_unique`` gate
  reports instead of hiding);
* online: Feast's Redis store keeps the newest ``event_timestamp`` per entity and
  view, so replays and older rows never overwrite a newer value.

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

    def write(self, app_id: str, version: int, updates: list[OnlineFeatureUpdate]) -> dict[str, str]:
        """Append ``updates`` once per table for ``(app_id, version)``.

        The tables must exist (DP3 mode=full bootstraps them); their schema is
        authoritative and every row is cast to it. Returns per table
        ``WRITTEN`` or ``ALREADY_COMMITTED``.
        """
        import pyarrow as pa
        from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

        created = self.clock()
        by_view: dict[str, list[OnlineFeatureUpdate]] = defaultdict(list)
        for update in updates:
            by_view[update.view_name].append(update)
        outcome = {}
        for view_name, rows in sorted(by_view.items()):
            uri = self.table_uri(view_name)
            table = DeltaTable(uri, storage_options=self.storage_options)
            recorded = table.transaction_versions().get(app_id)
            if recorded is not None and recorded.version >= version:
                outcome[view_name] = "ALREADY_COMMITTED"
                continue
            schema = table.schema().to_pyarrow()
            records = [{
                update.entity_key: update.entity_value,
                "event_timestamp": update.feature_timestamp.astimezone(UTC),
                "created": created,
                **update.values,
            } for update in rows]
            data = pa.Table.from_pylist(records, schema=schema)
            write_deltalake(
                uri, data, mode="append", storage_options=self.storage_options,
                commit_properties=CommitProperties(
                    app_transactions=[Transaction(app_id=app_id, version=version)],
                    # Only Delta's free-form userMetadata: delta-rs merges custom keys into
                    # commitInfo, and a reserved name (e.g. "version") breaks Spark readers.
                    custom_metadata={"userMetadata": json.dumps(
                        {"pipeline": "ewallet-feature-writer", "app_id": app_id, "offset": version,
                         "rows": len(records)}, sort_keys=True, separators=(",", ":"))},
                ),
            )
            outcome[view_name] = "WRITTEN"
        return outcome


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
    """Batch per partition; offline append, online push, then offset commit."""

    def __init__(self, consumer, offline: OfflineDeltaFeatureSink, online: OnlineSink,
                 dead_letter: Callable[[str], None], *, group: str, batch_size: int = 500,
                 flush_seconds: float = 5.0, clock: Callable[[], float] = time.monotonic) -> None:
        if batch_size < 1 or flush_seconds <= 0:
            raise ValueError("batch_size and flush_seconds must be positive")
        self.consumer, self.offline, self.online, self.dead_letter = consumer, offline, online, dead_letter
        self.group, self.batch_size, self.flush_seconds, self.clock = group, batch_size, flush_seconds, clock
        self.batches: dict[tuple[str, int], _PartitionBatch] = {}
        self.stats = {"rows_offline": 0, "rows_online": 0, "dead_lettered": 0, "batches_committed": 0,
                      "batches_already_offline": 0}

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
            outcome = self.offline.write(app_id, batch.last_offset, batch.updates)
            if outcome and all(value == "ALREADY_COMMITTED" for value in outcome.values()):
                self.stats["batches_already_offline"] += 1
            self.stats["rows_offline"] += sum(1 for u in batch.updates if outcome.get(u.view_name) == "WRITTEN")
            for update in sorted(batch.updates, key=lambda item: item.feature_timestamp):
                self.online.write(update)
            self.stats["rows_online"] += len(batch.updates)
        self.consumer.commit(offsets=[_topic_partition(batch.topic, batch.partition, batch.last_offset + 1)],
                             asynchronous=False)
        self.stats["batches_committed"] += 1
        del self.batches[key]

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

    writer = FeatureWriter(consumer, OfflineDeltaFeatureSink(args.lakehouse_root),
                           FeastPushWriter(FeatureStore(repo_path=args.feast_repo)), dead_letter,
                           group=group, batch_size=args.batch_size, flush_seconds=args.flush_seconds)
    consumer.subscribe([topic_name("online", args.namespace)], on_revoke=lambda _c, parts: writer.revoke(parts))
    try:
        summary = run_feature_writer(consumer, writer, StopSignal().install(), args.max_idle_seconds)
    finally:
        consumer.close()
    print(json.dumps({"service": "feature-writer", "pod": os.environ.get("HOSTNAME", ""), **summary},
                     sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
