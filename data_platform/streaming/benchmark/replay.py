"""Create an isolated namespace and publish one bounded replay at a target rate.

Usage (inside the bench container, see docs/streaming/flink_local_benchmark.md):

    python -m data_platform.streaming.benchmark.replay --mode functional \
        --namespace bench-func-baseline-01 --out evidence/<run>/input

``--dry-run`` writes the manifest and payload digest without a broker.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
import zlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from data_platform.streaming.benchmark.dataset import (
    PERFORMANCE_RATES,
    build_payloads,
    functional_spec,
    performance_spec,
)
from data_platform.streaming.contracts.topics import TOPICS, topic_name
from data_platform.streaming.contracts.events import TransactionEvent
from data_platform.streaming.flink.job import SOURCE_NO_TIMESTAMP, source_event_time_ms


BENCH_TOPICS = ("raw", "retry", "dlq", "late", "accepted", "online")
# Producer wall-clock send time of each raw record. The raw topic carries event time
# as its record timestamp (see create_topics), so latency is measured from this header.
SENT_HEADER = "x-bench-sent-ms"
INITIAL_WATERMARK_MS = -(2**63)
MAX_OUT_OF_ORDERNESS_MS = 120_000
ALLOWED_LATENESS_MS = 600_000


def instrument_records(records) -> tuple[list[tuple[str, str]], int]:
    """Wrap valid benchmark events with a deterministic pre-event watermark."""
    result, max_event_ms = [], None
    for key, payload in records:
        try:
            event = TransactionEvent.from_json(payload)
        except (KeyError, TypeError, ValueError):
            result.append((key, payload))
            continue
        event_ms = source_event_time_ms(event.to_json())  # exact floor, as the job reads it
        logical_watermark = (
            INITIAL_WATERMARK_MS
            if max_event_ms is None
            else max_event_ms - MAX_OUT_OF_ORDERNESS_MS - 1
        )
        wrapped = json.dumps(
            {
                "kind": "BENCHMARK_EVENT",
                "event": event.to_dict(),
                "logical_watermark_ms": logical_watermark,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        result.append((key, wrapped))
        max_event_ms = event_ms if max_event_ms is None else max(max_event_ms, event_ms)
    if max_event_ms is None:
        raise ValueError("benchmark dataset contains no valid events")
    return result, max_event_ms


def payload_digest(records) -> str:
    digest = hashlib.sha256()
    for key, payload in records:
        digest.update(key.encode() + b"\0" + payload.encode() + b"\n")
    return digest.hexdigest()


def keyed_partition(key: str, partitions: int) -> int:
    """Explicit, client-independent partition of a canonical keyed record (CRC-32 of the key).

    Canonical workloads set the partition themselves so the layout is a property of the
    prepared input, identical for both profiles and checkable after the run."""
    return zlib.crc32(key.encode()) % partitions


def partition_plan(records, partitions: int) -> list[int]:
    return [keyed_partition(key, partitions) for key, _payload in records]


def partition_distribution(plan: list[int]) -> dict[str, int]:
    counts = Counter(plan)
    return {str(partition): counts[partition] for partition in sorted(counts)}


def record_timestamps(records) -> list[int]:
    """Kafka CreateTime of every transport record: its payload event time.

    ``BENCHMARK_REPLAY`` hands the watermark strategy to ``from_source``, which keeps only
    the Java part, so KafkaSource derives timestamps and per-partition watermarks from
    the record timestamp. Setting it to the event time the job's own assigner would read
    (``source_event_time_ms``) makes benchmark watermarks and feature timers follow event
    time. A record without an event time (malformed) gets the largest event time so far,
    so it can never move a watermark.
    """
    result, latest = [], 0
    for _key, payload in records:
        value = source_event_time_ms(payload)
        if value == SOURCE_NO_TIMESTAMP:
            value = latest
        else:
            latest = max(latest, value)
        result.append(value)
    return result


def create_topics(bootstrap_servers: str, namespace: str, partitions: int | None = None) -> list[str]:
    """Create fresh namespaced topics; refuse to reuse any existing one.

    ``partitions`` overrides the production count, for runs that need a single
    ordered split.
    """
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics)
    names = [topic_name(key, namespace) for key in BENCH_TOPICS]
    reused = sorted(set(names) & existing)
    if reused:
        raise RuntimeError(f"namespace already used (warm state risk): {reused}")
    # Output topics: LogAppendTime, the broker clock the latency measurement reads.
    # Raw topic: CreateTime = payload event time (record_timestamps), so KafkaSource
    # watermarks follow event time; retention.ms -1 because those timestamps are months
    # old and time-based retention must not delete the replay.
    futures = admin.create_topics(
        [
            NewTopic(
                topic_name(key, namespace),
                num_partitions=partitions or TOPICS[key].partitions,
                replication_factor=1,
                config=topic_config(key),
            )
            for key in BENCH_TOPICS
        ]
    )
    for future in futures.values():
        future.result(timeout=30)
    return names


def topic_config(key: str) -> dict[str, str]:
    if key == "raw":
        return {"message.timestamp.type": "CreateTime", "retention.ms": "-1"}
    return {"message.timestamp.type": "LogAppendTime"}


def publish(
    records, bootstrap_servers: str, topic: str, target_rate: float, *, partition: int | None = None,
    plan: list[int] | None = None,
) -> dict:
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "ewallet-bench-replay",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        }
    )
    failures: list[str] = []

    def on_delivery(error, _message) -> None:
        if error is not None:
            failures.append(str(error))

    timestamps = record_timestamps(records)
    started_at = datetime.now(timezone.utc)
    started = time.perf_counter()
    for index, (key, payload) in enumerate(records):
        due = started + index / target_rate
        delay = due - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        while True:
            try:
                if plan is not None:
                    routing = {"partition": plan[index]}
                else:
                    routing = {} if partition is None else {"partition": partition}
                producer.produce(
                    topic, key=key.encode(), value=payload.encode(),
                    timestamp=timestamps[index],
                    headers=[(SENT_HEADER, str(time.time_ns() // 1_000_000).encode())],
                    on_delivery=on_delivery, **routing,
                )
                break
            except BufferError:
                producer.poll(0.05)
        producer.poll(0)
    sent = time.perf_counter()
    remaining = producer.flush(60)
    acked = time.perf_counter()
    if remaining or failures:
        raise RuntimeError(f"replay incomplete: undelivered={remaining}, failures={failures[:5]}")
    count = len(records)
    send_seconds = sent - started
    return {
        "target_rate_eps": target_rate,
        "records_published": count,
        "send_seconds": round(send_seconds, 3),
        "acked_seconds": round(acked - started, 3),
        # Measured, not assumed: the generator may fall behind the target.
        "achieved_send_rate_eps": round(count / send_seconds, 2) if send_seconds > 0 else None,
        "achieved_acked_rate_eps": round(count / (acked - started), 2),
        "fixed_partition": partition,
        "partition_distribution": partition_distribution(plan) if plan is not None else None,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


def publish_drain_markers(
    bootstrap_servers: str, topic: str, max_event_ms: int, *, partitions: list[int]
) -> dict:
    """Advance every active benchmark partition beyond all feature timers."""
    from confluent_kafka import Producer

    marker_ms = max_event_ms + ALLOWED_LATENESS_MS + MAX_OUT_OF_ORDERNESS_MS + 1_000
    # Actual phase boundary: every event record is acknowledged before this instant; nothing
    # observed before it can be a drain effect (pre-drain watermark gate, compare.py).
    started_at = datetime.now(timezone.utc).isoformat()
    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})
    payload = json.dumps(
        {"kind": "BENCHMARK_WATERMARK", "event_time_ms": marker_ms},
        sort_keys=True,
        separators=(",", ":"),
    )
    for partition in partitions:
        producer.produce(
            topic,
            key=f"benchmark-watermark-{partition}".encode(),
            value=payload.encode(),
            partition=partition,
            timestamp=marker_ms,
        )
    remaining = producer.flush(60)
    if remaining:
        raise RuntimeError(f"drain markers incomplete: undelivered={remaining}")
    return {
        "marker_event_time_ms": marker_ms,
        "max_event_time_ms": max_event_ms,
        "partitions": partitions,
        "records_published": len(partitions),
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


PROBE_RECORDS = 2_000
PROBE_RECHECK_SECONDS = 35  # > Redpanda housekeeping (retention) interval, 10 s by default
MIN_RETENTION_BYTES = 10 * 1024**3


def effective_config_check(config: dict[str, str | None]) -> dict:
    """The broker's effective raw-topic configuration (describe_configs), not the request.

    CreateTime keeps producer timestamps; retention.ms -1 keeps months-old records; delete
    (not compact) keeps every record of a key, including re-delivered duplicates."""
    retention_bytes = config.get("retention.bytes")
    problems = []
    if config.get("message.timestamp.type") != "CreateTime":
        problems.append("message.timestamp.type is not CreateTime")
    if config.get("retention.ms") != "-1":
        problems.append("retention.ms is not -1 (time-based retention could delete historical records)")
    if config.get("cleanup.policy") != "delete":
        problems.append("cleanup.policy is not delete (compaction would drop same-key records)")
    try:
        bytes_ok = retention_bytes is not None and (int(retention_bytes) == -1 or int(retention_bytes) >= MIN_RETENTION_BYTES)
    except ValueError:
        bytes_ok = False
    if not bytes_ok:
        problems.append(f"retention.bytes {retention_bytes!r} is neither -1 nor >= 10 GiB")
    return {"effective": config, "problems": problems, "passed": not problems}


def timestamp_probe_check(sent: list[tuple[str, str, int]], read: list[tuple[str, str, int, int]],
                          topic_config_value: str | None) -> dict:
    """R2_KAFKA_TIMESTAMP_CONTRACT (broker part): ``sent`` (key, value, timestamp) must come
    back exactly, each as CreateTime with the producer's timestamp, on a CreateTime topic.
    ``read`` items are (key, value, timestamp type, timestamp)."""
    create_time = 1  # confluent_kafka.TIMESTAMP_CREATE_TIME
    want = Counter((key, value, stamp) for key, value, stamp in sent)
    got = Counter((key, value, stamp) for key, value, kind, stamp in read if kind == create_time)
    wrong_type = sum(1 for *_rest, kind, _stamp in read if kind != create_time)
    missing, unexpected = want - got, got - want
    return {
        "topic_message_timestamp_type": topic_config_value,
        "sent": len(sent), "read": len(read), "wrong_timestamp_type": wrong_type,
        "missing_or_rewritten": sum(missing.values()), "unexpected": sum(unexpected.values()),
        "min_sent_timestamp_ms": min((stamp for *_x, stamp in sent), default=None),
        "max_sent_timestamp_ms": max((stamp for *_x, stamp in sent), default=None),
        "passed": topic_config_value == "CreateTime" and bool(sent) and len(read) == len(sent)
        and not wrong_type and not missing and not unexpected,
    }


def retention_recheck(before: dict[int, tuple[int, int]], after: dict[int, tuple[int, int]]) -> dict:
    """(low, high) offsets per partition before/after a housekeeping interval: unchanged."""
    changed = {str(p): {"before": before.get(p), "after": after.get(p)}
               for p in sorted(set(before) | set(after)) if before.get(p) != after.get(p)}
    return {"partitions_checked": len(before), "changed": changed, "passed": bool(before) and not changed}


def timestamp_probe(bootstrap_servers: str, namespace: str, records, sample: int = PROBE_RECORDS,
                    recheck_seconds: int = PROBE_RECHECK_SECONDS) -> dict:
    """Publish the first ``sample`` transport records of a workload (the slice's oldest event
    times) to a fresh probe raw topic on the benchmark broker; verify the effective topic
    config, that the broker accepted every record, the per-record readback, and that no
    record disappears after a retention housekeeping interval."""
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

    topic = topic_name("raw", namespace)
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    if topic in admin.list_topics(timeout=10).topics:
        raise RuntimeError(f"probe topic {topic} already exists")
    partitions = TOPICS["raw"].partitions
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                  config=topic_config("raw"))])[topic].result(timeout=30)
    resource = ConfigResource("topic", topic)
    config = admin.describe_configs([resource])[resource].result(timeout=30)
    effective = effective_config_check({name: (config[name].value if name in config else None) for name in (
        "message.timestamp.type", "retention.ms", "retention.bytes", "cleanup.policy")})
    entry = config.get("message.timestamp.type")
    chosen = list(records)[:sample]
    timestamps = record_timestamps(chosen)
    produce_error = None
    try:
        publish(chosen, bootstrap_servers, topic, 1000.0, plan=partition_plan(chosen, partitions))
    except RuntimeError as error:  # broker rejected or lost records: fail closed, keep the reason
        produce_error = str(error)
    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": f"{namespace}-probe-reader",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})

    def offsets() -> dict[int, tuple[int, int]]:
        return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in range(partitions)}

    read = []
    try:
        before = offsets()
        targets = {p: high for p, (low, high) in before.items() if high > low}
        consumer.assign([TopicPartition(topic, partition, 0) for partition in targets])
        done, idle = set(), 0
        while len(done) < len(targets) and idle < 30:
            message = consumer.poll(1.0)
            if message is None:
                idle += 1
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            kind, stamp = message.timestamp()
            read.append((message.key().decode(), message.value().decode(), kind, stamp))
            if message.offset() + 1 >= targets[message.partition()]:
                done.add(message.partition())
        time.sleep(recheck_seconds)
        retention = retention_recheck(before, offsets())
    finally:
        consumer.close()
    result = timestamp_probe_check([(key, value, stamp) for (key, value), stamp in zip(chosen, timestamps)],
                                   read, entry.value if entry is not None else None)
    passed = result["passed"] and effective["passed"] and retention["passed"] and produce_error is None
    return {"gate": "R2_KAFKA_TIMESTAMP_CONTRACT (broker part)", "topic": topic, "effective_config": effective,
            "produce_error": produce_error, "retention_recheck": {**retention, "seconds": recheck_seconds},
            **result, "readback_passed": result["passed"], "passed": passed,
            "verdict": "PASS" if passed else "R2_KAFKA_TIMESTAMP_CONTRACT_FAILED"}


def canonical_phases(records, target_rate: float) -> dict:
    """Event-time compression of a canonical replay and its warm-up (watermark + lateness)."""
    times = [ms for ms in record_timestamps(records)]
    span_s = (max(times) - min(times)) / 1000 if times else 0.0
    wall_s = len(records) / target_rate
    speedup = span_s / wall_s if wall_s else None
    horizon_s = (MAX_OUT_OF_ORDERNESS_MS + ALLOWED_LATENESS_MS) / 1000
    warmup_s = horizon_s / speedup if speedup else 0.0
    return {
        "event_time_span_seconds": span_s,
        "planned_publish_seconds": wall_s,
        "event_time_speedup": speedup,
        "timer_delay_wall_seconds": warmup_s,
        "warmup_seconds": warmup_s,
        "steady_state_seconds": max(0.0, wall_s - warmup_s),
        "drain": "partition-wide watermark markers after producer completion",
    }


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--mode", choices=("functional", "performance", "canonical"), required=True)
    result.add_argument("--rate", type=float, help=f"performance target rate, one of {PERFORMANCE_RATES}; "
                        "canonical: target rate (default: the workload's)")
    result.add_argument("--workload", type=Path, help="canonical: a prepared workload directory "
                        "(canonical.py prepare), verified against its manifest before publishing")
    result.add_argument("--duration-seconds", type=int, default=120)
    result.add_argument("--namespace", required=True)
    result.add_argument("--bootstrap-servers", default="redpanda:29092")
    result.add_argument("--out", type=Path, required=True)
    result.add_argument("--dry-run", action="store_true")
    result.add_argument("--create-topics-only", action="store_true")
    result.add_argument("--skip-create-topics", action="store_true")
    result.add_argument("--timestamp-probe", action="store_true",
                        help="canonical: only run the R2_KAFKA_TIMESTAMP_CONTRACT broker probe")
    return result


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    if args.mode == "canonical":
        if args.workload is None:
            raise SystemExit("--workload is required in canonical mode")
        from data_platform.streaming.benchmark.canonical import load_workload

        logical_records, manifest = load_workload(args.workload)
        manifest = {**manifest, "workload_dir": str(args.workload)}
        target_rate = float(args.rate or manifest["default_rate_eps"])
        single_partition = manifest["partitioning"] == "single"
        plan = None
        if manifest["partitioning"] == "keyed":
            plan = partition_plan(logical_records, TOPICS["raw"].partitions)
            expected = manifest.get("partition_distribution")
            if expected is not None and partition_distribution(plan) != expected:
                raise SystemExit("keyed partition plan differs from the prepared workload manifest")
    else:
        if args.mode == "functional":
            spec = functional_spec()
        else:
            if args.rate is None:
                raise SystemExit("--rate is required in performance mode")
            spec = performance_spec(args.rate, args.duration_seconds)
        logical_records, manifest = build_payloads(spec)
        target_rate = spec.target_rate
        single_partition = args.mode == "functional"
        plan = None
    records, max_event_ms = instrument_records(logical_records)
    transport_sha = payload_digest(records)
    if args.mode == "canonical" and transport_sha != manifest["transport_payload_sha256"]:
        raise SystemExit("transport payload differs from the prepared workload manifest")
    manifest["transport_payload_sha256"] = transport_sha
    manifest["namespace"] = args.namespace
    manifest["raw_topic"] = topic_name("raw", args.namespace)
    args.out.mkdir(parents=True, exist_ok=True)
    if args.timestamp_probe:
        if args.mode != "canonical" or args.dry_run:
            raise SystemExit("--timestamp-probe needs --mode canonical and a broker")
        probe = timestamp_probe(args.bootstrap_servers, args.namespace, records)
        (args.out / "timestamp_probe.json").write_text(json.dumps(probe, indent=2, sort_keys=True))
        print(json.dumps(probe))
        return 0 if probe["passed"] else 2
    if not args.dry_run:
        if not args.skip_create_topics:
            manifest["topics_created"] = create_topics(args.bootstrap_servers, args.namespace)
        if not args.create_topics_only:
            # Functional correctness must not depend on Kafka's key-to-partition
            # assignment or on source parallelism.  One ordered partition gives
            # baseline and optimized the exact same watermark progression.  Perf
            # runs remain distributed so they can exercise all source subtasks.
            partition = 0 if single_partition else None
            manifest["publish"] = publish(
                records,
                args.bootstrap_servers,
                manifest["raw_topic"],
                target_rate,
                partition=partition,
                plan=plan,
            )
            partitions = list(range(TOPICS["raw"].partitions))
            manifest["drain"] = publish_drain_markers(
                args.bootstrap_servers,
                manifest["raw_topic"],
                max_event_ms,
                partitions=partitions,
            )
            if args.mode == "canonical":
                manifest["phases"] = canonical_phases(logical_records, target_rate)
            if args.mode == "performance":
                speedup = spec.event_interval_seconds * spec.target_rate
                horizon_s = (MAX_OUT_OF_ORDERNESS_MS + ALLOWED_LATENESS_MS) / 1000
                warmup_s = horizon_s / speedup
                manifest["phases"] = {
                    "event_time_speedup": speedup,
                    "warmup_seconds": warmup_s,
                    "steady_state_seconds": max(0.0, args.duration_seconds - warmup_s),
                    "drain": "partition-wide watermark markers after producer completion",
                }
    (args.out / "input_manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))
    print(json.dumps({k: manifest.get(k) for k in ("namespace", "emitted_records", "payload_sha256", "publish")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
