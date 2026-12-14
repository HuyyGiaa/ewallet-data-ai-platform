"""Executable PyFlink composition root for canonical Streaming Block A.

Released by the Jenkins job edai2-streaming (Jenkinsfile.streaming) on every change to the streaming paths.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from data_platform.streaming.config.settings import OperatingMode, RuntimeSettings, load_profile, profile_by_name
from data_platform.streaming.contracts.cdc import is_debezium_envelope, parse_debezium
from data_platform.streaming.contracts.events import TransactionEvent
from data_platform.streaming.contracts.topics import CONSUMER_GROUPS, TOPICS, consumer_group, topic_name


SOURCE_NO_TIMESTAMP = -(2**63)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _epoch_ms(value: datetime) -> int:
    """Exact epoch milliseconds (floor), without float rounding of microseconds."""
    return (value - _EPOCH) // timedelta(milliseconds=1)


def source_event_time_ms(payload: str | bytes) -> int:
    """Extract canonical event time without letting bad/control rows move watermarks."""
    try:
        if payload is None:
            return SOURCE_NO_TIMESTAMP
        raw = json.loads(payload)
        if not isinstance(raw, dict):
            return SOURCE_NO_TIMESTAMP
        if is_debezium_envelope(raw):
            change = parse_debezium(payload)
            if change is None:
                return SOURCE_NO_TIMESTAMP
            return _epoch_ms(change.to_event().event_time)
        kind = raw.get("kind")
        if kind == "BENCHMARK_WATERMARK":
            return int(raw["event_time_ms"])
        if kind in {"BENCHMARK_EVENT", "BOOTSTRAP"}:
            event_payload = raw["event"]
        elif "original_event" in raw and "retry_count" in raw:
            event_payload = raw["original_event"]
        elif kind is None:
            event_payload = raw
        else:
            return SOURCE_NO_TIMESTAMP
        event = TransactionEvent.from_dict(event_payload)
        return _epoch_ms(event.event_time)
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return SOURCE_NO_TIMESTAMP


class SourceEventTimestampAssigner:
    def __init__(self, benchmark_replay: bool = False, bootstrap: bool = False) -> None:
        self.benchmark_replay = benchmark_replay
        self.bootstrap = bootstrap

    def extract_timestamp(self, value, record_timestamp) -> int:
        if not self.benchmark_replay:
            try:
                raw = json.loads(value)
            except (TypeError, ValueError, json.JSONDecodeError):
                raw = None
            kind = raw.get("kind") if isinstance(raw, dict) else None
            if kind in {"BENCHMARK_EVENT", "BENCHMARK_WATERMARK"}:
                return SOURCE_NO_TIMESTAMP
            # The bootstrap consumes only BOOTSTRAP envelopes; CDC on the raw topic is either
            # already in the snapshot (skipped) or fails the job. Its event time must not move
            # the watermark, or older BOOTSTRAP window events would be routed TOO_LATE.
            if self.bootstrap and isinstance(raw, dict) and is_debezium_envelope(raw):
                return SOURCE_NO_TIMESTAMP
        return source_event_time_ms(value)


@dataclass(frozen=True)
class FlinkJobPlan:
    profile: object
    source_topic: str
    consumer_group: str
    historical_topic: str
    online_topic: str
    retry_topic: str
    late_topic: str
    dlq_topic: str
    keyed_operators: tuple[str, ...]


def build_job_plan(profile_name: str) -> FlinkJobPlan:
    profile = profile_by_name(profile_name)
    return FlinkJobPlan(profile, TOPICS["raw"].name, CONSUMER_GROUPS["flink"], TOPICS["accepted"].name, TOPICS["online"].name, TOPICS["retry"].name, TOPICS["late"].name, TOPICS["dlq"].name, ("transaction-dedup", "event-time-disposition", "entity-fan-out", "user-feature-state", "account-feature-state", "device-feature-state", "merchant-feature-state"))


def uses_source_idleness(mode: OperatingMode) -> bool:
    """Benchmark replay drains every partition with markers instead.

    Under backpressure an idle-marked split lets the drain marker advance the
    watermark past records still queued on that split; their timers then never
    fire. Production keeps idleness so a quiet partition cannot stall timers.
    """
    return mode is not OperatingMode.BENCHMARK_REPLAY


def source_topic_names(mode: OperatingMode, namespace: str | None) -> tuple[str, ...]:
    raw_topic = topic_name("raw", namespace)
    if mode is OperatingMode.BENCHMARK_REPLAY:
        return (raw_topic,)
    return (raw_topic, topic_name("retry", namespace))


def build_source_watermark_strategy(profile, mode: OperatingMode):
    from pyflink.common import Duration, WatermarkStrategy

    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(int(profile.event_time.max_out_of_orderness.total_seconds() * 1000))
    )
    if uses_source_idleness(mode):
        strategy = strategy.with_idleness(
            Duration.of_millis(int(profile.event_time.idle_timeout.total_seconds() * 1000))
        )
    return strategy.with_timestamp_assigner(
        SourceEventTimestampAssigner(
            benchmark_replay=mode is OperatingMode.BENCHMARK_REPLAY,
            bootstrap=mode is OperatingMode.FIRST_DEPLOY_BOOTSTRAP,
        )
    )


def _from_source_with_watermarks(env, source, watermark_strategy, parallelism: int):
    return (
        env.from_source(source, watermark_strategy, "redpanda-raw-and-retry")
        .uid("block-a-redpanda-source-v1")
        .set_parallelism(parallelism)
    )


def _from_source_with_event_time(env, source, no_watermarks, watermark_strategy, parallelism: int):
    """Apply the payload event time after the source.

    ``from_source`` hands only the Java strategy to the connector and drops a Python
    timestamp assigner, so watermarks would follow the broker's record timestamps.
    PyFlink honours the assigner only in ``assign_timestamps_and_watermarks``. The
    cost is that watermarks are generated per source subtask, not per Kafka
    partition, so skew between partitions read by one subtask must fit within the
    configured out-of-orderness.
    """
    return (
        env.from_source(source, no_watermarks, "redpanda-raw-and-retry")
        .uid("block-a-redpanda-source-v1")
        .set_parallelism(parallelism)
        .assign_timestamps_and_watermarks(watermark_strategy)
    )


@dataclass
class BuiltBlockAJob:
    environment: object
    statement_set: object
    mode: OperatingMode

    def execute(self):
        """Explicit execution boundary; construction never submits a job."""
        return self.statement_set.execute()


def _outbound_row(raw):
    from pyflink.common import Row
    from data_platform.streaming.flink.records import OutboundRecord
    item = OutboundRecord.from_json(raw)
    return Row(item.key, item.payload)


def _add_kafka_sink(table_env, statement_set, stream, name, topic, bootstrap_servers):
    from pyflink.common import Types
    row_stream = stream.map(_outbound_row, output_type=Types.ROW([Types.STRING(), Types.STRING()]))
    view, sink = f"{name}_view", f"{name}_sink"
    table_env.create_temporary_view(view, table_env.from_data_stream(row_stream).alias("message_key", "payload"))
    table_env.execute_sql(f"""CREATE TEMPORARY TABLE {sink} (
      message_key STRING, payload STRING
    ) WITH (
      'connector'='kafka', 'topic'='{topic}',
      'properties.bootstrap.servers'='{bootstrap_servers}',
      'key.format'='raw', 'key.fields'='message_key',
      'value.format'='raw', 'value.fields-include'='EXCEPT_KEY',
      'sink.delivery-guarantee'='at-least-once'
    )""")
    statement_set.add_insert_sql(f"INSERT INTO {sink} SELECT message_key, payload FROM {view}")


def _add_control_log_sink(table_env, statement_set, stream):
    table = table_env.from_data_stream(stream).alias("payload")
    table_env.create_temporary_view("bootstrap_control_view", table)
    table_env.execute_sql("CREATE TEMPORARY TABLE bootstrap_control_log (payload STRING) WITH ('connector'='print', 'print-identifier'='BOOTSTRAP_COMPLETE')")
    statement_set.add_insert_sql("INSERT INTO bootstrap_control_log SELECT payload FROM bootstrap_control_view")


def _parse_operator(settings: RuntimeSettings):
    from data_platform.streaming.flink.operators import ParseAndValidate

    bootstrap_only = settings.mode is OperatingMode.FIRST_DEPLOY_BOOTSTRAP
    return ParseAndValidate(
        settings.dataset_version if bootstrap_only else None,
        settings.source_run_id if bootstrap_only else None,
        settings.cutover_iso if bootstrap_only else None,
        bootstrap_only=bootstrap_only,
        benchmark_replay=settings.mode is OperatingMode.BENCHMARK_REPLAY,
        # Bootstrap skips CDC at or below the barrier (already in the snapshot) and still
        # fails closed on any later change; the live job drops the same changes.
        cdc_barrier_lsn=settings.cdc_barrier_lsn,
    )


def _state_backend(profile):
    from pyflink.datastream.state_backend import EmbeddedRocksDBStateBackend, HashMapStateBackend

    if profile.state_backend == "rocksdb":
        return EmbeddedRocksDBStateBackend(enable_incremental_checkpointing=profile.incremental_checkpoints)
    return HashMapStateBackend()


def build_executable_job(settings: RuntimeSettings) -> BuiltBlockAJob:
    from pyflink.common import Configuration, Types, WatermarkStrategy
    from pyflink.common.restart_strategy import RestartStrategies
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import CheckpointingMode, ExternalizedCheckpointCleanup, StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaSource
    from pyflink.table import StreamTableEnvironment
    from data_platform.streaming.flink.operators import BootstrapCompletionMetric, EntityFanOut, EventTimeDisposition, HistoricalJson, InvalidJson, LateJson, ManagedDeduplicate, ManagedHistoricalFeatures, SeedEntity, entity_state_key
    from data_platform.streaming.flink.records import OutboundRecord, RuntimeEvent

    if not settings.kafka_connector_jar.is_file():
        raise FileNotFoundError(f"Kafka connector JAR not found: {settings.kafka_connector_jar}")
    namespace = settings.namespace
    input_parallelism = settings.profile.parallelism
    env = StreamExecutionEnvironment.get_execution_environment()
    runtime_configuration = Configuration()
    if settings.savepoint_path:
        runtime_configuration.set_string("execution.savepoint.path", settings.savepoint_path)
    env.configure(runtime_configuration)
    env.set_parallelism(input_parallelism)
    env.set_state_backend(_state_backend(settings.profile))
    env.enable_checkpointing(int(settings.profile.checkpoint_interval.total_seconds() * 1000), getattr(CheckpointingMode, settings.profile.checkpoint_mode))
    checkpoint = env.get_checkpoint_config()
    checkpoint.set_checkpoint_storage_dir(settings.checkpoint_storage)
    checkpoint.enable_externalized_checkpoints(ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(settings.profile.restart_attempts, int(settings.profile.restart_delay.total_seconds() * 1000)))

    # An isolated namespace is always fresh, so it reads its bounded topic from the start.
    offsets = KafkaOffsetsInitializer.earliest() if settings.mode in {OperatingMode.FIRST_DEPLOY_BOOTSTRAP, OperatingMode.BENCHMARK_REPLAY, OperatingMode.ISOLATED_VERIFICATION} else KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.LATEST)
    source_topics = source_topic_names(settings.mode, namespace)
    source = (KafkaSource.builder().set_bootstrap_servers(settings.bootstrap_servers).set_topics(*source_topics).set_group_id(consumer_group("flink", namespace)).set_starting_offsets(offsets).set_value_only_deserializer(SimpleStringSchema()).build())
    watermark_strategy = build_source_watermark_strategy(settings.profile, settings.mode)
    if settings.mode is OperatingMode.BENCHMARK_REPLAY:
        # The benchmark envelope supplies deterministic logical watermark progress,
        # so correctness can exercise the real profile parallelism (1 versus 4).
        raw = _from_source_with_watermarks(env, source, watermark_strategy, input_parallelism)
    else:
        raw = _from_source_with_event_time(
            env, source, WatermarkStrategy.no_watermarks(), watermark_strategy, input_parallelism
        )
    parsed = raw.map(
        _parse_operator(settings), output_type=Types.STRING()
    ).name("canonical-parse-and-validate").set_parallelism(input_parallelism)
    invalid = parsed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "DLQ").map(InvalidJson(), output_type=Types.STRING())
    control = parsed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "BOOTSTRAP_COMPLETE").map(BootstrapCompletionMetric(), output_type=Types.STRING()).name("bootstrap-completion-gate")
    if settings.mode is OperatingMode.FIRST_DEPLOY_BOOTSTRAP:
        timed_input = parsed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "VALID" and RuntimeEvent.from_json(raw).bootstrap)
    else:
        timed_input = parsed.filter(lambda raw: RuntimeEvent.from_json(raw).route in {"VALID", "WATERMARK"} and not RuntimeEvent.from_json(raw).bootstrap)
    timed_input = timed_input.set_parallelism(input_parallelism)
    timed = timed_input.filter(lambda raw: RuntimeEvent.from_json(raw).route == "VALID").set_parallelism(input_parallelism)
    deduped = timed.key_by(lambda raw: RuntimeEvent.from_json(raw).event.transaction_id).process(ManagedDeduplicate(int(settings.profile.dedup_ttl.total_seconds())), output_type=Types.STRING()).name("transaction-dedup").uid("block-a-transaction-dedup-v1").set_parallelism(input_parallelism)
    unique = deduped.filter(lambda raw: RuntimeEvent.from_json(raw).route == "VALID").set_parallelism(input_parallelism)
    disposed = unique.key_by(lambda raw: RuntimeEvent.from_json(raw).event.transaction_id).process(EventTimeDisposition(int(settings.profile.event_time.allowed_lateness.total_seconds() * 1000), benchmark_logical_watermark=settings.mode is OperatingMode.BENCHMARK_REPLAY), output_type=Types.STRING()).name("event-time-disposition").set_parallelism(input_parallelism)
    historical = disposed.filter(lambda raw: RuntimeEvent.from_json(raw).route in {"ELIGIBLE", "TOO_LATE"} and not RuntimeEvent.from_json(raw).bootstrap and RuntimeEvent.from_json(raw).retry_count == 0).map(HistoricalJson(), output_type=Types.STRING())
    late = disposed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "TOO_LATE" and not RuntimeEvent.from_json(raw).bootstrap and RuntimeEvent.from_json(raw).retry_count == 0).map(LateJson(), output_type=Types.STRING())
    eligible = disposed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "ELIGIBLE").set_parallelism(input_parallelism)
    entities = eligible.flat_map(EntityFanOut(), output_type=Types.STRING()).name("entity-fan-out")
    # Device first-seen / account anchors of entities without replay-window events. Built in
    # every mode (only the bootstrap parser emits SEED) so that bootstrap and live jobs have
    # the same topology and the bootstrap savepoint restores into the live job.
    seeds = parsed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "SEED").map(SeedEntity(), output_type=Types.STRING()).name("bootstrap-entity-seeds")
    entities = entities.union(seeds)
    feature_outputs = entities.key_by(entity_state_key).process(ManagedHistoricalFeatures(int(settings.profile.event_time.allowed_lateness.total_seconds() * 1000), int(settings.profile.history_ttl.total_seconds() * 1000)), output_type=Types.STRING()).name("managed-31-feature-state").uid("block-a-managed-feature-state-v1")

    table_env = StreamTableEnvironment.create(env)
    statements = table_env.create_statement_set()
    _add_control_log_sink(table_env, statements, control)
    _add_kafka_sink(table_env, statements, historical, "accepted", topic_name("accepted", namespace), settings.bootstrap_servers)
    _add_kafka_sink(table_env, statements, late, "late", topic_name("late", namespace), settings.bootstrap_servers)
    _add_kafka_sink(table_env, statements, invalid, "dlq_invalid", topic_name("dlq", namespace), settings.bootstrap_servers)
    for destination in ("online", "retry", "dlq"):
        stream = feature_outputs.filter(lambda raw, expected=destination: OutboundRecord.from_json(raw).destination == expected)
        _add_kafka_sink(table_env, statements, stream, f"feature_{destination}", topic_name(destination, namespace), settings.bootstrap_servers)
    return BuiltBlockAJob(env, statements, settings.mode)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--mode", required=True, choices=[mode.value for mode in OperatingMode])
    result.add_argument("--profile", choices=("baseline", "optimized"), default="optimized")
    result.add_argument("--profile-config", help="explicit profile YAML; overrides --profile lookup")
    result.add_argument("--namespace", help="isolated topic/group suffix, required by BENCHMARK_REPLAY and ISOLATED_VERIFICATION")
    result.add_argument("--bootstrap-servers", required=True)
    result.add_argument("--checkpoint-storage", required=True)
    result.add_argument("--savepoint-path")
    result.add_argument("--silver-root")
    result.add_argument("--silver-manifest-uri")
    result.add_argument("--source-run-id")
    result.add_argument("--dataset-version")
    result.add_argument("--cutover")
    result.add_argument("--cdc-barrier-lsn", type=int, help="CutoverContract barrier; CDC at or below it is in the snapshot")
    result.add_argument("--kafka-connector-jar", default=str(Path(__file__).parents[2] / "processing/flink/jars/flink-sql-connector-kafka-3.3.0-1.19.jar"))
    return result


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    profile = load_profile(args.profile_config) if args.profile_config else profile_by_name(args.profile)
    print(f"block-a profile={profile.name} parallelism={profile.parallelism} checkpoint_interval={profile.checkpoint_interval} state_backend={profile.state_backend} incremental={profile.incremental_checkpoints} config_sha256={profile.config_sha256}", flush=True)
    settings = RuntimeSettings(OperatingMode(args.mode), profile, args.bootstrap_servers, Path(args.kafka_connector_jar), args.checkpoint_storage, savepoint_path=args.savepoint_path, silver_root=args.silver_root, silver_manifest_uri=args.silver_manifest_uri, source_run_id=args.source_run_id, dataset_version=args.dataset_version, cutover_iso=args.cutover, namespace=args.namespace, cdc_barrier_lsn=args.cdc_barrier_lsn)
    build_executable_job(settings).execute()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
