"""Flink SQL job: Debezium changes of ``transactions`` -> CDC landing Delta table.

This is the durable ingestion handoff between CDC and Bronze, not a second Bronze:

    PostgreSQL -> Debezium -> Redpanda (raw topic) -> this job -> bronze/transactions_cdc
    -> DP1 incremental (dedup by transaction_id + LSN) -> canonical bronze.transactions

The landing table is written by the Flink Delta connector (delta-flink 3.2.1, Delta
Standalone), so it is a plain protocol (1,2) table without Change Data Feed; DP1
reads its appended files (``delta_io.appended_since``). One commit per checkpoint,
with the Delta ``txn`` (app id, checkpoint id) action, so a restart from a checkpoint
never commits a file twice. A record is landed when it is a Debezium change with a
supported op (c/r/u/d), a source LSN and a ``transaction_id`` (the same rules as
``contracts/cdc.py``); everything else on the raw topic (bootstrap or benchmark
records, malformed messages) is ignored here and handled by the feature job.

Columns: the Bronze transaction columns (``timestamp``/``ingested_at`` as the ISO-8601
UTC strings Debezium emits; DP1 casts them to the Bronze types), ``_cdc_op``,
``_cdc_version`` (source LSN), and audit columns ``_cdc_source_ts_ms``,
``_kafka_partition``, ``_kafka_offset`` that DP1 drops. A delete lands the before image.
"""

from __future__ import annotations

import argparse
import glob
import os
from typing import Sequence

from data_platform.streaming.contracts.topics import consumer_group, topic_name

ROW = ("transaction_id STRING, account_id STRING, user_id STRING, device_id STRING, `type` STRING, amount DOUBLE, "
       "currency STRING, status STRING, old_balance DOUBLE, new_balance DOUBLE, merchant_id STRING, "
       "counterparty_account_id STRING, `timestamp` STRING, ingested_at STRING, channel STRING")
COLUMNS = ("transaction_id", "account_id", "user_id", "device_id", "type", "amount", "currency", "status",
           "old_balance", "new_balance", "merchant_id", "counterparty_account_id", "timestamp", "ingested_at",
           "channel")
AUDIT = "_cdc_op STRING, _cdc_version BIGINT, _cdc_source_ts_ms BIGINT, _kafka_partition INT, _kafka_offset BIGINT"


def statements(*, bootstrap_servers: str, topic: str, group_id: str, landing_path: str,
               starting_offsets: str = "earliest-offset") -> list[str]:
    """The catalog, source, sink and insert statements (also used by the unit test)."""
    image = ", ".join(f"CASE WHEN op = 'd' THEN `before`.`{c}` ELSE `after`.`{c}` END AS `{c}`" for c in COLUMNS)
    return [
        "CREATE CATALOG cdc_landing WITH ('type'='delta-catalog', 'catalog-type'='in-memory')",
        f"""CREATE TABLE raw_changes (
              `before` ROW<{ROW}>, `after` ROW<{ROW}>,
              source ROW<lsn BIGINT, ts_ms BIGINT, `table` STRING>, op STRING,
              kafka_partition INT METADATA FROM 'partition' VIRTUAL,
              kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
            ) WITH ('connector'='kafka', 'topic'='{topic}', 'properties.bootstrap.servers'='{bootstrap_servers}',
              'properties.group.id'='{group_id}', 'scan.startup.mode'='{starting_offsets}',
              'properties.isolation.level'='read_committed',
              'format'='json', 'json.ignore-parse-errors'='true', 'json.fail-on-missing-field'='false')""",
        f"""CREATE TABLE IF NOT EXISTS cdc_landing.`default`.transactions_cdc ({ROW}, {AUDIT})
            WITH ('connector'='delta', 'table-path'='{landing_path}')""",
        f"""INSERT INTO cdc_landing.`default`.transactions_cdc
            SELECT {image}, op, source.lsn, source.ts_ms, kafka_partition, kafka_offset FROM (
              SELECT * FROM raw_changes WHERE op IN ('c', 'r', 'u', 'd') AND source.lsn IS NOT NULL
                AND source.lsn >= 0) WHERE CASE WHEN op = 'd' THEN `before`.transaction_id
                ELSE `after`.transaction_id END IS NOT NULL""",
    ]


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--landing-path", required=True,
                        help="the landing table URI: <stable root>/bronze/transactions_cdc")
    parser.add_argument("--namespace", help="topic/consumer-group suffix of an isolated run")
    parser.add_argument("--starting-offsets", default="earliest-offset",
                        choices=("earliest-offset", "latest-offset", "group-offsets"))
    parser.add_argument("--checkpoint-interval", default="10s")
    parser.add_argument("--checkpoint-storage", help="e.g. file:///flink-data/checkpoints/cdc-landing")
    parser.add_argument("--parallelism", type=int, default=2)
    parser.add_argument("--jars-dir", default=os.environ.get("EWALLET_DELTA_FLINK_JARS"),
                        help="directory of the delta-flink 3.2.1 jar set (pipeline.jars)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    if not args.landing_path.rstrip("/").endswith("/bronze/transactions_cdc"):
        raise SystemExit("--landing-path must be <stable root>/bronze/transactions_cdc (the DP1 landing contract)")
    from pyflink.table import EnvironmentSettings, TableEnvironment

    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = env.get_config()
    config.set("pipeline.name", "ewallet-cdc-landing")
    config.set("parallelism.default", str(args.parallelism))
    config.set("execution.checkpointing.interval", args.checkpoint_interval)
    config.set("execution.checkpointing.mode", "EXACTLY_ONCE")
    config.set("restart-strategy.type", "fixed-delay")
    config.set("restart-strategy.fixed-delay.attempts", "10")
    config.set("restart-strategy.fixed-delay.delay", "5s")
    if args.checkpoint_storage:
        config.set("state.checkpoints.dir", args.checkpoint_storage)
        config.set("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")
    if args.jars_dir:
        jars = sorted(glob.glob(os.path.join(args.jars_dir, "*.jar")))
        if not jars:
            raise SystemExit(f"no jars in {args.jars_dir}")
        config.set("pipeline.jars", ";".join(f"file://{j}" for j in jars))
    *ddl, insert = statements(bootstrap_servers=args.bootstrap_servers, topic=topic_name("raw", args.namespace),
                              group_id=consumer_group("cdc-landing", args.namespace),
                              landing_path=args.landing_path.rstrip("/"), starting_offsets=args.starting_offsets)
    for statement in ddl:
        env.execute_sql(statement)
    env.execute_sql(insert)  # detached: the job runs until stopped with a savepoint or cancelled


if __name__ == "__main__":
    main()
