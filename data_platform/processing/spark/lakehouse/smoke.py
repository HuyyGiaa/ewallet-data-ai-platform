"""Runtime smoke for the lakehouse Delta primitives (Stage 1 of the GCP acceptance).

Runs the operations the stable lakehouse relies on against a throw-away root:
table defaults (Change Data Feed, retention), commit metadata on writes and MERGE,
CDF pre/post images, MERGE no-op suppression and scoped ``whenNotMatchedBySource``
delete, ``replaceWhere`` on a partition list and on a timestamp predicate,
``txnAppId``/``txnVersion`` idempotent append, the progress table, time travel and
the UTC handling of collected timestamps. Prints one JSON line per check; exits 1
if any check fails.

The root must be a dedicated smoke prefix (its last path segment contains
``smoke``); the lakehouse layout rules still apply. Only a few KiB are written.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from data_platform.processing.spark.lakehouse.layout import (
    LakehouseLayout,
    LayoutError,
    RunContext,
    add_runtime_arguments,
    runtime_environ,
)


def run_checks(spark, root: str) -> list[dict]:
    from pyspark.sql import functions as F

    from data_platform.processing.spark.lakehouse import delta_io as dio
    from data_platform.processing.spark.lakehouse.stages import as_utc

    results: list[dict] = []

    def check(name, ok, **detail):
        results.append({"check": name, "pass": bool(ok), **detail})
        print(json.dumps(results[-1], default=str), flush=True)

    check("versions", True, spark=spark.version, java=spark.sparkContext._jvm.System.getProperty("java.version"))
    dio.configure_session(spark)
    layout = LakehouseLayout(root)
    run = RunContext(stage="dp2", mode="incremental", run_id="lakehouse-smoke", dataset_version="smoke-v1",
                     started_at=datetime.now(timezone.utc))
    uri = layout.table_uri("silver", "smoke_t")
    if dio.table_exists(spark, uri):
        raise LayoutError(f"{uri} already exists; use a fresh smoke root")
    to_df = lambda rows: spark.createDataFrame(rows, "k STRING, v INT, d STRING").withColumn("d", F.to_date("d"))  # noqa: E731
    dio.overwrite(spark, to_df([("a", 1, "2026-05-01"), ("b", 2, "2026-05-01"), ("c", 3, "2026-05-02")]), uri,
                  metadata=run.commit_metadata(op="create"), partition_by=("d",))
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{uri}`").collect()}
    check("table_defaults_cdf_and_retention", props.get("delta.enableChangeDataFeed") == "true"
          and "365" in props.get("delta.logRetentionDuration", ""))
    dio.merge_upsert(spark, to_df([("a", 10, "2026-05-01"), ("b", 2, "2026-05-01"), ("z", 9, "2026-05-03")]), uri,
                     keys=("k",), metadata=run.commit_metadata(op="merge"), partition_by=("d",))
    metrics = dio.last_operation_metrics(spark, uri)
    check("merge_no_op_suppression", metrics.get("numTargetRowsUpdated") == "1"
          and metrics.get("numTargetRowsInserted") == "1", metrics={k: metrics.get(k) for k in
                                                                     ("numTargetRowsUpdated", "numTargetRowsInserted")})
    history = spark.sql(f"DESCRIBE HISTORY delta.`{uri}`").select("userMetadata").collect()
    check("commit_metadata_on_write_and_merge", all('"op":' in (r[0] or "") for r in history))
    changes, current = dio.changes_since(spark, uri, 0)
    kinds = sorted(r[0] for r in changes.select("_change_type").distinct().collect())
    check("cdf_update_images", kinds == ["insert", "update_postimage", "update_preimage"], kinds=kinds)
    nothing, _ = dio.changes_since(spark, uri, current)
    check("cdf_nothing_new", nothing is None)
    dio.merge_upsert(spark, to_df([("a", 10, "2026-05-01")]), uri, keys=("k",),
                     metadata=run.commit_metadata(op="scoped"), delete_unmatched_where="t.k IN ('b', 'a')")
    keys = sorted(r[0] for r in dio.read_at(spark, uri).select("k").collect())
    check("merge_not_matched_by_source_scoped_delete", keys == ["a", "c", "z"], keys=keys)
    dio.overwrite(spark, to_df([("c", 30, "2026-05-02")]), uri, metadata=run.commit_metadata(op="replace"),
                  replace_where="d IN ('2026-05-02')")
    check("replace_where_partition_list", {r["k"]: r["v"] for r in dio.read_at(spark, uri).collect()}
          == {"a": 10, "c": 30, "z": 9})
    ts_uri = layout.table_uri("features", "smoke_f")
    day1, day2 = datetime(2026, 5, 1, 1, tzinfo=timezone.utc), datetime(2026, 5, 2, 1, tzinfo=timezone.utc)
    ts_df = lambda values: spark.createDataFrame([("u", v) for v in values], "e STRING, event_timestamp TIMESTAMP")  # noqa: E731
    dio.overwrite(spark, ts_df([day1, day2]), ts_uri, metadata=run.commit_metadata(op="ts"))
    collected = as_utc(dio.read_at(spark, ts_uri).agg(F.max("event_timestamp")).first()[0])
    check("collected_timestamp_as_utc", collected == day2, value=collected)
    tail = datetime(2026, 5, 2, 0, tzinfo=timezone.utc)
    dio.overwrite(spark, ts_df([day2]).filter(F.col("event_timestamp") >= F.lit(tail)), ts_uri,
                  metadata=run.commit_metadata(op="tail"),
                  replace_where=f"event_timestamp >= TIMESTAMP '{tail.strftime('%Y-%m-%d %H:%M:%S.%f')}'")
    check("replace_where_timestamp_predicate", dio.read_at(spark, ts_uri).count() == 2)
    bronze = layout.table_uri("bronze", "smoke_b")
    one = spark.createDataFrame([("x",)], "id STRING")
    for version in (5, 5, 6):
        dio.append_idempotent(spark, one, bronze, app_id="ewallet-smoke:b", txn_version=version,
                              metadata=run.commit_metadata(op=f"append-{version}"))
    check("txn_app_id_idempotent_append", dio.read_at(spark, bronze).count() == 2)
    dio.record_progress(spark, layout, run, source_versions={"bronze.smoke_b": 2}, output_versions={},
                        details={"smoke": True}, completed_at=datetime.now(timezone.utc))
    progress = dio.read_progress(spark, layout, "dp2")
    check("progress_roundtrip", progress is not None and progress["source_versions"] == {"bronze.smoke_b": 2})
    check("time_travel_version_0", dio.read_at(spark, uri, 0).count() == 3)
    return results


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lakehouse-root", required=True)
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file")
    add_runtime_arguments(parser)
    args = parser.parse_args(argv)
    if "smoke" not in args.lakehouse_root.rstrip("/").rsplit("/", 1)[-1]:
        parser.error("the smoke root's last path segment must contain 'smoke'")
    LakehouseLayout(args.lakehouse_root)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session

    environ = runtime_environ(args)
    base = (load_runtime_config_file(Path(args.runtime_config_file), args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    layout = LakehouseLayout(args.lakehouse_root)
    spark = create_spark_session(app_name="ewallet-lakehouse-smoke", stage="dp1-bronze", optimized=True,
                                 runtime_config=layout.runtime_config(base))
    try:
        results = run_checks(spark, args.lakehouse_root)
    finally:
        spark.stop()
    failed = [r["check"] for r in results if not r["pass"]]
    print(json.dumps({"summary": {"checks": len(results), "failed": failed}}))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
