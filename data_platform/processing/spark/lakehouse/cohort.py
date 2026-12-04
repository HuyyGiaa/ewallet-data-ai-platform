"""Bounded, entity-closed cohort of an accepted stable lakehouse (M2 acceptance input).

Reads the accepted root at pinned Delta versions (never writes it) and writes, below
a separate acceptance root:

* ``silver/transactions`` and ``silver/devices``: cohort rows with ``timestamp < T*``,
  the bootstrap snapshot (the stable bootstrap derives ``T0`` from it);
* ``live/transactions``: cohort rows with ``timestamp >= T*``, replayed after the
  cutover (directly or through Postgres CDC);
* ``source/transactions_linked``: every physical source row (all versions) of the
  live transactions, read from the manifest's own shard list with file and row index;
* ``expected/<feat table>``: the accepted DP3 rows of *closed* entities at or after T*;
* ``closure/entities``: per entity, its transaction count in the full table and in the
  cohort (closed when equal: features of a closed entity depend only on cohort rows);
* ``_control/progress`` (copied rows of the accepted root) and two JSON documents,
  ``_control/bootstrap_manifest.json`` and ``_control/cohort_provenance.json``.

The cohort is all transactions of users with ``pmod(xxhash64(user_id), U) = 0``
plus all transactions of merchants with ``pmod(xxhash64(merchant_id), M) = 0``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

from data_platform.processing.spark.lakehouse.layout import (
    LakehouseLayout,
    LayoutError,
    RunContext,
    add_runtime_arguments,
    runtime_environ,
)

ENTITY_OF = {"feat_user_behavior": "user_id", "feat_account_behavior": "account_id",
             "feat_device_behavior": "device_id", "feat_merchant_behavior": "merchant_id"}
TS = "timestamp"


def _gcs_text(uri: str, payload: str | None = None) -> str:
    """Read (or write when ``payload`` is given) one small object; ``file://`` for local runs."""
    if uri.startswith("file://"):
        path = Path(uri[len("file://"):])
        if payload is None:
            return path.read_text()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(payload)
        return payload
    from google.cloud import storage

    bucket, _, name = uri[len("gs://"):].partition("/")
    blob = storage.Client().bucket(bucket).blob(name)
    if payload is None:
        return blob.download_as_text()
    blob.upload_from_string(payload, content_type="application/json")
    return payload


def extract(spark, args) -> dict:
    from pyspark.sql import functions as F

    from data_platform.ingestion.spark import source_to_bronze as s2b
    from data_platform.processing.spark.lakehouse import delta_io as dio
    from data_platform.processing.spark.lakehouse.stages import FEATURE_TABLES

    dio.configure_session(spark)
    src, out = LakehouseLayout(args.source_root), LakehouseLayout(args.output_root)
    if out.root == src.root:
        raise LayoutError("the cohort root must differ from the accepted root")
    for zone, table in (("silver", "transactions"), ("silver", "devices")):
        if dio.table_exists(spark, out.table_uri(zone, table)):
            raise LayoutError(f"{out.table_uri(zone, table)} exists; use a fresh cohort root")
    run = RunContext(stage="dp2", mode="full", run_id=args.run_id, dataset_version=args.dataset_version,
                     git_sha=args.git_sha)
    meta = lambda table: run.commit_metadata(table=table, purpose="m2-cohort")  # noqa: E731

    tx = dio.read_at(spark, src.table_uri("silver", "transactions"), args.silver_version_transactions)
    devices = dio.read_at(spark, src.table_uri("silver", "devices"), args.silver_version_devices)
    latest = tx.agg(F.max(TS)).first()[0].replace(tzinfo=timezone.utc)
    t_star = latest + timedelta(microseconds=1) - timedelta(hours=args.live_hours)
    users = (tx.select("user_id").distinct()
             .where(F.pmod(F.xxhash64("user_id"), F.lit(args.user_modulus)) == 0))
    merchants = (tx.where(F.col("merchant_id").isNotNull()).select("merchant_id").distinct()
                 .where(F.pmod(F.xxhash64("merchant_id"), F.lit(args.merchant_modulus)) == 0))
    cohort = (tx.join(users, "user_id", "left_semi")
              .unionByName(tx.join(merchants, "merchant_id", "left_semi"))
              .dropDuplicates(["transaction_id"])).persist()

    closure = None
    for key in ("user_id", "account_id", "device_id", "merchant_id"):
        inside = cohort.where(F.col(key).isNotNull()).groupBy(key).agg(F.count("*").alias("in_cohort"))
        total = tx.join(inside.select(key), key, "left_semi").groupBy(key).agg(F.count("*").alias("total"))
        part = (inside.join(total, key).select(F.lit(key).alias("entity_type"), F.col(key).alias("entity_id"),
                                               "in_cohort", "total")
                .withColumn("closed", F.col("in_cohort") == F.col("total")))
        closure = part if closure is None else closure.unionByName(part)
    closure = closure.persist()
    dio.overwrite(spark, closure, f"{out.root}/closure/entities", metadata=meta("closure"))

    t_lit = F.lit(t_star).cast("timestamp")
    dio.overwrite(spark, cohort.where(F.col(TS) < t_lit), out.table_uri("silver", "transactions"),
                  metadata=meta("silver.transactions"))
    dio.overwrite(spark, devices.join(cohort.select("device_id").distinct(), "device_id", "left_semi"),
                  out.table_uri("silver", "devices"), metadata=meta("silver.devices"))
    live = cohort.where(F.col(TS) >= t_lit)
    dio.overwrite(spark, live, f"{out.root}/live/transactions", metadata=meta("live.transactions"))

    feature_versions = {}
    for table in FEATURE_TABLES:
        key = ENTITY_OF[table]
        closed = closure.where((F.col("entity_type") == key) & F.col("closed")).select(F.col("entity_id").alias(key))
        uri = src.table_uri("features", table)
        feature_versions[table] = dio.current_version(spark, uri) if args.feature_version is None else args.feature_version
        rows = dio.read_at(spark, uri, feature_versions[table]).where(F.col("event_timestamp") >= t_lit)
        dio.overwrite(spark, rows.join(closed, key, "left_semi"), f"{out.root}/expected/{table}",
                      metadata=meta(f"expected.{table}"))

    manifest_text = _gcs_text(args.source_manifest_uri)
    manifest = s2b.validate_source_manifest(json.loads(manifest_text), expected_dataset_version=args.dataset_version,
                                            merchant_history=s2b.expected_merchant_history(args.dataset_version))
    linked = None
    ids = live.select("transaction_id").distinct()
    for physical in ("transactions_v1", "transactions_v2"):
        frame = (spark.read.parquet(*s2b.source_file_uris(args.source_manifest_uri, manifest, physical))
                 .select("*", F.col("_metadata.file_path").alias("source_file"),
                         F.col("_metadata.row_index").alias("source_row_index"))
                 .withColumn("source_table", F.lit(physical)))
        frame = frame.join(F.broadcast(ids), "transaction_id", "left_semi")
        linked = frame if linked is None else linked.unionByName(frame, allowMissingColumns=True)
    dio.overwrite(spark, linked, f"{out.root}/source/transactions_linked", metadata=meta("source.transactions_linked"))

    progress = spark.read.format("delta").load(src.progress_uri)
    dio.overwrite(spark, progress, out.progress_uri, metadata=meta("progress (copied from the accepted root)"))

    counts = {
        "cohort_users": users.count(), "cohort_merchants": merchants.count(),
        "cohort_transactions": cohort.count(), "snapshot_transactions": cohort.where(F.col(TS) < t_lit).count(),
        "live_transactions": live.count(), "linked_source_rows": spark.read.format("delta").load(
            f"{out.root}/source/transactions_linked").count(),
        "closed": {r["entity_type"]: r["n"] for r in closure.where("closed").groupBy("entity_type")
                   .agg(F.count("*").alias("n")).collect()},
        "entities": {r["entity_type"]: r["n"] for r in closure.groupBy("entity_type")
                     .agg(F.count("*").alias("n")).collect()},
        "expected_rows": {t: spark.read.format("delta").load(f"{out.root}/expected/{t}").count()
                          for t in FEATURE_TABLES},
    }
    silver_versions = {"transactions": 0, "devices": 0}  # the cohort tables are fresh v0 tables
    bootstrap_manifest = {
        "dataset_version": args.dataset_version, "source_run_id": args.run_id, "status": "COMPLETE",
        "silver_root": out.zone_root("silver"), "silver_versions": silver_versions,
    }
    provenance = {
        "run_id": args.run_id, "git_sha": args.git_sha, "created_at": datetime.now(timezone.utc).isoformat(),
        "source_root": src.root, "source_manifest_uri": args.source_manifest_uri,
        "source_manifest_sha256": hashlib.sha256(manifest_text.encode()).hexdigest(),
        "accepted_versions": {"silver.transactions": args.silver_version_transactions,
                              "silver.devices": args.silver_version_devices,
                              **{f"features.{t}": v for t, v in feature_versions.items()}},
        "selection": {"user": f"pmod(xxhash64(user_id), {args.user_modulus}) = 0",
                      "merchant": f"pmod(xxhash64(merchant_id), {args.merchant_modulus}) = 0"},
        "latest_silver_timestamp": latest.isoformat(), "t_star": t_star.isoformat(),
        "live_hours": args.live_hours, "counts": counts,
    }
    _gcs_text(f"{out.root}/_control/bootstrap_manifest.json", json.dumps(bootstrap_manifest, indent=1))
    _gcs_text(f"{out.root}/_control/cohort_provenance.json", json.dumps(provenance, indent=1, default=str))
    return provenance


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source-root", required=True, help="accepted stable root (read only)")
    parser.add_argument("--output-root", required=True, help="fresh acceptance root")
    parser.add_argument("--source-manifest-uri", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--git-sha", default="unknown")
    parser.add_argument("--silver-version-transactions", type=int, required=True)
    parser.add_argument("--silver-version-devices", type=int, required=True)
    parser.add_argument("--feature-version", type=int)
    parser.add_argument("--user-modulus", type=int, default=200)
    parser.add_argument("--merchant-modulus", type=int, default=1000)
    parser.add_argument("--live-hours", type=float, default=48.0)
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file")
    add_runtime_arguments(parser)
    args = parser.parse_args(argv)
    if "acceptance" not in args.output_root.rstrip("/").rsplit("/", 1)[-1]:
        parser.error("the cohort root's last path segment must contain 'acceptance'")
    LakehouseLayout(args.source_root)
    LakehouseLayout(args.output_root)
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session

    environ = runtime_environ(args)
    base = (load_runtime_config_file(Path(args.runtime_config_file), args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    layout = LakehouseLayout(args.output_root)
    spark = create_spark_session(app_name="ewallet-lakehouse-cohort", stage="dp2-gold", optimized=True,
                                 runtime_config=layout.runtime_config(base))
    try:
        provenance = extract(spark, args)
    finally:
        spark.stop()
    print(json.dumps({"cohort": provenance}, default=str, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
