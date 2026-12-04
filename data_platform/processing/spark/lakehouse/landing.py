"""Write one deterministic incremental landing batch from canonical entities.

Used by the GCP acceptance campaign (and tests) to feed DP1 incremental through
the same contract the M2 history-archiver will use: ``bronze/<table>_cdc``,
append-only Delta with Change Data Feed. Nothing here simulates CDC itself.

The batch is derived from the stable lakehouse at pinned versions:

* templates: existing Silver transactions, chosen deterministically by
  ``xxhash64(transaction_id, batch_id)``; their Bronze rows give the raw schema,
  so every account, user, device and merchant is a real canonical entity;
* ``new``: new transactions after the latest event (IDs uuid5 of dataset, batch, seq);
* ``duplicate``: recent existing transactions (within ``late_days`` of the latest
  event) re-delivered with a newer ``ingested_at`` and the opposite status;
* ``moved``: recent existing transactions re-delivered with a newer ``ingested_at``
  and an event time two hours later (both dates become affected).

Re-deliveries are drawn only from the recent window: an old re-delivery would make
DP3 recompute every feature row after it, and the incremental lateness bound
rightly refuses that.
* ``late``: new transactions ``late_days`` before the latest event;
* fraud labels (label 0) for every generated new or late transaction.

Rerunning the same ``batch_id`` writes nothing: each table append uses the Delta
transaction id ``ewallet-landing:<table>:<batch_id>``. The commit metadata records
the input versions, the generated IDs and the counts.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Sequence

from data_platform.processing.spark.lakehouse import delta_io as dio
from data_platform.processing.spark.lakehouse.layout import (
    INGESTED_AT,
    LakehouseLayout,
    add_runtime_arguments,
    runtime_environ,
)
from data_platform.processing.spark.lakehouse.windows import DEFAULT_MAX_LATENESS

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)
_BATCH_ID = re.compile(r"^[a-z0-9][a-z0-9-]{2,40}$")
_NAMESPACE = uuid.UUID("5b0f3a5e-2d43-4e5b-9b2a-6f1c0f7d2e11")
MAX_NEW = 100_000


class LandingError(ValueError):
    pass


@dataclass(frozen=True)
class LandingSpec:
    batch_id: str
    dataset_version: str
    new: int = 200
    duplicate: int = 5
    moved: int = 2
    late: int = 3
    late_days: int = 10
    spacing_seconds: int = 30

    def __post_init__(self) -> None:
        if not _BATCH_ID.fullmatch(self.batch_id or ""):
            raise LandingError("batch_id must be 3-41 lowercase letters, digits or hyphens")
        if not self.dataset_version:
            raise LandingError("dataset_version is required")
        if not 0 <= self.new <= MAX_NEW or min(self.duplicate, self.moved, self.late) < 0:
            raise LandingError(f"counts must be non-negative and new <= {MAX_NEW}")
        if self.duplicate + self.moved + self.late + self.new == 0:
            raise LandingError("an empty landing batch is not useful")
        if not 0 < self.late_days < DEFAULT_MAX_LATENESS.days:
            raise LandingError(f"late_days must be within the incremental lateness bound ({DEFAULT_MAX_LATENESS.days} d)")

    def transaction_id(self, kind: str, seq: int) -> str:
        return str(uuid.uuid5(_NAMESPACE, f"{self.dataset_version}:{self.batch_id}:{kind}:{seq}"))


def _templates(silver: "DataFrame", spec: LandingSpec, count: int, offset: int) -> list[str]:
    from pyspark.sql import functions as F

    if count == 0:
        return []
    ranked = silver.select("transaction_id").withColumn(
        "_h", F.xxhash64("transaction_id", F.lit(spec.batch_id))).orderBy("_h", "transaction_id")
    return [r[0] for r in ranked.limit(offset + count).collect()][offset:]


def build_batch(spark: "SparkSession", layout: LakehouseLayout, spec: LandingSpec, *,
                silver_version: int | None = None, bronze_version: int | None = None) -> dict:
    """Return the landing DataFrames and the record (nothing is written)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from data_platform.processing.spark.lakehouse.stages import as_utc

    silver_uri, bronze_uri = layout.table_uri("silver", "transactions"), layout.table_uri("bronze", "transactions")
    labels_uri = layout.table_uri("bronze", "fraud_labels")
    for uri in (silver_uri, bronze_uri, labels_uri):
        if not dio.table_exists(spark, uri):
            raise LandingError(f"{uri} does not exist; run the stable DP1/DP2 full load first")
    silver_version = dio.current_version(spark, silver_uri) if silver_version is None else silver_version
    bronze_version = dio.current_version(spark, bronze_uri) if bronze_version is None else bronze_version
    silver = dio.read_at(spark, silver_uri, silver_version)
    bronze = dio.read_at(spark, bronze_uri, bronze_version).drop(INGESTED_AT)
    latest = as_utc(silver.agg(F.max("timestamp")).first()[0])
    if latest is None:
        raise LandingError("silver.transactions is empty")

    n_template = spec.new + spec.late
    recent = silver.filter(F.col("timestamp") >= F.lit(latest - timedelta(days=spec.late_days)))
    pools = {
        "template": _templates(silver, spec, n_template, 0),
        "duplicate": _templates(recent, spec, spec.duplicate, 0),
        "moved": _templates(recent, spec, spec.moved, spec.duplicate),
    }
    if len(pools["duplicate"]) + len(pools["moved"]) < spec.duplicate + spec.moved:
        raise LandingError(f"fewer than {spec.duplicate + spec.moved} transactions in the last {spec.late_days} days")
    picked = [i for ids in pools.values() for i in ids]
    newest = Window.partitionBy("transaction_id").orderBy(F.col("ingested_at").cast("timestamp").desc())
    raw = (bronze.join(spark.createDataFrame([(i,) for i in picked], "transaction_id STRING"), "transaction_id")
           .withColumn("_r", F.row_number().over(newest)).filter("_r = 1").drop("_r"))
    rows = {r["transaction_id"]: r for r in raw.collect()}
    missing = sorted(set(picked) - set(rows))
    if missing:
        raise LandingError(f"{len(missing)} Silver transactions have no Bronze row (first: {missing[0]})")

    ts_type, ing_type = bronze.schema["timestamp"].dataType, bronze.schema["ingested_at"].dataType
    ids: dict[str, list[str]] = {"new": [], "late": [], "duplicate": list(pools["duplicate"]), "moved": list(pools["moved"])}
    out = []

    def typed(value, data_type):
        # Bronze keeps the source types; a string-typed time column receives an ISO string.
        if data_type.simpleString() == "string" and isinstance(value, datetime):
            return value.astimezone(timezone.utc).isoformat()
        return value

    def emit(row, *, transaction_id, ts, ingested, status=None):
        values = row.asDict()
        values.update({"transaction_id": transaction_id, "timestamp": typed(ts, ts_type),
                       "ingested_at": typed(ingested, ing_type)})
        if status is not None:
            values["status"] = status
        out.append(values)

    templates = pools["template"]
    for seq in range(spec.new):
        ts = latest + timedelta(seconds=spec.spacing_seconds * (seq + 1))
        new_id = spec.transaction_id("new", seq)
        ids["new"].append(new_id)
        emit(rows[templates[seq]], transaction_id=new_id, ts=ts, ingested=ts + timedelta(minutes=1))
    for seq in range(spec.late):
        ts = latest - timedelta(days=spec.late_days) + timedelta(minutes=seq)
        late_id = spec.transaction_id("late", seq)
        ids["late"].append(late_id)
        emit(rows[templates[spec.new + seq]], transaction_id=late_id, ts=ts,
             ingested=latest + timedelta(hours=1, minutes=seq))
    for tid in pools["duplicate"]:
        row = rows[tid]
        flipped = "failed" if row["status"] == "success" else "success"
        emit(row, transaction_id=tid, ts=row["timestamp"],
             ingested=_as_datetime(row["ingested_at"]) + timedelta(days=1), status=flipped)
    for tid in pools["moved"]:
        row = rows[tid]
        emit(row, transaction_id=tid, ts=_as_datetime(row["timestamp"]) + timedelta(hours=2),
             ingested=_as_datetime(row["ingested_at"]) + timedelta(days=1))

    schema = bronze.schema
    tx = spark.createDataFrame(out, schema=schema) if out else None
    if tx is not None:
        tx = tx.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
    labels_schema = dio.read_at(spark, labels_uri).drop(INGESTED_AT).schema
    generated = ids["new"] + ids["late"]
    labels = None
    if generated:
        label_rows = [{f.name: None for f in labels_schema.fields} | {"transaction_id": i, "label": 0} for i in generated]
        labels = spark.createDataFrame(label_rows, schema=labels_schema)
    record = {
        "batch_id": spec.batch_id, "dataset_version": spec.dataset_version, "spec": asdict(spec),
        "inputs": {"silver.transactions": silver_version, "bronze.transactions": bronze_version},
        "latest_event_time": latest.isoformat(), "ids": ids,
        "counts": {k: len(v) for k, v in ids.items()} | {"labels": len(generated)},
    }
    return {"transactions": tx, "fraud_labels": labels, "record": record}


def _as_datetime(value) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    return datetime.fromisoformat(str(value)).replace(tzinfo=timezone.utc)


def write_batch(spark: "SparkSession", layout: LakehouseLayout, spec: LandingSpec, *,
                silver_version: int | None = None, bronze_version: int | None = None) -> dict:
    """Append the batch once to ``bronze/transactions_cdc`` and ``bronze/fraud_labels_cdc``."""
    dio.configure_session(spark)  # landing tables get Change Data Feed like every lakehouse table
    batch = build_batch(spark, layout, spec, silver_version=silver_version, bronze_version=bronze_version)
    record = batch["record"]
    outputs: dict[str, dict] = {}
    for table in ("transactions", "fraud_labels"):
        frame, uri = batch[table], layout.landing_uri(table)
        before = dio.current_version(spark, uri)
        if frame is not None:
            dio.append_idempotent(
                spark, frame, uri, app_id=f"ewallet-landing:{table}:{spec.batch_id}", txn_version=1,
                metadata=json.dumps({"pipeline": "ewallet-lakehouse", "stage": "landing", **record},
                                    sort_keys=True, separators=(",", ":"), default=str))
        after = dio.current_version(spark, uri)
        outputs[f"bronze.{table}_cdc"] = {"version_before": before, "version_after": after,
                                          "written": after != before}
    record["outputs"] = outputs
    return record


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lakehouse-root", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--new", type=int, default=200)
    parser.add_argument("--duplicate", type=int, default=5)
    parser.add_argument("--moved", type=int, default=2)
    parser.add_argument("--late", type=int, default=3)
    parser.add_argument("--late-days", type=int, default=10)
    parser.add_argument("--silver-version", type=int)
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file")
    add_runtime_arguments(parser)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    from pathlib import Path

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
    args = parse_args(argv)
    layout = LakehouseLayout(args.lakehouse_root)  # refuses lakehouse/runs and the legacy prefix
    spec = LandingSpec(batch_id=args.batch_id, dataset_version=args.dataset_version, new=args.new,
                       duplicate=args.duplicate, moved=args.moved, late=args.late, late_days=args.late_days)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session

    environ = runtime_environ(args)
    base = (load_runtime_config_file(Path(args.runtime_config_file), args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    spark = create_spark_session(app_name=f"ewallet-lakehouse-landing-{spec.batch_id}", stage="dp1-bronze",
                                 optimized=True, runtime_config=layout.runtime_config(base))
    try:
        record = write_batch(spark, layout, spec, silver_version=args.silver_version)
    except Exception:
        logger.exception("landing batch %s failed", spec.batch_id)
        return 1
    finally:
        spark.stop()
    print(json.dumps(record, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
