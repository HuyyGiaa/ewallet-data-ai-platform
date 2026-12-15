"""DP1-DP3 on the stable lakehouse, in ``full`` or ``incremental`` mode.

The transformations are the existing ones (``silver.cleaners``/``transactions``,
``gold.*_builder``, ``gold.scd2``, ``gold.features``); this module only decides
what to recompute and how to write it:

=====================  ===============================================================
DP1 Bronze             full: source -> one table per dataset (+ ``_ingested_at``)
                       incremental: new commits of ``bronze/<t>_cdc`` landing tables are
                       appended once (Delta txnAppId/txnVersion = landing version)
DP2 Silver             full: overwrite; incremental: MERGE of the cleaned changed Bronze
                       rows (transactions: newest ``ingested_at`` wins; reference tables:
                       newest ``_ingested_at`` wins; merchant_history: insert new rows)
DP2 Gold               dimensions/snapshots are recomputed when their inputs changed;
                       facts and OBT replace only affected date partitions; SCD2 is
                       recomputed per affected merchant from its full history
DP3 features           full: overwrite; incremental: recompute ``event_timestamp >= A``
                       (``windows.py``) and *reconcile* it into the canonical tables
                       (MERGE on entity + event_timestamp, exact deletes of vanished
                       keys): rows another writer (the streaming feature writer)
                       added for keys the batch does not know are preserved
=====================  ===============================================================

Change detection is Delta Change Data Feed between the versions recorded in the
progress table. Each stage records progress only after its gates passed.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Callable

from data_platform.processing.spark.lakehouse import delta_io as dio
from data_platform.processing.spark.lakehouse import gates
from data_platform.processing.spark.lakehouse.layout import INGESTED_AT, LakehouseLayout, RunContext
from data_platform.processing.spark.lakehouse.windows import (
    DEFAULT_MAX_LATENESS,
    affected_dates,
    plan_feature_recompute,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

REFERENCE_KEYS: dict[str, tuple[str, ...]] = {
    "users": ("user_id",),
    "accounts": ("account_id",),
    "merchants": ("merchant_id",),
    "devices": ("device_id",),
    "balance_snapshots": ("account_id", "snapshot_date"),
    "login_events": ("login_id",),
    "fraud_labels": ("transaction_id",),
}
SILVER_PARTITIONS = {"transactions": ("event_date",), "balance_snapshots": ("snapshot_date",),
                     "login_events": ("login_date",)}
MERCHANT_HISTORY = "merchant_history"
# Optional Bronze CDC metadata (contracts/cdc.py): Debezium op and source LSN, plus the
# provenance of the first delivery (source commit time, Kafka partition and offset).
# Only op and LSN decide ordering and identity; the audit columns never do.
CDC_OP, CDC_VERSION = "_cdc_op", "_cdc_version"
CDC_COLUMNS = (CDC_OP, CDC_VERSION)
CDC_AUDIT_COLUMNS = ("_cdc_source_ts_ms", "_kafka_partition", "_kafka_offset")
MERCHANT_SCD2 = "dim_merchant_scd2"
FEATURE_TABLES = ("feat_user_behavior", "feat_account_behavior", "feat_device_behavior", "feat_merchant_behavior")
FEATURE_TRANSACTION_COLUMNS = ("user_id", "account_id", "device_id", "merchant_id", "timestamp",
                               "amount", "status", "type")


def as_utc(value: datetime | None) -> datetime | None:
    """PySpark returns collected TIMESTAMPs as naive *local* datetimes; make them UTC-aware.

    Without this, a filter built from a collected value is shifted by the host's offset
    while a SQL predicate built from the same value is read as UTC.
    """
    if value is None:
        return None
    return value.astimezone(timezone.utc)


class StageError(RuntimeError):
    """The stage cannot run safely (missing inputs, unsafe target, contract violation)."""


@dataclass
class StageResult:
    stage: str
    mode: str
    source_versions: dict[str, int | None] = field(default_factory=dict)
    output_versions: dict[str, int | None] = field(default_factory=dict)
    details: dict[str, object] = field(default_factory=dict)
    skipped: bool = False


def silver_tables(include_merchant_history: bool) -> tuple[str, ...]:
    base = ("users", "accounts", "merchants", "devices", "transactions", "balance_snapshots",
            "login_events", "fraud_labels")
    return base + ((MERCHANT_HISTORY,) if include_merchant_history else ())


def _cleaners() -> dict[str, Callable]:
    from data_platform.processing.spark.silver.silver_pipeline import selected_pipelines

    return {name: cleaner for name, cleaner, _ in selected_pipelines(True, True)}


def _drop_internal(df: "DataFrame") -> "DataFrame":
    return df.drop(*[c for c in df.columns if c.startswith("_")])


def _latest_per_key(df: "DataFrame", keys: tuple[str, ...]) -> "DataFrame":
    """Keep the newest ingestion per business key (deterministic update semantics)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if INGESTED_AT not in df.columns:
        return df
    window = Window.partitionBy(*keys).orderBy(F.col(INGESTED_AT).desc())
    return df.withColumn("_rank", F.row_number().over(window)).filter("_rank = 1").drop("_rank")


def resolve_transaction_changes(bronze: "DataFrame") -> tuple["DataFrame", "DataFrame | None"]:
    """Apply the CDC contract to Bronze transaction rows: ``(upserts, deleted ids)``.

    Without CDC columns the rows pass through unchanged (batch/legacy semantics:
    the newest ``ingested_at`` wins in the Silver cleaner). With them, one row per
    ``transaction_id`` survives: the highest source LSN (``_cdc_version``); rows
    without a version (batch loads) rank below any CDC change of the same id. A
    surviving ``d`` is a delete: the id is returned in ``deleted ids`` and dropped
    from the upserts. ``ingested_at`` is not used to order CDC changes, because an
    update keeps the original ingestion time.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if CDC_OP not in bronze.columns:
        return bronze, None
    # Batch rows keep the Silver cleaner's rule (newest business ingested_at);
    # _ingested_at (the DP1 load stamp) only breaks remaining ties.
    keys = [F.col(CDC_VERSION).desc_nulls_last(), F.col("ingested_at").desc()]
    if INGESTED_AT in bronze.columns:
        keys.append(F.col(INGESTED_AT).desc())
    order = Window.partitionBy("transaction_id").orderBy(*keys)
    latest = bronze.withColumn("_rank", F.row_number().over(order)).filter("_rank = 1").drop("_rank")
    deleted = latest.filter(F.col(CDC_OP) == "d").select("transaction_id")
    return latest.filter(F.col(CDC_OP).isNull() | (F.col(CDC_OP) != "d")), deleted


def _require_cdc_contract(batch: "DataFrame", source: str) -> None:
    from pyspark.sql import functions as F

    if CDC_OP not in batch.columns:
        return
    if CDC_VERSION not in batch.columns:
        raise StageError(f"{source}: {CDC_OP} requires {CDC_VERSION}")
    bad = batch.filter(F.col(CDC_OP).isNotNull() & (~F.col(CDC_OP).isin("c", "r", "u", "d")
                                                    | F.col(CDC_VERSION).isNull())).limit(1).count()
    if bad:
        raise StageError(f"{source}: CDC rows need op in c/r/u/d and a source version")


def prepare_silver(table: str, bronze: "DataFrame") -> "DataFrame":
    """Bronze rows (full table or a change batch) -> cleaned Silver rows."""
    cleaner = _cleaners()[table]
    if table in REFERENCE_KEYS:
        bronze = _latest_per_key(bronze, REFERENCE_KEYS[table])
    return cleaner(_drop_internal(bronze))


def _require_target_absent(spark, layout: LakehouseLayout, zone: str, tables, overwrite_existing: bool) -> None:
    present = [t for t in tables if dio.table_exists(spark, layout.table_uri(zone, t))]
    if present and not overwrite_existing:
        raise StageError(f"mode=full would replace existing {zone} tables {present}; "
                         "pass overwrite_existing for an approved rebuild")


def _inserts(changes: "DataFrame") -> "DataFrame":
    from pyspark.sql import functions as F

    return changes.filter(F.col("_change_type") == "insert").drop(*dio.CDF_COLUMNS)


def _changed_rows(changes: "DataFrame") -> "DataFrame":
    """Every row image a change touched: inserts, deletes, pre- and post-update images.

    Pre-images matter: a transaction whose timestamp moved affects its old date and time too.
    """
    return changes.drop(*dio.CDF_COLUMNS)


# =====================================================================  DP1
def read_local_source(spark, source_dir: Path, include_merchant_history: bool) -> dict[str, "DataFrame"]:
    """Local fixture source: one ``<table>.parquet`` per table (offline generator layout)."""
    from data_platform.ingestion.spark.source_to_bronze import combine_transaction_versions

    read = lambda name: spark.read.parquet(str(source_dir / f"{name}.parquet"))  # noqa: E731
    tables = {t: read(t) for t in ("users", "accounts", "merchants", "devices", "balance_snapshots",
                                   "login_events", "fraud_labels")}
    if include_merchant_history:
        tables[MERCHANT_HISTORY] = read(MERCHANT_HISTORY)
    tables["transactions"] = combine_transaction_versions(read("transactions_v1"), read("transactions_v2"))
    return tables


def read_manifest_source(spark, manifest_uri: str, dataset_version: str) -> tuple[dict[str, "DataFrame"], dict]:
    """Canonical source: the existing manifest contract and file listing of DP1."""
    from data_platform.ingestion.spark import source_to_bronze as s2b

    manifest = s2b.validate_source_manifest(
        s2b._download_json(manifest_uri), expected_dataset_version=dataset_version,
        merchant_history=s2b.expected_merchant_history(dataset_version),
    )
    physical = {t: spark.read.parquet(*s2b.source_file_uris(manifest_uri, manifest, t))
                for t in s2b.manifest_physical_tables(manifest)}
    logical = {t: physical[t] for t in s2b.manifest_bronze_tables(manifest) if t != "transactions"}
    logical["transactions"] = s2b.combine_transaction_versions(physical["transactions_v1"], physical["transactions_v2"])
    expected = {t: (int(manifest["physical_transactions"]) if t == "transactions" else int(manifest["tables"][t]["rows"]))
                for t in logical}
    return logical, expected


def dp1_full(spark, layout, run: RunContext, sources: dict[str, "DataFrame"], *,
             expected_rows: dict[str, int] | None = None, overwrite_existing: bool = False) -> StageResult:
    from pyspark.sql import functions as F

    _require_target_absent(spark, layout, "bronze", sources, overwrite_existing)
    result = StageResult("dp1", "full", source_versions={})
    stamp = F.lit(run.started_at).cast("timestamp")
    for table, frame in sorted(sources.items()):
        uri = layout.table_uri("bronze", table)
        dio.overwrite(spark, frame.withColumn(INGESTED_AT, stamp), uri,
                      metadata=run.commit_metadata(table=f"bronze.{table}"))
        rows = dio.read_at(spark, uri).count()
        if expected_rows and rows != expected_rows[table]:
            raise gates.GateError(f"bronze.{table}: read-back {rows} rows, source contract {expected_rows[table]}")
        result.output_versions[f"bronze.{table}"] = dio.current_version(spark, uri)
        result.details[f"bronze.{table}.rows"] = rows
    return result


def dp1_incremental(spark, layout, run: RunContext, progress: dict | None,
                    bronze_tables: tuple[str, ...]) -> StageResult:
    """Append new landing-table commits to Bronze once.

    Landing contract (``bronze/<table>_cdc``, written by the Flink CDC landing job
    ``streaming/flink/cdc_landing_job.py`` or a backfill): an append-only Delta table
    (with Change Data Feed, or a plain (1,2) table whose appended files are read), the
    Bronze columns of ``<table>`` (without ``_ingested_at``) and, for transactions,
    the optional ``_cdc_*``/``_kafka_*`` columns, which Bronze keeps.
    """
    from pyspark.sql import functions as F

    previous = (progress or {}).get("source_versions", {})
    result = StageResult("dp1", "incremental")
    stamp = F.lit(run.started_at).cast("timestamp")
    for table in bronze_tables:
        landing = layout.landing_uri(table)
        key = f"bronze.{table}_cdc"
        try:  # a (1,2) CDC landing table has no CDF: its appended files are the changes
            changes, version = dio.changes_since(spark, landing, previous.get(key), allow_append_only=True)
        except ValueError as error:
            raise StageError(str(error)) from error
        result.source_versions[key] = version if version is not None else previous.get(key)
        if changes is None:
            continue
        kinds = {r["_change_type"] for r in changes.select("_change_type").distinct().collect()}
        if kinds - {"insert"}:
            raise StageError(f"{landing} must be append-only; found change types {sorted(kinds)}")
        target_uri = layout.table_uri("bronze", table)
        if not dio.table_exists(spark, target_uri):
            raise StageError(f"bronze.{table} does not exist; run DP1 mode=full first")
        target = dio.read_at(spark, target_uri)
        inserts = _inserts(changes)
        cdc = ([c for c in (*CDC_COLUMNS, *CDC_AUDIT_COLUMNS) if c in inserts.columns]
               if table == "transactions" else [])
        batch = inserts.drop(*[c for c in inserts.columns if c.startswith("_") and c not in cdc])
        _require_cdc_contract(batch, landing)
        missing = sorted(set(target.columns) - {INGESTED_AT, *CDC_COLUMNS, *CDC_AUDIT_COLUMNS} - set(batch.columns))
        extra = sorted(set(batch.columns) - set(target.columns) - set(cdc))
        if missing or extra:
            raise StageError(f"{landing} does not match bronze.{table}: missing={missing} extra={extra}")
        types = {f.name: f.dataType for f in target.schema.fields}
        columns = [f.name for f in target.schema.fields] + [c for c in cdc if c not in types]
        if CDC_VERSION in cdc:
            batch, duplicates = _new_cdc_changes(batch, target, landing)
            result.details[f"bronze.{table}.cdc_duplicates_skipped"] = duplicates
        batch = batch.withColumn(INGESTED_AT, stamp)
        for name in columns:
            if name not in batch.columns:  # CDC columns of the table, absent from a batch load
                batch = batch.withColumn(name, F.lit(None).cast(types[name]))
        aligned = batch.select(*[F.col(c).cast(types[c]) if c in types else F.col(c) for c in columns])
        rows = aligned.count()
        if rows == 0:  # every change was already in Bronze: nothing to commit, progress still advances
            continue
        dio.append_idempotent(spark, aligned, target_uri, app_id=f"ewallet-dp1:{table}", txn_version=version,
                              metadata=run.commit_metadata(table=f"bronze.{table}", landing_version=version),
                              merge_schema=bool(set(cdc) - set(types)))
        result.output_versions[f"bronze.{table}"] = dio.current_version(spark, target_uri)
        result.details[f"bronze.{table}.appended_rows"] = rows
    if not result.output_versions:
        result.skipped = True
    return result


def _new_cdc_changes(batch: "DataFrame", target: "DataFrame", source: str) -> tuple["DataFrame", int]:
    """Keep each source change ``(transaction_id, _cdc_version)`` once.

    A change is identified by its transaction and source LSN (contracts/cdc.py). Kafka
    redelivery or a landing replay repeats it: the copy inside the batch and any change
    Bronze already holds (a rerun after a crash between the Bronze commit and the
    progress record) are skipped; the first delivery (lowest Kafka partition/offset) is
    the copy kept, so its provenance is recorded. Two different row images with the
    same identity break the contract and stop the stage (the audit columns are not part
    of the image: a redelivery has another offset). Ordering between versions stays the
    LSN, applied when DP2 resolves the changes (``resolve_transaction_changes``).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    key = ["transaction_id", CDC_VERSION]
    changes = batch.filter(F.col(CDC_VERSION).isNotNull())
    image = [c for c in changes.columns if c not in CDC_AUDIT_COLUMNS]
    conflicts = (changes.groupBy(*key).agg(F.countDistinct(F.sha2(F.to_json(F.struct(*image)), 256))
                                           .alias("images")).filter("images > 1").limit(1).collect())
    if conflicts:
        raise StageError(f"{source}: change {conflicts[0]['transaction_id']}@{conflicts[0][CDC_VERSION]} "
                         "has two different row images")
    delivery = [F.col(c).asc_nulls_last() for c in ("_kafka_partition", "_kafka_offset") if c in changes.columns]
    first = Window.partitionBy(*key).orderBy(*delivery) if delivery else Window.partitionBy(*key).orderBy(*key)
    unique = changes.withColumn("_first", F.row_number().over(first)).filter("_first = 1").drop("_first")
    if CDC_VERSION in target.columns:
        known = target.filter(F.col(CDC_VERSION).isNotNull()).select(*key)
        unique = unique.join(known.join(unique.select(*key), key, "left_semi"), key, "left_anti")
    kept = unique.unionByName(batch.filter(F.col(CDC_VERSION).isNull()))
    return kept, batch.count() - kept.count()


# =====================================================================  DP2 Silver
def dp2_silver(spark, layout, run: RunContext, progress: dict | None, *,
               include_merchant_history: bool, overwrite_existing: bool = False) -> StageResult:
    from pyspark.sql import functions as F

    tables = silver_tables(include_merchant_history)
    result = StageResult("dp2", run.mode)
    previous = (progress or {}).get("source_versions", {})
    if run.mode == "full":
        _require_target_absent(spark, layout, "silver", tables, overwrite_existing)
    touched: dict[str, "DataFrame"] = {}
    cdc_deleted = None  # transaction ids deleted by CDC: their fraud labels go too (no orphan labels)
    for table in tables:
        bronze_uri = layout.table_uri("bronze", table)
        if not dio.table_exists(spark, bronze_uri):
            raise StageError(f"bronze.{table} is missing")
        silver_uri = layout.table_uri("silver", table)
        meta = run.commit_metadata(table=f"silver.{table}")
        if run.mode == "full":
            version = dio.current_version(spark, bronze_uri)
            bronze = dio.read_at(spark, bronze_uri, version)
            if table == "transactions":
                bronze, cdc_deleted = resolve_transaction_changes(bronze)  # deleted ids are simply absent
            elif table == "fraud_labels" and cdc_deleted is not None:
                bronze = bronze.join(cdc_deleted, "transaction_id", "left_anti")
            cleaned = prepare_silver(table, bronze)
            dio.overwrite(spark, cleaned, silver_uri, metadata=meta, partition_by=SILVER_PARTITIONS.get(table, ()))
            result.source_versions[f"bronze.{table}"] = version
            touched[table] = dio.read_at(spark, silver_uri)
            continue
        changes, version = dio.changes_since(spark, bronze_uri, previous.get(f"bronze.{table}"))
        result.source_versions[f"bronze.{table}"] = version
        if changes is None:
            continue
        if table == "transactions":
            upserts, deleted = resolve_transaction_changes(_inserts(changes))
            versioned = upserts.filter(F.col(CDC_VERSION).isNotNull()) if deleted is not None else None
            legacy = upserts.filter(F.col(CDC_VERSION).isNull()) if deleted is not None else upserts
            cleaned = prepare_silver(table, legacy)
            dio.merge_upsert(spark, cleaned, silver_uri, keys=("transaction_id",), metadata=meta,
                             partition_by=SILVER_PARTITIONS[table], update_condition="s.ingested_at > t.ingested_at")
            keys = cleaned.select("transaction_id")
            if versioned is not None:
                # Source order is the LSN (already resolved): apply regardless of ingested_at.
                corrected = prepare_silver(table, versioned)
                dio.merge_upsert(spark, corrected, silver_uri, keys=("transaction_id",), metadata=meta,
                                 partition_by=SILVER_PARTITIONS[table])
                if not deleted.isEmpty():
                    dio.delete_keys(spark, deleted, silver_uri, keys=("transaction_id",), metadata=meta)
                    cdc_deleted = deleted
                result.details["silver.transactions.cdc_deletes"] = deleted.count()
                keys = keys.unionByName(corrected.select("transaction_id"))
                cleaned = cleaned.unionByName(corrected)
            touched[table] = dio.read_at(spark, silver_uri).join(keys.distinct(), "transaction_id", "left_semi")
        elif table == MERCHANT_HISTORY:
            cleaned = prepare_silver(table, _inserts(changes))
            dio.merge_upsert(spark, cleaned, silver_uri, keys=tuple(cleaned.columns), metadata=meta, insert_only=True)
        else:
            cleaned = prepare_silver(table, _inserts(changes))
            dio.merge_upsert(spark, cleaned, silver_uri, keys=REFERENCE_KEYS[table], metadata=meta,
                             partition_by=SILVER_PARTITIONS.get(table, ()))
            touched[table] = dio.read_at(spark, silver_uri)  # small tables: validate whole
        result.details[f"silver.{table}.changed_bronze_rows"] = cleaned.count()
    labels_uri = layout.table_uri("silver", "fraud_labels")
    if run.mode != "full" and cdc_deleted is not None and dio.table_exists(spark, labels_uri):
        dio.delete_keys(spark, cdc_deleted, labels_uri, keys=("transaction_id",),
                        metadata=run.commit_metadata(table="silver.fraud_labels", cascade="cdc_delete"))
        result.details["silver.fraud_labels.cdc_cascade_deletes"] = cdc_deleted.count()
        touched["fraud_labels"] = dio.read_at(spark, labels_uri)
    for table in tables:
        result.output_versions[f"silver.{table}"] = dio.current_version(spark, layout.table_uri("silver", table))
    gates.require(gates.silver_results(touched), f"dp2-silver-{run.mode}")
    if touched:  # cross-table rules on the persisted Silver tables
        current = {t: dio.read_at(spark, layout.table_uri("silver", t)) for t in tables}
        bronze_fraud = live_ids = None
        if "fraud_labels" in tables:
            bronze_fraud = dio.read_at(spark, layout.table_uri("bronze", "fraud_labels"))
            bronze_tx = dio.read_at(spark, layout.table_uri("bronze", "transactions"))
            _, all_deleted = resolve_transaction_changes(bronze_tx)
            if all_deleted is not None:  # the Bronze label population of transactions that still exist
                bronze_fraud = bronze_fraud.join(all_deleted, "transaction_id", "left_anti")
            if run.mode != "full" and CDC_VERSION in bronze_tx.columns:
                # Live CDC transactions arrive before their ground-truth label (owner decision 1).
                live_ids = bronze_tx.filter(F.col(CDC_VERSION).isNotNull()).select("transaction_id").distinct()
        gates.require(gates.silver_relationship_results(current, bronze_fraud, live_ids), f"dp2-silver-{run.mode}")
    return result


# =====================================================================  DP2 Gold
def _read_silver(spark, layout, tables) -> dict[str, "DataFrame"]:
    return {t: dio.read_at(spark, layout.table_uri("silver", t)) for t in tables}


def _date_list_predicate(column: str, dates: list) -> str:
    return f"{column} IN ({', '.join(repr(str(d)) for d in dates)})"


def dp2_gold(spark, layout, run: RunContext, progress: dict | None, *, include_merchant_history: bool,
             overwrite_existing: bool = False) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    from data_platform.processing.spark.gold.analytics_builder import build_opt_merchant_performance
    from data_platform.processing.spark.gold.dimension_builder import (
        build_dim_account, build_dim_date, build_dim_device, build_dim_merchant_scd2, build_dim_user,
        current_merchants)
    from data_platform.processing.spark.gold.fact_builder import (
        build_fact_balance_snapshot, build_fact_login_events, build_fact_transactions)
    from data_platform.processing.spark.gold.feature_builder import build_feat_user_90d
    from data_platform.processing.spark.gold.materialization import materialization_metadata
    from data_platform.processing.spark.gold.obt_builder import build_obt_transaction_enriched
    from data_platform.storage.scripts.config import core_gold_tables

    if not include_merchant_history:
        raise ValueError("Gold needs silver.merchant_history: dim_merchant_scd2 is the only merchant dimension")
    gold_tables = core_gold_tables(include_merchant_history)
    full = run.mode == "full"
    if full:
        _require_target_absent(spark, layout, "gold", gold_tables, overwrite_existing)
    silver = _read_silver(spark, layout, silver_tables(include_merchant_history))
    uri = lambda t: layout.table_uri("gold", t)  # noqa: E731
    meta = lambda t, **x: run.commit_metadata(table=f"gold.{t}", **x)  # noqa: E731
    previous = (progress or {}).get("output_versions", {})

    def changes(table: str):
        df, _ = dio.changes_since(spark, layout.table_uri("silver", table), previous.get(f"silver.{table}"))
        return None if df is None else _changed_rows(df)

    if full:
        changed = {t: True for t in silver}
        tx_dates = login_dates = snap_dates = None
        history_ids = None
    else:
        delta = {t: changes(t) for t in silver}
        changed = {t: (df is not None and not df.isEmpty()) for t, df in delta.items()}
        tx_dates = affected_dates(r[0] for r in delta["transactions"].select("event_date").distinct().collect()) \
            if changed["transactions"] else []
        login_dates = affected_dates(r[0] for r in delta["login_events"].select("login_date").distinct().collect()) \
            if changed["login_events"] else []
        snap_dates = affected_dates(r[0] for r in delta["balance_snapshots"].select("snapshot_date").distinct().collect()) \
            if changed["balance_snapshots"] else []
        history_ids = ([r[0] for r in delta[MERCHANT_HISTORY].select("merchant_id").distinct().collect()]
                       if changed.get(MERCHANT_HISTORY) else [])
    details: dict[str, object] = {"changed_silver": sorted(t for t, v in changed.items() if v)}
    if not full and not any(changed.values()):
        # Nothing new since the last validated run: no writes, state already gated.
        return {"output_versions": {f"gold.{t}": dio.current_version(spark, uri(t)) for t in gold_tables},
                "details": {**details, "skipped": True}}

    dims = {
        "dim_user": (build_dim_user, ("users",)), "dim_account": (build_dim_account, ("accounts",)),
        "dim_device": (build_dim_device, ("devices",)),
    }
    dim_changed = False
    for table, (builder, inputs) in dims.items():
        if any(changed[i] for i in inputs):
            dio.overwrite(spark, builder(*(silver[i] for i in inputs)), uri(table), metadata=meta(table))
            dim_changed = True
    if any(changed[t] for t in ("transactions", "login_events", "balance_snapshots")):
        dio.overwrite(spark, build_dim_date(silver["transactions"], silver["login_events"], silver["balance_snapshots"]),
                      uri("dim_date"), metadata=meta("dim_date"))

    if full or history_ids:
        if full:
            dio.overwrite(spark, build_dim_merchant_scd2(silver[MERCHANT_HISTORY]), uri(MERCHANT_SCD2),
                          metadata=meta(MERCHANT_SCD2))
        else:
            # SCD2 is a pure function of one merchant's snapshot set: rebuild the affected
            # merchants from their full history and swap exactly their versions.
            ids = spark.createDataFrame([(i,) for i in history_ids], "merchant_id STRING")
            rebuilt = build_dim_merchant_scd2(silver[MERCHANT_HISTORY].join(ids, "merchant_id", "left_semi"))
            id_list = ", ".join(repr(i) for i in history_ids)
            dio.merge_upsert(spark, rebuilt, uri(MERCHANT_SCD2), keys=("merchant_id", "valid_from_ts"),
                             metadata=meta(MERCHANT_SCD2, merchants=len(history_ids)),
                             delete_unmatched_where=f"t.merchant_id IN ({id_list})")
        details["scd2_merchants_rebuilt"] = "all" if full else len(history_ids)
        dim_changed = True  # the OBT and merchant analytics read the current SCD2 version

    def replace_dates(table, frame, column, dates, partition):
        if full:
            dio.overwrite(spark, frame, uri(table), metadata=meta(table), partition_by=(partition,))
        elif dates:
            dio.overwrite(spark, frame.filter(F.col(column).isin(dates)), uri(table),
                          metadata=meta(table, dates=len(dates)), replace_where=_date_list_predicate(column, dates))

    tx_src = silver["transactions"] if full else silver["transactions"].filter(F.col("event_date").isin(tx_dates or []))
    if full or tx_dates:
        replace_dates("fact_transactions", build_fact_transactions(tx_src), "event_date", tx_dates, "event_date")
    if full or login_dates:
        src = silver["login_events"] if full else silver["login_events"].filter(F.col("login_date").isin(login_dates))
        replace_dates("fact_login_events", build_fact_login_events(src), "event_date", login_dates, "event_date")
    if full or snap_dates:
        src = silver["balance_snapshots"] if full else silver["balance_snapshots"].filter(
            F.col("snapshot_date").isin(snap_dates))
        replace_dates("fact_balance_snapshot", build_fact_balance_snapshot(src), "snapshot_date", snap_dates,
                      "snapshot_date")

    gold = lambda t: dio.read_at(spark, uri(t))  # noqa: E731
    if full or dim_changed or tx_dates:
        fact = gold("fact_transactions")
        obt_rebuild = full or dim_changed
        fact_scope = fact if obt_rebuild else fact.filter(F.col("event_date").isin(tx_dates))
        obt = build_obt_transaction_enriched(fact_scope, gold("dim_user"), gold("dim_account"), gold("dim_device"),
                                             current_merchants(gold(MERCHANT_SCD2)), gold("dim_date"))
        if obt_rebuild:
            dio.overwrite(spark, obt, uri("obt_transaction_enriched"), metadata=meta("obt_transaction_enriched"),
                          partition_by=("event_date",))
        else:
            dio.overwrite(spark, obt, uri("obt_transaction_enriched"), metadata=meta("obt_transaction_enriched"),
                          replace_where=_date_list_predicate("event_date", tx_dates))
        details["obt"] = "rebuilt" if obt_rebuild else f"{len(tx_dates)} dates"

    feat_user_90d_clock = None
    if full or changed["transactions"] or changed["users"]:
        feat_user_90d_clock = run.started_at
        fact = gold("fact_transactions").persist(StorageLevel.DISK_ONLY)
        try:
            reference = fact.agg(F.max("timestamp").alias("m")).first()["m"]
            dio.overwrite(spark, build_feat_user_90d(fact, gold("dim_user"), reference_timestamp=reference,
                                                     materialized_at=run.started_at),
                          uri("feat_user_90d"), metadata=materialization_metadata(run.started_at))
        finally:
            fact.unpersist()
    if full or changed["transactions"] or history_ids:
        dio.overwrite(spark, build_opt_merchant_performance(gold("fact_transactions"),
                                                                   current_merchants(gold(MERCHANT_SCD2))),
                      uri("opt_merchant_performance"), metadata=meta("opt_merchant_performance"))

    # ---------------------------------------------------------------- gates
    persisted = {t: gold(t) for t in gold_tables if t != MERCHANT_SCD2}
    results = gates.gold_results(
        persisted, silver,
        merchant_scd2=gold(MERCHANT_SCD2),
        merchant_history=silver.get(MERCHANT_HISTORY), feat_user_90d_clock=feat_user_90d_clock,
    )
    if not full:
        results += gates.date_partition_integrity(persisted["fact_transactions"], silver["transactions"],
                                                  date_column="event_date", silver_date_column="event_date",
                                                  key="transaction_id", dates=tx_dates, table="fact_transactions")
    gates.require(results, f"dp2-gold-{run.mode}")
    versions = {f"gold.{t}": dio.current_version(spark, uri(t)) for t in gold_tables}
    details.update({"tx_dates": len(tx_dates or []), "dims_changed": dim_changed})
    return {"output_versions": versions, "details": details}


# =====================================================================  DP3
def _feature_inputs(silver_tx: "DataFrame", tail_start: datetime) -> "DataFrame":
    """Transactions of ``[A - 30 d, end]`` plus one seed row per account (latest earlier event)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from data_platform.processing.spark.lakehouse.windows import MAX_FEATURE_WINDOW

    input_start = tail_start - MAX_FEATURE_WINDOW
    columns = list(FEATURE_TRANSACTION_COLUMNS)
    recent = silver_tx.filter(F.col("timestamp") >= F.lit(input_start)).select(*columns)
    older = silver_tx.filter(F.col("timestamp") < F.lit(input_start)).select(*columns)
    latest = Window.partitionBy("account_id").orderBy(F.col("timestamp").desc())
    seeds = older.withColumn("_r", F.row_number().over(latest)).filter("_r = 1").drop("_r")
    return recent.unionByName(seeds)


def _tail_keys(silver_tx: "DataFrame", tail_start: datetime) -> dict[str, "DataFrame"]:
    """Expected (entity, event_timestamp) of the rewritten tail, straight from Silver."""
    from pyspark.sql import functions as F

    tail = silver_tx.filter(F.col("timestamp") >= F.lit(tail_start))
    pick = lambda df, key: df.select(F.col(key), F.col("timestamp").alias("event_timestamp")).distinct()  # noqa: E731
    return {
        "feat_user_behavior": pick(tail, "user_id"),
        "feat_account_behavior": pick(tail, "account_id"),
        "feat_device_behavior": pick(tail.filter(F.col("device_id").isNotNull()), "device_id"),
        "feat_merchant_behavior": pick(tail.filter((F.col("type") == "payment") & F.col("merchant_id").isNotNull()),
                                       "merchant_id"),
    }


def _removed_feature_keys(changed_rows: "DataFrame", silver_tx: "DataFrame", tail_start: datetime) -> dict:
    """(entity, event_timestamp) keys that changed transactions vacated.

    A deleted transaction, or one whose timestamp/entity moved, leaves feature
    rows at keys no current Silver transaction produces. Only those keys are
    deleted; every other row (including streaming rows for keys the batch does
    not know yet) is left alone.
    """
    changed = _tail_keys(changed_rows.select(*FEATURE_TRANSACTION_COLUMNS), tail_start)
    current = _tail_keys(silver_tx, tail_start)
    return {table: keys.subtract(current[table]) for table, keys in changed.items()}


def reconcile_features(spark, source: "DataFrame", uri: str, table: str, removed: "DataFrame | None", *,
                       metadata: str, target_condition: str | None) -> "DataFrame":
    """Controlled commit of DP3 corrections into one canonical feature table.

    1. delete every key of ``source`` that holds more than one row (a streaming
       insert that raced an earlier DP3 insert of the same key), so step 2
       leaves exactly one row per recomputed key;
    2. MERGE on ``(entity, event_timestamp)``: insert missing rows; update a row
       only when a feature value differs (``created`` is rewritten with it but
       does not by itself cause an update, so an unchanged tail is a no-op);
    3. delete exactly the ``removed`` keys absent from ``source``.

    DP3 is authoritative for every key it recomputes (the batch saw the final
    business state, so a stale or provisional streaming row at that key is
    corrected). Keys it does not recompute are never touched, and the streaming
    feature writer never updates an existing key, so a newer streaming row
    survives and a DP3 correction is not overwritten later. Retrying after a
    failure is safe: every step converges to the same state, so a commit conflict
    with a concurrent streaming append is retried here (bounded) instead of
    failing the paid stage.
    """
    from pyspark import StorageLevel

    key = (gates.ENTITY_KEYS[table], "event_timestamp")
    # Materialize once: the commit and the gate must see the same float values
    # (window sums over same-microsecond ties are not order-stable across runs).
    source = source.persist(StorageLevel.DISK_ONLY)
    source.count()
    retry_on_commit_conflict(lambda: _reconcile_once(spark, source, uri, key, removed, metadata=metadata,
                                                     target_condition=target_condition), what=table)
    return source


def retry_on_commit_conflict(action, *, what: str, attempts: int = 3):
    """Run ``action``; rerun it when Delta reports a concurrent commit (idempotent actions only).

    delta-rs appends (the streaming feature writer) carry no ``isBlindAppend`` flag, so
    Spark checks them against a MERGE's read set and may raise a concurrent-modification
    error. Nothing was committed by the failed attempt; the rerun reads the new snapshot.
    """
    from delta import exceptions as dx

    # The Python classes are siblings (no shared Delta base), so list them explicitly.
    conflicts = (dx.ConcurrentAppendException, dx.ConcurrentDeleteReadException, dx.ConcurrentDeleteDeleteException,
                 dx.ConcurrentWriteException, dx.DeltaConcurrentModificationException)
    for attempt in range(1, attempts + 1):
        try:
            return action()
        except conflicts:
            if attempt == attempts:
                raise
            logger.warning("%s: concurrent Delta commit, retrying (%d/%d)", what, attempt, attempts - 1)


def _reconcile_once(spark, source: "DataFrame", uri: str, key: tuple[str, str], removed: "DataFrame | None", *,
                    metadata: str, target_condition: str | None) -> None:
    target = dio.read_at(spark, uri).alias("t")
    if target_condition:
        target = target.filter(target_condition)
    duplicated = (target.join(source.select(*key), list(key), "left_semi").groupBy(*key).count()
                  .filter("count > 1").select(*key))
    if not duplicated.isEmpty():
        dio.delete_keys(spark, duplicated, uri, keys=key, metadata=metadata)
    dio.merge_upsert(spark, source, uri, keys=key, metadata=metadata, compare_exclude=("created",),
                     target_condition=target_condition)
    if removed is not None:
        vanished = removed.join(source.select(*key), list(key), "left_anti")
        if not vanished.isEmpty():
            dio.delete_keys(spark, vanished, uri, keys=key, metadata=metadata)


def dp3_features(spark, layout, run: RunContext, progress: dict | None, *, overwrite_existing: bool = False,
                 pit_sample_modulus: int = 1000, max_lateness: timedelta = DEFAULT_MAX_LATENESS,
                 allow_backfill: bool = False) -> StageResult:
    from pyspark.sql import functions as F

    from data_platform.processing.spark.gold.features.validation import validate_feature_columns
    from data_platform.processing.spark.gold.historical_feature_pipeline import feature_definitions

    result = StageResult("dp3", run.mode)
    tx_uri, dev_uri = layout.table_uri("silver", "transactions"), layout.table_uri("silver", "devices")
    tx_version, dev_version = dio.current_version(spark, tx_uri), dio.current_version(spark, dev_uri)
    if tx_version is None or dev_version is None:
        raise StageError("Silver transactions/devices are missing; run DP2 first")
    result.source_versions = {"silver.transactions": tx_version, "silver.devices": dev_version}
    silver_tx = dio.read_at(spark, tx_uri, tx_version)
    devices = dio.read_at(spark, dev_uri, dev_version)
    feat_uri = lambda t: layout.table_uri("features", t)  # noqa: E731
    meta = lambda t, **x: run.commit_metadata(table=f"features.{t}", **x)  # noqa: E731

    if run.mode == "full":
        _require_target_absent(spark, layout, "features", FEATURE_TABLES, overwrite_existing)
        for table, frame, required in feature_definitions(silver_tx.select(*FEATURE_TRANSACTION_COLUMNS), devices,
                                                          materialized_at=run.started_at):
            validate_feature_columns(frame, table, required)
            dio.overwrite(spark, frame, feat_uri(table), metadata=meta(table))
        features = {t: dio.read_at(spark, feat_uri(t)) for t in FEATURE_TABLES}
        dims = {t: dio.read_at(spark, layout.table_uri("gold", t))
                for t in ("dim_user", "dim_account", "dim_device", "dim_merchant_scd2")}
        gates.require(gates.feature_results_full(features, dims, silver_tx, pit_sample_modulus=pit_sample_modulus,
                                                 materialized_at=run.started_at), "dp3-full")
    else:
        previous = (progress or {}).get("source_versions", {})
        tx_changes, _ = dio.changes_since(spark, tx_uri, previous.get("silver.transactions"))
        dev_changes, _ = dio.changes_since(spark, dev_uri, previous.get("silver.devices"))
        times = ([as_utc(r[0]) for r in _changed_rows(tx_changes).agg(F.min("timestamp")).collect()]
                 if tx_changes is not None else [])
        device_changed = dev_changes is not None and not dev_changes.isEmpty()
        latest = as_utc(silver_tx.agg(F.max("timestamp")).first()[0])
        plan = plan_feature_recompute(times, latest_event_time=latest, device_changed=device_changed,
                                      max_lateness=max_lateness, allow_backfill=allow_backfill)
        if plan is None:
            result.skipped = True
            result.details["reason"] = "no transaction or device changes"
        else:
            inputs = _feature_inputs(silver_tx, plan.tail_start) if plan.tail_start is not None else None
            definitions = feature_definitions(
                inputs if inputs is not None else silver_tx.select(*FEATURE_TRANSACTION_COLUMNS),
                devices, materialized_at=run.started_at)
            removed = (_removed_feature_keys(_changed_rows(tx_changes), silver_tx, plan.tail_start)
                       if tx_changes is not None and plan.tail_start is not None else {})
            recomputed: dict[str, "DataFrame"] = {}
            for table, frame, required in definitions:
                validate_feature_columns(frame, table, required)
                if table == "feat_device_behavior" and plan.rebuild_device_table:
                    if inputs is not None:  # the tail input lacks older history: recompute all
                        frame = dict((t, f) for t, f, _ in feature_definitions(
                            silver_tx.select(*FEATURE_TRANSACTION_COLUMNS), devices,
                            materialized_at=run.started_at))[table]
                    source, scope, tail = frame, None, None
                elif plan.tail_start is not None:
                    source = frame.filter(F.col("event_timestamp") >= F.lit(plan.tail_start))
                    scope, tail = "t." + plan.predicate(), plan.tail_start.isoformat()
                else:
                    continue
                recomputed[table] = reconcile_features(
                    spark, source, feat_uri(table), table, removed.get(table),
                    metadata=meta(table, tail_start=tail, rebuilt=scope is None), target_condition=scope)
            features = {t: dio.read_at(spark, feat_uri(t)) for t in FEATURE_TABLES}
            gates.require(gates.feature_results_incremental(features, recomputed, silver_tx,
                                                            removed_keys=removed,
                                                            materialized_at=run.started_at,
                                                            pit_sample_modulus=pit_sample_modulus),
                          "dp3-incremental")
            result.details.update({"tail_start": plan.tail_start, "device_table_rebuilt": plan.rebuild_device_table})
    result.output_versions = {f"features.{t}": dio.current_version(spark, feat_uri(t)) for t in FEATURE_TABLES}
    return result


# =====================================================================  driver
def run_stage(spark: "SparkSession", layout: LakehouseLayout, run: RunContext, *,
              include_merchant_history: bool = True, overwrite_existing: bool = False,
              local_source_dir: Path | None = None, source_manifest_uri: str | None = None,
              pit_sample_modulus: int = 1000, max_lateness: timedelta = DEFAULT_MAX_LATENESS,
              allow_backfill: bool = False, fail_after_write: bool = False) -> StageResult:
    """Run one stage and record progress only after its writes and gates succeeded.

    ``fail_after_write`` is a test hook: raise after the writes, before progress, to
    prove that a retry is idempotent.
    """
    dio.configure_session(spark)
    progress = dio.read_progress(spark, layout, run.stage)
    bronze_tables = silver_tables(include_merchant_history)
    if run.stage == "dp1":
        if run.mode == "full":
            if source_manifest_uri:
                sources, expected = read_manifest_source(spark, source_manifest_uri, run.dataset_version)
            elif local_source_dir is not None:
                sources, expected = read_local_source(spark, local_source_dir, include_merchant_history), None
            else:
                raise StageError("mode=full DP1 needs a source manifest URI or a local source directory")
            result = dp1_full(spark, layout, run, sources, expected_rows=expected,
                              overwrite_existing=overwrite_existing)
        else:
            result = dp1_incremental(spark, layout, run, progress, bronze_tables)
    elif run.stage == "dp2":
        result = dp2_silver(spark, layout, run, progress, include_merchant_history=include_merchant_history,
                            overwrite_existing=overwrite_existing)
        gold = dp2_gold(spark, layout, run, progress, include_merchant_history=include_merchant_history,
                        overwrite_existing=overwrite_existing)
        result.output_versions.update(gold["output_versions"])
        result.details.update(gold["details"])
    else:
        result = dp3_features(spark, layout, run, progress, overwrite_existing=overwrite_existing,
                              pit_sample_modulus=pit_sample_modulus, max_lateness=max_lateness,
                              allow_backfill=allow_backfill)
    if fail_after_write:
        raise StageError("injected failure after write (test hook)")
    dio.record_progress(spark, layout, run, source_versions=result.source_versions,
                        output_versions=result.output_versions, details=result.details,
                        completed_at=datetime.now(timezone.utc))
    logger.info("stage %s %s complete: %s", run.stage, run.mode, result.details)
    return result
