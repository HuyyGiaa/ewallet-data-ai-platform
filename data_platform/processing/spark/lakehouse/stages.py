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
DP3 features           tail recompute ``event_timestamp >= A`` (see ``windows.py``)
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

    Landing contract (``bronze/<table>_cdc``, written by the M2 history-archiver or a
    backfill): append-only Delta with Change Data Feed, the Bronze columns of
    ``<table>`` (without ``_ingested_at``) and optional ``_cdc_*`` metadata columns.
    """
    from pyspark.sql import functions as F

    previous = (progress or {}).get("source_versions", {})
    result = StageResult("dp1", "incremental")
    stamp = F.lit(run.started_at).cast("timestamp")
    for table in bronze_tables:
        landing = layout.landing_uri(table)
        key = f"bronze.{table}_cdc"
        changes, version = dio.changes_since(spark, landing, previous.get(key))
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
        batch = _drop_internal(_inserts(changes))
        missing = sorted(set(target.columns) - {INGESTED_AT} - set(batch.columns))
        extra = sorted(set(batch.columns) - set(target.columns))
        if missing or extra:
            raise StageError(f"{landing} does not match bronze.{table}: missing={missing} extra={extra}")
        aligned = batch.withColumn(INGESTED_AT, stamp).select(
            *[F.col(f.name).cast(f.dataType) for f in target.schema.fields])
        rows = aligned.count()
        dio.append_idempotent(spark, aligned, target_uri, app_id=f"ewallet-dp1:{table}", txn_version=version,
                              metadata=run.commit_metadata(table=f"bronze.{table}", landing_version=version))
        result.output_versions[f"bronze.{table}"] = dio.current_version(spark, target_uri)
        result.details[f"bronze.{table}.appended_rows"] = rows
    if not result.output_versions:
        result.skipped = True
    return result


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
    for table in tables:
        bronze_uri = layout.table_uri("bronze", table)
        if not dio.table_exists(spark, bronze_uri):
            raise StageError(f"bronze.{table} is missing")
        silver_uri = layout.table_uri("silver", table)
        meta = run.commit_metadata(table=f"silver.{table}")
        if run.mode == "full":
            version = dio.current_version(spark, bronze_uri)
            cleaned = prepare_silver(table, dio.read_at(spark, bronze_uri, version))
            dio.overwrite(spark, cleaned, silver_uri, metadata=meta, partition_by=SILVER_PARTITIONS.get(table, ()))
            result.source_versions[f"bronze.{table}"] = version
            touched[table] = dio.read_at(spark, silver_uri)
            continue
        changes, version = dio.changes_since(spark, bronze_uri, previous.get(f"bronze.{table}"))
        result.source_versions[f"bronze.{table}"] = version
        if changes is None:
            continue
        cleaned = prepare_silver(table, _inserts(changes))
        if table == "transactions":
            dio.merge_upsert(spark, cleaned, silver_uri, keys=("transaction_id",), metadata=meta,
                             partition_by=SILVER_PARTITIONS[table], update_condition="s.ingested_at > t.ingested_at")
            keys = cleaned.select("transaction_id").distinct()
            touched[table] = dio.read_at(spark, silver_uri).join(keys, "transaction_id", "left_semi")
        elif table == MERCHANT_HISTORY:
            dio.merge_upsert(spark, cleaned, silver_uri, keys=tuple(cleaned.columns), metadata=meta, insert_only=True)
        else:
            dio.merge_upsert(spark, cleaned, silver_uri, keys=REFERENCE_KEYS[table], metadata=meta,
                             partition_by=SILVER_PARTITIONS.get(table, ()))
            touched[table] = dio.read_at(spark, silver_uri)  # small tables: validate whole
        result.details[f"silver.{table}.changed_bronze_rows"] = cleaned.count()
    for table in tables:
        result.output_versions[f"silver.{table}"] = dio.current_version(spark, layout.table_uri("silver", table))
    gates.require(gates.silver_results(touched), f"dp2-silver-{run.mode}")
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
        build_dim_account, build_dim_date, build_dim_device, build_dim_merchant, build_dim_merchant_scd2, build_dim_user)
    from data_platform.processing.spark.gold.fact_builder import (
        build_fact_balance_snapshot, build_fact_login_events, build_fact_transactions)
    from data_platform.processing.spark.gold.feature_builder import build_feat_user_90d
    from data_platform.processing.spark.gold.materialization import materialization_metadata
    from data_platform.processing.spark.gold.obt_builder import build_obt_transaction_enriched
    from data_platform.storage.scripts.config import core_gold_tables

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
                       if include_merchant_history and changed.get(MERCHANT_HISTORY) else [])
    details: dict[str, object] = {"changed_silver": sorted(t for t, v in changed.items() if v)}
    if not full and not any(changed.values()):
        # Nothing new since the last validated run: no writes, state already gated.
        return {"output_versions": {f"gold.{t}": dio.current_version(spark, uri(t)) for t in gold_tables},
                "details": {**details, "skipped": True}}

    dims = {
        "dim_user": (build_dim_user, ("users",)), "dim_account": (build_dim_account, ("accounts",)),
        "dim_merchant": (build_dim_merchant, ("merchants",)), "dim_device": (build_dim_device, ("devices",)),
    }
    dim_changed = False
    for table, (builder, inputs) in dims.items():
        if any(changed[i] for i in inputs):
            dio.overwrite(spark, builder(*(silver[i] for i in inputs)), uri(table), metadata=meta(table))
            dim_changed = True
    if any(changed[t] for t in ("transactions", "login_events", "balance_snapshots")):
        dio.overwrite(spark, build_dim_date(silver["transactions"], silver["login_events"], silver["balance_snapshots"]),
                      uri("dim_date"), metadata=meta("dim_date"))

    if include_merchant_history and (full or history_ids):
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
                                             gold("dim_merchant"), gold("dim_date"))
        if obt_rebuild:
            dio.overwrite(spark, obt, uri("obt_transaction_enriched"), metadata=meta("obt_transaction_enriched"),
                          partition_by=("event_date",))
        else:
            dio.overwrite(spark, obt, uri("obt_transaction_enriched"), metadata=meta("obt_transaction_enriched"),
                          replace_where=_date_list_predicate("event_date", tx_dates))
        details["obt"] = "rebuilt" if obt_rebuild else f"{len(tx_dates)} dates"

    if full or changed["transactions"] or changed["users"]:
        fact = gold("fact_transactions").persist(StorageLevel.DISK_ONLY)
        try:
            reference = fact.agg(F.max("timestamp").alias("m")).first()["m"]
            dio.overwrite(spark, build_feat_user_90d(fact, gold("dim_user"), reference_timestamp=reference,
                                                     materialized_at=run.started_at),
                          uri("feat_user_90d"), metadata=materialization_metadata(run.started_at))
        finally:
            fact.unpersist()
    if full or changed["transactions"] or changed["merchants"]:
        dio.overwrite(spark, build_opt_merchant_performance(gold("fact_transactions"), gold("dim_merchant")),
                      uri("opt_merchant_performance"), metadata=meta("opt_merchant_performance"))

    # ---------------------------------------------------------------- gates
    persisted = {t: gold(t) for t in gold_tables if t != MERCHANT_SCD2}
    results = gates.gold_results(
        persisted, silver,
        merchant_scd2=gold(MERCHANT_SCD2) if include_merchant_history else None,
        merchant_history=silver.get(MERCHANT_HISTORY),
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
                for t in ("dim_user", "dim_account", "dim_device", "dim_merchant")}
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
            tail_tables: dict[str, "DataFrame"] = {}
            if plan.tail_start is not None:
                inputs = _feature_inputs(silver_tx, plan.tail_start)
                tail_tables = _tail_keys(silver_tx, plan.tail_start)
            definitions = feature_definitions(
                inputs if plan.tail_start is not None else silver_tx.select(*FEATURE_TRANSACTION_COLUMNS),
                devices, materialized_at=run.started_at)
            for table, frame, required in definitions:
                validate_feature_columns(frame, table, required)
                if table == "feat_device_behavior" and plan.rebuild_device_table:
                    full_frame = dict((t, f) for t, f, _ in feature_definitions(
                        silver_tx.select(*FEATURE_TRANSACTION_COLUMNS), devices,
                        materialized_at=run.started_at))[table]
                    dio.overwrite(spark, full_frame, feat_uri(table), metadata=meta(table, rebuilt=True))
                    tail_tables.pop(table, None)
                elif plan.tail_start is not None:
                    dio.overwrite(spark, frame.filter(F.col("event_timestamp") >= F.lit(plan.tail_start)),
                                  feat_uri(table), metadata=meta(table, tail_start=plan.tail_start.isoformat()),
                                  replace_where=plan.predicate())
            features = {t: dio.read_at(spark, feat_uri(t)) for t in FEATURE_TABLES}
            gates.require(gates.feature_results_incremental(features, tail_tables, silver_tx,
                                                            tail_start=plan.tail_start,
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
