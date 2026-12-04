"""Delta primitives for the stable lakehouse.

Delta is the only transaction mechanism used here:

* every new table gets Change Data Feed and explicit retention (session defaults);
* every write carries the run's commit metadata (``userMetadata``);
* Bronze appends are idempotent through Delta's own ``txnAppId``/``txnVersion``;
* MERGE, ``replaceWhere`` and snapshot overwrites give the same state when a run is
  repeated with the same inputs;
* progress is one plain Delta table, appended only after a stage passed its gates.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING

from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, RunContext

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

USER_METADATA_CONF = "spark.databricks.delta.commitInfo.userMetadata"
CDF_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")
# Time travel: the log is kept for a year. Data files of superseded versions are
# kept 30 days unless VACUUM is run with a shorter retention, which routine runs
# never do; older versions referenced by models must be preserved by policy.
TABLE_DEFAULTS = {
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
    "spark.databricks.delta.properties.defaults.logRetentionDuration": "interval 365 days",
    "spark.databricks.delta.properties.defaults.deletedFileRetentionDuration": "interval 30 days",
}


def configure_session(spark: "SparkSession") -> None:
    for key, value in TABLE_DEFAULTS.items():
        spark.conf.set(key, value)


def table_exists(spark: "SparkSession", uri: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, uri)


def current_version(spark: "SparkSession", uri: str) -> int | None:
    from delta.tables import DeltaTable

    if not table_exists(spark, uri):
        return None
    return int(DeltaTable.forPath(spark, uri).history(1).select("version").first()["version"])


def read_at(spark: "SparkSession", uri: str, version: int | None = None) -> "DataFrame":
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", int(version))
    return reader.load(uri)


@contextmanager
def commit_metadata(spark: "SparkSession", text: str):
    """Attach ``text`` to every Delta commit made inside the block (MERGE included)."""
    spark.conf.set(USER_METADATA_CONF, text)
    try:
        yield
    finally:
        spark.conf.unset(USER_METADATA_CONF)


def overwrite(
    spark: "SparkSession",
    df: "DataFrame",
    uri: str,
    *,
    metadata: str,
    partition_by: Sequence[str] = (),
    replace_where: str | None = None,
) -> None:
    """Snapshot overwrite, or a predicate-bounded replace of an existing table."""
    exists = table_exists(spark, uri)
    writer = df.write.format("delta").mode("overwrite" if exists else "errorifexists")
    if replace_where and exists:
        writer = writer.option("replaceWhere", replace_where)
    if partition_by and not exists:
        writer = writer.partitionBy(*partition_by)
    with commit_metadata(spark, metadata):
        writer.save(uri)


def append_idempotent(
    spark: "SparkSession",
    df: "DataFrame",
    uri: str,
    *,
    app_id: str,
    txn_version: int,
    metadata: str,
    partition_by: Sequence[str] = (),
    merge_schema: bool = False,
) -> None:
    """Append once per (app_id, txn_version); Delta skips a repeated pair.

    ``merge_schema`` lets the append add new nullable columns (CDC metadata).
    """
    writer = (
        df.write.format("delta").mode("append")
        .option("txnAppId", app_id).option("txnVersion", int(txn_version))
    )
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if partition_by and not table_exists(spark, uri):
        writer = writer.partitionBy(*partition_by)
    with commit_metadata(spark, metadata):
        writer.save(uri)


def _null_safe(prefix_a: str, prefix_b: str, columns: Iterable[str]) -> str:
    return " AND ".join(f"{prefix_a}.`{c}` <=> {prefix_b}.`{c}`" for c in columns)


def merge_upsert(
    spark: "SparkSession",
    source: "DataFrame",
    uri: str,
    *,
    keys: Sequence[str],
    metadata: str,
    partition_by: Sequence[str] = (),
    update_condition: str | None = None,
    insert_only: bool = False,
    delete_unmatched_where: str | None = None,
    compare_exclude: Sequence[str] = (),
    target_condition: str | None = None,
) -> None:
    """MERGE ``source`` into ``uri`` on null-safe ``keys``; creates the table if missing.

    Matched rows are updated only when ``update_condition`` holds and a non-key
    column really differs, so a repeated run commits no spurious updates.
    ``delete_unmatched_where`` deletes target rows in that scope with no source
    match (entity-scoped replacement, used for SCD2 versions).
    ``compare_exclude`` columns are written on update but do not by themselves
    trigger one (processing-time audit columns such as ``created``).
    ``target_condition`` is ANDed to the join condition (``t.``-qualified) so
    Delta can skip files outside the affected range.
    """
    from delta.tables import DeltaTable

    if not table_exists(spark, uri):
        overwrite(spark, source, uri, metadata=metadata, partition_by=partition_by)
        return
    non_keys = [c for c in source.columns if c not in keys and c not in compare_exclude]
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in non_keys) or "false"
    condition = f"({changed})" + (f" AND ({update_condition})" if update_condition else "")
    join = _null_safe("t", "s", keys) + (f" AND ({target_condition})" if target_condition else "")
    builder = DeltaTable.forPath(spark, uri).alias("t").merge(source.alias("s"), join)
    if not insert_only:
        builder = builder.whenMatchedUpdateAll(condition=condition)
    builder = builder.whenNotMatchedInsertAll()
    if delete_unmatched_where:
        builder = builder.whenNotMatchedBySourceDelete(condition=delete_unmatched_where)
    with commit_metadata(spark, metadata):
        builder.execute()


def delete_keys(spark: "SparkSession", keys_df: "DataFrame", uri: str, *, keys: Sequence[str], metadata: str) -> None:
    """Delete exactly the target rows whose ``keys`` appear in ``keys_df`` (one commit)."""
    from delta.tables import DeltaTable

    with commit_metadata(spark, metadata):
        (DeltaTable.forPath(spark, uri).alias("t").merge(keys_df.alias("s"), _null_safe("t", "s", keys))
         .whenMatchedDelete().execute())


def changes_since(spark: "SparkSession", uri: str, after_version: int | None, *,
                  allow_append_only: bool = False) -> tuple["DataFrame | None", int | None]:
    """Change Data Feed rows committed after ``after_version`` (inclusive of the latest).

    Returns ``(None, current)`` when nothing changed. ``after_version=None`` means the
    consumer has never processed this table: every row since version 0 is a change.
    ``allow_append_only`` accepts a table without CDF (the CDC landing table) and reads
    its appended files instead (:func:`appended_since`).
    """
    current = current_version(spark, uri)
    if current is None:
        return None, None
    start = 0 if after_version is None else int(after_version) + 1
    if start > current:
        return None, current
    if allow_append_only and not cdf_enabled(spark, uri):
        return appended_since(spark, uri, after_version, current), current
    df = (
        spark.read.format("delta").option("readChangeFeed", "true")
        .option("startingVersion", start).option("endingVersion", current).load(uri)
    )
    return df, current


def cdf_enabled(spark: "SparkSession", uri: str) -> bool:
    from delta.tables import DeltaTable

    properties = DeltaTable.forPath(spark, uri).detail().select("properties").first()[0] or {}
    return str(properties.get("delta.enableChangeDataFeed", "false")).lower() == "true"


def appended_since(spark: "SparkSession", uri: str, after_version: int | None, current: int) -> "DataFrame":
    """Rows of the data files added after ``after_version``, for an append-only table without CDF.

    The CDC landing table (protocol (1,2), written by the Flink delta connector) has no
    Change Data Feed. Its new rows are the rows of the files present at ``current`` but
    not at ``after_version``. Any file removed in between means the table was not
    append-only, which the landing contract forbids. Rows are shaped like CDF inserts.
    """
    from urllib.parse import unquote

    from pyspark.sql import functions as F

    name = uri.rstrip("/").rsplit("/", 1)[-1] + "/"

    def files(version: int) -> set[str]:
        frame = spark.read.format("delta").option("versionAsOf", version).load(uri)
        return {unquote(path).rsplit(name, 1)[-1] for path in frame.inputFiles()}

    now = files(current)
    before = files(int(after_version)) if after_version is not None else set()
    if before - now:
        raise ValueError(f"{uri} is not append-only: {len(before - now)} files were removed after "
                         f"version {after_version}")
    added = sorted(now - before)
    frame = spark.read.format("delta").option("versionAsOf", current).load(uri)
    relative = F.substring_index(F.expr("url_decode(_metadata.file_path)"), name, -1)
    return (frame.where(relative.isin(added)) if added else frame.limit(0)) \
        .withColumn("_change_type", F.lit("insert")) \
        .withColumn("_commit_version", F.lit(current).cast("long")) \
        .withColumn("_commit_timestamp", F.lit(None).cast("timestamp"))


def last_operation_metrics(spark: "SparkSession", uri: str) -> dict[str, str]:
    from delta.tables import DeltaTable

    row = DeltaTable.forPath(spark, uri).history(1).select("operation", "operationMetrics").first()
    return {"operation": row["operation"], **(row["operationMetrics"] or {})}


# ------------------------------------------------------------------ progress
PROGRESS_DDL = (
    "stage STRING, run_id STRING, mode STRING, dataset_version STRING, git_sha STRING, "
    "source_versions MAP<STRING, BIGINT>, output_versions MAP<STRING, BIGINT>, "
    "completed_at TIMESTAMP, details STRING"
)


def read_progress(spark: "SparkSession", layout: LakehouseLayout, stage: str) -> dict | None:
    """Latest successful run of ``stage``, or None when the stage never completed."""
    from pyspark.sql import functions as F

    if not table_exists(spark, layout.progress_uri):
        return None
    row = (
        spark.read.format("delta").load(layout.progress_uri)
        .filter(F.col("stage") == stage)
        .orderBy(F.col("completed_at").desc(), F.col("run_id").desc())
        .first()
    )
    if row is None:
        return None
    return {
        "run_id": row["run_id"], "mode": row["mode"], "dataset_version": row["dataset_version"],
        "source_versions": dict(row["source_versions"] or {}),
        "output_versions": dict(row["output_versions"] or {}),
        "completed_at": row["completed_at"],
    }


def record_progress(
    spark: "SparkSession",
    layout: LakehouseLayout,
    run: RunContext,
    *,
    source_versions: Mapping[str, int | None],
    output_versions: Mapping[str, int | None],
    details: Mapping[str, object],
    completed_at: datetime,
) -> None:
    row = [(
        run.stage, run.run_id, run.mode, run.dataset_version, run.git_sha,
        {k: int(v) for k, v in source_versions.items() if v is not None},
        {k: int(v) for k, v in output_versions.items() if v is not None},
        completed_at, json.dumps(details, sort_keys=True, default=str),
    )]
    df = spark.createDataFrame(row, PROGRESS_DDL)
    with commit_metadata(spark, run.commit_metadata(kind="progress")):
        df.write.format("delta").mode("append").save(layout.progress_uri)
