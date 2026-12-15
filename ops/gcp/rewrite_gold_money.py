"""Dataproc job: store Gold money as DECIMAL and remove the redundant dim_merchant.

Runs once on an existing Gold run root (``gs://.../gold``). For each money table:

1. profile the current version (row count, money sums, null counts, timestamp checksum);
2. stop before writing if a value does not fit the DECIMAL type;
3. overwrite the table in place with the money columns cast, same partitions;
4. profile the new version and stop if anything differs from step 1.

The old version stays in the Delta log, so ``RESTORE TABLE delta.`<path>` TO VERSION AS OF <n>``
rolls a table back. A table whose money columns are already DECIMAL is skipped, so a rerun
is safe. ``dim_merchant`` is deleted last, and only after every table passed.

The file is self-contained (no repository imports) so Dataproc needs no Python archive.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping

MONEY = "decimal(18,2)"
MONEY_COLUMNS: dict[str, dict[str, str]] = {
    "opt_merchant_performance": {"total_amount": "decimal(28,2)", "avg_amount": "decimal(22,6)"},
    "fact_balance_snapshot": {"closing_balance": MONEY},
    "fact_transactions": {"amount": MONEY, "old_balance": MONEY, "new_balance": MONEY},
    "obt_transaction_enriched": {"amount": MONEY, "old_balance": MONEY, "new_balance": MONEY},
}
TIMESTAMP_COLUMNS = ("timestamp", "ingested_at")


def profile(df, money: Mapping[str, str]) -> dict[str, str]:
    """Aggregates that must not change when only the money type changes.

    Sums are taken after casting to the target scale, so the old DOUBLE table and the
    new DECIMAL table must give exactly the same numbers.
    """
    from pyspark.sql import functions as F

    exprs = [F.count(F.lit(1)).alias("rows")]
    for column, target in money.items():
        scale = target.split(",")[1].rstrip(")")
        exprs.append(F.sum(F.col(column).cast(f"decimal(38,{scale})")).alias(f"sum_{column}"))
        exprs.append(F.sum(F.col(column).isNull().cast("long")).alias(f"nulls_{column}"))
    for column in TIMESTAMP_COLUMNS:
        if column in df.columns:
            micros = F.unix_micros(F.col(column)).cast("decimal(38,0)")
            exprs.append(F.sum(micros).alias(f"checksum_{column}"))
    row = df.agg(*exprs).first().asDict()
    return {key: str(value) for key, value in row.items()}


def overflow_count(df, money: Mapping[str, str]) -> int:
    """Rows whose value is not NULL but does not fit the target DECIMAL."""
    from pyspark.sql import functions as F

    bad = None
    for column, target in money.items():
        test = F.col(column).isNotNull() & F.col(column).cast(target).isNull()
        bad = test if bad is None else bad | test
    return df.filter(bad).count()


def rewrite_table(spark, path: str, money: Mapping[str, str]) -> dict[str, object]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    table = DeltaTable.forPath(spark, path)
    detail = table.detail().first()
    partitions = list(detail["partitionColumns"])
    version = table.history(1).first()["version"]
    current = spark.read.format("delta").option("versionAsOf", version).load(path)
    types = dict(current.dtypes)
    result: dict[str, object] = {"path": path, "partition_columns": partitions, "old_version": version}
    if all(types[column] == target for column, target in money.items()):
        result["status"] = "SKIPPED_ALREADY_DECIMAL"
        return result

    before = profile(current, money)
    bad = overflow_count(current, money)
    if bad:
        raise ValueError(f"{path}: {bad} rows do not fit the DECIMAL type; nothing written")

    columns = [F.col(name).cast(money[name]).alias(name) if name in money else F.col(name)
               for name in current.columns]
    writer = (current.select(*columns).write.format("delta").mode("overwrite")
              .option("overwriteSchema", "true"))
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.save(path)

    rewritten = spark.read.format("delta").load(path)
    after = profile(rewritten, money)
    new_types = dict(rewritten.dtypes)
    new_partitions = list(DeltaTable.forPath(spark, path).detail().first()["partitionColumns"])
    result.update(before=before, after=after, new_types={c: new_types[c] for c in money},
                  new_version=DeltaTable.forPath(spark, path).history(1).first()["version"])
    if before != after or new_partitions != partitions or any(new_types[c] != t for c, t in money.items()):
        result["status"] = "FAILED_CHECK"
        raise ValueError(f"{path}: check failed after rewrite: {json.dumps(result)}")
    result["status"] = "PASS"
    return result


def _fs(spark, path: str):
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()), jvm_path


def delete_dim_merchant(spark, gold_root: str) -> dict[str, object]:
    from delta.tables import DeltaTable

    path = f"{gold_root}/dim_merchant"
    fs, jvm_path = _fs(spark, path)
    if not fs.exists(jvm_path):
        return {"path": path, "status": "SKIPPED_ABSENT"}
    if not DeltaTable.isDeltaTable(spark, path):
        raise ValueError(f"{path} is not a Delta table; refusing to delete")
    rows = spark.read.format("delta").load(path).count()
    if not fs.delete(jvm_path, True):
        raise ValueError(f"could not delete {path}")
    return {"path": path, "rows_before_delete": rows, "status": "DELETED"}


def run(spark, gold_root: str, tables: list[str], drop_dim_merchant: bool) -> dict[str, object]:
    gold_root = gold_root.rstrip("/")
    if not gold_root.endswith("/gold"):
        raise ValueError("gold root must end with /gold")
    report: dict[str, object] = {"gold_root": gold_root, "tables": {}}
    for name in tables:
        report["tables"][name] = rewrite_table(spark, f"{gold_root}/{name}", MONEY_COLUMNS[name])
        print(json.dumps({name: report["tables"][name]}), flush=True)
    if drop_dim_merchant:
        report["dim_merchant"] = delete_dim_merchant(spark, gold_root)
        print(json.dumps({"dim_merchant": report["dim_merchant"]}), flush=True)
    return report


def write_text(spark, uri: str, text: str) -> None:
    fs, jvm_path = _fs(spark, uri)
    stream = fs.create(jvm_path, False)
    stream.write(bytearray(text.encode("utf-8")))
    stream.close()


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-root", required=True)
    parser.add_argument("--table", action="append", dest="tables", choices=sorted(MONEY_COLUMNS), required=True)
    parser.add_argument("--drop-dim-merchant", action="store_true")
    parser.add_argument("--report", required=True, help="where the JSON report is written (must not exist)")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("gold-money-decimal").getOrCreate()
    report = run(spark, args.gold_root, args.tables, args.drop_dim_merchant)
    write_text(spark, args.report, json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"report written to {args.report}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
