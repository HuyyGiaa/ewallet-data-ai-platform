"""Independent root-to-root comparison of two stable lakehouse roots (A4 parity).

It reuses no pipeline code: only Delta reads and plain Spark SQL. For each table in
both roots (Silver, Gold, features) it reports schema equality, row counts, primary
key uniqueness where the key is known, and the exact row multiset difference in both
directions after dropping processing-time audit columns and rounding doubles. It also
checks the SCD2 invariants of ``gold.dim_merchant_scd2`` and recomputes a sample of
``*_tx_count_1h`` features from the root's own Silver transactions (``[T-3600 s, T)``).
Exit 1 when any table differs or any invariant fails.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

AUDIT_COLUMNS = ("created", "created_timestamp", "_ingested_at")
KEYS = {
    "silver.transactions": ("transaction_id",), "silver.users": ("user_id",), "silver.accounts": ("account_id",),
    "silver.merchants": ("merchant_id",), "silver.devices": ("device_id",), "silver.fraud_labels": ("transaction_id",),
    "gold.dim_user": ("user_id",), "gold.dim_account": ("account_id",), "gold.dim_device": ("device_id",),
    "gold.dim_merchant": ("merchant_id",), "gold.dim_merchant_scd2": ("merchant_id", "valid_from_ts"),
    "gold.fact_transactions": ("transaction_id",), "gold.obt_transaction_enriched": ("transaction_id",),
    "gold.opt_merchant_performance": ("merchant_id",),
    "features.feat_user_behavior": ("user_id", "event_timestamp"),
    "features.feat_account_behavior": ("account_id", "event_timestamp"),
    "features.feat_device_behavior": ("device_id", "event_timestamp"),
    "features.feat_merchant_behavior": ("merchant_id", "event_timestamp"),
}
COUNT_1H = {"feat_user_behavior": ("user_id", "user_tx_count_1h", False),
            "feat_account_behavior": ("account_id", "account_tx_count_1h", False),
            "feat_device_behavior": ("device_id", "device_tx_count_1h", False),
            "feat_merchant_behavior": ("merchant_id", "merchant_tx_count_1h", True)}


def _tables(spark, root: str) -> list[str]:
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(root)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    names = []
    for zone in ("silver", "gold", "features"):
        zone_path = jvm.org.apache.hadoop.fs.Path(f"{root}/{zone}")
        if not fs.exists(zone_path):
            continue
        for status in fs.listStatus(zone_path):
            name = status.getPath().getName()
            if fs.exists(jvm.org.apache.hadoop.fs.Path(f"{root}/{zone}/{name}/_delta_log")):
                names.append(f"{zone}.{name}")
    return sorted(names)


def _normalised(frame, decimals: int):
    from pyspark.sql import functions as F

    frame = frame.drop(*[c for c in AUDIT_COLUMNS if c in frame.columns])
    for field in frame.schema.fields:
        if field.dataType.simpleString() in ("double", "float"):
            frame = frame.withColumn(field.name, F.round(F.col(field.name), decimals))
    return frame.select(*sorted(frame.columns))


def _tolerant_differences(left, right, keys, rel_tol: float) -> int:
    """Rows (matched by key) that differ beyond ``rel_tol`` in a double or at all in another column.

    Doubles that are sums of many large values (e.g. VND totals near 1e9) depend on the
    summation order, so an absolute rounding can split equal values at a rounding edge.
    """
    from pyspark.sql import functions as F

    a = left.drop(*[c for c in AUDIT_COLUMNS if c in left.columns]).alias("a")
    b = right.drop(*[c for c in AUDIT_COLUMNS if c in right.columns]).alias("b")
    differs = []
    for field in a.schema.fields:
        if field.name in keys:
            continue
        x, y = F.col(f"a.`{field.name}`"), F.col(f"b.`{field.name}`")
        if field.dataType.simpleString() in ("double", "float"):
            scale = F.greatest(F.abs(x), F.abs(y), F.lit(1.0))
            differs.append(~x.eqNullSafe(y) & (x.isNull() | y.isNull() | (F.abs(x - y) > F.lit(rel_tol) * scale)))
        else:
            differs.append(~x.eqNullSafe(y))
    joined = a.join(b, [F.col(f"a.`{k}`") == F.col(f"b.`{k}`") for k in keys], "full_outer")
    unmatched = F.lit(False)
    for k in keys:
        unmatched = unmatched | F.col(f"a.`{k}`").isNull() | F.col(f"b.`{k}`").isNull()
    condition = unmatched
    for d in differs:
        condition = condition | d
    return joined.where(condition).count()


def _duplicates(frame, keys) -> int:
    return frame.groupBy(*keys).count().where("count > 1").count()


def compare_table(spark, left_root: str, right_root: str, name: str, decimals: int, rel_tol: float = 1e-12) -> dict:
    zone, table = name.split(".", 1)
    left = spark.read.format("delta").load(f"{left_root}/{zone}/{table}")
    right = spark.read.format("delta").load(f"{right_root}/{zone}/{table}")
    a, b = _normalised(left, decimals), _normalised(right, decimals)
    result = {"schema_equal": a.schema.simpleString() == b.schema.simpleString(),
              "left_rows": left.count(), "right_rows": right.count(),
              "left_version": spark.sql(f"DESCRIBE HISTORY delta.`{left_root}/{zone}/{table}` LIMIT 1").first()["version"],
              "right_version": spark.sql(f"DESCRIBE HISTORY delta.`{right_root}/{zone}/{table}` LIMIT 1").first()["version"]}
    if result["schema_equal"]:
        result["left_only"] = a.exceptAll(b).count()
        result["right_only"] = b.exceptAll(a).count()
    keys = KEYS.get(name)
    if keys:
        result["key"] = list(keys)
        result["left_duplicate_keys"] = _duplicates(left, keys)
        result["right_duplicate_keys"] = _duplicates(right, keys)
        if result["schema_equal"] and (result["left_only"] or result["right_only"]):
            result["tolerant_differences"] = _tolerant_differences(left, right, keys, rel_tol)
            result["rel_tol"] = rel_tol
    exact = result["schema_equal"] and result["left_only"] == 0 and result["right_only"] == 0
    tolerant = result.get("tolerant_differences") == 0
    result["pass"] = (result["schema_equal"] and (exact or tolerant)
                      and result["left_rows"] == result["right_rows"]
                      and not result.get("left_duplicate_keys") and not result.get("right_duplicate_keys"))
    return result


def scd2_checks(spark, root: str) -> dict:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    scd2 = spark.read.format("delta").load(f"{root}/gold/dim_merchant_scd2")
    ordered = scd2.withColumn("next_from", F.lead("valid_from_ts").over(
        Window.partitionBy("merchant_id").orderBy("valid_from_ts")))
    checks = {
        "one_current_per_merchant": scd2.where("is_current").groupBy("merchant_id").count()
        .where("count != 1").count() + scd2.select("merchant_id").distinct()
        .join(scd2.where("is_current").select("merchant_id"), "merchant_id", "left_anti").count(),
        "current_iff_open_end": scd2.where("is_current != (valid_to_ts IS NULL)").count(),
        "contiguous_intervals": ordered.where("next_from IS NOT NULL AND (valid_to_ts IS NULL OR "
                                              "valid_to_ts != next_from)").count(),
        "positive_intervals": scd2.where("valid_to_ts IS NOT NULL AND valid_to_ts <= valid_from_ts").count(),
    }
    return {"violations": checks, "pass": not any(checks.values())}


def pit_checks(spark, root: str, modulus: int) -> dict:
    from pyspark.sql import functions as F

    tx = spark.read.format("delta").load(f"{root}/silver/transactions").select(
        "user_id", "account_id", "device_id", "merchant_id", "type", F.col("timestamp").alias("tx_ts"))
    results = {}
    for table, (key, feature, payments_only) in COUNT_1H.items():
        feats = spark.read.format("delta").load(f"{root}/features/{table}")
        sample = feats.where(F.pmod(F.xxhash64(key, "event_timestamp"), F.lit(modulus)) == 0) \
            .select(key, "event_timestamp", feature)
        source = tx.where((F.col("type") == "payment") & F.col("merchant_id").isNotNull()) if payments_only else tx
        window = source.select(key, "tx_ts").alias("t").join(sample.alias("s"), key).where(
            (F.col("t.tx_ts") >= F.col("s.event_timestamp") - F.expr("INTERVAL 3600 SECONDS"))
            & (F.col("t.tx_ts") < F.col("s.event_timestamp")))
        counts = window.groupBy(key, "event_timestamp").agg(F.count("*").alias("recomputed"))
        joined = sample.join(counts, [key, "event_timestamp"], "left").fillna({"recomputed": 0})
        mismatches = joined.where(F.col(feature) != F.col("recomputed")).count()
        results[table] = {"feature": feature, "sampled": joined.count(), "mismatches": mismatches}
    return {"tables": results, "pass": all(r["mismatches"] == 0 and r["sampled"] > 0 for r in results.values())}


def run(spark, left_root: str, right_root: str, *, decimals: int = 6, pit_modulus: int = 1000,
        tables: Sequence[str] | None = None) -> dict:
    left_tables, right_tables = _tables(spark, left_root), _tables(spark, right_root)
    names = list(tables) if tables else sorted(set(left_tables) & set(right_tables))
    report = {"left_root": left_root, "right_root": right_root, "decimals": decimals,
              "only_in_left": sorted(set(left_tables) - set(right_tables)),
              "only_in_right": sorted(set(right_tables) - set(left_tables)), "tables": {}}
    for name in names:
        report["tables"][name] = compare_table(spark, left_root, right_root, name, decimals)
    report["scd2"] = {side: scd2_checks(spark, root) for side, root in (("left", left_root), ("right", right_root))}
    report["pit"] = {side: pit_checks(spark, root, pit_modulus) for side, root in (("left", left_root),
                                                                                    ("right", right_root))}
    report["pass"] = (all(t["pass"] for t in report["tables"].values()) and not report["only_in_left"]
                      and not report["only_in_right"] and all(s["pass"] for s in report["scd2"].values())
                      and all(p["pass"] for p in report["pit"].values()))
    return report


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--left-root", required=True, help="root under test (for example the incremental root)")
    parser.add_argument("--right-root", required=True, help="independent reference root")
    parser.add_argument("--report-uri", help="where to write the JSON report (gs:// or file://)")
    parser.add_argument("--decimals", type=int, default=6)
    parser.add_argument("--pit-modulus", type=int, default=1000)
    parser.add_argument("--environment", choices=("local", "dev", "gcp"), default="local")
    parser.add_argument("--runtime-config-file")
    from data_platform.processing.spark.lakehouse.layout import add_runtime_arguments

    add_runtime_arguments(parser)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    from data_platform.config import load_runtime_config, load_runtime_config_file
    from data_platform.processing.spark.common.spark_session import create_spark_session
    from data_platform.processing.spark.lakehouse.cohort import _gcs_text
    from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, runtime_environ

    environ = runtime_environ(args)
    base = (load_runtime_config_file(Path(args.runtime_config_file), args.environment, environ=environ)
            if args.runtime_config_file else load_runtime_config(args.environment, environ=environ))
    layout = LakehouseLayout(args.left_root)
    spark = create_spark_session(app_name="ewallet-lakehouse-compare", stage="dp2-gold", optimized=True,
                                 runtime_config=layout.runtime_config(base))
    try:
        report = run(spark, args.left_root.rstrip("/"), args.right_root.rstrip("/"), decimals=args.decimals,
                     pit_modulus=args.pit_modulus)
    finally:
        spark.stop()
    text = json.dumps(report, indent=1, default=str, sort_keys=True)
    if args.report_uri:
        _gcs_text(args.report_uri, text)
    print(json.dumps({"compare": {"pass": report["pass"], "tables": {k: v["pass"] for k, v in report["tables"].items()},
                                  "scd2": {k: v["pass"] for k, v in report["scd2"].items()},
                                  "pit": {k: v["pass"] for k, v in report["pit"].items()}}}, sort_keys=True))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
