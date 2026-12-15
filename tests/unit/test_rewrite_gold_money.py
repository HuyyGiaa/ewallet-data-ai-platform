"""Local run of the Gold money rewrite on small Delta tables (needs PySpark + delta-spark pip)."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

from ops.gcp import rewrite_gold_money as job  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName("gold-money-test")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false"))
    session = delta.configure_spark_with_delta_pip(builder).getOrCreate()
    if "delta-spark" not in session.sparkContext.getConf().get("spark.jars", ""):
        # an earlier test started the JVM without the Delta jars
        pytest.skip("Delta is not on the running JVM; run this file on its own")
    yield session
    session.stop()


def _write(spark, root, name, rows, schema, partition=None):
    writer = spark.createDataFrame(rows, schema).write.format("delta")
    if partition:
        writer = writer.partitionBy(partition)
    writer.save(f"{root}/{name}")


def test_rewrite_casts_money_keeps_data_and_drops_dim_merchant(spark, tmp_path):
    root = f"file://{tmp_path}/gold"
    stamp = datetime(2026, 1, 1, 7, 29, 11, 743274, tzinfo=timezone.utc)
    _write(spark, root, "fact_transactions",
           [("t1", 10.25, 100.0, 89.75, stamp, stamp, date(2026, 1, 1)),
            ("t2", 0.1, None, 0.2, stamp, stamp, date(2026, 1, 2))],
           "transaction_id string, amount double, old_balance double, new_balance double, "
           "timestamp timestamp, ingested_at timestamp, event_date date", "event_date")
    _write(spark, root, "opt_merchant_performance", [("m1", 10.35, 5.175)],
           "merchant_id string, total_amount double, avg_amount double")
    _write(spark, root, "dim_merchant", [("m1", "Shop", "food")],
           "merchant_id string, merchant_name string, category string")

    report = job.run(spark, root, ["opt_merchant_performance", "fact_transactions"], True)

    fact = spark.read.format("delta").load(f"{root}/fact_transactions")
    assert dict(fact.dtypes)["amount"] == "decimal(18,2)"
    assert report["tables"]["fact_transactions"]["partition_columns"] == ["event_date"]
    assert report["tables"]["fact_transactions"]["status"] == "PASS"
    assert fact.filter("transaction_id = 't1'").first()["timestamp"].microsecond == 743274
    opt = spark.read.format("delta").load(f"{root}/opt_merchant_performance")
    assert dict(opt.dtypes) == {"merchant_id": "string", "total_amount": "decimal(28,2)",
                                "avg_amount": "decimal(22,6)"}
    assert report["dim_merchant"]["status"] == "DELETED"
    assert not (tmp_path / "gold" / "dim_merchant").exists()

    again = job.run(spark, root, ["fact_transactions"], True)
    assert again["tables"]["fact_transactions"]["status"] == "SKIPPED_ALREADY_DECIMAL"
    assert again["dim_merchant"]["status"] == "SKIPPED_ABSENT"


def test_overflow_stops_before_writing(spark, tmp_path):
    root = f"file://{tmp_path}/gold"
    _write(spark, root, "fact_balance_snapshot", [("a1", 1e20, date(2026, 1, 1))],
           "account_id string, closing_balance double, snapshot_date date", "snapshot_date")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    with pytest.raises(ValueError, match="do not fit"):
        job.run(spark, root, ["fact_balance_snapshot"], False)
    table = spark.read.format("delta").load(f"{root}/fact_balance_snapshot")
    assert dict(table.dtypes)["closing_balance"] == "double"
