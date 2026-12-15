"""
Gold Layer Data Quality Validation.

Two stage boundaries can be validated independently (``--scope``):

* ``core-gold`` after DP2: Silver + core Gold, plus Silver merchant_history and
  Gold dim_merchant_scd2 with ``--include-merchant-scd2``;
* ``features`` after DP3: the four historical feature tables against Silver
  transactions and the core Gold dimensions, with the event_timestamp/created
  and sampled point-in-time rules.

On ``--environment gcp`` every root must be given explicitly as a run-scoped
path, so a validation can never fall back to a default or canonical location.

Checks:
    - Dimensions
    - Facts
    - OBT
    - Offline features
    - Analytical outputs
    - Silver -> Gold row-count contracts
    - Date dimension relationships
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pathlib import Path

from data_platform.config import (
    RuntimeConfig,
    StorageConfig,
    load_runtime_config,
    load_runtime_config_file,
)
from data_platform.processing.spark.common.spark_session import create_spark_session
from data_platform.processing.spark.gold.materialization import read_materialization_clock
from data_platform.quality.feature_timestamp_quality import (
    feature_timestamp_results,
    historical_feature_timestamp_results,
)
from data_platform.config.dataset_identity import require_same_bucket
from data_platform.quality.reporting import (
    add_cloud_arguments,
    build_report,
    cloud_environ,
    execution_record,
    report_context,
    write_execution_record,
    write_report,
)
from data_platform.quality.results import ValidationResult
from data_platform.quality.scd2_quality import (
    merchant_history_results,
    merchant_scd2_results,
)


# ============================================================
# Logging
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger(__name__)


# ============================================================
# Result Model
# ============================================================

# ValidationResult is shared with the Phase B rule modules (quality.results).


# ============================================================
# IO
# ============================================================

def read_delta_table(
    spark,
    layer: str,
    table_name: str,
    *,
    storage: StorageConfig,
) -> DataFrame:

    path = storage.table_uri(layer, table_name)

    logger.info(
        "[%s] Reading: %s",
        table_name,
        path,
    )

    return (
        spark.read
        .format("delta")
        .load(path)
    )


def read_gold(
    spark,
    table_name: str,
    *,
    storage: StorageConfig,
) -> DataFrame:

    return read_delta_table(
        spark,
        "gold",
        table_name,
        storage=storage,
    )


def read_silver(
    spark,
    table_name: str,
    *,
    storage: StorageConfig,
) -> DataFrame:

    return read_delta_table(
        spark,
        "silver",
        table_name,
        storage=storage,
    )


# ============================================================
# Common Rules
# ============================================================

def validate_non_empty(
    df: DataFrame,
    table_name: str,
) -> ValidationResult:

    row_count = df.count()

    return ValidationResult(
        rule_name=f"{table_name}.non_empty",
        passed=row_count > 0,
        actual_value=row_count,
        expected="row_count > 0",
    )


def validate_no_null_columns(
    df: DataFrame,
    table_name: str,
    columns: list[str],
) -> ValidationResult:

    condition = F.col(
        columns[0]
    ).isNull()

    for column_name in columns[1:]:
        condition = (
            condition
            | F.col(column_name).isNull()
        )

    null_count = (
        df
        .filter(condition)
        .count()
    )

    return ValidationResult(
        rule_name=f"{table_name}.required_columns_not_null",
        passed=null_count == 0,
        actual_value=null_count,
        expected="0 NULL required rows",
    )


def validate_conditional_no_null_columns(
    df: DataFrame,
    rule_name: str,
    condition,
    columns: list[str],
) -> ValidationResult:

    null_condition = F.col(
        columns[0]
    ).isNull()

    for column_name in columns[1:]:
        null_condition = (
            null_condition
            | F.col(column_name).isNull()
        )

    invalid_count = (
        df
        .filter(condition & null_condition)
        .count()
    )

    return ValidationResult(
        rule_name=rule_name,
        passed=invalid_count == 0,
        actual_value=invalid_count,
        expected="0 rows missing conditionally required values",
    )


def validate_unique_key(
    df: DataFrame,
    table_name: str,
    key_columns: list[str],
) -> ValidationResult:

    duplicate_groups = (
        df

        .groupBy(
            *key_columns
        )

        .count()

        .filter(
            F.col("count") > 1
        )

        .count()
    )

    key_name = ",".join(
        key_columns
    )

    return ValidationResult(
        rule_name=f"{table_name}.unique_key({key_name})",
        passed=duplicate_groups == 0,
        actual_value=duplicate_groups,
        expected="0 duplicate key groups",
    )


def validate_non_negative(
    df: DataFrame,
    table_name: str,
    columns: list[str],
) -> ValidationResult:

    condition = (
        F.col(columns[0]) < 0
    )

    for column_name in columns[1:]:
        condition = (
            condition
            | (F.col(column_name) < 0)
        )

    invalid_count = (
        df
        .filter(condition)
        .count()
    )

    return ValidationResult(
        rule_name=f"{table_name}.non_negative_metrics",
        passed=invalid_count == 0,
        actual_value=invalid_count,
        expected="0 negative metric rows",
    )


def validate_zero_invalid_rows(
    df: DataFrame,
    rule_name: str,
    invalid_condition,
    expected: str,
) -> ValidationResult:
    invalid_count = df.filter(invalid_condition).count()
    return ValidationResult(rule_name, invalid_count == 0, invalid_count, expected)


def validate_historical_feature(
    df: DataFrame,
    table_name: str,
    entity_column: str,
    required_non_null: list[str],
    non_negative_columns: list[str],
    rate_columns: list[str],
    monotonic_condition,
) -> list[ValidationResult]:
    rate_invalid = F.lit(False)
    for column in rate_columns:
        rate_invalid = rate_invalid | (
            F.col(column).isNotNull()
            & ((F.col(column) < 0) | (F.col(column) > 1))
        )

    return [
        validate_non_empty(df, table_name),
        validate_no_null_columns(df, table_name, required_non_null),
        validate_unique_key(df, table_name, [entity_column, "event_timestamp"]),
        validate_non_negative(df, table_name, non_negative_columns),
        validate_zero_invalid_rows(
            df,
            f"{table_name}.valid_rate_ranges",
            rate_invalid,
            "0 non-null rates outside [0, 1]",
        ),
        validate_zero_invalid_rows(
            df,
            f"{table_name}.monotonic_windows",
            monotonic_condition,
            "0 rows with smaller-window count above larger-window count",
        ),
    ]


def validate_row_count_equal(
    left_df: DataFrame,
    right_df: DataFrame,
    rule_name: str,
) -> ValidationResult:

    left_count = left_df.count()
    right_count = right_df.count()

    return ValidationResult(
        rule_name=rule_name,
        passed=left_count == right_count,
        actual_value=(
            f"{left_count} vs {right_count}"
        ),
        expected="row counts must be equal",
    )


def validate_foreign_key(
    child_df: DataFrame,
    parent_df: DataFrame,
    child_column: str,
    parent_column: str,
    rule_name: str,
) -> ValidationResult:
    """
    Check that every non-null child key exists
    in the parent table.
    """

    child_keys = (
        child_df

        .select(
            F.col(
                child_column
            ).alias("fk")
        )

        .filter(
            F.col("fk").isNotNull()
        )

        .distinct()
    )

    parent_keys = (
        parent_df

        .select(
            F.col(
                parent_column
            ).alias("pk")
        )

        .filter(
            F.col("pk").isNotNull()
        )

        .distinct()
    )

    orphan_count = (
        child_keys

        .join(
            parent_keys,
            child_keys["fk"]
            == parent_keys["pk"],
            "left_anti",
        )

        .count()
    )

    return ValidationResult(
        rule_name=rule_name,
        passed=orphan_count == 0,
        actual_value=orphan_count,
        expected="0 orphan keys",
    )


# ============================================================
# Dimension Rules
# ============================================================

def validate_dimension(
    df: DataFrame,
    table_name: str,
    primary_key: str,
    required_columns: list[str],
) -> list[ValidationResult]:

    return [
        validate_non_empty(
            df,
            table_name,
        ),

        validate_no_null_columns(
            df,
            table_name,
            required_columns,
        ),

        validate_unique_key(
            df,
            table_name,
            [primary_key],
        ),
    ]


# ============================================================
# fact_transactions
# ============================================================

def validate_fact_transactions(
    df: DataFrame,
) -> list[ValidationResult]:

    return [
        validate_non_empty(
            df,
            "fact_transactions",
        ),

        validate_no_null_columns(
            df,
            "fact_transactions",
            [
                "transaction_id",
                "user_id",
                "account_id",
                "device_id",
                "date_key",
                "type",
                "status",
                "channel",
                "currency",
                "amount",
                "old_balance",
                "new_balance",
                "event_date",
                "timestamp",
                "ingested_at",
            ],
        ),

        validate_unique_key(
            df,
            "fact_transactions",
            ["transaction_id"],
        ),

        validate_conditional_no_null_columns(
            df,
            (
                "fact_transactions.merchant_id_"
                "required_for_payment"
            ),
            F.col("type") == "payment",
            ["merchant_id"],
        ),

        validate_conditional_no_null_columns(
            df,
            (
                "fact_transactions.counterparty_account_id_"
                "required_for_transfer"
            ),
            F.col("type") == "transfer",
            ["counterparty_account_id"],
        ),

        validate_non_negative(
            df,
            "fact_transactions",
            [
                "amount",
                "old_balance",
                "new_balance",
            ],
        ),
    ]


# ============================================================
# fact_login_events
# ============================================================

def validate_fact_login_events(
    df: DataFrame,
) -> list[ValidationResult]:

    return [
        validate_non_empty(
            df,
            "fact_login_events",
        ),

        validate_no_null_columns(
            df,
            "fact_login_events",
            [
                "login_id",
                "user_id",
                "device_id",
                "date_key",
                "is_success",
                "login_ts",
                "event_date",
            ],
        ),

        validate_unique_key(
            df,
            "fact_login_events",
            ["login_id"],
        ),
    ]


# ============================================================
# fact_balance_snapshot
# ============================================================

def validate_fact_balance_snapshot(
    df: DataFrame,
) -> list[ValidationResult]:

    return [
        validate_non_empty(
            df,
            "fact_balance_snapshot",
        ),

        validate_no_null_columns(
            df,
            "fact_balance_snapshot",
            [
                "account_id",
                "date_key",
                "snapshot_date",
                "closing_balance",
            ],
        ),

        validate_unique_key(
            df,
            "fact_balance_snapshot",
            [
                "account_id",
                "snapshot_date",
            ],
        ),

        validate_non_negative(
            df,
            "fact_balance_snapshot",
            [
                "closing_balance",
            ],
        ),
    ]

# ============================================================
# obt_transaction_enriched
# ============================================================

def validate_obt_transaction_enriched(
    df: DataFrame,
) -> list[ValidationResult]:
    """
    Validate the denormalized transaction OBT.

    Grain:
        1 row / transaction.
    """

    results = [
        # ----------------------------------------------------
        # Table must contain data
        # ----------------------------------------------------
        validate_non_empty(
            df,
            "obt_transaction_enriched",
        ),

        # ----------------------------------------------------
        # Required transaction-level columns
        # ----------------------------------------------------
        validate_no_null_columns(
            df,
            "obt_transaction_enriched",
            [
                "transaction_id",
                "user_id",
                "account_id",
                "kyc_verified",
                "user_created_at",
                "account_type",
                "account_currency",
                "account_created_at",
                "device_id",
                "device_type",
                "os",
                "first_seen_at",
                "date_key",
                "day_of_week",
                "month",
                "quarter",
                "year",
                "is_weekend",
                "type",
                "status",
                "channel",
                "currency",
                "amount",
                "old_balance",
                "new_balance",
                "timestamp",
                "ingested_at",
                "event_date",
            ],
        ),

        # ----------------------------------------------------
        # Grain must remain 1 row / transaction
        # ----------------------------------------------------
        validate_unique_key(
            df,
            "obt_transaction_enriched",
            [
                "transaction_id",
            ],
        ),

        validate_conditional_no_null_columns(
            df,
            (
                "obt_transaction_enriched.merchant_"
                "attributes_present_when_referenced"
            ),
            F.col("merchant_id").isNotNull(),
            [
                "merchant_name",
                "merchant_category",
            ],
        ),

        # ----------------------------------------------------
        # Measures must remain valid
        # ----------------------------------------------------
        validate_non_negative(
            df,
            "obt_transaction_enriched",
            [
                "amount",
                "old_balance",
                "new_balance",
            ],
        ),
    ]

    return results

# ============================================================
# feat_user_90d
# ============================================================

def validate_feat_user_90d(
    df: DataFrame,
) -> list[ValidationResult]:

    results = [
        validate_non_empty(
            df,
            "feat_user_90d",
        ),

        validate_no_null_columns(
            df,
            "feat_user_90d",
            [
                "user_id",
                "f_user_total_transactions_90d",
                "f_user_avg_transaction_amount_90d",
                "f_user_failed_transaction_rate_90d",
                "f_user_distinct_merchants_90d",
                "event_timestamp",
                "created_timestamp",
            ],
        ),

        validate_unique_key(
            df,
            "feat_user_90d",
            ["user_id"],
        ),

        validate_non_negative(
            df,
            "feat_user_90d",
            [
                "f_user_total_transactions_90d",
                "f_user_avg_transaction_amount_90d",
                "f_user_distinct_merchants_90d",
            ],
        ),
    ]

    invalid_rate_count = (
        df

        .filter(
            F.col(
                "f_user_failed_transaction_rate_90d"
            ).isNull()
            |
            (
                F.col(
                    "f_user_failed_transaction_rate_90d"
                ) < 0
            )
            |
            (
                F.col(
                    "f_user_failed_transaction_rate_90d"
                ) > 1
            )
        )

        .count()
    )

    results.append(
        ValidationResult(
            rule_name=(
                "feat_user_90d."
                "failed_transaction_rate_between_0_and_1"
            ),
            passed=invalid_rate_count == 0,
            actual_value=invalid_rate_count,
            expected="0 invalid rate rows",
        )
    )

    return results


# ============================================================
# opt_merchant_performance
# ============================================================

def validate_opt_merchant_performance(
    df: DataFrame,
) -> list[ValidationResult]:

    return [
        validate_non_empty(
            df,
            "opt_merchant_performance",
        ),

        validate_no_null_columns(
            df,
            "opt_merchant_performance",
            [
                "merchant_id",
                "merchant_name",
                "category",
                "transaction_count",
                "total_amount",
                "avg_amount",
                "success_count",
                "failed_count",
                "distinct_users",
            ],
        ),

        validate_unique_key(
            df,
            "opt_merchant_performance",
            [
                "merchant_id",
            ],
        ),

        validate_non_negative(
            df,
            "opt_merchant_performance",
            [
                "transaction_count",
                "total_amount",
                "avg_amount",
                "success_count",
                "failed_count",
                "distinct_users",
            ],
        ),
    ]


# ============================================================
# Report
# ============================================================

def log_results(
    results: list[ValidationResult],
) -> bool:

    passed_count = 0
    failed_count = 0

    logger.info("")
    logger.info(
        "================ GOLD DQ REPORT ================"
    )

    for result in results:

        status = (
            "PASS"
            if result.passed
            else "FAIL"
        )

        if result.passed:
            passed_count += 1
        else:
            failed_count += 1

        logger.info(
            "%-6s | %-58s | actual=%s | expected=%s",
            status,
            result.rule_name,
            result.actual_value,
            result.expected,
        )

    logger.info(
        "================================================"
    )

    logger.info(
        "Validation summary: %s PASS | %s FAIL",
        passed_count,
        failed_count,
    )

    return failed_count == 0


# ============================================================
# Validation Pipeline
# ============================================================

CORE_GOLD_INPUTS = (
    "dim_user",
    "dim_account",
    "dim_device",
    "dim_date",
    "fact_transactions",
    "fact_login_events",
    "fact_balance_snapshot",
    "obt_transaction_enriched",
    "feat_user_90d",
    "opt_merchant_performance",
)
CORE_SILVER_INPUTS = (
    "users",
    "accounts",
    "merchants",
    "devices",
    "transactions",
    "login_events",
    "balance_snapshots",
)
HISTORICAL_FEATURE_INPUTS = (
    "feat_user_behavior",
    "feat_account_behavior",
    "feat_device_behavior",
    "feat_merchant_behavior",
)
FEATURE_DIMENSION_INPUTS = ("dim_user", "dim_account", "dim_device", "dim_merchant_scd2")


def current_merchant_view(dim_merchant_scd2: DataFrame) -> DataFrame:
    """One row per merchant: the current version of dim_merchant_scd2."""
    return dim_merchant_scd2.filter(F.col("is_current")).select("merchant_id", "merchant_name", "category")
VALIDATION_SCOPES = ("all", "core-gold", "features")


def core_gold_results(
    gold: Mapping[str, DataFrame],
    silver: Mapping[str, DataFrame],
    *,
    merchant_scd2: DataFrame | None = None,
    merchant_history: DataFrame | None = None,
    require_feature_created: bool = True,
    feat_user_90d_clock: datetime | None = None,
    require_clock: bool = False,
) -> list[ValidationResult]:
    """DP2 core Gold rules, including the dim_merchant_scd2 rules.

    ``require_feature_created`` checks the Phase B ``created`` column of
    feat_user_90d; turn it off only to re-validate outputs written before it.
    """

    dim_user = gold["dim_user"]
    dim_account = gold["dim_account"]
    if merchant_scd2 is None:
        raise ValueError("core Gold validation needs dim_merchant_scd2, the only merchant dimension")
    dim_merchant = current_merchant_view(merchant_scd2)
    dim_device = gold["dim_device"]
    dim_date = gold["dim_date"]
    fact_transactions = gold["fact_transactions"]
    fact_login_events = gold["fact_login_events"]
    fact_balance_snapshot = gold["fact_balance_snapshot"]
    obt_transaction_enriched = gold["obt_transaction_enriched"]
    feat_user_90d = gold["feat_user_90d"]
    opt_merchant_performance = gold["opt_merchant_performance"]
    silver_users = silver["users"]
    silver_accounts = silver["accounts"]
    silver_merchants = silver["merchants"]
    silver_devices = silver["devices"]
    silver_transactions = silver["transactions"]
    silver_login_events = silver["login_events"]
    silver_balance_snapshots = silver["balance_snapshots"]

    all_results: list[ValidationResult] = []

    # ====================================================
    # Dimensions
    # ====================================================

    all_results.extend(
        validate_dimension(
            dim_user,
            "dim_user",
            "user_id",
            [
                "user_id",
                "full_name",
                "email",
                "phone",
                "kyc_verified",
                "created_at",
            ],
        )
    )

    all_results.extend(
        validate_dimension(
            dim_account,
            "dim_account",
            "account_id",
            [
                "account_id",
                "user_id",
                "account_type",
                "currency",
                "created_at",
            ],
        )
    )

    all_results.extend(
        validate_dimension(
            dim_merchant,
            "dim_merchant_scd2(current)",
            "merchant_id",
            [
                "merchant_id",
                "merchant_name",
                "category",
            ],
        )
    )

    all_results.extend(
        validate_dimension(
            dim_device,
            "dim_device",
            "device_id",
            [
                "device_id",
                "user_id",
                "device_type",
                "os",
                "first_seen_at",
            ],
        )
    )

    all_results.extend(
        validate_dimension(
            dim_date,
            "dim_date",
            "date_key",
            [
                "date_key",
                "calendar_date",
                "day",
                "month",
                "quarter",
                "year",
                "day_of_week",
                "is_weekend",
            ],
        )
    )

    # ====================================================
    # Facts
    # ====================================================

    all_results.extend(
        validate_fact_transactions(
            fact_transactions
        )
    )

    all_results.extend(
        validate_fact_login_events(
            fact_login_events
        )
    )

    all_results.extend(
        validate_fact_balance_snapshot(
            fact_balance_snapshot
        )
    )

    # ====================================================
    # OBT
    # ====================================================

    all_results.extend(
        validate_obt_transaction_enriched(
            obt_transaction_enriched
        )
    )

    # ====================================================
    # Feature + Analytical
    # ====================================================

    all_results.extend(
        validate_feat_user_90d(
            feat_user_90d
        )
    )

    all_results.extend(
        validate_opt_merchant_performance(
            opt_merchant_performance
        )
    )

    # ====================================================
    # Silver -> Gold row-count contracts
    # ====================================================

    all_results.extend([
        validate_row_count_equal(
            silver_users,
            dim_user,
            "silver.users_count_equals_dim_user_count",
        ),

        validate_row_count_equal(
            silver_accounts,
            dim_account,
            "silver.accounts_count_equals_dim_account_count",
        ),

        validate_row_count_equal(
            silver_merchants,
            dim_merchant,
            "silver.merchants_count_equals_dim_merchant_scd2_current_count",
        ),

        validate_row_count_equal(
            silver_devices,
            dim_device,
            "silver.devices_count_equals_dim_device_count",
        ),

        validate_row_count_equal(
            silver_transactions,
            fact_transactions,
            (
                "silver.transactions_count_equals_"
                "fact_transactions_count"
            ),
        ),

        validate_row_count_equal(
            silver_login_events,
            fact_login_events,
            (
                "silver.login_events_count_equals_"
                "fact_login_events_count"
            ),
        ),

        validate_row_count_equal(
            silver_balance_snapshots,
            fact_balance_snapshot,
            (
                "silver.balance_snapshots_count_equals_"
                "fact_balance_snapshot_count"
            ),
        ),
    ])

    # ====================================================
    # Gold internal contracts
    # ====================================================

    all_results.extend([
        validate_row_count_equal(
            fact_transactions,
            obt_transaction_enriched,
            (
                "fact_transactions_count_equals_"
                "obt_transaction_enriched_count"
            ),
        ),

        validate_row_count_equal(
            dim_user,
            feat_user_90d,
            (
                "dim_user_count_equals_"
                "feat_user_90d_count"
            ),
        ),

        validate_row_count_equal(
            dim_merchant,
            opt_merchant_performance,
            (
                "dim_merchant_scd2_current_count_equals_"
                "opt_merchant_performance_count"
            ),
        ),
    ])

    # ====================================================
    # Gold foreign-key relationships
    # ====================================================

    all_results.extend([
        validate_foreign_key(
            dim_account,
            dim_user,
            "user_id",
            "user_id",
            "dim_account.user_id_exists_in_dim_user",
        ),

        validate_foreign_key(
            dim_device,
            dim_user,
            "user_id",
            "user_id",
            "dim_device.user_id_exists_in_dim_user",
        ),

        validate_foreign_key(
            fact_transactions,
            dim_user,
            "user_id",
            "user_id",
            "fact_transactions.user_id_exists_in_dim_user",
        ),

        validate_foreign_key(
            fact_transactions,
            dim_account,
            "account_id",
            "account_id",
            "fact_transactions.account_id_exists_in_dim_account",
        ),

        validate_foreign_key(
            fact_transactions,
            dim_device,
            "device_id",
            "device_id",
            "fact_transactions.device_id_exists_in_dim_device",
        ),

        validate_foreign_key(
            fact_transactions,
            dim_merchant,
            "merchant_id",
            "merchant_id",
            (
                "fact_transactions.merchant_id_"
                "exists_in_dim_merchant_scd2"
            ),
        ),

        validate_foreign_key(
            fact_transactions,
            dim_account,
            "counterparty_account_id",
            "account_id",
            (
                "fact_transactions.counterparty_account_id_"
                "exists_in_dim_account"
            ),
        ),

        validate_foreign_key(
            fact_transactions,
            dim_date,
            "date_key",
            "date_key",
            (
                "fact_transactions.date_key_"
                "exists_in_dim_date"
            ),
        ),

        validate_foreign_key(
            fact_login_events,
            dim_user,
            "user_id",
            "user_id",
            "fact_login_events.user_id_exists_in_dim_user",
        ),

        validate_foreign_key(
            fact_login_events,
            dim_device,
            "device_id",
            "device_id",
            "fact_login_events.device_id_exists_in_dim_device",
        ),

        validate_foreign_key(
            fact_login_events,
            dim_date,
            "date_key",
            "date_key",
            (
                "fact_login_events.date_key_"
                "exists_in_dim_date"
            ),
        ),

        validate_foreign_key(
            fact_balance_snapshot,
            dim_account,
            "account_id",
            "account_id",
            (
                "fact_balance_snapshot.account_id_"
                "exists_in_dim_account"
            ),
        ),

        validate_foreign_key(
            fact_balance_snapshot,
            dim_date,
            "date_key",
            "date_key",
            (
                "fact_balance_snapshot.date_key_"
                "exists_in_dim_date"
            ),
        ),

        validate_foreign_key(
            feat_user_90d,
            dim_user,
            "user_id",
            "user_id",
            "feat_user_90d.user_id_exists_in_dim_user",
        ),

        validate_foreign_key(
            opt_merchant_performance,
            dim_merchant,
            "merchant_id",
            "merchant_id",
            (
                "opt_merchant_performance.merchant_id_"
                "exists_in_dim_merchant_scd2"
            ),
        ),
    ])


    if require_feature_created:
        all_results.extend(feature_timestamp_results(
            feat_user_90d,
            "feat_user_90d",
            legacy_created_column="created_timestamp",
            materialization_clock=feat_user_90d_clock,
            require_clock=require_clock,
        ))
    if merchant_history is not None:
        all_results.extend(merchant_history_results(merchant_history, silver_merchants))
    all_results.extend(merchant_scd2_results(
        merchant_scd2, silver_merchants, transactions=fact_transactions
    ))
    return all_results


def historical_feature_results(
    features: Mapping[str, DataFrame],
    dimensions: Mapping[str, DataFrame],
    silver_transactions: DataFrame,
    *,
    require_feature_created: bool = True,
    pit_sample_modulus: int = 1000,
    materialization_clocks: Mapping[str, datetime | None] | None = None,
) -> list[ValidationResult]:
    """DP3 historical feature rules: grain, values, population, references, PIT.

    ``require_feature_created`` adds the Phase B event_timestamp/created rules
    and the sampled PIT recomputation.
    """

    feat_user_behavior = features["feat_user_behavior"]
    feat_account_behavior = features["feat_account_behavior"]
    feat_device_behavior = features["feat_device_behavior"]
    feat_merchant_behavior = features["feat_merchant_behavior"]
    dim_user = dimensions["dim_user"]
    dim_account = dimensions["dim_account"]
    dim_device = dimensions["dim_device"]
    dim_merchant = current_merchant_view(dimensions["dim_merchant_scd2"])

    all_results: list[ValidationResult] = []
    all_results.extend(validate_historical_feature(
        feat_user_behavior, "feat_user_behavior", "user_id",
        ["user_id", "event_timestamp", "user_tx_count_5m",
         "user_tx_count_1h", "user_tx_count_24h", "user_amount_sum_1h",
         "user_amount_observation_count_30d", "user_distinct_merchants_24h"],
        ["user_tx_count_5m", "user_tx_count_1h", "user_tx_count_24h",
         "user_amount_sum_1h", "user_amount_observation_count_30d",
         "user_std_amount_30d", "user_distinct_merchants_24h"],
        ["user_failed_rate_24h"],
        (F.col("user_tx_count_5m") > F.col("user_tx_count_1h"))
        | (F.col("user_tx_count_1h") > F.col("user_tx_count_24h")),
    ))
    all_results.extend(validate_historical_feature(
        feat_account_behavior, "feat_account_behavior", "account_id",
        ["account_id", "event_timestamp", "account_tx_count_5m",
         "account_tx_count_1h", "account_tx_count_24h",
         "account_amount_sum_1h", "account_amount_sum_24h",
         "account_amount_observation_count_30d"],
        ["account_tx_count_5m", "account_tx_count_1h",
         "account_tx_count_24h", "account_amount_sum_1h",
         "account_amount_sum_24h", "account_amount_observation_count_30d",
         "account_std_amount_30d", "account_seconds_since_last_tx"],
        ["account_failed_rate_24h"],
        (F.col("account_tx_count_5m") > F.col("account_tx_count_1h"))
        | (F.col("account_tx_count_1h") > F.col("account_tx_count_24h")),
    ))
    all_results.extend(validate_historical_feature(
        feat_device_behavior, "feat_device_behavior", "device_id",
        ["device_id", "event_timestamp", "device_age_seconds",
         "device_tx_count_1h", "device_tx_count_24h", "device_amount_sum_24h"],
        ["device_age_seconds", "device_tx_count_1h",
         "device_tx_count_24h", "device_amount_sum_24h"],
        ["device_failed_rate_24h"],
        F.col("device_tx_count_1h") > F.col("device_tx_count_24h"),
    ))
    all_results.extend(validate_historical_feature(
        feat_merchant_behavior, "feat_merchant_behavior", "merchant_id",
        ["merchant_id", "event_timestamp", "merchant_tx_count_10m",
         "merchant_tx_count_1h", "merchant_tx_count_24h",
         "merchant_unique_users_10m", "merchant_unique_users_1h",
         "merchant_amount_sum_1h"],
        ["merchant_tx_count_10m", "merchant_tx_count_1h",
         "merchant_tx_count_24h", "merchant_unique_users_10m",
         "merchant_unique_users_1h", "merchant_amount_sum_1h"],
        [],
        (F.col("merchant_tx_count_10m") > F.col("merchant_tx_count_1h"))
        | (F.col("merchant_tx_count_1h") > F.col("merchant_tx_count_24h"))
        | (F.col("merchant_unique_users_10m") > F.col("merchant_unique_users_1h")),
    ))


    all_results.extend([
        validate_row_count_equal(
            silver_transactions.select("user_id", "timestamp").distinct(),
            feat_user_behavior,
            "silver.transactions_user_timestamp_population_equals_feat_user_behavior",
        ),
        validate_row_count_equal(
            silver_transactions.select("account_id", "timestamp").distinct(),
            feat_account_behavior,
            "silver.transactions_account_timestamp_population_equals_feat_account_behavior",
        ),
        validate_row_count_equal(
            silver_transactions.select("device_id", "timestamp").distinct(),
            feat_device_behavior,
            "silver.transactions_device_timestamp_population_equals_feat_device_behavior",
        ),
        validate_row_count_equal(
            silver_transactions.filter(
                (F.col("type") == "payment") & F.col("merchant_id").isNotNull()
            ).select("merchant_id", "timestamp").distinct(),
            feat_merchant_behavior,
            "silver.payment_merchant_timestamp_population_equals_feat_merchant_behavior",
        ),
    ])
    all_results.extend([
        validate_foreign_key(
            feat_user_behavior, dim_user, "user_id", "user_id",
            "feat_user_behavior.user_id_exists_in_dim_user",
        ),
        validate_foreign_key(
            feat_account_behavior, dim_account, "account_id", "account_id",
            "feat_account_behavior.account_id_exists_in_dim_account",
        ),
        validate_foreign_key(
            feat_device_behavior, dim_device, "device_id", "device_id",
            "feat_device_behavior.device_id_exists_in_dim_device",
        ),
        validate_foreign_key(
            feat_merchant_behavior, dim_merchant, "merchant_id", "merchant_id",
            "feat_merchant_behavior.merchant_id_exists_in_dim_merchant_scd2",
        ),

    ])
    if require_feature_created:
        all_results.extend(historical_feature_timestamp_results(
            features,
            silver_transactions,
            sample_modulus=pit_sample_modulus,
            materialization_clocks=materialization_clocks,
        ))
    return all_results


def _read_tables(spark, layer: str, tables, storage: StorageConfig) -> dict[str, DataFrame]:
    return {
        table: read_delta_table(spark, layer, table, storage=storage)
        for table in tables
    }


def run_validation(
    runtime_config: RuntimeConfig | None = None,
    *,
    scope: str = "all",
    include_merchant_scd2: bool = False,
    require_feature_created: bool = True,
    pit_sample_modulus: int = 1000,
    feature_storage: StorageConfig | None = None,
    report_uri: str | None = None,
    report_details: dict | None = None,
    execution_record: dict | None = None,
) -> list[ValidationResult]:
    """Validate one stage boundary and raise if any rule fails.

    * ``core-gold``: Silver + core Gold (+ merchant_history/SCD2 when enabled).
    * ``features``: Silver transactions + core Gold dimensions + DP3 features.
    * ``all``: both, as the original single validator did.

    Core Gold and Silver are read from ``runtime_config.storage``; DP3 features
    from ``feature_storage`` (default: the same storage). On cloud, both point at
    explicit run-scoped roots (see ``main``).
    """

    if scope not in VALIDATION_SCOPES:
        raise ValueError(f"scope must be one of {VALIDATION_SCOPES}")
    spark = None
    config = runtime_config or load_runtime_config()
    feature_storage = feature_storage or config.storage

    try:

        spark = create_spark_session(
            app_name="EWallet-Gold-Validation",
            stage="dp2-gold",
            optimized=True,
            runtime_config=config,
        )
        if execution_record is not None:
            write_execution_record(spark, **execution_record)
        all_results: list[ValidationResult] = []

        if scope in ("all", "core-gold"):
            logger.info("========== VALIDATE CORE GOLD ==========")
            gold = _read_tables(spark, "gold", CORE_GOLD_INPUTS, config.storage)
            silver = _read_tables(spark, "silver", CORE_SILVER_INPUTS, config.storage)
            merchant_history = read_silver(spark, "merchant_history", storage=config.storage)
            merchant_scd2 = read_gold(spark, "dim_merchant_scd2", storage=config.storage)
            all_results.extend(core_gold_results(
                gold,
                silver,
                merchant_scd2=merchant_scd2,
                merchant_history=merchant_history,
                require_feature_created=require_feature_created,
                feat_user_90d_clock=(
                    read_materialization_clock(
                        spark, config.storage.table_uri("gold", "feat_user_90d")
                    )
                    if require_feature_created
                    else None
                ),
                require_clock=require_feature_created,
            ))

        if scope in ("all", "features"):
            logger.info("========== VALIDATE HISTORICAL FEATURES ==========")
            features = _read_tables(spark, "gold", HISTORICAL_FEATURE_INPUTS, feature_storage)
            dimensions = _read_tables(spark, "gold", FEATURE_DIMENSION_INPUTS, config.storage)
            silver_transactions = read_silver(spark, "transactions", storage=config.storage)
            clocks = (
                {
                    table: read_materialization_clock(
                        spark, feature_storage.table_uri("gold", table)
                    )
                    for table in HISTORICAL_FEATURE_INPUTS
                }
                if require_feature_created
                else None
            )
            all_results.extend(historical_feature_results(
                features,
                dimensions,
                silver_transactions,
                require_feature_created=require_feature_created,
                pit_sample_modulus=pit_sample_modulus,
                materialization_clocks=clocks,
            ))

        # ====================================================
        # Final Report
        # ====================================================

        passed = log_results(
            all_results
        )
        if report_uri is not None:
            write_report(spark, report_uri, build_report(scope, all_results, context=report_details))
            logger.info("Report written: %s", report_uri)

        if not passed:
            raise RuntimeError(
                "Gold Data Quality validation FAILED."
            )

        logger.info("")
        logger.info(
            "Gold Data Quality validation PASSED."
        )
        return all_results

    finally:

        if spark is not None:
            spark.stop()

            logger.info(
                "SparkSession stopped."
            )


# ============================================================
# Entry Point
# ============================================================

def _run_scoped(uri: str | None, zone: str, flag: str) -> str:
    if not uri or not uri.startswith("gs://") or "/lakehouse/runs/" not in uri or not uri.rstrip("/").endswith(f"/{zone}"):
        raise ValueError(f"{flag} must be a run-scoped gs://.../lakehouse/runs/<run>/{zone} root")
    return uri.rstrip("/")


def resolve_storage(
    config: RuntimeConfig,
    *,
    scope: str,
    silver_root: str | None,
    gold_root: str | None,
    feature_gold_root: str | None,
) -> tuple[StorageConfig, StorageConfig]:
    """Return (core storage, feature storage) for one validation run.

    Local runs may use the configured roots. GCP runs must name every root the
    scope reads; nothing falls back to the profile's default (canonical) roots.
    """

    explicit = any(value is not None for value in (silver_root, gold_root, feature_gold_root))
    if config.environment != "gcp" and not explicit:
        return config.storage, config.storage
    needs_features = scope in ("all", "features")
    silver = _run_scoped(silver_root, "silver", "--silver-root")
    gold = _run_scoped(gold_root, "gold", "--gold-root")
    require_same_bucket(silver, gold, *([feature_gold_root] if feature_gold_root else []))
    core = replace(config.storage, silver_root=silver, gold_root=gold)
    if not needs_features:
        if feature_gold_root is not None:
            raise ValueError("--feature-gold-root is only read by the features scope")
        return core, core
    features = replace(
        config.storage,
        silver_root=silver,
        gold_root=_run_scoped(feature_gold_root, "gold", "--feature-gold-root"),
    )
    if features.gold_root == core.gold_root and scope == "features" and config.environment == "gcp":
        raise ValueError("DP3 features are written to their own run root, not the core Gold root")
    return core, features


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate persisted Gold Delta data.")
    parser.add_argument(
        "--environment",
        choices=["local", "dev", "gcp"],
        default="local",
        help="Runtime storage and Spark profile (default: local).",
    )
    parser.add_argument("--scope", choices=VALIDATION_SCOPES, default="all")
    parser.add_argument("--silver-root", help="Run-scoped Silver root (required on gcp).")
    parser.add_argument("--gold-root", help="Run-scoped core Gold root (required on gcp).")
    parser.add_argument(
        "--feature-gold-root",
        help="Run-scoped DP3 feature Gold root (required on gcp for features/all).",
    )
    parser.add_argument(
        "--include-merchant-scd2",
        action="store_true",
        help="Validate Silver merchant_history and Gold dim_merchant_scd2.",
    )
    parser.add_argument(
        "--allow-legacy-feature-schema",
        action="store_true",
        help=(
            "Skip the Phase B event_timestamp/created and PIT rules, to re-validate "
            "outputs written before the created column existed."
        ),
    )
    parser.add_argument("--pit-sample-modulus", type=int, default=1000)
    parser.add_argument("--runtime-config-file", type=Path)
    add_cloud_arguments(parser)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    try:
        environ = cloud_environ(args)
        if args.runtime_config_file is not None:
            config = load_runtime_config_file(args.runtime_config_file, args.environment, environ=environ)
        else:
            config = load_runtime_config(args.environment, environ=environ)
        core_storage, feature_storage = resolve_storage(
            config,
            scope=args.scope,
            silver_root=args.silver_root,
            gold_root=args.gold_root,
            feature_gold_root=args.feature_gold_root,
        )
        logger.info("Scope: %s", args.scope)
        logger.info("Silver root: %s", core_storage.silver_root)
        logger.info("Core Gold root: %s", core_storage.gold_root)
        logger.info("Feature Gold root: %s", feature_storage.gold_root)
        run_validation(
            runtime_config=replace(config, storage=core_storage),
            scope=args.scope,
            include_merchant_scd2=args.include_merchant_scd2,
            require_feature_created=not args.allow_legacy_feature_schema,
            pit_sample_modulus=args.pit_sample_modulus,
            feature_storage=feature_storage,
            report_uri=args.report_uri,
            report_details=report_context(
                args,
                silver_root=core_storage.silver_root,
                gold_root=core_storage.gold_root,
                feature_gold_root=feature_storage.gold_root,
            ),
            execution_record=execution_record(args, f"{args.scope}-validation"),
        )
        return 0

    except Exception:
        logger.exception("Gold validation failed.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
