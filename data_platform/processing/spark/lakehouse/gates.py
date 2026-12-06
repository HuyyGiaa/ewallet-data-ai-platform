"""In-batch, fail-closed quality gates for the stable lakehouse.

The gates reuse the existing DataFrame-level rules (``quality/validate_silver``,
``validate_gold``, ``scd2_quality``, ``feature_timestamp_quality``) on the
persisted tables, inside the same Spark application that wrote them. A failing
gate raises before the stage records progress, so downstream stages never see
the run as complete.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import TYPE_CHECKING

from data_platform.quality.results import ValidationResult

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


class GateError(RuntimeError):
    """A quality gate failed; the stage must not publish progress."""


def require(results: Iterable[ValidationResult], gate: str) -> list[ValidationResult]:
    results = list(results)
    failed = [r for r in results if not r.passed]
    for result in results:
        logger.info("[gate %s] %s %s actual=%s expected=%s", gate,
                    "PASS" if result.passed else "FAIL", result.rule_name, result.actual_value, result.expected)
    if failed:
        names = ", ".join(r.rule_name for r in failed[:10])
        raise GateError(f"{gate}: {len(failed)} of {len(results)} rules failed: {names}")
    return results


def silver_results(tables: Mapping[str, "DataFrame"]) -> list[ValidationResult]:
    """Per-table Silver rules (types, required ids, domains, uniqueness)."""
    from data_platform.quality import validate_silver as vs

    rules = {
        "users": vs.validate_users, "accounts": vs.validate_accounts, "merchants": vs.validate_merchants,
        "devices": vs.validate_devices, "transactions": vs.validate_transactions,
        "balance_snapshots": vs.validate_balance_snapshots, "login_events": vs.validate_login_events,
        "fraud_labels": vs.validate_fraud_labels,
    }
    results: list[ValidationResult] = []
    for table, frame in tables.items():
        if table in rules:
            results.extend(rules[table](frame))
    return results


def silver_relationship_results(
    silver: Mapping[str, "DataFrame"], bronze_fraud_labels: "DataFrame | None",
    live_transaction_ids: "DataFrame | None" = None,
) -> list[ValidationResult]:
    """The existing cross-table Silver rules (foreign keys, fraud-label coverage, merchant history).

    ``live_transaction_ids`` relaxes label coverage for live CDC transactions only
    (incremental DP2); full runs pass ``None`` and keep the strict rules.
    """
    from data_platform.quality.validate_silver import relationship_results

    return relationship_results(
        dict(silver), bronze_fraud_labels=bronze_fraud_labels, merchant_history=silver.get("merchant_history"),
        include_fraud_labels="fraud_labels" in silver, live_transaction_ids=live_transaction_ids,
    )


def gold_results(
    gold: Mapping[str, "DataFrame"],
    silver: Mapping[str, "DataFrame"],
    *,
    merchant_scd2: "DataFrame | None",
    merchant_history: "DataFrame | None",
    feat_user_90d_clock: "datetime | None" = None,
) -> list[ValidationResult]:
    """The existing DP2 core Gold rules on the persisted stable tables.

    ``feat_user_90d_clock`` (the run clock when this run rebuilt feat_user_90d) enables
    ``feat_user_90d.created_matches_materialization_clock``.
    """
    from data_platform.quality.validate_gold import core_gold_results

    return core_gold_results(
        gold, silver, merchant_scd2=merchant_scd2, merchant_history=merchant_history,
        require_feature_created=True, feat_user_90d_clock=feat_user_90d_clock,
    )


def date_partition_integrity(
    fact: "DataFrame", silver: "DataFrame", *, date_column: str, silver_date_column: str,
    key: str, dates: list, table: str,
) -> list[ValidationResult]:
    """Rewritten fact partitions hold exactly one row per Silver key of those dates."""
    from pyspark.sql import functions as F

    if not dates:
        return []
    fact_part = fact.filter(F.col(date_column).isin(dates))
    silver_part = silver.filter(F.col(silver_date_column).isin(dates))
    fact_rows, fact_keys = fact_part.count(), fact_part.select(key).distinct().count()
    silver_keys = silver_part.select(key).distinct().count()
    missing = silver_part.select(key).subtract(fact_part.select(key)).count()
    return [
        ValidationResult(f"{table}.affected_dates_unique_{key}", fact_rows == fact_keys, fact_rows - fact_keys, "0 duplicates"),
        ValidationResult(f"{table}.affected_dates_match_silver", fact_keys == silver_keys and missing == 0,
                         f"{fact_keys}/{silver_keys} missing={missing}", "equal key sets"),
    ]


def feature_results_full(
    features: Mapping[str, "DataFrame"],
    dimensions: Mapping[str, "DataFrame"],
    silver_transactions: "DataFrame",
    *,
    pit_sample_modulus: int,
    materialized_at: datetime,
) -> list[ValidationResult]:
    """The existing DP3 rules, including the shared ``created`` instant of a full run."""
    from data_platform.quality.validate_gold import historical_feature_results

    return historical_feature_results(
        features, dimensions, silver_transactions, require_feature_created=True,
        pit_sample_modulus=pit_sample_modulus,
        materialization_clocks={table: materialized_at for table in features},
    )


ENTITY_KEYS = {
    "feat_user_behavior": "user_id", "feat_account_behavior": "account_id",
    "feat_device_behavior": "device_id", "feat_merchant_behavior": "merchant_id",
}


def feature_results_incremental(
    features: Mapping[str, "DataFrame"],
    recomputed: Mapping[str, "DataFrame"],
    silver_transactions: "DataFrame",
    *,
    removed_keys: Mapping[str, "DataFrame"],
    materialized_at: datetime,
    pit_sample_modulus: int,
) -> list[ValidationResult]:
    """Incremental DP3 rules after reconciliation.

    The tables are shared with the streaming writer, so DP3 is checked only
    on the keys it recomputed: each such ``(entity, event_timestamp)`` exists
    exactly once and holds exactly the recomputed values; keys of vanished
    transactions are gone. Rows of other keys belong to the streaming writer
    and are not judged here. A full run's shared-``created`` rule does not apply
    (rows carry the instant of the run that wrote them); the timestamp rules,
    ``created`` not after this run and the sampled PIT recomputation do.
    """
    from pyspark.sql import functions as F

    from data_platform.quality.feature_timestamp_quality import (
        PIT_PROBES,
        feature_timestamp_results,
        pit_sample_result,
    )

    results: list[ValidationResult] = []
    run_clock = F.lit(materialized_at).cast("timestamp")
    for table, frame in features.items():
        # created_single_materialization encodes the full-run assumption.
        results.extend(r for r in feature_timestamp_results(frame, table)
                       if not r.rule_name.endswith(".created_single_materialization"))
        future = frame.filter(F.col("created") > run_clock).count()
        results.append(ValidationResult(f"{table}.created_not_after_run", future == 0, future, "0"))
        source = recomputed.get(table)
        if source is None:
            continue
        keys = [ENTITY_KEYS[table], "event_timestamp"]
        values = [c for c in source.columns if c not in keys and c != "created"]
        persisted = frame.join(source.select(*keys), keys, "left_semi")
        rows, distinct = persisted.count(), persisted.select(*keys).distinct().count()
        missing = source.select(*keys).subtract(persisted.select(*keys)).count()
        differing = persisted.select(*keys, *values).subtract(source.select(*keys, *values)).count()
        results.append(ValidationResult(f"{table}.reconciled_keys_unique", rows == distinct, rows - distinct, "0"))
        results.append(ValidationResult(f"{table}.reconciled_keys_present", missing == 0, missing, "0"))
        results.append(ValidationResult(f"{table}.reconciled_values_match", differing == 0, differing, "0"))
        gone = removed_keys.get(table)
        if gone is not None:
            left = frame.join(gone.join(source.select(*keys), keys, "left_anti"), keys, "left_semi").count()
            results.append(ValidationResult(f"{table}.vanished_keys_removed", left == 0, left, "0"))
    for probe in PIT_PROBES:
        if probe.table in features:
            results.append(pit_sample_result(features[probe.table], silver_transactions, probe,
                                             sample_modulus=pit_sample_modulus))
    return results
