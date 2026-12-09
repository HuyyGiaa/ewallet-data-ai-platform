"""Source joining helpers shared by F7 tests and bounded builders."""

from __future__ import annotations

import pandas as pd


def join_transactions_labels(
    transactions: pd.DataFrame,
    labels: pd.DataFrame,
) -> pd.DataFrame:
    """Perform an exact one-to-one label join and reject integrity defects."""
    if transactions["transaction_id"].duplicated().any():
        raise ValueError("Duplicate transaction_id in transactions")
    if labels["transaction_id"].duplicated().any():
        raise ValueError("Duplicate transaction_id in fraud_labels")
    if labels["label"].isna().any():
        raise ValueError("Missing label value in fraud_labels")
    invalid = set(labels["label"].dropna().unique()).difference({0, 1})
    if invalid:
        raise ValueError(f"Invalid labels: {sorted(invalid)}")
    transaction_ids = set(transactions["transaction_id"])
    label_ids = set(labels["transaction_id"])
    if transaction_ids != label_ids:
        missing = len(transaction_ids.difference(label_ids))
        orphan = len(label_ids.difference(transaction_ids))
        raise ValueError(
            f"Label key mismatch: missing={missing} orphan={orphan}"
        )
    result = transactions.merge(
        labels,
        on="transaction_id",
        how="left",
        validate="one_to_one",
        indicator=True,
    )
    return result.drop(columns="_merge")


def join_monitoring_labels(
    transactions: pd.DataFrame,
    labels: pd.DataFrame,
) -> pd.DataFrame:
    """Label join for drift monitoring windows, where live CDC transactions may
    have no label yet (P1). Such rows keep a null label: never filled with 0.

    Every other integrity check of ``join_transactions_labels`` still applies,
    including orphan labels. Training keeps the strict join.
    """
    if transactions["transaction_id"].duplicated().any():
        raise ValueError("Duplicate transaction_id in transactions")
    if labels["transaction_id"].duplicated().any():
        raise ValueError("Duplicate transaction_id in fraud_labels")
    if labels["label"].isna().any():
        raise ValueError("Missing label value in fraud_labels")
    invalid = set(labels["label"].dropna().unique()).difference({0, 1})
    if invalid:
        raise ValueError(f"Invalid labels: {sorted(invalid)}")
    orphan = len(set(labels["transaction_id"]).difference(transactions["transaction_id"]))
    if orphan:
        raise ValueError(f"Label key mismatch: orphan={orphan}")
    result = transactions.merge(labels, on="transaction_id", how="left", validate="one_to_one")
    result["label"] = result["label"].astype(float)
    return result
