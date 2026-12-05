"""Deterministic chronological split policy derived from canonical F4C data."""

from __future__ import annotations

import pandas as pd


# The original audit displayed these instants in Asia/Ho_Chi_Minh. Persisted
# Delta and Feast timestamps are UTC, so the executable boundaries use the
# equivalent UTC instants rather than relabelling local wall time as UTC.
VALIDATION_START = pd.Timestamp("2026-04-16 12:14:11.022705", tz="UTC")
TEST_START = pd.Timestamp("2026-05-09 02:38:44.058669", tz="UTC")
SPLIT_ORDER = ("train", "validation", "test")


def split_boundaries(
    validation_start: object = None, test_start: object = None
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Resolve optional UTC boundaries; the defaults are the canonical ones.

    A retraining run on a later data window passes its own boundaries.
    """
    validation = VALIDATION_START if not validation_start else pd.Timestamp(validation_start)
    test = TEST_START if not test_start else pd.Timestamp(test_start)
    if validation.tzinfo is None or test.tzinfo is None:
        raise ValueError("Temporal split boundaries must carry a UTC offset")
    validation, test = validation.tz_convert("UTC"), test.tz_convert("UTC")
    if not validation < test:
        raise ValueError("Temporal split boundaries are not chronological")
    return validation, test


def assign_temporal_split(
    timestamps: pd.Series,
    validation_start: object = None,
    test_start: object = None,
) -> pd.Series:
    validation, test = split_boundaries(validation_start, test_start)
    values = pd.to_datetime(timestamps, utc=True)
    result = pd.Series("test", index=values.index, dtype="string")
    result.loc[values < test] = "validation"
    result.loc[values < validation] = "train"
    return result


def validate_split_boundaries() -> None:
    split_boundaries()


validate_split_boundaries()
