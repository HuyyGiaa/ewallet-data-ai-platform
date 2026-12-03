"""Which feature rows an incremental change can affect (no Spark dependency).

Every DP3 feature row is computed at a transaction's own ``event_timestamp`` T
from strictly earlier events of the same entity (``features/temporal.py``):

* bounded windows ``[T - w, T)`` with w in {5 min, 10 min, 1 h, 24 h, 30 d}
  (user and account use up to 30 d; device and merchant up to 24 h);
* one unbounded dependency: ``account_seconds_since_last_tx`` uses the latest
  earlier event of the account (``complete_history_window``), however old;
* ``device_age_seconds`` joins ``devices.first_seen_at`` (a dimension).

A change to a transaction at time e (insert, update, delete, or a moved
timestamp: both the old and the new time count) can therefore change rows at
any T > e of the same entity: within 30 days for windowed values, and the next
account event for the unbounded value, which may be later than 30 days.

The incremental rule recomputes the whole tail ``T >= A`` where A is the
earliest changed event time. Its input is bounded to ``[A - 30 d, end]`` plus one
"seed" row per account (its latest event before ``A - 30 d``). Seeds are older
than every window that starts at or after A, so they only feed the unbounded
previous-event value, and their own rows are filtered out (they are < A).
This is exact for all 31 features; the tail is small when new data arrives at
the end, and a late event costs a recompute proportional to how late it is.
A change of an existing device's ``first_seen_at`` affects that device at every
T, so it rebuilds ``feat_device_behavior`` completely.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

# Longest bounded window across the four DP3 feature tables (verified against
# data_platform/processing/spark/gold/features/*.py).
FEATURE_WINDOWS: dict[str, tuple[timedelta, ...]] = {
    "feat_user_behavior": (timedelta(minutes=5), timedelta(hours=1), timedelta(hours=24), timedelta(days=30)),
    "feat_account_behavior": (timedelta(minutes=5), timedelta(hours=1), timedelta(hours=24), timedelta(days=30)),
    "feat_device_behavior": (timedelta(hours=1), timedelta(hours=24)),
    "feat_merchant_behavior": (timedelta(minutes=10), timedelta(hours=1), timedelta(hours=24)),
}
MAX_FEATURE_WINDOW = max(w for windows in FEATURE_WINDOWS.values() for w in windows)
UNBOUNDED_PREVIOUS_EVENT = {"feat_account_behavior": "account_id"}
DEFAULT_MAX_LATENESS = timedelta(days=45)


class LatenessError(ValueError):
    """A change is older than the incremental lateness bound; a backfill is required."""


@dataclass(frozen=True)
class FeatureRecompute:
    """Bounded recompute plan for one incremental DP3 run."""

    tail_start: datetime | None   # A: every feature row with event_timestamp >= A is rewritten
    rebuild_device_table: bool    # an existing device changed first_seen_at

    @property
    def input_start(self) -> datetime | None:
        """A - MAX_FEATURE_WINDOW: earliest transaction the tail recompute reads."""
        return None if self.tail_start is None else self.tail_start - MAX_FEATURE_WINDOW

    def predicate(self) -> str:
        """Delta replaceWhere predicate for the tail (UTC session time zone)."""
        if self.tail_start is None:
            raise ValueError("no transaction tail to replace")
        return f"event_timestamp >= TIMESTAMP '{self.tail_start.strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def plan_feature_recompute(
    changed_event_times: list[datetime],
    *,
    latest_event_time: datetime | None,
    device_changed: bool = False,
    max_lateness: timedelta = DEFAULT_MAX_LATENESS,
    allow_backfill: bool = False,
) -> FeatureRecompute | None:
    """Return the recompute plan, or None when nothing affects the features."""

    times = [t for t in changed_event_times if t is not None]
    if not times and not device_changed:
        return None
    if not times:
        # Only a device dimension change: no transaction tail, device table rebuild.
        return FeatureRecompute(tail_start=None, rebuild_device_table=True)
    tail_start = min(times)
    if latest_event_time is not None and not allow_backfill:
        if latest_event_time - tail_start > max_lateness:
            raise LatenessError(
                f"earliest changed event {tail_start.isoformat()} is more than {max_lateness} before the latest "
                f"event {latest_event_time.isoformat()}; run an explicit backfill (allow_backfill) or mode=full")
    return FeatureRecompute(tail_start=tail_start, rebuild_device_table=device_changed)


def affected_dates(values) -> list:
    """Sorted distinct non-null partition dates touched by a change set."""
    return sorted({v for v in values if v is not None})
