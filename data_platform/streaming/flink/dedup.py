"""Transaction deduplication semantics shared by the oracle and the Flink operator.

Two inputs exist:

* legacy generator events (no source version): identity is ``transaction_id``
  within a bounded TTL (:class:`DedupState`);
* CDC changes: identity is ``(transaction_id, source LSN)``. The last applied
  LSN per transaction decides (:func:`classify_change`):

  ===============================  =========================================
  incoming change                  kind
  ===============================  =========================================
  first insert / snapshot read     ``NEW``
  same LSN again                   ``DUPLICATE`` (replay: drop)
  older LSN than the applied one   ``STALE`` (out of order: never applied)
  newer update                     ``UPDATE`` (a correction, not a new tx)
  newer delete                     ``DELETE`` (a correction)
  newer insert of a known id       ``UPDATE`` (same business identity)
  update/delete of an unknown id   ``UPDATE``/``DELETE`` (its insert predates
                                   the cutover barrier or the state TTL)
  ===============================  =========================================
"""

from __future__ import annotations

from datetime import datetime, timedelta
from enum import Enum


class DedupState:
    def __init__(self, ttl: timedelta) -> None:
        self.ttl = ttl
        self._seen: dict[str, datetime] = {}
        self.input_count = 0
        self.duplicate_count = 0
        self.duplicates_removed = 0
        self.output_unique_count = 0

    def is_duplicate(self, transaction_id: str, observed_at: datetime) -> bool:
        self.input_count += 1
        expired = [key for key, expiry in self._seen.items() if expiry <= observed_at]
        for key in expired:
            del self._seen[key]
        expiry = self._seen.get(transaction_id)
        if expiry is not None and expiry > observed_at:
            self.duplicate_count += 1
            self.duplicates_removed += 1
            return True
        self._seen[transaction_id] = observed_at + self.ttl
        self.output_unique_count += 1
        return False


class ChangeKind(str, Enum):
    NEW = "NEW"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    DUPLICATE = "DUPLICATE"
    STALE = "STALE"

    @property
    def applies(self) -> bool:
        """Whether the change is applied (and its version remembered)."""
        return self in {ChangeKind.NEW, ChangeKind.UPDATE, ChangeKind.DELETE}


def classify_change(last_version: int | None, version: int, op: str) -> ChangeKind:
    """Classify one CDC change against the last applied version of its transaction.

    ``op`` is the Debezium code (``c``, ``r``, ``u``, ``d``). Pure: the Flink
    operator keeps ``last_version`` in keyed ValueState, the oracle in a dict.
    """
    if last_version is not None:
        if version == last_version:
            return ChangeKind.DUPLICATE
        if version < last_version:
            return ChangeKind.STALE
    if op == "d":
        return ChangeKind.DELETE
    if op == "u" or (op in {"c", "r"} and last_version is not None):
        return ChangeKind.UPDATE
    if op in {"c", "r"}:
        return ChangeKind.NEW
    raise ValueError(f"unsupported CDC op {op!r}")


class ChangeVersionState:
    """Dict-backed twin of the operator's per-transaction LSN state."""

    def __init__(self) -> None:
        self._versions: dict[str, int] = {}

    def classify(self, transaction_id: str, version: int, op: str) -> ChangeKind:
        kind = classify_change(self._versions.get(transaction_id), version, op)
        if kind.applies:
            self._versions[transaction_id] = version
        return kind
