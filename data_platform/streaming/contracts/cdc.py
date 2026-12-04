"""Debezium PostgreSQL change envelope for the canonical ``transactions`` table.

The domain model stays :class:`TransactionEvent`; this module keeps the change
metadata Debezium adds (operation, before/after images, source LSN, Kafka
coordinates) in a separate, small envelope so updates, deletes and replays can
be told apart without widening the business event.

Contract (``data_platform/storage/scripts/init_postgres.sql``):

* one row per business transaction, keyed by ``transaction_id`` (TEXT, copied
  unchanged from the canonical source; Kafka offsets are never a business key);
* columns are the canonical V2 transaction columns; ``timestamp`` (business event
  time) and ``ingested_at`` are ``TIMESTAMPTZ`` so Debezium emits ISO-8601 UTC
  strings (``ZonedTimestamp``); a ``MicroTimestamp`` integer is also accepted;
* amounts and balances are ``DOUBLE PRECISION``: bit-identical to the float64
  canonical Parquet columns (no NUMERIC rounding, no Debezium decimal encoding);
* ``REPLICA IDENTITY FULL`` so a delete carries the full ``before`` image: the
  entities whose features it affects are only known from that image.

Ordering is the source LSN, never arrival time or event time. A change without
an LSN is rejected, because it could not be ordered against other versions.
A tombstone (``None``/empty value after a delete) is a compaction marker and is
reported as ``None``, never as a malformed business transaction.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Mapping

from data_platform.streaming.contracts.events import TransactionEvent

UTC = timezone.utc


class CdcContractError(ValueError):
    """The message is not a usable change of the canonical transactions table."""


class CdcOperation(str, Enum):
    """Debezium ``op`` codes this pipeline accepts."""

    CREATE = "c"
    UPDATE = "u"
    DELETE = "d"
    SNAPSHOT_READ = "r"

    @property
    def is_insert(self) -> bool:
        return self in {CdcOperation.CREATE, CdcOperation.SNAPSHOT_READ}


@dataclass(frozen=True)
class CdcChange:
    """One ordered version of one transaction.

    ``version`` is the source LSN: a strictly larger value is a newer change of
    the same transaction; an equal value is the same change delivered again.
    ``row`` is the after image, or the before image for a delete.
    """

    operation: CdcOperation
    transaction_id: str
    version: int
    row: Mapping[str, Any]
    before: Mapping[str, Any] | None
    source_ts_ms: int | None
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None

    @property
    def change_id(self) -> str:
        """Stable identity of this source change (transaction + LSN)."""
        return f"{self.transaction_id}:{self.version}"

    def to_event(self) -> TransactionEvent:
        """The business event carried by this change (validated domain rules).

        For a delete this is the deleted version, so the caller knows which
        entities and windows the removal affects.
        """
        return TransactionEvent.from_offline_record(
            _offline_row(self.row),
            event_id=f"cdc:{self.change_id}",
            trace_id=f"cdc:{self.change_id}",
        )

    def metadata(self) -> dict[str, Any]:
        """JSON-safe change metadata carried next to the business event."""
        return {
            "op": self.operation.value,
            "version": self.version,
            "source_ts_ms": self.source_ts_ms,
            "topic": self.topic,
            "partition": self.partition,
            "offset": self.offset,
        }


def _timestamp(value: Any, field: str) -> datetime:
    if isinstance(value, bool) or value is None:
        raise CdcContractError(f"{field} is required")
    if isinstance(value, int):
        # io.debezium.time.MicroTimestamp: microseconds since the epoch, UTC.
        return datetime.fromtimestamp(0, UTC) + timedelta(microseconds=value)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise CdcContractError(f"{field} must carry a UTC offset (TIMESTAMPTZ)")
        return parsed.astimezone(UTC)
    raise CdcContractError(f"{field} has unsupported encoding {type(value).__name__}")


def _offline_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """Postgres column values -> the offline record ``from_offline_record`` reads."""
    values = dict(row)
    values["timestamp"] = _timestamp(values.get("timestamp"), "timestamp")
    values["ingested_at"] = _timestamp(values.get("ingested_at"), "ingested_at")
    return values


def parse_debezium(
    value: str | bytes | None,
    *,
    topic: str | None = None,
    partition: int | None = None,
    offset: int | None = None,
) -> CdcChange | None:
    """Parse one Debezium message value; ``None`` means a tombstone.

    Accepts the JsonConverter envelope with or without ``schema``/``payload``.

    Raises:
        CdcContractError: unsupported operation (truncate, message), missing
            images, missing ``transaction_id`` or missing ``source.lsn``.
    """
    if value is None or (isinstance(value, (bytes, str)) and not value.strip()):
        return None
    try:
        raw = json.loads(value)
    except (TypeError, ValueError) as error:
        raise CdcContractError("change value is not JSON") from error
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise CdcContractError("change value must be a JSON object")
    payload = raw.get("payload", raw) if "schema" in raw or "payload" in raw else raw
    if payload is None:
        return None
    try:
        operation = CdcOperation(payload.get("op"))
    except ValueError as error:
        raise CdcContractError(f"unsupported Debezium op {payload.get('op')!r}") from error
    before, after = payload.get("before"), payload.get("after")
    row = before if operation is CdcOperation.DELETE else after
    if not isinstance(row, dict):
        image = "before" if operation is CdcOperation.DELETE else "after"
        raise CdcContractError(f"op {operation.value} requires a full {image} image (REPLICA IDENTITY FULL)")
    transaction_id = row.get("transaction_id")
    if not transaction_id:
        raise CdcContractError("transaction_id is required")
    source = payload.get("source") or {}
    lsn = source.get("lsn")
    if isinstance(lsn, bool) or not isinstance(lsn, int) or lsn < 0:
        raise CdcContractError("source.lsn is required to order changes")
    if operation is CdcOperation.UPDATE and isinstance(before, dict) and before.get("transaction_id") not in (
        None,
        transaction_id,
    ):
        raise CdcContractError("an update must not change transaction_id")
    ts_ms = source.get("ts_ms")
    return CdcChange(
        operation=operation,
        transaction_id=str(transaction_id),
        version=lsn,
        row=row,
        before=before if isinstance(before, dict) else None,
        source_ts_ms=int(ts_ms) if isinstance(ts_ms, int) else None,
        topic=topic,
        partition=partition,
        offset=offset,
    )


def is_debezium_envelope(raw: Any) -> bool:
    """True for a decoded JSON object shaped like a Debezium change."""
    if not isinstance(raw, dict):
        return False
    payload = raw.get("payload") if isinstance(raw.get("payload"), dict) else raw
    return "op" in payload and "source" in payload


def debezium_change(
    operation: str,
    row: Mapping[str, Any],
    *,
    lsn: int,
    before: Mapping[str, Any] | None = None,
    ts_ms: int | None = None,
) -> str:
    """Render a Debezium-shaped change (``schemas.enable=false``) for fixtures/replay.

    ``row`` is the after image (the deleted row for ``d``). Timestamps must be
    timezone-aware datetimes or ISO strings and are emitted like ``ZonedTimestamp``.
    """

    def encode(image):
        if image is None:
            return None
        values = dict(image)
        for name in ("timestamp", "ingested_at"):
            if isinstance(values.get(name), datetime):
                if values[name].tzinfo is None:
                    raise ValueError(f"{name} must be timezone-aware")
                values[name] = values[name].astimezone(UTC).isoformat().replace("+00:00", "Z")
        return values

    op = CdcOperation(operation)
    payload = {
        "before": encode(row if op is CdcOperation.DELETE else before),
        "after": None if op is CdcOperation.DELETE else encode(row),
        "source": {"connector": "postgresql", "lsn": lsn, "ts_ms": ts_ms, "table": "transactions"},
        "op": op.value,
        "ts_ms": ts_ms,
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))
