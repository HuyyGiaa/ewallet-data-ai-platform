"""Deterministic first-deployment bootstrap from immutable Silver history.

The loader is intentionally read-only and bounded to the configured historical
horizon.  It feeds the same downstream managed-state operators used by normal
streaming while online writes remain disabled.

Two Silver layouts are accepted:

* **stable** (DATA-R1 target): ``<root>/silver`` of the stable lakehouse
  (``lakehouse-v2``). Immutability comes from pinned Delta versions of
  ``silver.transactions`` and ``silver.devices`` (time travel), recorded in the
  provenance manifest and in the :class:`CutoverContract`;
* **run-scoped** (legacy, kept for historical evidence/tests):
  ``.../lakehouse/runs/<run_id>/silver``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from itertools import groupby
from typing import Iterable, Mapping
from urllib.parse import urlparse
from uuid import NAMESPACE_URL, uuid5

from data_platform.streaming.contracts.events import TransactionEvent


UTC = timezone.utc

SILVER_TRANSACTION_FIELDS = frozenset(
    {
        "transaction_id",
        "account_id",
        "user_id",
        "device_id",
        "type",
        "amount",
        "currency",
        "status",
        "channel",
        "old_balance",
        "new_balance",
        "merchant_id",
        "counterparty_account_id",
        "timestamp",
        "ingested_at",
    }
)
SILVER_DEVICE_FIELDS = frozenset({"device_id", "first_seen_at"})


class BootstrapMode(str, Enum):
    FIRST_DEPLOY_BOOTSTRAP = "FIRST_DEPLOY_BOOTSTRAP"
    NORMAL_STREAMING = "NORMAL_STREAMING"
    RESTART_RECOVERY = "RESTART_RECOVERY"


@dataclass(frozen=True)
class RuntimeFlow:
    mode: BootstrapMode
    source: str
    destination: str
    accepted_topic_role: str


RUNTIME_FLOWS = {
    BootstrapMode.FIRST_DEPLOY_BOOTSTRAP: RuntimeFlow(
        BootstrapMode.FIRST_DEPLOY_BOOTSTRAP,
        "immutable run-scoped Silver transactions + devices",
        "Flink keyed/window state with online writes disabled",
        "optional reconciliation only",
    ),
    BootstrapMode.NORMAL_STREAMING: RuntimeFlow(
        BootstrapMode.NORMAL_STREAMING,
        "ewallet.transactions.raw.v1",
        "Flink keyed/window state and online updates",
        "immutable historical sink input",
    ),
    BootstrapMode.RESTART_RECOVERY: RuntimeFlow(
        BootstrapMode.RESTART_RECOVERY,
        "Flink checkpoint/savepoint + retained ewallet.transactions.raw.v1",
        "restored Flink keyed/window state",
        "optional reconciliation only",
    ),
}


def _timestamp(value: object, field: str) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime):
        raise ValueError(f"{field} must be a datetime or ISO-8601 string")
    if parsed.tzinfo is None:
        raise ValueError(f"{field} must be timezone-aware")
    return parsed.astimezone(UTC)


@dataclass(frozen=True)
class CanonicalSilverBootstrapSource:
    """Immutable inputs needed to reconstruct all 31 historical states."""

    silver_root: str
    source_run_id: str
    dataset_version: str
    mode: BootstrapMode = BootstrapMode.FIRST_DEPLOY_BOOTSTRAP
    source_kind: str = "immutable_silver"
    manifest_uri: str | None = None
    # Stable layout only: pinned Delta versions {"transactions": v, "devices": v}.
    silver_versions: Mapping[str, int] | None = None
    # Local verification only: accept file:// roots and manifests.
    allow_local: bool = False

    def __post_init__(self) -> None:
        root = self.silver_root.rstrip("/")
        parsed = urlparse(root)
        local = self.allow_local and parsed.scheme == "file"
        if not local and (parsed.scheme != "gs" or not parsed.netloc):
            raise ValueError("canonical Silver bootstrap requires gs:// URI")
        if not root.endswith(f"/lakehouse/runs/{self.source_run_id}/silver"):
            self._validate_stable(root)
        if not self.dataset_version:
            raise ValueError("dataset_version is required")
        if self.mode is not BootstrapMode.FIRST_DEPLOY_BOOTSTRAP:
            raise ValueError("Silver bootstrap source is only valid for first deployment")
        manifest = urlparse(self.manifest_uri or "")
        local_manifest = self.allow_local and manifest.scheme == "file" and manifest.path.strip("/")
        if not local_manifest and (manifest.scheme != "gs" or not manifest.netloc or not manifest.path.strip("/")):
            raise ValueError("canonical bootstrap requires a gs:// provenance manifest")
        object.__setattr__(self, "silver_root", root)

    def _validate_stable(self, root: str) -> None:
        """Stable layout: ``<lakehouse root>/silver`` with pinned Delta versions."""
        from data_platform.processing.spark.lakehouse.layout import LakehouseLayout, LayoutError

        if not root.endswith("/silver") or "/lakehouse/runs/" in root:
            raise ValueError("silver_root must be run-scoped (legacy) or <stable root>/silver")
        try:
            LakehouseLayout(root[: -len("/silver")])
        except LayoutError as error:
            raise ValueError(f"silver_root is not a stable lakehouse root: {error}") from error
        versions = dict(self.silver_versions or {})
        if set(versions) != {"transactions", "devices"} or any(
            isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in versions.values()
        ):
            raise ValueError("stable Silver bootstrap requires pinned versions for transactions and devices")

    @property
    def stable(self) -> bool:
        return not self.silver_root.endswith(f"/lakehouse/runs/{self.source_run_id}/silver")

    def version_of(self, table: str) -> int | None:
        """Pinned Delta version to read (stable layout), or None (run-scoped)."""
        return int(self.silver_versions[table]) if self.stable else None

    @property
    def transactions_uri(self) -> str:
        return f"{self.silver_root}/transactions"

    @property
    def devices_uri(self) -> str:
        return f"{self.silver_root}/devices"


class SilverBootstrapAdapter:
    """Map deduplicated Silver rows to the canonical streaming event contract."""

    def __init__(self, source: CanonicalSilverBootstrapSource) -> None:
        self.source = source

    def to_event(self, row: Mapping[str, object]) -> TransactionEvent:
        missing = SILVER_TRANSACTION_FIELDS - set(row)
        if missing:
            raise ValueError(f"Silver transaction row missing fields: {sorted(missing)}")
        transaction_id = str(row["transaction_id"])
        identity = (
            f"{self.source.dataset_version}/{self.source.source_run_id}/"
            f"{transaction_id}"
        )
        return TransactionEvent(
            event_id=str(uuid5(NAMESPACE_URL, f"bootstrap-event/{identity}")),
            transaction_id=transaction_id,
            user_id=str(row["user_id"]),
            account_id=str(row["account_id"]),
            device_id=str(row["device_id"]),
            merchant_id=(str(row["merchant_id"]) if row["merchant_id"] is not None else None),
            counterparty_account_id=(
                str(row["counterparty_account_id"])
                if row["counterparty_account_id"] is not None
                else None
            ),
            transaction_type=str(row["type"]),
            amount=float(row["amount"]),
            currency=str(row["currency"]),
            status=str(row["status"]),
            channel=str(row["channel"]),
            old_balance=float(row["old_balance"]),
            new_balance=float(row["new_balance"]),
            event_time=_timestamp(row["timestamp"], "timestamp"),
            arrival_time=_timestamp(row["ingested_at"], "ingested_at"),
            schema_version="1.0",
            trace_id=str(uuid5(NAMESPACE_URL, f"bootstrap-trace/{identity}")),
        )

    def ordered_event_groups(
        self, rows: Iterable[Mapping[str, object]]
    ) -> list[list[TransactionEvent]]:
        events = sorted(
            (self.to_event(row) for row in rows),
            key=lambda event: (event.event_time, event.transaction_id),
        )
        return [list(group) for _, group in groupby(events, key=lambda event: event.event_time)]

    @staticmethod
    def device_first_seen(rows: Iterable[Mapping[str, object]]) -> dict[str, datetime]:
        values: dict[str, datetime] = {}
        for row in rows:
            missing = SILVER_DEVICE_FIELDS - set(row)
            if missing:
                raise ValueError(f"Silver device row missing fields: {sorted(missing)}")
            device_id = str(row["device_id"])
            seen = _timestamp(row["first_seen_at"], "first_seen_at")
            existing = values.get(device_id)
            if existing is not None and existing != seen:
                raise ValueError(f"conflicting first_seen_at for {device_id}")
            values[device_id] = seen
        return values

    def account_anchors(
        self,
        rows: Iterable[Mapping[str, object]],
        replay_start: datetime,
    ) -> dict[str, datetime]:
        start = _timestamp(replay_start, "replay_start")
        anchors: dict[str, datetime] = {}
        for row in rows:
            event = self.to_event(row)
            if event.event_time >= start:
                continue
            previous = anchors.get(event.account_id)
            if previous is None or event.event_time > previous:
                anchors[event.account_id] = event.event_time
        return anchors


@dataclass(frozen=True)
class BootstrapProvenance:
    dataset_version: str
    source_run_id: str
    silver_root: str
    status: str

    @classmethod
    def validate(
        cls, payload: Mapping[str, object], source: CanonicalSilverBootstrapSource
    ) -> "BootstrapProvenance":
        provenance = cls(
            dataset_version=str(payload.get("dataset_version", "")),
            source_run_id=str(payload.get("source_run_id") or payload.get("silver_run_id") or ""),
            silver_root=str(payload.get("silver_root", "")).rstrip("/"),
            status=str(payload.get("status", "")),
        )
        if provenance.dataset_version != source.dataset_version:
            raise ValueError("bootstrap manifest dataset identity mismatch")
        if provenance.source_run_id != source.source_run_id:
            raise ValueError("bootstrap manifest run identity mismatch")
        if provenance.silver_root != source.silver_root:
            raise ValueError("bootstrap manifest Silver root mismatch")
        if provenance.status not in {"COMPLETE", "PASS"}:
            raise ValueError("bootstrap provenance is not PASS/COMPLETE")
        if source.stable:
            recorded = {k: int(v) for k, v in dict(payload.get("silver_versions") or {}).items()}
            if recorded != dict(source.silver_versions):
                raise ValueError("bootstrap manifest Silver versions mismatch")
        return provenance


ANCHOR_MERGE_ROWS = 2_000_000


class DeltaSilverBootstrapReader:
    """Concrete Delta/GCS reader; credentials are supplied by the runtime."""

    def __init__(self, source: CanonicalSilverBootstrapSource, storage_options=None) -> None:
        self.source = source
        self.storage_options = dict(storage_options or {})
        self.adapter = SilverBootstrapAdapter(source)

    def _table(self, uri: str):
        from deltalake import DeltaTable

        table = uri.rstrip("/").rsplit("/", 1)[1]
        version = self.source.version_of(table)
        if version is None:
            return DeltaTable(uri, storage_options=self.storage_options)
        return DeltaTable(uri, version=version, storage_options=self.storage_options)

    def latest_event_time(self) -> datetime | None:
        """Largest Silver transaction ``timestamp`` at the pinned version."""
        import pyarrow.compute as pc

        dataset = self._table(self.source.transactions_uri).to_pyarrow_dataset()
        latest = None
        for batch in dataset.scanner(columns=["timestamp"], batch_size=100_000).to_batches():
            value = pc.max(batch.column(0)).as_py()
            if value is not None and (latest is None or value > latest):
                latest = value
        return None if latest is None else _timestamp(
            latest if latest.tzinfo else latest.replace(tzinfo=UTC), "timestamp")

    def transaction_rows(self, replay_start: datetime, cutover: datetime):
        start = _timestamp(replay_start, "replay_start")
        end = _timestamp(cutover, "cutover")
        import pyarrow.dataset as ds

        dataset = self._table(self.source.transactions_uri).to_pyarrow_dataset()
        missing = SILVER_TRANSACTION_FIELDS - set(dataset.schema.names)
        if missing:
            raise ValueError(f"Silver transactions missing fields: {sorted(missing)}")
        scanner = dataset.scanner(
            columns=sorted(SILVER_TRANSACTION_FIELDS),
            filter=(ds.field("timestamp") >= start) & (ds.field("timestamp") < end),
            batch_size=10_000,
        )
        for batch in scanner.to_batches():
            yield from batch.to_pylist()

    def pre_window_rows(self, replay_start: datetime):
        start = _timestamp(replay_start, "replay_start")
        import pyarrow.dataset as ds

        scanner = self._table(self.source.transactions_uri).to_pyarrow_dataset().scanner(
            columns=sorted(SILVER_TRANSACTION_FIELDS),
            filter=ds.field("timestamp") < start,
            batch_size=10_000,
        )
        for batch in scanner.to_batches():
            yield from batch.to_pylist()

    def pre_window_account_anchors(self, replay_start: datetime) -> dict[str, datetime]:
        """Latest transaction time per account before ``replay_start``, aggregated in Arrow.

        Same result as ``SilverBootstrapAdapter.account_anchors(pre_window_rows(...))``,
        without building a Python event per historical row (the 5 GB history is about
        18.6 million rows): only ``account_id`` and ``timestamp`` are read.
        """
        import pyarrow as pa
        import pyarrow.dataset as ds

        start = _timestamp(replay_start, "replay_start")
        scanner = self._table(self.source.transactions_uri).to_pyarrow_dataset().scanner(
            columns=["account_id", "timestamp"], filter=ds.field("timestamp") < start, batch_size=1_000_000)

        def latest_per_account(tables):
            return (pa.concat_tables(tables).group_by("account_id").aggregate([("timestamp", "max")])
                    .select(["account_id", "timestamp_max"]).rename_columns(["account_id", "timestamp"]))

        # The table has one small batch per file (10,118 files for 5 GB): buffer about
        # ANCHOR_MERGE_ROWS rows before merging, or every tiny batch re-aggregates the
        # whole running result.
        latest, pending, pending_rows = None, [], 0
        for batch in scanner.to_batches():
            pending.append(pa.Table.from_batches([batch]))
            pending_rows += batch.num_rows
            if pending_rows >= ANCHOR_MERGE_ROWS:
                latest = latest_per_account(([latest] if latest is not None else []) + pending)
                pending, pending_rows = [], 0
        if pending:
            latest = latest_per_account(([latest] if latest is not None else []) + pending)
        anchors: dict[str, datetime] = {}
        for row in ([] if latest is None else latest.to_pylist()):
            value = row["timestamp"]
            anchors[str(row["account_id"])] = _timestamp(
                value if value.tzinfo else value.replace(tzinfo=UTC), "timestamp")
        return anchors

    def device_rows(self):
        dataset = self._table(self.source.devices_uri).to_pyarrow_dataset()
        missing = SILVER_DEVICE_FIELDS - set(dataset.schema.names)
        if missing:
            raise ValueError(f"Silver devices missing fields: {sorted(missing)}")
        for batch in dataset.scanner(columns=sorted(SILVER_DEVICE_FIELDS), batch_size=10_000).to_batches():
            yield from batch.to_pylist()

    def replay_events(self, replay_start: datetime, cutover: datetime):
        """Yield deterministic replay records; callers must keep online disabled."""
        rows = self.transaction_rows(replay_start, cutover)
        for group in self.adapter.ordered_event_groups(rows):
            for event in group:
                yield event


# --------------------------------------------------------------------------- T0
_MICROSECOND = timedelta(microseconds=1)


class CutoverDecision(str, Enum):
    """Where a live CDC change goes relative to the bootstrap snapshot."""

    IN_SNAPSHOT = "IN_SNAPSHOT"  # LSN <= barrier: already in bootstrapped history
    LIVE = "LIVE"  # after the barrier, event time >= T0
    LIVE_LATE = "LIVE_LATE"  # after the barrier, event time < T0: late/correction path


@dataclass(frozen=True)
class CutoverContract:
    """Deterministic hand-over from bootstrapped history to live CDC.

    * ``t0`` = latest Silver ``timestamp`` at the pinned version + 1 us, so the
      bootstrap reads exactly ``event_time < t0`` of that snapshot;
    * ``replay_start`` = ``t0 - history_window`` (30 d longest feature window
      plus allowed lateness); earlier events only feed account anchors;
    * ``cdc_barrier_lsn``: the source LSN up to which CDC changes are already
      represented in the pinned Silver snapshot.

    Ordering between bootstrap and live data is decided by the **source LSN**,
    never by event time: a change after the barrier whose business event time
    is before ``t0`` is a valid late change or correction (``LIVE_LATE``) and is
    routed to the late/correction path, not dropped.

    The Silver versions must be the ones DP3 consumed for the same dataset
    version, so Flink state and the canonical offline features start from one
    consistent snapshot (:meth:`require_consistent_snapshot`).
    """

    dataset_version: str
    silver_root: str
    silver_versions: Mapping[str, int]
    t0: datetime
    cdc_barrier_lsn: int
    history_window: timedelta = timedelta(days=30, minutes=10)

    def __post_init__(self) -> None:
        object.__setattr__(self, "t0", _timestamp(self.t0, "t0"))
        if isinstance(self.cdc_barrier_lsn, bool) or not isinstance(self.cdc_barrier_lsn, int) or self.cdc_barrier_lsn < 0:
            raise ValueError("cdc_barrier_lsn must be a non-negative integer")
        if set(self.silver_versions) != {"transactions", "devices"}:
            raise ValueError("silver_versions must pin transactions and devices")

    @classmethod
    def from_snapshot(cls, *, dataset_version: str, silver_root: str, silver_versions: Mapping[str, int],
                      latest_event_time: datetime, cdc_barrier_lsn: int) -> "CutoverContract":
        return cls(dataset_version, silver_root.rstrip("/"), dict(silver_versions),
                   _timestamp(latest_event_time, "latest_event_time") + _MICROSECOND, cdc_barrier_lsn)

    @property
    def replay_start(self) -> datetime:
        return self.t0 - self.history_window

    def decide(self, source_lsn: int, event_time: datetime) -> CutoverDecision:
        if source_lsn <= self.cdc_barrier_lsn:
            return CutoverDecision.IN_SNAPSHOT
        return CutoverDecision.LIVE if _timestamp(event_time, "event_time") >= self.t0 else CutoverDecision.LIVE_LATE

    def require_consistent_snapshot(self, progress: Mapping[str, Mapping[str, object]]) -> None:
        """Refuse a cutover whose Silver versions differ from what DP2 wrote and DP3 read.

        ``progress`` is the latest ``_control/progress`` row per stage
        (``{"dp2": {"output_versions": ...}, "dp3": {"source_versions": ...}}``).
        """
        pinned = int(self.silver_versions["transactions"])
        dp2 = dict((progress.get("dp2") or {}).get("output_versions") or {})
        dp3 = dict((progress.get("dp3") or {}).get("source_versions") or {})
        if dp2.get("silver.transactions") != pinned or dp3.get("silver.transactions") != pinned:
            raise ValueError(
                f"cutover Silver version {pinned} differs from DP2 output {dp2.get('silver.transactions')} "
                f"or DP3 input {dp3.get('silver.transactions')}; run DP2/DP3 first or pin their version")
        if dp3.get("silver.devices") != int(self.silver_versions["devices"]):
            raise ValueError("cutover devices version differs from DP3 input")

    def to_json(self) -> str:
        return json.dumps({
            "dataset_version": self.dataset_version, "silver_root": self.silver_root,
            "silver_versions": dict(self.silver_versions), "t0": self.t0.isoformat(),
            "cdc_barrier_lsn": self.cdc_barrier_lsn,
            "history_window_seconds": int(self.history_window.total_seconds()),
        }, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, payload: str | bytes) -> "CutoverContract":
        values = json.loads(payload)
        return cls(values["dataset_version"], values["silver_root"], values["silver_versions"],
                   datetime.fromisoformat(values["t0"]), int(values["cdc_barrier_lsn"]),
                   timedelta(seconds=int(values["history_window_seconds"])))
