"""Production PyFlink operators backed only by Flink managed state.

The dependency-free processor remains the semantic oracle.  These operators
are the deployment path and deliberately do not retain module-global state.

Time inside feature state is kept in **microseconds**, as in the canonical
source (``timestamp[us]``) and DP3 (``unix_micros`` windows ``[T-w, T-1us]``).
Flink timers and watermarks are milliseconds, so one timer finalizes every
distinct microsecond timestamp group of its millisecond, in order.

CDC changes (Debezium envelope) are deduplicated by source LSN; updates and
deletes correct the stored history of their transaction and emit no new
snapshot (see ``dedup.classify_change`` and ``processor.process_changes``).
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone

from pyflink.common import Types
from pyflink.common.time import Time
from pyflink.datastream.functions import FlatMapFunction, KeyedProcessFunction, MapFunction
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor

from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.streaming.contracts.cdc import CdcContractError, is_debezium_envelope, parse_debezium
from data_platform.streaming.contracts.events import TransactionEvent
from data_platform.streaming.contracts.topics import entity_rekey
from data_platform.streaming.flink.dedup import ChangeKind, classify_change
from data_platform.streaming.flink.records import EntityEvent, OutboundRecord, RuntimeEvent
from data_platform.streaming.reconciliation.late import LateEventEnvelope
from data_platform.streaming.retry.routing import FailureEnvelope
from data_platform.streaming.sinks.historical import HistoricalRecord
from data_platform.streaming.sinks.online import OnlineFeatureUpdate

UTC = timezone.utc
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


def _ms(value: datetime) -> int:
    return _us(value) // 1000


def _us(value: datetime) -> int:
    """Exact microseconds since the epoch (no float rounding)."""
    return (value - _EPOCH) // _MICROSECOND


class BootstrapContractError(ValueError):
    """Bootstrap identity or payload is incompatible with the declared replay."""


class BootstrapCutoverError(BootstrapContractError):
    """Live/retry traffic entered the bootstrap-only source before cutover."""


class ParseAndValidate(MapFunction):
    """DLQ ordinary invalid records and fail closed on bootstrap violations."""

    def __init__(
        self,
        expected_dataset_version=None,
        expected_source_run_id=None,
        expected_cutover=None,
        bootstrap_only: bool = False,
        benchmark_replay: bool = False,
        cdc_barrier_lsn: int | None = None,
    ):
        self.cdc_barrier_lsn = cdc_barrier_lsn
        self.expected_dataset_version = expected_dataset_version
        self.expected_source_run_id = expected_source_run_id
        self.expected_cutover = expected_cutover
        self.bootstrap_only = bootstrap_only
        self.benchmark_replay = benchmark_replay

    def _validate_bootstrap_identity(self, raw) -> None:
        expected = {
            "dataset_version": self.expected_dataset_version,
            "source_run_id": self.expected_source_run_id,
            "cutover": self.expected_cutover,
        }
        for field, value in expected.items():
            if value is not None and raw.get(field) != value:
                raise BootstrapContractError(f"bootstrap {field} mismatch")

    def open(self, runtime_context) -> None:
        group = runtime_context.get_metrics_group()
        self.inputs = group.counter("input_events_total")
        self.invalid = group.counter("dlq_total")

    def map(self, payload: str | None) -> str:
        self.inputs.inc()
        if payload is None or not payload.strip():
            # Debezium tombstone (log-compaction marker): not a business record.
            return RuntimeEvent(None, "TOMBSTONE", online_enabled=False).to_json()
        raw = {}
        try:
            raw = json.loads(payload)
        except Exception as error:
            if self.bootstrap_only:
                raise BootstrapContractError(
                    "FIRST_DEPLOY_BOOTSTRAP received malformed JSON; "
                    "bootstrap provenance cannot be verified"
                ) from error
            return self._to_dlq(payload, raw, error)

        kind = raw.get("kind") if isinstance(raw, dict) else None
        if kind == "BENCHMARK_WATERMARK" and self.benchmark_replay:
            return RuntimeEvent(
                None,
                "WATERMARK",
                online_enabled=False,
                control_event_time_ms=int(raw["event_time_ms"]),
            ).to_json()
        if kind == "BENCHMARK_EVENT" and self.benchmark_replay:
            try:
                return RuntimeEvent(
                    TransactionEvent.from_dict(raw["event"]),
                    "VALID",
                    logical_watermark_ms=int(raw["logical_watermark_ms"]),
                ).to_json()
            except Exception as error:
                return self._to_dlq(payload, raw, error)
        if kind == "BOOTSTRAP_COMPLETE":
            self._validate_bootstrap_identity(raw)
            return RuntimeEvent(
                None,
                "BOOTSTRAP_COMPLETE",
                reason=payload,
                bootstrap=True,
                online_enabled=False,
            ).to_json()
        if kind == "BOOTSTRAP_SEED":
            self._validate_bootstrap_identity(raw)
            if raw.get("entity") not in {"device", "account"} or not raw.get("entity_id"):
                raise BootstrapContractError("invalid bootstrap seed")
            return RuntimeEvent(
                None,
                "SEED",
                reason=json.dumps({"entity": raw["entity"], "entity_id": raw["entity_id"]}, sort_keys=True),
                bootstrap=True,
                online_enabled=False,
                device_first_seen_iso=raw.get("device_first_seen_iso"),
                account_anchor_iso=raw.get("account_anchor_iso"),
            ).to_json()
        if kind == "BOOTSTRAP":
            self._validate_bootstrap_identity(raw)
            try:
                return RuntimeEvent(
                    TransactionEvent.from_dict(raw["event"]),
                    "VALID",
                    bootstrap=True,
                    online_enabled=False,
                    device_first_seen_iso=raw.get("device_first_seen_iso"),
                    account_anchor_iso=raw.get("account_anchor_iso"),
                ).to_json()
            except Exception as error:
                raise BootstrapContractError("invalid bootstrap event payload") from error

        if self.bootstrap_only:
            if self.cdc_barrier_lsn is not None and is_debezium_envelope(raw):
                # CDC already in the pinned snapshot (LSN <= barrier, CutoverContract
                # IN_SNAPSHOT) may precede the bootstrap records on the raw topic: skip it.
                routed = self._cdc(payload, raw)
                if RuntimeEvent.from_json(routed).route in {"BEFORE_CUTOVER", "TOMBSTONE"}:
                    return routed
            raise BootstrapCutoverError(
                "FIRST_DEPLOY_BOOTSTRAP received a live/retry event; "
                "stop bootstrap without committing source offsets"
            )

        if is_debezium_envelope(raw):
            return self._cdc(payload, raw)
        try:
            if "original_event" in raw and "retry_count" in raw:
                failure = FailureEnvelope.from_json(payload)
                event = TransactionEvent.from_dict(failure.original_event)
                return RuntimeEvent(event, "VALID", failure.retry_count).to_json()
            return RuntimeEvent(TransactionEvent.from_dict(raw), "VALID").to_json()
        except Exception as error:  # record-level validation boundary
            return self._to_dlq(payload, raw, error)

    def _cdc(self, payload: str, raw) -> str:
        """Debezium change -> VALID event with change metadata, or DLQ/barrier."""
        try:
            change = parse_debezium(payload)
            if change is None:
                return RuntimeEvent(None, "TOMBSTONE", online_enabled=False).to_json()
            event = change.to_event()
        except (CdcContractError, ValueError, KeyError, TypeError) as error:
            return self._to_dlq(payload, raw, error)
        if self.cdc_barrier_lsn is not None and change.version <= self.cdc_barrier_lsn:
            # Already part of the bootstrap snapshot (T0 cutover contract).
            return RuntimeEvent(event, "BEFORE_CUTOVER", online_enabled=False, change=change.metadata()).to_json()
        return RuntimeEvent(event, "VALID", change=change.metadata()).to_json()

    def _to_dlq(self, payload: str, raw, error: Exception) -> str:
        self.invalid.inc()
        retry_count = int(raw.get("retry_count", 0)) if isinstance(raw, dict) else 0
        return RuntimeEvent(
            None,
            "DLQ",
            retry_count=retry_count,
            reason=str(error),
            raw_payload=payload,
        ).to_json()


class ManagedDeduplicate(KeyedProcessFunction):
    """Keyed by ``transaction_id``: legacy 48-hour identity dedup, CDC by LSN.

    Legacy events: a second event with the same id within the TTL is a duplicate.
    CDC changes: the last applied LSN decides (``dedup.classify_change``); an
    equal LSN is a duplicate, an older one is stale, a newer one is an update
    or delete of the same transaction. The decision travels as ``change.kind``.
    """

    def __init__(self, ttl_seconds: int) -> None:
        self.ttl_seconds = ttl_seconds

    def open(self, runtime_context) -> None:
        descriptor = ValueStateDescriptor("transaction-seen", Types.BOOLEAN())
        ttl = (
            StateTtlConfig.new_builder(Time.seconds(self.ttl_seconds))
            .update_ttl_on_create_and_write()
            .never_return_expired()
            .build()
        )
        descriptor.enable_time_to_live(ttl)
        self.seen = runtime_context.get_state(descriptor)
        versions = ValueStateDescriptor("transaction-last-change-lsn", Types.LONG())
        versions.enable_time_to_live(ttl)
        self.last_version = runtime_context.get_state(versions)
        group = runtime_context.get_metrics_group()
        self.duplicates = group.counter("duplicates_detected_total")
        self.removed = group.counter("duplicates_removed_total")
        self.unique = group.counter("output_events_total")

    def process_element(self, value: str, ctx):
        record = RuntimeEvent.from_json(value)
        if record.bootstrap or record.retry_count > 0:
            yield value
            return
        if record.change is not None:
            kind = classify_change(self.last_version.value(), int(record.change["version"]), record.change["op"])
            if not kind.applies:
                self.duplicates.inc()
                self.removed.inc()
                route = "DUPLICATE" if kind is ChangeKind.DUPLICATE else "STALE"
                yield RuntimeEvent(record.event, route, record.retry_count, change=record.change).to_json()
                return
            self.last_version.update(int(record.change["version"]))
            self.unique.inc()
            yield RuntimeEvent(
                record.event, "VALID", record.retry_count, change={**record.change, "kind": kind.value}
            ).to_json()
            return
        if self.seen.value():
            self.duplicates.inc()
            self.removed.inc()
            yield RuntimeEvent(record.event, "DUPLICATE", record.retry_count).to_json()
            return
        self.seen.update(True)
        self.unique.inc()
        yield value


class EventTimeDisposition(KeyedProcessFunction):
    """Classify against the runtime watermark; TOO_LATE never reaches state."""

    def __init__(self, allowed_lateness_ms: int, benchmark_logical_watermark: bool = False) -> None:
        self.allowed_lateness_ms = allowed_lateness_ms
        self.benchmark_logical_watermark = benchmark_logical_watermark

    def open(self, runtime_context) -> None:
        group = runtime_context.get_metrics_group()
        self.on_time = group.counter("on_time_total")
        self.late = group.counter("late_accepted_total")
        self.too_late = group.counter("too_late_total")

    def process_element(self, value: str, ctx):
        record = RuntimeEvent.from_json(value)
        event = record.event
        if self.benchmark_logical_watermark:
            if record.logical_watermark_ms is None:
                raise ValueError("benchmark event missing logical_watermark_ms")
            watermark = record.logical_watermark_ms
        else:
            watermark = ctx.timer_service().current_watermark()
        timestamp = _ms(event.event_time)
        if watermark < 0 or timestamp >= watermark:
            disposition = "ON_TIME"
            self.on_time.inc()
        elif timestamp >= watermark - self.allowed_lateness_ms:
            disposition = "LATE_ACCEPTED"
            self.late.inc()
        else:
            disposition = "TOO_LATE"
            self.too_late.inc()
        yield RuntimeEvent(
            event,
            "TOO_LATE" if disposition == "TOO_LATE" else "ELIGIBLE",
            record.retry_count,
            disposition=disposition,
            bootstrap=record.bootstrap,
            online_enabled=record.online_enabled,
            device_first_seen_iso=record.device_first_seen_iso,
            account_anchor_iso=record.account_anchor_iso,
            logical_watermark_ms=record.logical_watermark_ms,
            observed_watermark_ms=watermark,
            change=record.change,
        ).to_json()


class EntityFanOut(FlatMapFunction):
    def flat_map(self, value: str):
        record = RuntimeEvent.from_json(value)
        for view_name, state_key in entity_rekey(record.event).items():
            entity_key = str(FEATURE_SPECS[view_name]["entity_key"])
            yield EntityEvent(
                view_name=view_name,
                entity_key=entity_key,
                entity_value=state_key.split(":", 1)[1],
                event=record.event,
                disposition=record.disposition,
                bootstrap=record.bootstrap,
                online_enabled=record.online_enabled,
                retry_count=record.retry_count,
                device_first_seen_iso=record.device_first_seen_iso,
                account_anchor_iso=record.account_anchor_iso,
                change_kind=(record.change or {}).get("kind"),
            ).to_json()


_SEED_VIEW = {"device": "device_behavior", "account": "account_behavior"}


def entity_state_key(value: str) -> str:
    """Key of the feature-state operator for an EntityEvent or a bootstrap seed."""
    raw = json.loads(value)
    return f"{raw['view_name']}:{raw['entity_value']}"


class SeedEntity(MapFunction):
    """Bootstrap seed -> state-only input of ``managed-31-feature-state`` (no event)."""

    def map(self, value: str) -> str:
        record = RuntimeEvent.from_json(value)
        target = json.loads(record.reason)
        return json.dumps({"seed": True, "view_name": _SEED_VIEW[target["entity"]],
                           "entity_value": target["entity_id"],
                           "device_first_seen_iso": record.device_first_seen_iso,
                           "account_anchor_iso": record.account_anchor_iso}, sort_keys=True)


class BootstrapCompletionMetric(MapFunction):
    def open(self, runtime_context) -> None:
        self.complete = runtime_context.get_metrics_group().counter("bootstrap_complete_total")

    def map(self, value: str) -> str:
        if RuntimeEvent.from_json(value).route == "BOOTSTRAP_COMPLETE":
            self.complete.inc()
        return value


_WINDOW_US = {
    "5m": 300_000_000,
    "10m": 600_000_000,
    "1h": 3_600_000_000,
    "24h": 86_400_000_000,
    "30d": 2_592_000_000_000,
}


def _window(events, at_us: int, duration_us: int):
    """Events in ``[T - duration, T)`` at microsecond resolution (DP3 rangeBetween)."""
    lower = at_us - duration_us
    return [event for event in events if lower <= _us(event.event_time) < at_us]


def _rate(events):
    return None if not events else sum(e.status == "failed" for e in events) / len(events)


def _std(values):
    if len(values) < 2:
        return None
    mean = sum(values) / len(values)
    return math.sqrt(sum((value - mean) ** 2 for value in values) / (len(values) - 1))


def managed_feature_values(view: str, history, at_us: int, *, device_first_seen_us=None, account_anchor_us=None):
    """The 31 feature values of one view at ``at_us`` from strictly earlier ``history``.

    ``history`` is the entity's events with event time ``< at_us`` in
    (event time, transaction id) order; float sums depend on that order.
    """
    w5 = _window(history, at_us, _WINDOW_US["5m"])
    w10 = _window(history, at_us, _WINDOW_US["10m"])
    w1 = _window(history, at_us, _WINDOW_US["1h"])
    w24 = _window(history, at_us, _WINDOW_US["24h"])
    w30 = _window(history, at_us, _WINDOW_US["30d"])
    amounts30 = [event.amount for event in w30]
    if view == "user_behavior":
        return {"user_tx_count_5m": len(w5), "user_tx_count_1h": len(w1), "user_tx_count_24h": len(w24), "user_amount_sum_1h": sum(e.amount for e in w1), "user_amount_observation_count_30d": len(amounts30), "user_avg_amount_30d": sum(amounts30) / len(amounts30) if amounts30 else None, "user_std_amount_30d": _std(amounts30), "user_failed_rate_24h": _rate(w24), "user_distinct_merchants_24h": len({e.merchant_id for e in w24 if e.merchant_id})}
    if view == "account_behavior":
        previous = [_us(event.event_time) for event in history]
        if account_anchor_us is not None and account_anchor_us < at_us:
            previous.append(account_anchor_us)
        return {"account_tx_count_5m": len(w5), "account_tx_count_1h": len(w1), "account_tx_count_24h": len(w24), "account_amount_sum_1h": sum(e.amount for e in w1), "account_amount_sum_24h": sum(e.amount for e in w24), "account_amount_observation_count_30d": len(amounts30), "account_avg_amount_30d": sum(amounts30) / len(amounts30) if amounts30 else None, "account_std_amount_30d": _std(amounts30), "account_failed_rate_24h": _rate(w24), "account_seconds_since_last_tx": (at_us - max(previous)) / 1_000_000 if previous else None}
    if view == "device_behavior":
        first = device_first_seen_us
        return {"device_age_seconds": max(0.0, (at_us - first) / 1_000_000) if first is not None else 0.0, "device_tx_count_1h": len(w1), "device_tx_count_24h": len(w24), "device_amount_sum_24h": sum(e.amount for e in w24), "device_failed_rate_24h": _rate(w24)}
    return {"merchant_tx_count_10m": len(w10), "merchant_tx_count_1h": len(w1), "merchant_tx_count_24h": len(w24), "merchant_unique_users_10m": len({e.user_id for e in w10}), "merchant_unique_users_1h": len({e.user_id for e in w1}), "merchant_amount_sum_1h": sum(e.amount for e in w1), "merchant_avg_amount_24h": sum(e.amount for e in w24) / len(w24) if w24 else None}


def _history_key(event_us: int, transaction_id: str) -> str:
    return f"{event_us:020d}:{transaction_id}"


class ManagedHistoricalFeatures(KeyedProcessFunction):
    """Timestamp-grouped ``[T-window, T)`` snapshots for all four FeatureViews.

    State per entity: history keyed ``<event_us>:<transaction_id>``, pending
    microsecond groups, device first-seen and the account pre-window anchor
    (both in microseconds). A first version registers a timer for its
    millisecond plus allowed lateness; the timer emits one snapshot per
    distinct microsecond timestamp of that millisecond, oldest first, each
    seeing only strictly earlier events. A CDC update/delete replaces/removes
    the transaction's stored version and emits nothing (reconciliation owns
    rows already emitted). State names carry ``-us`` because the microsecond
    layout is incompatible with the former millisecond state: a deployment
    with this operator starts from a new bootstrap, not an old savepoint.
    """

    def __init__(self, allowed_lateness_ms: int, history_ttl_ms: int) -> None:
        self.allowed_lateness_ms = allowed_lateness_ms
        self.history_ttl_ms = history_ttl_ms

    def open(self, runtime_context) -> None:
        self.events = runtime_context.get_map_state(
            MapStateDescriptor("history-by-time-us-and-id", Types.STRING(), Types.STRING())
        )
        self.pending = runtime_context.get_map_state(
            MapStateDescriptor("pending-timestamp-groups-us", Types.STRING(), Types.BOOLEAN())
        )
        self.device_first_seen = runtime_context.get_state(
            ValueStateDescriptor("device-first-seen-us", Types.LONG())
        )
        self.account_anchor = runtime_context.get_state(
            ValueStateDescriptor("account-pre-window-anchor-us", Types.LONG())
        )
        self.updates = runtime_context.get_metrics_group().counter("online_updates_total")
        self.retries = runtime_context.get_metrics_group().counter("retry_total")
        self.dlq = runtime_context.get_metrics_group().counter("dlq_total")
        self.corrections = runtime_context.get_metrics_group().counter("corrections_total")

    def _remove_transaction(self, transaction_id: str) -> bool:
        """Drop every stored version; True when one was still awaiting its timer."""
        suffix = f":{transaction_id}"
        unemitted = False
        for key in [key for key in self.events.keys() if key.endswith(suffix)]:
            unemitted = unemitted or self.pending.contains(key.split(":", 1)[0])
            self.events.remove(key)
        return unemitted

    def _schedule(self, event_us: int, ctx) -> None:
        if not self.pending.contains(str(event_us)):
            self.pending.put(str(event_us), True)
            ctx.timer_service().register_event_time_timer(event_us // 1000 + self.allowed_lateness_ms + 1)

    def _seed(self, raw: dict) -> None:
        """Bootstrap seed of an entity without replay-window events: state only."""
        if raw["view_name"] == "device_behavior" and raw.get("device_first_seen_iso"):
            candidate = _us(datetime.fromisoformat(raw["device_first_seen_iso"]))
            current = self.device_first_seen.value()
            if current is None or candidate < current:
                self.device_first_seen.update(candidate)
        if raw["view_name"] == "account_behavior" and raw.get("account_anchor_iso"):
            candidate = _us(datetime.fromisoformat(raw["account_anchor_iso"]))
            current = self.account_anchor.value()
            if current is None or candidate > current:
                self.account_anchor.update(candidate)

    def process_element(self, value: str, ctx):
        raw = json.loads(value)
        if raw.get("seed"):
            self._seed(raw)
            return
        item = EntityEvent.from_json(value)
        event_us = _us(item.event.event_time)
        if item.change_kind in {ChangeKind.UPDATE.value, ChangeKind.DELETE.value}:
            unemitted = self._remove_transaction(item.event.transaction_id)
            if item.change_kind == ChangeKind.UPDATE.value:
                self.events.put(_history_key(event_us, item.event.transaction_id), value)
                if unemitted:
                    # Its first version was not emitted yet: emit the latest one instead.
                    self._schedule(event_us, ctx)
            self.corrections.inc()
            return
        self.events.put(_history_key(event_us, item.event.transaction_id), value)
        if item.view_name == "device_behavior":
            candidate = _us(datetime.fromisoformat(item.device_first_seen_iso)) if item.device_first_seen_iso else event_us
            current = self.device_first_seen.value()
            if current is None or candidate < current:
                self.device_first_seen.update(candidate)
        if item.account_anchor_iso:
            self.account_anchor.update(_us(datetime.fromisoformat(item.account_anchor_iso)))
        self._schedule(event_us, ctx)

    def on_timer(self, timestamp: int, ctx):
        at_ms = timestamp - self.allowed_lateness_ms - 1
        due = sorted(int(key) for key in self.pending.keys() if int(key) // 1000 == at_ms)
        # MapState iteration order is not guaranteed (PyFlink merges its worker
        # cache with the backend iterator), and float sums depend on order, so
        # read history in key order: event time, then transaction id.
        stored = [EntityEvent.from_json(raw) for _key, raw in sorted(self.events.items())]
        view = stored[0].view_name if stored else None
        for at_us in due:
            group = sorted((item for item in stored if _us(item.event.event_time) == at_us),
                           key=lambda item: item.event.transaction_id)
            history = [item.event for item in stored if _us(item.event.event_time) < at_us]
            for item in group:
                yield from self._emit(item, history, at_us)
            self.pending.remove(str(at_us))
        if not due:
            return
        cutoff_us = (at_ms - self.history_ttl_ms) * 1000
        for key in list(self.events.keys()):
            evicted_us = int(key.split(":", 1)[0])
            if evicted_us < cutoff_us:
                if view == "account_behavior":
                    anchor = self.account_anchor.value()
                    if anchor is None or evicted_us > anchor:
                        self.account_anchor.update(evicted_us)
                self.events.remove(key)

    def _emit(self, item: EntityEvent, history, at_us: int):
        try:
            values = managed_feature_values(
                item.view_name, history, at_us,
                device_first_seen_us=self.device_first_seen.value(),
                account_anchor_us=self.account_anchor.value(),
            )
            if item.online_enabled and not item.bootstrap:
                spec = FEATURE_SPECS[item.view_name]
                update = OnlineFeatureUpdate(
                    item.view_name,
                    str(spec["entity_name"]),
                    item.entity_key,
                    item.entity_value,
                    item.event.event_time,
                    values,
                    item.event.event_id,
                )
                self.updates.inc()
                yield OutboundRecord("online", update.message_key, update.to_json()).to_json()
        except (ValueError, TypeError, ArithmeticError) as error:
            next_count = item.retry_count + 1
            destination = "retry" if next_count <= 3 else "dlq"
            (self.retries if destination == "retry" else self.dlq).inc()
            failure = FailureEnvelope(item.event.to_dict(), item.event.event_time.isoformat(), next_count, str(error), item.event.trace_id)
            yield OutboundRecord(destination, item.event.transaction_id, failure.to_json()).to_json()


class HistoricalJson(MapFunction):
    def open(self, runtime_context) -> None:
        self.records = runtime_context.get_metrics_group().counter("historical_records_total")

    def map(self, value: str) -> str:
        self.records.inc()
        item = RuntimeEvent.from_json(value)
        payload = HistoricalRecord.from_event(item.event, item.disposition, item.change).to_json()
        return OutboundRecord("accepted", item.event.transaction_id, payload).to_json()


class LateJson(MapFunction):
    def open(self, runtime_context) -> None:
        self.records = runtime_context.get_metrics_group().counter("late_reconciliation_total")

    def map(self, value: str) -> str:
        self.records.inc()
        item = RuntimeEvent.from_json(value)
        observed = (
            datetime.fromtimestamp(item.observed_watermark_ms / 1000, tz=UTC)
            if item.observed_watermark_ms is not None and item.observed_watermark_ms >= 0
            else None
        )
        payload = json.dumps(
            LateEventEnvelope.from_event(item.event, observed, "past watermark plus allowed lateness").__dict__,
            default=str,
            sort_keys=True,
            separators=(",", ":"),
        )
        return OutboundRecord("late", item.event.transaction_id, payload).to_json()


class InvalidJson(MapFunction):
    def map(self, value: str) -> str:
        item = RuntimeEvent.from_json(value)
        try:
            raw = json.loads(item.raw_payload)
        except Exception:
            raw = {"raw_payload": item.raw_payload}
        envelope = FailureEnvelope(
            original_event=raw,
            original_event_time=str(raw.get("event_time", "")),
            retry_count=item.retry_count,
            error_reason=item.reason,
            trace_id=str(raw.get("trace_id", "")),
        )
        key = str(raw.get("transaction_id") or raw.get("event_id") or "invalid")
        return OutboundRecord("dlq", key, envelope.to_json()).to_json()
