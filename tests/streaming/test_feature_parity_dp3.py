"""31-feature parity: Flink operator math and the oracle against DP3 Spark output.

The reference is the committed DP3 golden fixture
(``tests/fixtures/feature_equivalence``, built by the Spark DP3 builders; see its
PROVENANCE.json), so neither streaming implementation checks itself. Integer
features are compared exactly, floating aggregates with an explicit 1e-9
relative tolerance (summation order), nulls must agree.
"""

from __future__ import annotations

import math
import unittest
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.streaming.flink.feature_state import HistoricalFeatureState

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "feature_equivalence"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
VIEWS = {
    "user_behavior": ("feat_user_behavior", "user_id"),
    "account_behavior": ("feat_account_behavior", "account_id"),
    "device_behavior": ("feat_device_behavior", "device_id"),
    "merchant_behavior": ("feat_merchant_behavior", "merchant_id"),
}

try:
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover - environment dependent
    pq = None

try:
    from data_platform.streaming.flink.operators import managed_feature_values
except ImportError:  # pragma: no cover - pyflink missing
    managed_feature_values = None


def at(us: int) -> datetime:
    return EPOCH + timedelta(microseconds=us)


def load_events():
    rows = pq.read_table(FIXTURE / "input_transactions.parquet").to_pylist()
    events = [
        SimpleNamespace(
            transaction_id=f"tx-{index:05d}",
            user_id=row["user_id"], account_id=row["account_id"], device_id=row["device_id"],
            merchant_id=row["merchant_id"], amount=row["amount"], status=row["status"],
            transaction_type=row["type"], event_time=at(row["timestamp_us"]),
        )
        for index, row in enumerate(rows)
    ]
    events.sort(key=lambda event: (event.event_time, event.transaction_id))
    devices = {row["device_id"]: at(row["first_seen_at_us"])
               for row in pq.read_table(FIXTURE / "input_devices.parquet").to_pylist()}
    return events, devices


def same(expected, actual) -> bool:
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, int) and not isinstance(expected, bool):
        return actual == expected
    return math.isclose(float(actual), float(expected), rel_tol=1e-9, abs_tol=1e-9)


@unittest.skipIf(pq is None, "NOT_EXECUTED: pyarrow not installed")
class Dp3GoldenParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.events, cls.devices = load_events()

    def entity_history(self, view):
        _table, key = VIEWS[view]
        history = defaultdict(list)
        for event in self.events:
            if view == "merchant_behavior" and not (event.transaction_type == "payment" and event.merchant_id):
                continue
            history[getattr(event, key)].append(event)
        return history

    def golden(self, view):
        table, key = VIEWS[view]
        return pq.read_table(FIXTURE / f"{table}.parquet").to_pylist(), key

    def compare(self, view, compute):
        rows, key = self.golden(view)
        history = self.entity_history(view)
        mismatches = []
        for row in rows:
            at_us = row["event_timestamp_us"]
            earlier = [event for event in history[row[key]] if (event.event_time - EPOCH) // timedelta(microseconds=1) < at_us]
            values = compute(view, row[key], earlier, at_us)
            for feature in FEATURE_SPECS[view]["features"]:
                if not same(row[feature], values[feature]):
                    mismatches.append((row[key], at_us, feature, row[feature], values[feature]))
        self.assertEqual(mismatches[:5], [], f"{len(mismatches)} mismatches in {view}")
        return len(rows)

    @unittest.skipIf(managed_feature_values is None, "NOT_EXECUTED: pyflink not installed")
    def test_flink_operator_math_matches_dp3_for_all_31_features(self):
        def compute(view, entity, earlier, at_us):
            first = self.devices.get(entity) if view == "device_behavior" else None
            first_us = (first - EPOCH) // timedelta(microseconds=1) if first else None
            return managed_feature_values(view, earlier, at_us, device_first_seen_us=first_us)

        checked = {view: self.compare(view, compute) for view in VIEWS}
        self.assertEqual(sum(len(FEATURE_SPECS[view]["features"]) for view in VIEWS), 31)
        self.assertEqual(checked["user_behavior"], 3000)

    def test_oracle_matches_dp3_for_all_31_features(self):
        def compute(view, entity, earlier, at_us):
            state = HistoricalFeatureState(device_first_seen=self.devices, history_ttl=timedelta(days=400))
            for event in earlier:
                state.add(event)
            probe = earlier[-1] if earlier else next(e for e in self.events if (
                (e.event_time - EPOCH) // timedelta(microseconds=1) == at_us))
            current = SimpleNamespace(**{**probe.__dict__, "event_time": at(at_us)})
            current_entity = VIEWS[view][1]
            setattr(current, current_entity, entity)
            if view == "merchant_behavior":
                current.transaction_type, current.merchant_id = "payment", entity
            return state.snapshot(current)[view].values

        for view in VIEWS:
            self.compare(view, compute)


class FakeContext:
    def __init__(self):
        self.values, self.maps, self.timers = {}, {}, []

    def get_state(self, descriptor):
        store, name = self.values, descriptor.get_name()
        return SimpleNamespace(value=lambda: store.get(name), update=lambda v: store.__setitem__(name, v))

    def get_map_state(self, descriptor):
        data = self.maps.setdefault(descriptor.get_name(), {})
        return SimpleNamespace(
            put=data.__setitem__, get=data.get, contains=data.__contains__,
            remove=lambda key: data.pop(key, None), keys=lambda: list(data), items=lambda: list(data.items()),
        )

    def get_metrics_group(self):
        return SimpleNamespace(counter=lambda _name: SimpleNamespace(inc=lambda *_: None))

    def timer_service(self):
        return SimpleNamespace(register_event_time_timer=self.timers.append)


@unittest.skipIf(managed_feature_values is None, "NOT_EXECUTED: pyflink not installed")
class SubMillisecondTimestampTest(unittest.TestCase):
    """Two events of one user 300 us apart: DP3 lets the second see the first."""

    def test_operator_separates_microsecond_groups_within_one_millisecond(self):
        from data_platform.streaming.contracts.events import TransactionEvent
        from data_platform.streaming.flink.operators import ManagedHistoricalFeatures
        from data_platform.streaming.flink.records import EntityEvent, OutboundRecord
        from data_platform.streaming.sinks.online import OnlineFeatureUpdate

        base = datetime(2026, 5, 31, 22, 0, 0, 646_100, tzinfo=timezone.utc)

        def entity(seq, when):
            event = TransactionEvent(
                event_id=f"e{seq}", transaction_id=f"tx{seq}", user_id="u1", account_id="a1", device_id="d1",
                merchant_id=None, counterparty_account_id=None, transaction_type="deposit", amount=10.0 * seq,
                currency="VND", status="success", channel="app", old_balance=0.0, new_balance=10.0 * seq,
                event_time=when, arrival_time=when, schema_version="1.0", trace_id=f"t{seq}",
            )
            return EntityEvent("user_behavior", "user_id", "u1", event, "ON_TIME", False, True).to_json()

        operator = ManagedHistoricalFeatures(allowed_lateness_ms=0, history_ttl_ms=2_592_600_000)
        context = FakeContext()
        operator.open(context)
        operator.process_element(entity(1, base), context)
        operator.process_element(entity(2, base + timedelta(microseconds=300)), context)
        self.assertEqual(len(set(context.timers)), 1)  # one millisecond timer
        updates = [OnlineFeatureUpdate.from_json(OutboundRecord.from_json(raw).payload)
                   for raw in operator.on_timer(context.timers[0], None)]
        self.assertEqual([u.values["user_tx_count_5m"] for u in updates], [0, 1])
        self.assertEqual(updates[1].values["user_amount_sum_1h"], 10.0)
        self.assertEqual(updates[1].feature_timestamp, base + timedelta(microseconds=300))


if __name__ == "__main__":
    unittest.main()
