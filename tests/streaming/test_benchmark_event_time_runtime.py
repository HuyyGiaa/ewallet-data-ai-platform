"""R2 D1 on a Flink mini cluster: benchmark feature timers follow event time.

The benchmark job keeps only the Java part of its watermark strategy (``from_source``), so
watermarks come from the Kafka record timestamp. Before R2 that was the broker's
LogAppendTime (wall clock); the R2 replay stamps every raw record with its payload event
time instead (``replay.record_timestamps``, which uses the job's ``source_event_time_ms``).

Without Kafka this test feeds the same values through ``assign_timestamps_and_watermarks``
and runs the job's real benchmark operators (parse, dedup, logical-watermark disposition,
fan-out, managed 31-feature state). One record per second (Python bundle size 1), so
watermarks advance between records as they would during a replay:

* event time: Flink's own watermark at arrival makes the LATE_ACCEPTED payment late but
  within the 600 s lateness and the TOO_LATE payment beyond it (the same dispositions the
  payload's logical watermark gives); the late payment arrives after a later same-merchant
  payment whose snapshot still counts it (its timer waits for watermark + 600 s); an exact
  re-delivery (same event id) is counted once, the TOO_LATE payment never reaches feature
  state, the three canonical malformed records reach the DLQ, and every online row equals
  the independent O2 recomputation;
* wall-clock control (the pre-R2 behaviour): the same input loses the late payment from
  that snapshot, because the timer fired on a wall-clock watermark before it arrived.

Run with EWALLET_RUN_FLINK_RUNTIME=1 (PyFlink 1.19 + Java; a `python` with PyFlink on PATH).
"""

from __future__ import annotations

import json
import os
import time
import unittest
from datetime import datetime, timedelta, timezone

RUN_FLINK = os.environ.get("EWALLET_RUN_FLINK_RUNTIME") == "1"
UTC = timezone.utc
T0 = datetime(2026, 5, 30, 10, 0, tzinfo=UTC)
SECOND = timedelta(seconds=1)


def _payloads():
    from data_platform.streaming.benchmark.replay import ALLOWED_LATENESS_MS, MAX_OUT_OF_ORDERNESS_MS, instrument_records
    from data_platform.streaming.contracts.events import TransactionEvent

    def payment(tx, offset_s, merchant="m-shared", event_id=None):
        at = T0 + offset_s * SECOND
        return TransactionEvent(
            event_id=event_id or f"ev-{tx}", transaction_id=tx, user_id=f"u-{tx}", account_id=f"a-{tx}",
            device_id=f"d-{tx}", merchant_id=merchant, counterparty_account_id=None, transaction_type="payment",
            amount=100.0 + offset_s, currency="VND", status="success", channel="app", old_balance=10_000.0,
            new_balance=10_000.0 - 100.0 - offset_s, event_time=at, arrival_time=at, schema_version="1.0",
            trace_id=f"tr-{tx}")

    from dataclasses import replace

    from data_platform.streaming.benchmark.canonical import malformed_payloads

    first = payment("a", 0)
    malformed = [(key, payload) for key, payload, _layer in malformed_payloads(first)]
    logical = [(e.transaction_id, e.to_json()) for e in (
        first, payment("b", 10), payment("c", 310, merchant="m-other"),
        payment("late", 5),  # watermark T0+190 s: LATE_ACCEPTED, b's timer (T0+610 s) still pending
        replace(first, arrival_time=T0 + 320 * SECOND),  # exact re-delivery of a
        payment("d", 2000),
        payment("z", 20),  # watermark T0+1880 s: TOO_LATE
        payment("e", 2100),
    )] + malformed
    transport, max_ms = instrument_records(logical)
    marker = json.dumps({"kind": "BENCHMARK_WATERMARK",
                         "event_time_ms": max_ms + ALLOWED_LATENESS_MS + MAX_OUT_OF_ORDERNESS_MS + 1_000},
                        sort_keys=True, separators=(",", ":"))
    return logical, transport + [("marker", marker)]


def _run_job(transport, wall_clock: bool):
    from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import KeyedProcessFunction, MapFunction, StreamExecutionEnvironment
    from pyflink.datastream.connectors.number_seq import NumberSequenceSource

    from data_platform.streaming.config.settings import OperatingMode, profile_by_name
    from data_platform.streaming.flink.job import build_source_watermark_strategy
    from data_platform.streaming.flink.operators import (
        EntityFanOut, EventTimeDisposition, HistoricalJson, InvalidJson, ManagedDeduplicate,
        ManagedHistoricalFeatures, ParseAndValidate, entity_state_key)
    from data_platform.streaming.flink.records import RuntimeEvent

    class Pause(MapFunction):
        def map(self, value):
            time.sleep(1.0)  # >> auto-watermark interval (100 ms)
            return value

    class WallClock(TimestampAssigner):
        def extract_timestamp(self, value, record_timestamp):
            return time.time_ns() // 1_000_000  # what broker LogAppendTime gave the old replay

    class Probe(KeyedProcessFunction):
        """Flink's current watermark when each record arrives (not the payload's)."""

        def process_element(self, value, ctx):
            try:
                tx = json.loads(value)["event"]["transaction_id"]
            except (KeyError, TypeError, ValueError):
                tx = None
            yield json.dumps({"probe_watermark": ctx.timer_service().current_watermark(), "tx": tx})

    profile = profile_by_name("baseline")
    lateness_ms = int(profile.event_time.allowed_lateness.total_seconds() * 1000)
    config = Configuration()
    config.set_string("python.fn-execution.bundle.size", "1")
    config.set_string("python.fn-execution.bundle.time", "1")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.get_config().set_auto_watermark_interval(100)
    if wall_clock:
        strategy = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(120)) \
            .with_timestamp_assigner(WallClock())
    else:
        strategy = build_source_watermark_strategy(profile, OperatingMode.BENCHMARK_REPLAY)
    payloads = [payload for _key, payload in transport]
    raw = (env.from_source(NumberSequenceSource(0, len(payloads) - 1), WatermarkStrategy.no_watermarks(), "replay")
           .map(lambda n: payloads[n], output_type=Types.STRING())
           .map(Pause(), output_type=Types.STRING())
           .assign_timestamps_and_watermarks(strategy))
    probe = raw.key_by(lambda _raw: 0).process(Probe(), output_type=Types.STRING())
    parsed = raw.map(ParseAndValidate(benchmark_replay=True), output_type=Types.STRING())
    dlq = parsed.filter(lambda r: RuntimeEvent.from_json(r).route == "DLQ").map(InvalidJson(), output_type=Types.STRING())
    deduped = (parsed.filter(lambda r: RuntimeEvent.from_json(r).route == "VALID")
               .key_by(lambda r: RuntimeEvent.from_json(r).event.transaction_id)
               .process(ManagedDeduplicate(int(profile.dedup_ttl.total_seconds())), output_type=Types.STRING())
               .filter(lambda r: RuntimeEvent.from_json(r).route == "VALID"))
    disposed = (deduped.key_by(lambda r: RuntimeEvent.from_json(r).event.transaction_id)
                .process(EventTimeDisposition(lateness_ms, benchmark_logical_watermark=True), output_type=Types.STRING()))
    accepted = (disposed.filter(lambda r: RuntimeEvent.from_json(r).route in {"ELIGIBLE", "TOO_LATE"})
                .map(HistoricalJson(), output_type=Types.STRING()))
    features = (disposed.filter(lambda r: RuntimeEvent.from_json(r).route == "ELIGIBLE")
                .flat_map(EntityFanOut(), output_type=Types.STRING())
                .key_by(entity_state_key)
                .process(ManagedHistoricalFeatures(lateness_ms, int(profile.history_ttl.total_seconds() * 1000)),
                         output_type=Types.STRING()))
    with features.union(dlq, probe, accepted).execute_and_collect() as results:
        rows = [json.loads(item) for item in results]
    online = [json.loads(r["payload"]) for r in rows if r.get("destination") == "online"]
    return {"online": online, "dlq": [r for r in rows if r.get("destination") == "dlq"],
            "accepted": [json.loads(r["payload"]) for r in rows if r.get("destination") == "accepted"],
            "watermarks": [r["probe_watermark"] for r in rows if "probe_watermark" in r],
            "watermark_at": {r["tx"]: r["probe_watermark"] for r in rows if r.get("tx")}}


def _ms(offset_s: float) -> int:
    return (T0 + offset_s * SECOND - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)


def _value(rows, tx, view, feature):
    matches = [r["values"][feature] for r in rows if r["source_event_id"] == f"ev-{tx}" and r["view_name"] == view]
    return matches[0] if len(matches) == 1 else matches


@unittest.skipUnless(RUN_FLINK, "set EWALLET_RUN_FLINK_RUNTIME=1 (PyFlink + Java)")
class BenchmarkEventTimeRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.logical, cls.transport = _payloads()
        cls.event_time = _run_job(cls.transport, wall_clock=False)
        cls.wall_clock = _run_job(cls.transport, wall_clock=True)

    def test_watermark_is_replay_event_time(self):
        finite = [w for w in self.event_time["watermarks"] if -(2**62) < w < 2**62]
        self.assertTrue(finite)
        t0_ms = (T0 - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)
        self.assertIn(t0_ms + 310_000 - 120_000 - 1, finite)  # after c (T0+310 s): bounded out-of-orderness
        self.assertTrue(all(w < t0_ms + 86_400_000 for w in finite))  # 2026-05-30, not wall clock

    def test_flink_watermark_makes_late_and_too_late_by_definition(self):
        at = self.event_time["watermark_at"]
        lateness = 600_000
        # late (T0+5 s) arrives after c (T0+310 s): behind Flink's watermark, within lateness.
        self.assertEqual(_ms(310) - 120_000 - 1, at["late"])
        self.assertLess(_ms(5), at["late"])
        self.assertGreaterEqual(_ms(5), at["late"] - lateness)
        # z (T0+20 s) arrives after d (T0+2000 s): beyond the allowed lateness.
        self.assertLess(_ms(20), at["z"] - lateness)
        dispositions = {}
        for row in self.event_time["accepted"]:
            dispositions.setdefault(row["transaction_id"], []).append(row["disposition"])
        self.assertEqual({"a": ["ON_TIME"], "b": ["ON_TIME"], "c": ["ON_TIME"], "late": ["LATE_ACCEPTED"],
                          "d": ["ON_TIME"], "z": ["TOO_LATE"], "e": ["ON_TIME"]}, dispositions)

    def test_late_arrival_reaches_the_pending_window_and_faults_are_handled(self):
        rows = self.event_time["online"]
        # The late payment is in b's 10 min window: b's timer had not fired when it arrived.
        self.assertEqual(2, _value(rows, "b", "merchant_behavior", "merchant_tx_count_10m"))  # a + late
        self.assertEqual(4, len([r for r in rows if r["source_event_id"] == "ev-late"]))  # it updates state
        # e's 1 h window holds a, late, b, d: neither the re-delivered a nor too-late z.
        self.assertEqual(4, _value(rows, "e", "merchant_behavior", "merchant_tx_count_1h"))
        self.assertEqual(4, len([r for r in rows if r["source_event_id"] == "ev-a"]))  # one row per view, once
        self.assertNotIn("ev-z", {r["source_event_id"] for r in rows})
        dlq = json.dumps(self.event_time["dlq"])
        self.assertEqual(3, len(self.event_time["dlq"]))
        for marker in ("r2-malformed-0", "r2-malformed-1", "r2-malformed-2"):
            self.assertIn(marker, dlq)

    def test_every_online_row_equals_the_independent_recomputation(self):
        from data_platform.streaming.benchmark import oracle

        expected = oracle.expected_dispositions(self.logical)
        o2 = oracle.o2_expected(oracle.eligible_events(self.logical, expected))
        start_us = oracle.iso_us((T0 - timedelta(days=40)).isoformat())
        result = oracle.o2_compare(o2, self.event_time["online"], start_us)
        self.assertTrue(result["passed"], result["mismatches"][:5])
        self.assertEqual(6 * 4, result["online_rows"])  # a, b, c, late, d, e x 4 views

    def test_wall_clock_watermark_reproduces_the_pre_r2_defect(self):
        finite = [w for w in self.wall_clock["watermarks"] if -(2**62) < w < 2**62]
        self.assertTrue(finite and min(finite) > time.time_ns() // 1_000_000 - 86_400_000)
        self.assertEqual(1, _value(self.wall_clock["online"], "b", "merchant_behavior", "merchant_tx_count_10m"))


if __name__ == "__main__":
    unittest.main()
