"""TOO_LATE on the real Flink runtime watermark (not the benchmark logical watermark).

The pure classifier is covered by test_processing; this test runs the job's own
pieces on a Flink mini cluster: Debezium payloads -> the job's source watermark
strategy (``build_source_watermark_strategy``: bounded out-of-orderness 120 s,
``SourceEventTimestampAssigner``) -> ``ParseAndValidate`` -> ``EventTimeDisposition``
with the profile's allowed lateness (600 s) -> ``LateJson`` for the TOO_LATE route.

Records pass one at a time (Python bundle size 1) with a pause longer than the
periodic watermark interval, so the watermark the operator sees is deterministic: after an event at T it is
``T - 120 s - 1 ms`` (Flink's bounded out-of-orderness generator). Expected policy
(contract, unchanged): ON_TIME when ``ts >= watermark``; LATE_ACCEPTED when
``watermark - 600 s <= ts < watermark`` (eligible for features); TOO_LATE below that:
route TOO_LATE, never feature state, one late-reconciliation envelope.

Run inside the Flink 1.19 image with EWALLET_RUN_FLINK_RUNTIME=1; skipped elsewhere.
"""

from __future__ import annotations

import json
import time
import unittest
from datetime import datetime, timedelta, timezone

import os

# Opt-in like the Spark integration tests: PyFlink needs its matching JVM side.
RUN_FLINK = os.environ.get("EWALLET_RUN_FLINK_RUNTIME") == "1"

UTC = timezone.utc
T = datetime(2026, 5, 30, 0, 0, tzinfo=UTC)
MS = timedelta(milliseconds=1)
WM = T - timedelta(seconds=120) - MS  # watermark after the anchor event at T
CASES = [  # (transaction id, event time, expected disposition)
    ("anchor", T, "ON_TIME"),
    ("at-watermark", WM, "ON_TIME"),
    ("just-late", WM - MS, "LATE_ACCEPTED"),
    ("lateness-edge", WM - timedelta(seconds=600), "LATE_ACCEPTED"),
    ("just-too-late", WM - timedelta(seconds=600) - MS, "TOO_LATE"),
    ("twenty-days-late", T - timedelta(days=20), "TOO_LATE"),
    ("next", T + timedelta(seconds=1), "ON_TIME"),
]


def _row(transaction_id: str, at: datetime) -> dict:
    return {"transaction_id": f"tl-{transaction_id}", "account_id": "tl-account", "user_id": "tl-user",
            "device_id": "tl-device", "type": "payment", "amount": 100.0, "currency": "VND",
            "status": "success", "channel": "app", "old_balance": 1000.0, "new_balance": 900.0,
            "merchant_id": "tl-merchant", "counterparty_account_id": None, "timestamp": at,
            "ingested_at": at + timedelta(seconds=1)}


@unittest.skipUnless(RUN_FLINK, "set EWALLET_RUN_FLINK_RUNTIME=1 (inside the Flink 1.19 image)")
class EventTimeFlinkRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyflink.common import Configuration, Types, WatermarkStrategy
        from pyflink.datastream import MapFunction, StreamExecutionEnvironment
        from pyflink.datastream.connectors.number_seq import NumberSequenceSource

        from data_platform.streaming.config.settings import OperatingMode, profile_by_name
        from data_platform.streaming.contracts.cdc import debezium_change
        from data_platform.streaming.flink.job import build_source_watermark_strategy
        from data_platform.streaming.flink.operators import EventTimeDisposition, LateJson, ParseAndValidate
        from data_platform.streaming.flink.records import RuntimeEvent

        class Pause(MapFunction):
            def map(self, value):
                time.sleep(1.0)  # >> pipeline.auto-watermark-interval (100 ms)
                return value

        cls.profile = profile_by_name("baseline")
        payloads = [debezium_change("c", _row(tid, at), lsn=100 + i, ts_ms=0) for i, (tid, at, _) in enumerate(CASES)]
        config = Configuration()
        # One record per Python bundle: otherwise the bundle buffers records and the
        # pause does not separate them from the watermark (see the module docstring).
        config.set_string("python.fn-execution.bundle.size", "1")
        config.set_string("python.fn-execution.bundle.time", "1")
        env = StreamExecutionEnvironment.get_execution_environment(config)
        env.set_parallelism(1)
        env.get_config().set_auto_watermark_interval(100)
        lateness_ms = int(cls.profile.event_time.allowed_lateness.total_seconds() * 1000)
        # A FLIP-27 source like the job's KafkaSource (the legacy from_collection source
        # emits no periodic watermarks), mapped to the payloads by sequence number.
        source = env.from_source(NumberSequenceSource(0, len(payloads) - 1), WatermarkStrategy.no_watermarks(),
                                 "sequence")
        disposed = (source.map(lambda n: payloads[n], output_type=Types.STRING())
                    .map(Pause(), output_type=Types.STRING())
                    .assign_timestamps_and_watermarks(build_source_watermark_strategy(cls.profile,
                                                                                      OperatingMode.NORMAL_STREAMING))
                    .map(ParseAndValidate(cdc_barrier_lsn=0), output_type=Types.STRING())
                    .filter(lambda raw: RuntimeEvent.from_json(raw).route == "VALID")
                    .key_by(lambda raw: RuntimeEvent.from_json(raw).event.transaction_id)
                    .process(EventTimeDisposition(lateness_ms), output_type=Types.STRING()))
        late = disposed.filter(lambda raw: RuntimeEvent.from_json(raw).route == "TOO_LATE").map(
            LateJson(), output_type=Types.STRING())
        with disposed.union(late).execute_and_collect() as results:  # one job: both outputs
            rows = [json.loads(r) for r in results]
        cls.disposed = [RuntimeEvent.from_json(json.dumps(r)) for r in rows if "destination" not in r]
        cls.late = [r for r in rows if "destination" in r]

    def test_profile_is_the_contract(self):
        self.assertEqual((timedelta(seconds=120), timedelta(seconds=600)),
                         (self.profile.event_time.max_out_of_orderness, self.profile.event_time.allowed_lateness))

    def test_runtime_watermark_classifies_every_boundary(self):
        got = {r.event.transaction_id: (r.disposition, r.route, r.observed_watermark_ms) for r in self.disposed}
        for tid, _, expected in CASES:
            disposition, route, _ = got[f"tl-{tid}"]
            self.assertEqual(expected, disposition, tid)
            self.assertEqual("TOO_LATE" if expected == "TOO_LATE" else "ELIGIBLE", route, tid)
        wm_ms = (WM - datetime(1970, 1, 1, tzinfo=UTC)) // MS
        self.assertEqual(wm_ms, got["tl-just-too-late"][2])  # the real watermark, not a logical one

    def test_too_late_goes_only_to_late_reconciliation(self):
        outbound = sorted(json.loads(r["payload"])["transaction_id"] for r in self.late)
        self.assertEqual(["tl-just-too-late", "tl-twenty-days-late"], outbound)
        self.assertTrue(all(r["destination"] == "late" for r in self.late))


if __name__ == "__main__":
    unittest.main()
