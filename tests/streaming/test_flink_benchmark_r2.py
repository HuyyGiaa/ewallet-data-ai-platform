"""Flink benchmark R2: canonical workloads, fault injection, D1 timestamps and oracles O1-O4.

Offline tests (no broker, no Flink). The O2 recomputation is validated against the
Spark DP3 golden fixture, so the oracle is not checked against Flink's own operators.
"""

from __future__ import annotations

import gzip
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ai_platform.features.feast.schema import FEATURE_SPECS
from data_platform.streaming.benchmark import canonical, oracle
from data_platform.streaming.benchmark.metrics import (
    STATE_OPERATOR,
    operator_metric_ids,
    pre_drain_watermark_gate,
    snapshot_phase,
    watermark_gate,
)
from data_platform.streaming.benchmark.outputs import (
    canonical_oracle,
    functional_checks,
    raw_partition_distribution,
    raw_timestamp_contract,
)
from data_platform.streaming.benchmark.replay import (
    effective_config_check,
    instrument_records,
    keyed_partition,
    partition_distribution,
    partition_plan,
    record_timestamps,
    retention_recheck,
    timestamp_probe_check,
    topic_config,
)
from data_platform.streaming.config.settings import profile_by_name
from data_platform.streaming.contracts.events import TransactionEvent
from data_platform.streaming.flink.job import source_event_time_ms

try:
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover - environment dependent
    pq = None

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests" / "fixtures" / "feature_equivalence"
UTC = timezone.utc
T0 = datetime(2026, 5, 30, 10, 0, tzinfo=UTC)
START = datetime(2026, 5, 30, tzinfo=UTC)
END = START + timedelta(hours=8)


def event(tx: str, at: datetime, *, merchant="m-1", user=None, amount=100.0, status="success",
          arrival: datetime | None = None, event_id: str | None = None) -> TransactionEvent:
    return TransactionEvent(
        event_id=event_id or f"ev-{tx}", transaction_id=tx, user_id=user or f"u-{tx}", account_id=f"a-{tx}",
        device_id=f"d-{tx}", merchant_id=merchant, counterparty_account_id=None, transaction_type="payment",
        amount=amount, currency="VND", status=status, channel="app", old_balance=1000.0,
        new_balance=1000.0 - amount if status == "success" else 1000.0, event_time=at,
        arrival_time=arrival or at, schema_version="1.0", trace_id=f"tr-{tx}")


def records_of(*events) -> list[tuple[str, str]]:
    return [(e.transaction_id, e.to_json()) for e in events]


class ContractConstantsTest(unittest.TestCase):
    def test_oracle_uses_the_profile_watermark_contract(self) -> None:
        for name in ("baseline", "optimized"):
            settings = profile_by_name(name).event_time
            self.assertEqual(oracle.MAX_OUT_OF_ORDERNESS_MS, settings.max_out_of_orderness.total_seconds() * 1000)
            self.assertEqual(oracle.ALLOWED_LATENESS_MS, settings.allowed_lateness.total_seconds() * 1000)

    def test_oracle_feature_list_is_the_canonical_31(self) -> None:
        for view, spec in FEATURE_SPECS.items():
            self.assertEqual(set(spec["features"]), set(oracle.FEATURE_WINDOWS[view]), view)
        self.assertEqual(31, sum(len(names) for names in oracle.FEATURE_WINDOWS.values()))

    def test_oracle_imports_no_flink_operator(self) -> None:
        source = (ROOT / "data_platform/streaming/benchmark/oracle.py").read_text()
        for forbidden in ("pyflink", "flink.operators", "feature_state", "managed_feature_values"):
            self.assertNotIn(forbidden, source)


@unittest.skipIf(pq is None, "NOT_EXECUTED: pyarrow not installed")
class O2AgainstDp3GoldenTest(unittest.TestCase):
    """O2 must equal the Spark DP3 builders on all 31 features of the golden fixture."""

    def test_o2_matches_dp3_golden_for_all_31_features(self) -> None:
        rows = pq.read_table(FIXTURE / "input_transactions.parquet").to_pylist()
        devices = {r["device_id"]: r["first_seen_at_us"]
                   for r in pq.read_table(FIXTURE / "input_devices.parquet").to_pylist()}
        events = [{"event_id": f"tx-{i:05d}", "transaction_id": f"tx-{i:05d}", "us": r["timestamp_us"],
                   "user": r["user_id"], "account": r["account_id"], "device": r["device_id"],
                   "merchant": r["merchant_id"] if r["type"] == "payment" else None,
                   "merchant_id": r["merchant_id"], "amount": r["amount"], "status": r["status"]}
                  for i, r in enumerate(rows)]
        index = oracle._history_index(events)
        checked, mismatches = 0, []
        for view, (table, key) in oracle.DP3_TABLES.items():
            for row in pq.read_table(FIXTURE / f"{table}.parquet").to_pylist():
                history = index[(view, row[key])]
                times = [e["us"] for e in history]
                values = oracle.features_at(view, history, times, row["event_timestamp_us"],
                                            devices.get(row[key]) if view == "device_behavior" else None)
                for feature, value in values.items():
                    checked += 1
                    if not oracle.close(row[feature], value):
                        mismatches.append((view, row[key], feature, row[feature], value))
        self.assertEqual([], mismatches[:5], f"{len(mismatches)} mismatches")
        self.assertGreater(checked, 3000 * 24)


class ExpectedDispositionTest(unittest.TestCase):
    def test_contract_edges_duplicates_and_malformed(self) -> None:
        wm = T0 - timedelta(milliseconds=120_001)  # watermark after the anchor at T0
        records = records_of(
            event("anchor", T0),
            event("at-wm", wm),
            event("just-late", wm - timedelta(milliseconds=1)),
            event("late-edge", wm - timedelta(seconds=600)),
            event("too-late", wm - timedelta(seconds=600, milliseconds=1)),
        ) + [("anchor", event("anchor", T0, event_id="ev-dup").to_json()), ("bad", "{not json")]
        got = [item["expected"] for item in oracle.expected_dispositions(records)]
        self.assertEqual(["ON_TIME", "ON_TIME", "LATE_ACCEPTED", "LATE_ACCEPTED", "TOO_LATE", "DUPLICATE", "DLQ"], got)

    def test_replay_logical_watermark_equals_oracle_reference(self) -> None:
        records = records_of(event("a", T0 + timedelta(microseconds=999)), event("b", T0 + timedelta(seconds=1)),
                             event("c", T0 - timedelta(seconds=500)))
        transport, _ = instrument_records(records)
        expected = oracle.expected_dispositions(records)
        for item, (_key, payload) in zip(expected, transport):
            reference = item["reference_watermark_ms"]
            self.assertEqual(-(2**63) if reference is None else reference,
                             json.loads(payload)["logical_watermark_ms"])


def slice_events(count: int = 600) -> list[TransactionEvent]:
    """Eight hours of payments over 20 merchants and 40 users, one every 48 s."""
    step = (END - START) / count
    return sorted((event(f"t{i:04d}", START + i * step, merchant=f"m-{i % 20}", user=f"u-{i % 40}",
                         arrival=START + i * step + timedelta(seconds=i % 7)) for i in range(count)),
                  key=lambda e: (e.arrival_time, e.transaction_id))


class InjectionDesignTest(unittest.TestCase):
    def setUp(self) -> None:
        self.saved = dict(canonical.INJECTION_COUNTS)
        canonical.INJECTION_COUNTS.update(LATE_ACCEPTED=5, TOO_LATE=4, DUPLICATE=10, MALFORMED=3)

    def tearDown(self) -> None:
        canonical.INJECTION_COUNTS.clear()
        canonical.INJECTION_COUNTS.update(self.saved)

    def build(self):
        events = slice_events()
        records, injections = canonical.build_correctness(events, START, END)
        return events, records, *canonical.annotate(records, injections)

    def test_counts_dispositions_and_disjointness(self) -> None:
        events, records, expected, injections = self.build()
        by_type = {}
        for row in injections:
            by_type.setdefault(row["type"], []).append(row)
        self.assertEqual({"LATE_ACCEPTED": 5, "TOO_LATE": 4, "DUPLICATE": 10, "MALFORMED": 3},
                         {k: len(v) for k, v in by_type.items()})
        self.assertEqual(len(events) + 10 + 3, len(records))  # moved events keep their count
        moved = [r["transaction_id"] for t in ("LATE_ACCEPTED", "TOO_LATE", "DUPLICATE") for r in by_type[t]]
        self.assertEqual(len(moved), len(set(moved)))
        for row in injections:
            want = {"MALFORMED": "DLQ"}.get(row["type"], row["type"])
            self.assertEqual(want, row["expected"])
            self.assertEqual(want, expected[row["publish_index"]]["expected"])
        for row in by_type["DUPLICATE"]:
            # Exact re-delivery (generator contract): same transaction and event id, only a
            # later arrival; the original was published earlier and is the one counted.
            original = json.loads(records[row["original_publish_index"]][1])
            duplicate = json.loads(records[row["publish_index"]][1])
            self.assertLess(row["original_publish_index"], row["publish_index"])
            self.assertEqual(original["event_id"], duplicate["event_id"])
            self.assertEqual(row["event_id"], original["event_id"])
            self.assertGreaterEqual(duplicate["arrival_time"], original["arrival_time"])
            self.assertEqual({k: v for k, v in original.items() if k != "arrival_time"},
                             {k: v for k, v in duplicate.items() if k != "arrival_time"})
            self.assertEqual("ON_TIME", expected[row["original_publish_index"]]["expected"])

    def test_late_events_are_published_after_their_window_peers(self) -> None:
        _events, records, _expected, injections = self.build()
        for row in injections:
            if row["type"] != "LATE_ACCEPTED":
                continue
            late_at = datetime.fromisoformat(row["event_time"])
            before = [oracle._event_fields(p) for _k, p in records[:row["publish_index"]]]
            seen_max = max(e["us"] for e in before if e and e["transaction_id"] != row["transaction_id"])
            lateness = timedelta(microseconds=seen_max - oracle.iso_us(late_at.isoformat()))
            self.assertGreaterEqual(lateness, timedelta(seconds=300))
            self.assertLessEqual(lateness, timedelta(seconds=720))

    def test_build_is_deterministic(self) -> None:
        self.assertEqual(self.build()[1], self.build()[1])

    def test_annotate_rejects_a_design_that_misses_its_disposition(self) -> None:
        _events, records, _expected, injections = self.build()
        broken = [dict(row) for row in injections]
        late = next(row for row in broken if row["type"] == "LATE_ACCEPTED")
        late["type"] = "TOO_LATE"
        with self.assertRaisesRegex(ValueError, "intended disposition"):
            canonical.annotate(records, broken)


class RecordTimestampTest(unittest.TestCase):
    """D1: the raw topic's CreateTime is exactly what the job's assigner reads."""

    def test_events_markers_and_malformed(self) -> None:
        transport, max_ms = instrument_records(records_of(event("a", T0), event("b", T0 + timedelta(seconds=5)))
                                               + [("bad", "{not json")])
        marker = json.dumps({"kind": "BENCHMARK_WATERMARK", "event_time_ms": max_ms + 721_000},
                            sort_keys=True, separators=(",", ":"))
        stamps = record_timestamps(transport + [("m", marker)])
        self.assertEqual([source_event_time_ms(p) for _k, p in transport[:2]], stamps[:2])
        self.assertEqual(stamps[1], stamps[2])  # malformed never advances the watermark
        self.assertEqual(max_ms + 721_000, stamps[3])
        self.assertLess(stamps[0], 1_800_000_000_000)  # event time (2026-05), not 2026-12 wall clock

    def test_only_raw_topic_uses_create_time(self) -> None:
        self.assertEqual({"message.timestamp.type": "CreateTime", "retention.ms": "-1"}, topic_config("raw"))
        for key in ("accepted", "online", "late", "dlq", "retry"):
            self.assertEqual("LogAppendTime", topic_config(key)["message.timestamp.type"])

    def test_raw_timestamp_contract(self) -> None:
        transport, _ = instrument_records([("bad", "{not json")] + records_of(
            event("a", T0), event("b", T0 + timedelta(seconds=5))))
        raw = [(k, v, 0) for k, v in transport]
        good = [(1, ts) for ts in record_timestamps(transport)]
        result = raw_timestamp_contract(raw, good)
        self.assertTrue(result["passed"])
        # The malformed record's placeholder timestamp (0) is not an event time.
        self.assertEqual(source_event_time_ms(transport[1][1]), result["min_event_time_ms"])
        self.assertFalse(raw_timestamp_contract(raw, [(2, 1_765_000_000_000)] * 3)["passed"])  # LogAppendTime
        rewritten = good[:2] + [(1, good[2][1] + 1)]
        self.assertFalse(raw_timestamp_contract(raw, rewritten)["passed"])  # broker changed a timestamp

    def test_broker_timestamp_probe_check(self) -> None:
        sent = [("a", "x", 1_780_000_000_000), ("b", "y", 1_780_000_001_000)]
        read = [("b", "y", 1, 1_780_000_001_000), ("a", "x", 1, 1_780_000_000_000)]
        self.assertTrue(timestamp_probe_check(sent, read, "CreateTime")["passed"])
        self.assertFalse(timestamp_probe_check(sent, read, "LogAppendTime")["passed"])  # topic config
        self.assertFalse(timestamp_probe_check(sent, read[:1], "CreateTime")["passed"])  # silent loss
        appended = [(k, v, 2, 1_765_000_000_000) for k, v, _kind, _ts in read]
        self.assertFalse(timestamp_probe_check(sent, appended, "CreateTime")["passed"])  # broker clock
        shifted = [(k, v, 1, ts + 1) for k, v, _kind, ts in read]
        self.assertEqual(2, timestamp_probe_check(sent, shifted, "CreateTime")["missing_or_rewritten"])

    def test_watermark_gate_refuses_wall_clock(self) -> None:
        def snap(value):
            return {"vertices": [{"watermarks": [{"id": "0.currentInputWatermark", "value": str(value)}]}]}
        low, high = 1_780_000_000_000, 1_780_100_000_000
        self.assertTrue(watermark_gate([snap(-(2**63)), snap(low + 5)], low, high)["passed"])
        self.assertEqual(2, watermark_gate([snap(low + 5), snap(low + 9), snap(low + 9)], low, high)
                         ["distinct_event_time_values"])
        self.assertFalse(watermark_gate([snap(1_765_000_000_000 + 10**11)], low, high)["passed"])
        self.assertFalse(watermark_gate([snap(-(2**63))], low, high)["passed"])

    def test_operator_metric_discovery(self) -> None:
        available = [{"id": "0.Map.too_late_total"}, {"id": "Source__redpanda.pendingRecords"},
                     {"id": "numRecordsIn"}, {"id": "0.other_total"}]
        self.assertEqual(["0.Map.too_late_total", "Source__redpanda.pendingRecords"], operator_metric_ids(available))


def online_row(view, entity, source, at, values) -> dict:
    return {"view_name": view, "entity_value": entity, "source_event_id": source,
            "feature_timestamp": at.isoformat(), "values": values}


class OracleComparisonTest(unittest.TestCase):
    def setUp(self) -> None:
        self.events = [oracle._event_fields(p) for _k, p in records_of(
            event("a", START + timedelta(hours=1)), event("b", START + timedelta(hours=1, minutes=5)),
            event("c", START + timedelta(hours=26)))]
        self.o2 = oracle.o2_expected(self.events)
        self.start_us = oracle.iso_us(START.isoformat())

    def online(self):
        return [online_row(v, e, s, oracle.EPOCH + timedelta(microseconds=at), vals)
                for (v, e, s), (at, vals) in self.o2.items()]

    def test_o2_accepts_exact_output_and_catches_wrong_missing_and_extra(self) -> None:
        self.assertTrue(oracle.o2_compare(self.o2, self.online(), self.start_us)["passed"])
        rows = self.online()
        rows[0]["values"] = {**rows[0]["values"], next(iter(rows[0]["values"])): 99}
        self.assertFalse(oracle.o2_compare(self.o2, rows, self.start_us)["passed"])
        self.assertEqual(1, oracle.o2_compare(self.o2, self.online()[1:], self.start_us)["missing_rows"])
        extra = self.online() + [online_row("user_behavior", "u-x", "ev-x", START, {})]
        self.assertEqual(1, oracle.o2_compare(self.o2, extra, self.start_us)["extra_rows"])

    def test_o1_coverage_rule_and_too_late_exclusion(self) -> None:
        dp3 = {(v, e, at): dict(vals) for (v, e, _s), (at, vals) in self.o2.items()}
        result = oracle.o1_compare(dp3, self.online(), self.start_us, [])
        self.assertTrue(result["passed"])
        # 24 h features of rows inside the first 24 h are not covered; c's are.
        self.assertEqual("NOT_FULLY_COVERED", result["features"]["user_behavior.user_avg_amount_30d"]["status"])
        self.assertEqual(1, result["features"]["merchant_behavior.merchant_tx_count_24h"]["compared"])
        # DP3 also counts a TOO_LATE transaction; its window cells are excluded, not failed.
        late = oracle._event_fields(event("z", START + timedelta(hours=25)).to_json())
        key = ("merchant_behavior", "m-1", self.events[2]["us"])
        dp3[key] = {**dp3[key], "merchant_tx_count_1h": dp3[key]["merchant_tx_count_1h"] + 1}
        self.assertFalse(oracle.o1_compare(dp3, self.online(), self.start_us, [])["passed"])
        excluded = oracle.o1_compare(dp3, self.online(), self.start_us, [late])
        self.assertTrue(excluded["passed"])
        self.assertGreater(excluded["features"]["merchant_behavior.merchant_tx_count_1h"]["excluded_too_late"], 0)

    def test_seconds_since_last_coverage_uses_the_reference_not_flink(self) -> None:
        at = oracle.iso_us((START + timedelta(hours=2)).isoformat())
        name = "account_seconds_since_last_tx"
        self.assertEqual("FULL", oracle.coverage("account_behavior", name, at, self.start_us, 3600.0))
        # The reference points before the slice: not covered, whatever Flink emitted.
        self.assertEqual("NOT_FULLY_COVERED", oracle.coverage("account_behavior", name, at, self.start_us, 7201.0))
        self.assertEqual("NOT_FULLY_COVERED", oracle.coverage("account_behavior", name, at, self.start_us, None))
        dp3 = {(v, e, t): dict(vals) for (v, e, _s), (t, vals) in self.o2.items()}
        key = next(k for k in dp3 if k[0] == "account_behavior")
        dp3[key][name] = 100.0  # DP3 has a value; Flink emitting null must not hide behind coverage
        rows = self.online()
        result = oracle.o1_compare(dp3, rows, self.start_us, [])
        self.assertFalse(result["passed"])

    def test_o3_record_level(self) -> None:
        a, b = event("a", T0), event("b", T0 + timedelta(seconds=400))
        late = event("late", T0 + timedelta(seconds=100))
        dup = event("a", T0, arrival=T0 + timedelta(seconds=401))  # exact re-delivery
        c = event("c", T0 + timedelta(seconds=402))
        records = records_of(a, b, late) + [("a", dup.to_json()), ("bad", "{not json")] + records_of(c)
        expected = oracle.expected_dispositions(records)
        injections = [{"type": "LATE_ACCEPTED", "publish_index": 2, "transaction_id": "late"},
                      {"type": "DUPLICATE", "publish_index": 3, "transaction_id": "a"},
                      {"type": "MALFORMED", "publish_index": 4, "marker": "{not json"}]
        accepted = [{"transaction_id": "a", "event_id": "ev-a", "disposition": "ON_TIME"},
                    {"transaction_id": "b", "event_id": "ev-b", "disposition": "ON_TIME"},
                    {"transaction_id": "late", "event_id": "ev-late", "disposition": "LATE_ACCEPTED"},
                    {"transaction_id": "c", "event_id": "ev-c", "disposition": "ON_TIME"}]
        dlq = [{"original_event": {"raw_payload": "{not json"}}]
        ok = oracle.o3_dispositions(expected, injections, oracle.observed_routes(accepted, [], dlq, []))
        self.assertTrue(ok["passed"], ok["mismatches"])
        self.assertEqual(["LATE_ACCEPTED", "DROPPED_AS_DUPLICATE", "DLQ"], [r["observed"] for r in ok["injections"]])
        self.assertEqual("c", ok["injections"][2]["next_valid_record"]["transaction_id"])
        receipt = ok["injections"][0]
        self.assertEqual("LOGICAL_PAYLOAD", receipt["reference_watermark_kind"])
        self.assertGreater(receipt["behind_reference_watermark_ms"], 0)
        # The job must keep going after a malformed record: a lost follower fails the receipt.
        stalled = oracle.o3_dispositions(expected, injections, oracle.observed_routes(accepted[:-1], [], dlq, []))
        self.assertFalse(stalled["passed"])
        twice = accepted + [{"transaction_id": "a", "event_id": "ev-a", "disposition": "ON_TIME"}]
        self.assertFalse(oracle.o3_dispositions(expected, injections,
                                                oracle.observed_routes(twice, [], dlq, []))["passed"])
        once = [{"source_event_id": "ev-a"}] * 4  # user, account, device, merchant
        self.assertTrue(oracle.o3_dispositions(expected, injections,
                                               oracle.observed_routes(accepted, [], dlq, once))["passed"])
        self.assertFalse(oracle.o3_dispositions(expected, injections,
                                                oracle.observed_routes(accepted, [], dlq, once * 2))["passed"])

    def test_o4_diff_reports_records_not_just_digests(self) -> None:
        rows = self.online()
        left = oracle.normalized_outputs([], [], [], rows)
        right = oracle.normalized_outputs([], [], [], rows[1:])
        diff = oracle.o4_diff(left, right)
        self.assertFalse(diff["identical"])
        self.assertEqual(1, diff["streams"]["online"]["only_left"])
        self.assertTrue(oracle.o4_diff(left, left)["identical"])


class CompareRecordLevelParityTest(unittest.TestCase):
    """O4: equal lossy summary fields must not hide a normalized record-level difference."""

    def _run(self, root: Path, name: str, accepted: list[dict]) -> Path:
        run = root / name
        (run / "input").mkdir(parents=True)
        (run / "outputs").mkdir()
        (run / "run.json").write_text(json.dumps({
            "mode": "canonical-correctness", "git_sha": "a" * 40, "job_id": name,
            "images": {"flink_bench": "sha256:img"}, "compose_sha256": "c", "uv_lock_sha256": "u",
            "status": "complete"}))
        (run / "input" / "input_manifest.json").write_text(json.dumps({"payload_sha256": "p" * 64}))
        parity = {"accepted_sha256": "same", "online_sha256": "same", "late_sha256": "same", "dlq_count": 0}
        (run / "outputs_summary.json").write_text(json.dumps({"parity": parity}))
        for topic, values in (("accepted", accepted), ("late", []), ("dlq", []), ("online", [])):
            with gzip.open(run / "outputs" / f"{topic}.jsonl.gz", "wt") as handle:
                for value in values:
                    handle.write(json.dumps({"key": value.get("transaction_id"), "value": json.dumps(value)}) + "\n")
        return run

    def _compare(self, baseline: Path, optimized: Path, *extra: str) -> int:
        from unittest import mock

        from data_platform.streaming.benchmark import compare
        with mock.patch.object(compare, "validate_run", return_value=None):
            return compare.main(["--baseline", str(baseline), "--optimized", str(optimized),
                                 "--out", str(baseline.parent / "compare.md"), *extra])

    def test_record_level_mismatch_fails_even_when_summary_parity_matches(self) -> None:
        row = {"transaction_id": "t1", "event_id": "e1", "disposition": "ON_TIME"}
        with tempfile.TemporaryDirectory() as tmp:
            baseline = self._run(Path(tmp), "b", [row])
            optimized = self._run(Path(tmp), "o", [{**row, "event_id": "e1-other"}])
            with self.assertRaisesRegex(ValueError, "record_level"):
                self._compare(baseline, optimized)
            self.assertEqual(3, self._compare(baseline, optimized, "--report-parity-mismatch"))
            text = (Path(tmp) / "compare.md").read_text()
            self.assertIn("O4 PARITY MISMATCH", text)
            self.assertIn("e1-other", text)  # record-level diagnostics kept

    def test_matching_normalized_records_pass(self) -> None:
        row = {"transaction_id": "t1", "event_id": "e1", "disposition": "ON_TIME"}
        with tempfile.TemporaryDirectory() as tmp:
            baseline = self._run(Path(tmp), "b", [row])
            optimized = self._run(Path(tmp), "o", [row])
            self.assertEqual(0, self._compare(baseline, optimized))
            self.assertIn("record_level=True", (Path(tmp) / "compare.md").read_text())

    def test_missing_record_dump_does_not_pass(self) -> None:
        row = {"transaction_id": "t1", "event_id": "e1", "disposition": "ON_TIME"}
        with tempfile.TemporaryDirectory() as tmp:
            baseline = self._run(Path(tmp), "b", [row])
            optimized = self._run(Path(tmp), "o", [row])
            (optimized / "outputs" / "online.jsonl.gz").unlink()
            with self.assertRaisesRegex(ValueError, "record_level_dumps_present"):
                self._compare(baseline, optimized)


class WorkloadFileTest(unittest.TestCase):
    def test_load_refuses_a_modified_file_and_matches_replay_watermarks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            records = records_of(*slice_events(50))
            manifest = canonical.write_workload(Path(tmp) / "w", "performance-p1", records, kind="performance",
                                                partitioning="keyed", extra={})
            loaded, again = canonical.load_workload(Path(tmp) / "w")
            self.assertEqual(records, loaded)
            self.assertEqual(manifest["payload_sha256"], again["payload_sha256"])
            self.assertEqual(50, manifest["unique_transactions"])
            path = Path(tmp) / "w" / "records.jsonl"
            path.write_text(path.read_text().replace("u-1", "u-X", 1))
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                canonical.load_workload(Path(tmp) / "w")

    def test_dp3_reader_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "dp3.jsonl.gz"
            with gzip.open(path, "wt") as handle:
                handle.write(json.dumps({"view": "user_behavior", "entity": "u", "event_timestamp_us": 5,
                                         "values": {"user_tx_count_5m": 0}}) + "\n")
            self.assertEqual({("user_behavior", "u", 5): {"user_tx_count_5m": 0}}, oracle.read_dp3(path))
            with gzip.open(path, "at") as handle:
                handle.write(json.dumps({"view": "user_behavior", "entity": "u", "event_timestamp_us": 5,
                                         "values": {"user_tx_count_5m": 1}}) + "\n")
            with self.assertRaisesRegex(ValueError, "conflicting"):
                oracle.read_dp3(path)


class DriverContractTest(unittest.TestCase):
    def test_script_offers_canonical_runs_and_bounded_capture_hold(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        for needed in ("canonical-correctness", "--canonical-oracle", "hold_for_capture", 'RELEASE',
                       "FLINK_BENCH_HOLD_MAX_S", "image_revision", "--report-parity-mismatch",
                       "--timestamp-probe", "resource_gate"):
            self.assertIn(needed, script)
        # Resource STOP gates: before the stack starts and before every run; no prune anywhere.
        self.assertIn('resource_gate "$UP_MIN_MEM_GIB" "$UP_MIN_DISK_GIB"', script)
        self.assertIn('resource_gate "$RUN_MIN_MEM_GIB" "$RUN_MIN_DISK_GIB"', script)
        self.assertNotRegex(script, r"docker[^\n#]*prune")
        self.assertNotIn("down -v", script)
        # The hold happens after every measurement and before cancellation.
        self.assertLess(script.index("== read isolated output topics =="), script.index('hold_for_capture "$run"'))
        self.assertLess(script.index('hold_for_capture "$run"'), script.index("== cancel job =="))

    def test_image_is_labelled_with_the_source_revision(self) -> None:
        compose = (ROOT / "infra/docker/flink-benchmark/compose.yml").read_text()
        self.assertIn("SOURCE_SHA: ${SOURCE_SHA:-unknown}", compose)
        self.assertIn('LABEL org.opencontainers.image.revision="${SOURCE_SHA}"',
                      (ROOT / "infra/docker/flink-benchmark/Dockerfile").read_text())

    def test_production_job_is_not_modified_by_the_benchmark_fix(self) -> None:
        # D1 lives in the replay (record timestamps); job.py keeps its state fingerprint.
        source = (ROOT / "data_platform/streaming/flink/job.py").read_text()
        self.assertIn("raw = _from_source_with_watermarks(env, source, watermark_strategy, input_parallelism)", source)


# --- R2-1 final remediation (CR-08..CR-13, D7) -------------------------------------------

def _ms(at: datetime) -> int:
    return int(at.timestamp() * 1000)


class PartialReplayO1Test(unittest.TestCase):
    """CR-08: O1 needs the whole slice; a prefix replay reports NOT_APPLICABLE, never PASS/FAIL."""

    def run_oracle(self, *, slice_events_count: int, dp3_shift: float = 0.0, online_shift: float = 0.0):
        events = [event(f"t{i}", START + timedelta(hours=1, minutes=i)) for i in range(6)]
        records = records_of(*events)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            canonical.write_workload(root / "w", "performance-p1", records, kind="performance",
                                     partitioning="keyed",
                                     extra={"slice": {"start": START.isoformat(), "events": slice_events_count}})
            expected = oracle.expected_dispositions(records)
            o2 = oracle.o2_expected(oracle.eligible_events(records, expected))
            dp3_path = root / "dp3.jsonl.gz"
            with gzip.open(dp3_path, "wt") as handle:
                for (view, entity, _source), (at, values) in o2.items():
                    shifted = {k: (v + dp3_shift if isinstance(v, (int, float)) and v is not None else v)
                               for k, v in values.items()}
                    handle.write(json.dumps({"view": view, "entity": entity, "event_timestamp_us": at,
                                             "values": shifted}) + "\n")
            online = []
            for (view, entity, source), (at, values) in o2.items():
                row = online_row(view, entity, source, oracle.EPOCH + timedelta(microseconds=at), values)
                if online_shift:
                    key = next(k for k, v in values.items() if isinstance(v, (int, float)))
                    row["values"] = {**values, key: values[key] + online_shift}
                online.append(row)
            accepted = [{"transaction_id": e.transaction_id, "event_id": e.event_id, "disposition": "ON_TIME"}
                        for e in events]
            topics = {"accepted": [(a["transaction_id"], json.dumps(a), 0) for a in accepted],
                      "late": [], "dlq": [], "online": [(r["entity_value"], json.dumps(r), 0) for r in online]}
            return canonical_oracle(topics, root / "w", dp3_path)

    def test_partial_replay_o1_is_not_applicable_even_when_dp3_differs(self) -> None:
        result = self.run_oracle(slice_events_count=100, dp3_shift=7.0)  # no false FAIL
        self.assertEqual("PARTIAL_REPLAY", result["replay_scope"])
        self.assertEqual(oracle.NOT_APPLICABLE_PARTIAL_REPLAY, result["verdicts"]["O1"])
        self.assertIsNone(result["o1_dp3"]["passed"])
        self.assertEqual("PASS", result["verdicts"]["O2"])
        self.assertTrue(result["passed"])
        self.assertGreater(result["compared"], 0)

    def test_partial_replay_is_never_a_false_pass_and_o2_still_runs(self) -> None:
        result = self.run_oracle(slice_events_count=100, online_shift=3.0)
        self.assertEqual(oracle.NOT_APPLICABLE_PARTIAL_REPLAY, result["verdicts"]["O1"])
        self.assertNotEqual("PASS", result["verdicts"]["O1"])
        self.assertEqual("FAIL", result["verdicts"]["O2"])
        self.assertFalse(result["passed"])

    def test_full_slice_keeps_the_o1_contract_and_detects_a_real_dp3_mismatch(self) -> None:
        good = self.run_oracle(slice_events_count=6)
        self.assertEqual("FULL_SLICE", good["replay_scope"])
        self.assertEqual("PASS", good["verdicts"]["O1"])
        bad = self.run_oracle(slice_events_count=6, dp3_shift=7.0)
        self.assertEqual("FAIL", bad["verdicts"]["O1"])
        self.assertFalse(bad["passed"])

    def test_scope_rule(self) -> None:
        self.assertEqual("FULL_SLICE", oracle.replay_scope({"unique_transactions": 9, "slice": {"events": 9}}))
        self.assertEqual("PARTIAL_REPLAY", oracle.replay_scope({"unique_transactions": 3, "slice": {"events": 9}}))
        self.assertEqual("PARTIAL_REPLAY", oracle.replay_scope({"unique_transactions": 3}))


MAY = datetime(2026, 5, 30, tzinfo=UTC)
WALL = datetime(2026, 12, 8, 9, 0, tzinfo=UTC)


def snap(taken: datetime, *watermarks, name=f"KeyedProcess -> {STATE_OPERATOR}", seconds=1) -> dict:
    return {"taken_at": taken.isoformat(), "completed_at": (taken + timedelta(seconds=seconds)).isoformat(),
            "vertices": [{"name": name, "watermarks": [{"id": "0.currentInputWatermark", "value": str(v)}
                                                       for v in watermarks]}]}


class PreDrainWatermarkGateTest(unittest.TestCase):
    """CR-09: P1_B_PRE_DRAIN_WATERMARK_GATE from recorded phase boundaries."""

    def setUp(self) -> None:
        self.boundaries = {"publish_started": WALL.isoformat(),
                           "drain_started": (WALL + timedelta(minutes=5)).isoformat(),
                           "quiesced_at": (WALL + timedelta(minutes=8)).isoformat(),
                           "hold_started": None, "hold_released": None}
        self.min_ms, self.max_ms = _ms(MAY), _ms(MAY + timedelta(hours=8))
        self.marker_ms = self.max_ms + 3_600_000

    def gate(self, snapshots, *, contract=True, no_loss=True):
        return pre_drain_watermark_gate(snapshots, self.boundaries, min_event_ms=self.min_ms,
                                        max_event_ms=self.max_ms, marker_ms=self.marker_ms,
                                        timestamp_contract_passed=contract, no_record_loss=no_loss)

    def progressing(self):
        return [snap(WALL + timedelta(minutes=1), self.min_ms + 600_000),
                snap(WALL + timedelta(minutes=2), self.min_ms + 3_600_000)]

    def test_two_distinct_pre_drain_values_pass(self) -> None:
        result = self.gate(self.progressing() + [snap(WALL + timedelta(minutes=6), self.marker_ms - 120_001)])
        self.assertEqual("PASS", result["verdict"], result["reasons"])
        self.assertEqual(2, result["pre_drain_distinct_values"])

    def test_values_only_after_the_drain_fail(self) -> None:
        late = [snap(WALL + timedelta(minutes=6), self.min_ms + 600_000),
                snap(WALL + timedelta(minutes=7), self.min_ms + 3_600_000)]
        result = self.gate(late)
        self.assertEqual("WATERMARK_PRE_DRAIN_GATE_FAILED", result["verdict"])
        self.assertEqual(0, result["pre_drain_distinct_values"])

    def test_a_single_value_fails(self) -> None:
        same = [snap(WALL + timedelta(minutes=1), self.min_ms + 600_000),
                snap(WALL + timedelta(minutes=2), self.min_ms + 600_000)]
        self.assertFalse(self.gate(same)["passed"])

    def test_a_december_value_fails(self) -> None:
        result = self.gate(self.progressing() + [snap(WALL + timedelta(minutes=3), _ms(WALL))])
        self.assertFalse(result["passed"])
        self.assertTrue(any("beyond replay event time" in r for r in result["reasons"]))

    def test_no_watermark_fails(self) -> None:
        initial = -(2**63)
        result = self.gate([snap(WALL + timedelta(minutes=1), initial), snap(WALL + timedelta(minutes=2), initial)])
        self.assertFalse(result["passed"])
        self.assertFalse(self.gate([snap(WALL + timedelta(minutes=1))])["passed"])

    def test_valid_watermarks_with_a_failed_timestamp_contract_or_loss_fail(self) -> None:
        self.assertFalse(self.gate(self.progressing(), contract=False)["passed"])
        self.assertFalse(self.gate(self.progressing(), no_loss=False)["passed"])

    def test_values_from_another_operator_do_not_count(self) -> None:
        other = [snap(WALL + timedelta(minutes=m), self.min_ms + m * 600_000, name="Source: raw") for m in (1, 2)]
        result = self.gate(other)
        self.assertFalse(result["passed"])
        self.assertTrue(any(STATE_OPERATOR in r for r in result["reasons"]))

    def test_phases_come_from_recorded_boundaries(self) -> None:
        b = dict(self.boundaries, hold_started=(WALL + timedelta(minutes=9)).isoformat().replace("+00:00", "Z"),
                 hold_released=(WALL + timedelta(minutes=20)).isoformat().replace("+00:00", "Z"))
        self.assertEqual("PRE_PUBLISH", snapshot_phase(snap(WALL - timedelta(minutes=1)), b))
        self.assertEqual("PUBLISHING", snapshot_phase(snap(WALL + timedelta(minutes=1)), b))
        # A snapshot whose REST reads straddle the drain start never counts as pre-drain.
        self.assertEqual("BOUNDARY", snapshot_phase(snap(WALL + timedelta(minutes=5) - timedelta(seconds=1),
                                                         seconds=5), b))
        self.assertEqual("DRAINING", snapshot_phase(snap(WALL + timedelta(minutes=6)), b))
        self.assertEqual("FINALIZED", snapshot_phase(snap(WALL + timedelta(minutes=8, seconds=30)), b))
        self.assertEqual("HOLD", snapshot_phase(snap(WALL + timedelta(minutes=10)), b))
        self.assertEqual("UNKNOWN", snapshot_phase({"taken_at": WALL.isoformat()}, b))
        self.assertEqual("UNKNOWN", snapshot_phase(snap(WALL + timedelta(minutes=1)), {"publish_started": None}))


class KeyedCorrectnessTest(unittest.TestCase):
    """D7: deterministic keyed layout of the correctness workload, identical for both profiles."""

    def setUp(self) -> None:
        self.saved = dict(canonical.INJECTION_COUNTS)
        canonical.INJECTION_COUNTS.update(LATE_ACCEPTED=5, TOO_LATE=4, DUPLICATE=10, MALFORMED=3)
        events = sorted((event(f"t{i:04d}", START + i * (END - START) / 2400, merchant=f"m-{i % 20}",
                               user=f"u-{i % 40}") for i in range(2400)), key=lambda e: (e.arrival_time, e.transaction_id))
        self.records, self.injections = canonical.build_correctness(events, START, END)
        _expected, self.rows = canonical.annotate(self.records, self.injections)

    def tearDown(self) -> None:
        canonical.INJECTION_COUNTS.clear()
        canonical.INJECTION_COUNTS.update(self.saved)

    def test_partition_assignment_is_explicit_crc32_and_deterministic(self) -> None:
        import zlib
        self.assertEqual(zlib.crc32(b"t0001") % 12, keyed_partition("t0001", 12))
        self.assertEqual(partition_plan(self.records, 12), partition_plan(list(self.records), 12))
        distribution = partition_distribution(partition_plan(self.records, 12))
        self.assertEqual(len(self.records), sum(distribution.values()))
        self.assertEqual(12, len(distribution))  # every partition carries records
        self.assertEqual("keyed", canonical.CORRECTNESS_PARTITIONING)

    def test_duplicate_keeps_the_identity_and_partition_of_its_original(self) -> None:
        plan = partition_plan(self.records, 12)
        for row in self.rows:
            if row["type"] != "DUPLICATE":
                continue
            original, duplicate = row["original_publish_index"], row["publish_index"]
            self.assertEqual(plan[original], plan[duplicate])
            self.assertLess(original, duplicate)  # same partition, so Flink reads the original first
            self.assertEqual(json.loads(self.records[original][1])["event_id"],
                             json.loads(self.records[duplicate][1])["event_id"])

    def test_late_events_follow_their_window_peers_within_their_partition_order(self) -> None:
        plan = partition_plan(self.records, 12)
        for row in self.rows:
            if row["type"] not in {"LATE_ACCEPTED", "TOO_LATE"}:
                continue
            index = row["publish_index"]
            same = [i for i in range(index) if plan[i] == plan[index]]
            self.assertTrue(same)  # published after earlier records of its own partition
            self.assertEqual(sorted(same), same)

    def test_source_watermark_upper_bound_never_passes_the_logical_reference(self) -> None:
        model = canonical.keyed_source_watermark_bound(self.records)
        self.assertTrue(model["passed"], model)
        self.assertEqual(0, model["bound_above_logical_reference"])
        self.assertIsNotNone(model["all_partitions_active_from_index"])
        # The model is an upper bound: a layout that sends everything to one partition never
        # lets the bound exceed the (identical) single-stream logical watermark either.
        self.assertTrue(canonical.keyed_source_watermark_bound(self.records, partitions=1)["passed"])

    def test_workload_manifest_freezes_the_layout_and_the_digest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            a = canonical.write_workload(Path(tmp) / "a", "correctness", self.records, kind="correctness",
                                         partitioning="keyed", extra={})
            b = canonical.write_workload(Path(tmp) / "b", "correctness", self.records, kind="correctness",
                                         partitioning="keyed", extra={})
        self.assertEqual(a["payload_sha256"], b["payload_sha256"])
        self.assertEqual(a["partition_distribution"], b["partition_distribution"])
        self.assertTrue(a["keyed_source_watermark_model"]["passed"])

    def test_readback_distribution_is_compared_with_the_plan(self) -> None:
        raw = [(k, v, 0) for k, v in self.records] + [("drain", '{"kind":"BENCHMARK_WATERMARK"}', 0)]
        plan = partition_plan(self.records, 12)
        times = [("CREATE_TIME", 0, p) for p in plan] + [("CREATE_TIME", 0, 3)]
        observed = raw_partition_distribution(raw, times)
        self.assertEqual(partition_distribution(plan), observed)  # drain markers excluded
        manifest = {"publish": {"partition_distribution": partition_distribution(plan)}, "emitted_records": 1,
                    "unique_transactions": 1, "invalid_records": 0, "late_arrival_transactions": 0}
        base = {"record_counts": {"raw": 1, "dlq": 0, "late": 0, "online": 1, "retry": 0},
                "accepted_unique_transactions": 1, "accepted_duplicate_keys": 0}
        ok = functional_checks(dict(base, raw_partition_distribution=observed), manifest)
        self.assertTrue(ok["raw_partition_distribution_matches_plan"])
        self.assertTrue(ok["all_passed"])
        moved = dict(observed, **{"0": observed["0"] - 1, "1": observed["1"] + 1})
        bad = functional_checks(dict(base, raw_partition_distribution=moved), manifest)
        self.assertFalse(bad["raw_partition_distribution_matches_plan"])
        self.assertFalse(bad["all_passed"])

    def test_replay_refuses_a_plan_that_differs_from_the_manifest(self) -> None:
        source = (ROOT / "data_platform/streaming/benchmark/replay.py").read_text()
        self.assertIn("keyed partition plan differs from the prepared workload manifest", source)
        self.assertIn('routing = {"partition": plan[index]}', source)


class KafkaContractConfigTest(unittest.TestCase):
    """CR-11: the probe checks the broker's effective topic configuration and retention."""

    GOOD = {"message.timestamp.type": "CreateTime", "retention.ms": "-1", "cleanup.policy": "delete",
            "retention.bytes": "-1"}

    def test_effective_config(self) -> None:
        self.assertTrue(effective_config_check(self.GOOD)["passed"])
        self.assertTrue(effective_config_check(dict(self.GOOD, **{"retention.bytes": str(20 * 1024**3)}))["passed"])
        for change in ({"message.timestamp.type": "LogAppendTime"}, {"retention.ms": "604800000"},
                       {"cleanup.policy": "compact"}, {"retention.bytes": "1048576"}, {"retention.bytes": None},
                       {"retention.bytes": "x"}):
            self.assertFalse(effective_config_check(dict(self.GOOD, **change))["passed"], change)

    def test_retention_recheck(self) -> None:
        before = {0: (0, 100), 1: (0, 90)}
        self.assertTrue(retention_recheck(before, dict(before))["passed"])
        self.assertFalse(retention_recheck(before, {0: (40, 100), 1: (0, 90)})["passed"])  # records deleted
        self.assertFalse(retention_recheck({}, {})["passed"])

    def test_driver_never_falls_back_to_log_append_time(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        source = (ROOT / "data_platform/streaming/benchmark/replay.py").read_text()
        self.assertIn("R2_KAFKA_TIMESTAMP_CONTRACT_FAILED", script)
        self.assertIn("R2_KAFKA_TIMESTAMP_CONTRACT_FAILED", source)
        self.assertNotIn("LogAppendTime", topic_config("raw").values())


class ResourceGateTest(unittest.TestCase):
    """CR-12: the driver's resource gate, run alone (no Docker)."""

    def run_gate(self, mem: str, disk: str):
        import subprocess
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        start = script.index("resource_gate() {")
        end = script.index("\n}\n", start) + 3
        body = "die() { echo \"$*\" >&2; exit 1; }\nlog() { :; }\nEVIDENCE=/tmp\n" + script[start:end]
        return subprocess.run(["bash", "-c", body + f'\nresource_gate {mem} {disk}\necho GATE_OK'],
                              capture_output=True, text=True, cwd=ROOT)

    def test_blocks_and_passes(self) -> None:
        blocked = self.run_gate("99999", "99999")
        self.assertNotEqual(0, blocked.returncode)
        self.assertIn("RESOURCE_GATE_BLOCKED", blocked.stdout + blocked.stderr)
        ok = self.run_gate("0", "0")
        self.assertEqual(0, ok.returncode, ok.stderr)
        self.assertIn("GATE_OK", ok.stdout)

    def test_thresholds_and_sink_reader_limit(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        for needed in ("UP_MIN_MEM_GIB=18", "UP_MIN_DISK_GIB=15", "RUN_MIN_MEM_GIB=10", "RUN_MIN_DISK_GIB=6"):
            self.assertIn(needed, script)
        compose = (ROOT / "infra/docker/flink-benchmark/compose.yml").read_text()
        self.assertIn("mem_limit: 5g", compose)


class MetricSemanticsTest(unittest.TestCase):
    """CR-13: completion rate is named for what it measures; the old name is an alias only."""

    def test_completion_rate_and_alias(self) -> None:
        source = (ROOT / "data_platform/streaming/benchmark/outputs.py").read_text()
        self.assertIn('"end_to_end_completion_rate_eps": completion_rate', source)
        self.assertIn('"processing_throughput_eps": completion_rate', source)
        compare = (ROOT / "data_platform/streaming/benchmark/compare.py").read_text()
        for needed in ("## Metric definitions", "NOT a Flink operator throughput", "max_pending_records",
                       "max_committed_offset_lag", "feature_latency_", "combined effect of the profile"):
            self.assertIn(needed, compare)


class GateDriverTest(unittest.TestCase):
    """CR-09/CR-11: gate receipts are enforced by the driver before C1 and P2."""

    def test_gates_are_required_in_order(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        for needed in ("require_gate R2_KAFKA_TIMESTAMP_CONTRACT", "require_gate P1_B_PRE_DRAIN_WATERMARK_GATE",
                       "gate-p1b", "WATERMARK_PRE_DRAIN_GATE_FAILED", "--pre-drain-gate",
                       'if [[ "$p1b" -eq 1 ]]; then cmd_gate_p1b "$LAST_RUN"; fi'):
            self.assertIn(needed, script)
        self.assertNotIn('[[ "$p1b" -eq 1 ]] && cmd_gate_p1b', script)  # set -e exit status trap


class PreDrainGateRunDirectoryTest(unittest.TestCase):
    """CR-09 plumbing: boundaries come from files the run wrote (replay, quiescence, HOLD.txt)."""

    def test_gate_reads_recorded_boundaries(self) -> None:
        from data_platform.streaming.benchmark.compare import run_boundaries, run_pre_drain_gate

        min_ms, max_ms = _ms(MAY), _ms(MAY + timedelta(hours=8))
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / "input").mkdir()
            (run / "metrics").mkdir()
            drain_at = WALL + timedelta(minutes=5)
            (run / "input" / "input_manifest.json").write_text(json.dumps({
                "publish": {"started_at": WALL.isoformat(), "finished_at": drain_at.isoformat()},
                "drain": {"started_at": drain_at.isoformat(), "max_event_time_ms": max_ms,
                          "marker_event_time_ms": max_ms + 721_000}}))
            (run / "quiescence.json").write_text(json.dumps({"quiesced_at": (WALL + timedelta(minutes=8)).isoformat()}))
            (run / "HOLD.txt").write_text("job_id=j1\nui=http://x/#/job/running/j1/overview\nrelease=touch /r/RELEASE\n"
                                          "held_at=2026-12-08T09:09:00Z\nreleased_at=2026-12-08T09:20:00Z waited_s=660\n")
            (run / "outputs_summary.json").write_text(json.dumps({
                "raw_timestamp_contract": {"passed": True, "min_event_time_ms": min_ms, "max_event_time_ms": max_ms},
                "functional_checks": {"raw_count_matches_input": True}}))
            (run / "run.json").write_text(json.dumps({"job_id": "j1", "git_sha": "abc", "profile": "baseline",
                                                      "stack_session": "s-1"}))
            for index, (minute, value) in enumerate([(1, min_ms + 600_000), (2, min_ms + 3_600_000),
                                                     (6, max_ms), (10, max_ms + 600_000)]):
                (run / "metrics" / f"snapshot_{index:04d}.json").write_text(
                    json.dumps(snap(WALL + timedelta(minutes=minute), value)))
            boundaries = run_boundaries(run)
            self.assertEqual("2026-12-08T09:09:00Z", boundaries["hold_started"])
            result = run_pre_drain_gate(run)
            self.assertEqual("PASS", result["verdict"], result["reasons"])
            self.assertEqual({"PUBLISHING": 2, "DRAINING": 1, "HOLD": 1}, result["snapshot_phases"])
            self.assertEqual(("j1", "abc", "s-1"), (result["job_id"], result["git_sha"], result["stack_session"]))
            (run / "metrics" / "snapshot_0001.json").unlink()  # only one pre-drain value left
            self.assertEqual("WATERMARK_PRE_DRAIN_GATE_FAILED", run_pre_drain_gate(run)["verdict"])


def _driver_functions(*names: str) -> str:
    """Bash source of named functions of flink_bench.sh (one-line or brace-block)."""
    script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
    parts = []
    for name in names:
        start = script.index(f"\n{name}() {{") + 1
        line_end = script.index("\n", start)
        end = line_end + 1 if script[start:line_end].rstrip().endswith("}") else script.index("\n}\n", start) + 3
        parts.append(script[start:end])
    return "\n".join(parts)


class IntegrityGuardTest(unittest.TestCase):
    """INT-01 full clean-tree check; INT-02 gate receipts bound to the stack session."""

    FUNCTIONS = ("die", "source_tree_status", "require_clean_tree", "current_session",
                 "start_stack_session", "require_gate")

    def setUp(self) -> None:
        import subprocess
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        git = ["git", "-C", str(self.root), "-c", "user.name=t", "-c", "user.email=t@t"]
        (self.root / ".gitignore").write_text("evidence/flink-benchmark/\n")
        (self.root / "data_platform/streaming").mkdir(parents=True)
        (self.root / "data_platform/streaming/job.py").write_text("x = 1\n")
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        subprocess.run(git + ["add", "-A"], check=True)
        subprocess.run(git + ["commit", "-qm", "c"], check=True)
        self.evidence = self.root / "evidence/flink-benchmark"
        self.gates = self.evidence / "gates"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def bash(self, commands: str):
        import subprocess
        prelude = (f'ROOT="{self.root}"\nEVIDENCE="{self.evidence}"\nGATES="$EVIDENCE/gates"\n'
                   'STACK_SESSION_FILE="$EVIDENCE/stack_session.json"\n')
        return subprocess.run(["bash", "-c", prelude + _driver_functions(*self.FUNCTIONS) + "\n" + commands],
                              capture_output=True, text=True)

    def head(self) -> str:
        import subprocess
        return subprocess.run(["git", "-C", str(self.root), "rev-parse", "HEAD"], capture_output=True,
                              text=True, check=True).stdout.strip()

    def test_untracked_source_file_blocks_up_and_ignored_evidence_does_not(self) -> None:
        self.evidence.mkdir(parents=True)
        (self.evidence / "run.json").write_text("{}")  # ignored evidence: still clean
        self.assertEqual(0, self.bash("require_clean_tree").returncode)
        (self.root / "data_platform/streaming/new_module.py").write_text("y = 2\n")  # untracked source
        blocked = self.bash("require_clean_tree")
        self.assertNotEqual(0, blocked.returncode)
        self.assertIn("working tree not clean", blocked.stderr)
        (self.root / "data_platform/streaming/new_module.py").unlink()
        (self.root / "data_platform/streaming/job.py").write_text("x = 2\n")  # tracked change
        self.assertNotEqual(0, self.bash("require_clean_tree").returncode)

    def test_driver_and_run_json_use_the_full_tree_check(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        self.assertNotIn("--untracked-files=no", script)
        self.assertIn('"git_dirty": bool(sh("git", "status", "--porcelain", "--untracked-files=all"))', script)
        self.assertIn('"stack_session": "$stack_session"', script)
        up = script[script.index("cmd_up() {"):script.index("\n}\n", script.index("cmd_up() {"))]
        self.assertLess(up.index("require_clean_tree"), up.index("start_stack_session"))
        self.assertLess(up.index("start_stack_session"), up.index("build jobmanager"))

    def write_receipt(self, gate: str, session: str, *, passed: bool = True) -> None:
        self.gates.mkdir(parents=True, exist_ok=True)
        (self.gates / f"{gate}.json").write_text(json.dumps(
            {"gate": gate, "passed": passed, "git_sha": self.head(), "stack_session": session}))

    def session(self) -> str:
        return json.loads((self.evidence / "stack_session.json").read_text())["stack_session"]

    def test_old_session_pass_receipt_fails_closed(self) -> None:
        self.assertNotEqual(0, self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT").returncode)  # no session
        self.assertEqual(0, self.bash("start_stack_session").returncode)
        first = self.session()
        self.write_receipt("R2_KAFKA_TIMESTAMP_CONTRACT", first)
        self.assertEqual(0, self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT").returncode)
        old = (self.gates / "R2_KAFKA_TIMESTAMP_CONTRACT.json").read_text()

        self.assertEqual(0, self.bash("start_stack_session").returncode)  # a new `up`
        second = self.session()
        self.assertNotEqual(first, second)
        archived = self.gates / "archive" / f"superseded-by-{second}" / "R2_KAFKA_TIMESTAMP_CONTRACT.json"
        self.assertEqual(old, archived.read_text())  # preserved, not deleted or rewritten
        self.assertFalse((self.gates / "R2_KAFKA_TIMESTAMP_CONTRACT.json").exists())
        stale = self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT")
        self.assertNotEqual(0, stale.returncode)
        self.assertIn(second, stale.stderr)

        (self.gates / "R2_KAFKA_TIMESTAMP_CONTRACT.json").write_text(old)  # stale copy put back
        self.assertNotEqual(0, self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT").returncode)
        self.write_receipt("R2_KAFKA_TIMESTAMP_CONTRACT", second, passed=False)
        self.assertNotEqual(0, self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT").returncode)
        self.write_receipt("R2_KAFKA_TIMESTAMP_CONTRACT", second)
        self.assertEqual(0, self.bash("require_gate R2_KAFKA_TIMESTAMP_CONTRACT").returncode)

    def test_receipt_writers_carry_the_session(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        self.assertIn('"stack_session": sys.argv[5]', script)  # tsprobe receipt
        self.assertIn("P1-B run is from stack session", script)  # gate-p1b refuses an old-session run
        compare = (ROOT / "data_platform/streaming/benchmark/compare.py").read_text()
        self.assertIn('"stack_session": meta.get("stack_session")', compare)


# --- R2 simplification: C1-Small, completion predicate, frozen boundary, owner gates -------

from data_platform.streaming.benchmark import outputs as bench_outputs  # noqa: E402

DRAIN_WM = 1_780_130_264_766


def observation(*, pending=0, out_wm=DRAIN_WM, in_wm=DRAIN_WM, records_out=100, state="RUNNING") -> dict:
    return {"job_state": state, "source_pending_records": pending, "source_records_out": records_out,
            "state_input_watermark": in_wm, "state_output_watermark": out_wm}


class QuiescencePredicateTest(unittest.TestCase):
    LIMITS = {"drain_watermark": DRAIN_WM, "stable_seconds": 30, "stall_seconds": 300, "max_seconds": 3600}

    def run_polls(self, polls):
        tracker, states = {}, []
        for now, obs, offsets in polls:
            states.append(bench_outputs.quiescence_step(tracker, obs, offsets, now, **self.LIMITS))
        return states

    def test_backlog_with_paused_outputs_is_not_complete(self) -> None:
        # A checkpoint pause: outputs unchanged for 120 s while the source still has a backlog.
        polls = [(t, observation(pending=500, out_wm=DRAIN_WM - 10_000, records_out=100 + t), 1000)
                 for t in range(0, 125, 5)]
        self.assertNotIn("COMPLETE", self.run_polls(polls))
        self.assertEqual("ACTIVE", self.run_polls(polls)[-1])

    def test_drained_timers_fired_and_stable_outputs_complete(self) -> None:
        polls = [(0, observation(pending=0, out_wm=DRAIN_WM - 1), 900),
                 (5, observation(pending=0), 950),      # drain reached, outputs still arriving
                 (10, observation(pending=0), 1000)]
        polls += [(t, observation(pending=0), 1000) for t in range(15, 45, 5)]
        states = self.run_polls(polls)
        self.assertEqual("COMPLETE", states[-1])
        self.assertEqual(40, polls[states.index("COMPLETE")][0])  # 30 s after the last output change
        # Output stability alone never completes: watermark short of the drain.
        short = [(t, observation(pending=0, out_wm=DRAIN_WM - 1), 1000) for t in range(0, 200, 5)]
        self.assertNotIn("COMPLETE", self.run_polls(short))
        # Nor does an unreadable output offset.
        unknown = [(t, observation(pending=0), None) for t in range(0, 100, 5)]
        self.assertNotIn("COMPLETE", self.run_polls(unknown))

    def test_slow_progress_stays_active(self) -> None:
        polls = [(t, observation(pending=10_000 - t, out_wm=DRAIN_WM - 100_000, records_out=t // 240), 7)
                 for t in range(0, 3000, 60)]  # one source record every 4 minutes
        self.assertEqual({"ACTIVE"}, set(self.run_polls(polls)))

    def test_no_progress_with_backlog_is_stalled(self) -> None:
        polls = [(t, observation(pending=500, out_wm=DRAIN_WM - 10_000), 1000) for t in range(0, 305, 5)]
        states = self.run_polls(polls)
        self.assertEqual("STALLED", states[-1])
        self.assertEqual("ACTIVE", states[-2])
        failed = [(0, observation(), 10), (5, observation(state="FAILED"), 10)]
        self.assertEqual("STALLED", self.run_polls(failed)[-1])

    def test_safety_cap_while_progressing_is_active_but_incomplete(self) -> None:
        polls = [(t, observation(pending=50_000 - t, out_wm=DRAIN_WM - 10**6, records_out=t), t)
                 for t in range(0, 3605, 5)]
        self.assertEqual("ACTIVE_BUT_INCOMPLETE", self.run_polls(polls)[-1])

    def test_observation_uses_feature_state_output_watermark_and_source_backlog(self) -> None:
        wm = lambda v: {"min": float(v), "max": float(v), "sum": float(v)}  # noqa: E731
        vertices = [
            {"name": "Source: redpanda-raw-and-retry -> canonical-parse-and-validate",
             "metrics": {"numRecordsOut": {"sum": 30012.0}},
             "operator_metrics": {"Source__redpanda-raw-and-retry.pendingRecords": wm(0)}},
            # Stale in completed runs (P1-B): must not block completion.
            {"name": "transaction-dedup, Filter", "metrics": {},
             "operator_metrics": {"transaction-dedup__Filter.currentOutputWatermark": wm(DRAIN_WM - 10**6)}},
            {"name": "managed-31-feature-state -> (Filter, Map)", "metrics": {},
             "operator_metrics": {"managed-31-feature-state.currentInputWatermark": wm(DRAIN_WM),
                                  "managed-31-feature-state.currentOutputWatermark": wm(DRAIN_WM)}}]
        obs = bench_outputs.completion_observation("RUNNING", vertices)
        self.assertEqual((0, 30012, DRAIN_WM, DRAIN_WM), (obs["source_pending_records"], obs["source_records_out"],
                                                          obs["state_input_watermark"], obs["state_output_watermark"]))
        self.assertIsNone(bench_outputs.completion_observation(None, None)["state_output_watermark"])
        self.assertEqual(DRAIN_WM, bench_outputs.drain_watermark_ms(
            {"drain": {"marker_event_time_ms": DRAIN_WM + 120_001}}))


class FrozenCollectionTest(unittest.TestCase):
    """An incomplete run gets no formal oracle; a complete one is read exactly up to its boundary."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.run = Path(self.tmp.name)
        (self.run / "input").mkdir()
        (self.run / "input" / "input_manifest.json").write_text(json.dumps(
            {"kind": "correctness", "emitted_records": 1, "unique_transactions": 1, "invalid_records": 0,
             "late_arrival_transactions": 0, "drain": {"marker_event_time_ms": DRAIN_WM + 120_001}}))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_incomplete_run_skips_formal_collection(self) -> None:
        from unittest import mock
        for state in ("STALLED", "ACTIVE_BUT_INCOMPLETE", None):
            (self.run / "quiescence.json").write_text(json.dumps({"state": state} if state else {}))
            with mock.patch.object(bench_outputs, "read_topic", side_effect=AssertionError("read")):
                code = bench_outputs.main(["--namespace", "n", "--run-dir", str(self.run),
                                           "--canonical-oracle", str(self.run), "--dp3", str(self.run)])
            self.assertEqual(5, code)
            self.assertFalse((self.run / "outputs_summary.json").exists())
            self.assertFalse((self.run / "oracle_report.json").exists())

    BOUNDARY = {name: {"0": 3} for name in ("raw", "retry", "dlq", "late", "accepted", "online")}

    def _complete(self) -> None:
        (self.run / "quiescence.json").write_text(json.dumps(
            {"state": "COMPLETE", "collection_boundary": self.BOUNDARY, "quiesced_at": "2026-12-09T00:00:00+00:00"}))

    def test_complete_run_reads_the_frozen_boundary_and_detects_growth(self) -> None:
        from unittest import mock
        self._complete()
        seen = {}

        def fake_read(_bootstrap, topic, record_times=None, targets=None, **_kw):
            seen[topic.split(".")[2] if "." in topic else topic] = targets
            return []

        grown = {**self.BOUNDARY, "online": {"0": 4}}
        with mock.patch.object(bench_outputs, "read_topic", side_effect=fake_read), \
             mock.patch.object(bench_outputs, "topic_end_offsets", return_value=grown):
            code = bench_outputs.main(["--namespace", "n", "--run-dir", str(self.run)])
        self.assertEqual(6, code)
        self.assertTrue(all(target == {"0": 3} for target in seen.values()))
        self.assertEqual(6, len(seen))
        self.assertFalse((self.run / "outputs_summary.json").exists())
        diagnostic = json.loads((self.run / "collection_invalid.json").read_text())
        self.assertEqual("INVALID_COLLECTION", diagnostic["verdict"])
        self.assertEqual({"online/0": {"boundary": 3, "now": 4}}, diagnostic["post_boundary_growth"])

    def test_canonical_oracle_never_runs_after_post_boundary_growth(self) -> None:
        from unittest import mock
        self._complete()
        grown = {**self.BOUNDARY, "accepted": {"0": 5}}
        with mock.patch.object(bench_outputs, "read_topic", return_value=[]), \
             mock.patch.object(bench_outputs, "topic_end_offsets", return_value=grown), \
             mock.patch.object(bench_outputs, "canonical_oracle", side_effect=AssertionError("oracle ran")) as oracle_call, \
             mock.patch.object(bench_outputs, "dump_topics", side_effect=AssertionError("dumped")) as dump_call:
            code = bench_outputs.main(["--namespace", "n", "--run-dir", str(self.run),
                                       "--canonical-oracle", str(self.run), "--dp3", str(self.run / "dp3.gz")])
        self.assertEqual(6, code)
        oracle_call.assert_not_called()
        dump_call.assert_not_called()
        for name in ("oracle_report.json", "fault_receipts.json", "window_demonstrations.json",
                     "outputs_summary.json", "outputs"):
            self.assertFalse((self.run / name).exists(), name)
        diagnostic = json.loads((self.run / "collection_invalid.json").read_text())
        self.assertEqual("post_boundary_growth", diagnostic["reason"])
        self.assertEqual(self.BOUNDARY, diagnostic["boundary"])
        # The driver turns exit 6 into an INVALID run before any hold.
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        body = script[script.index("run_benchmark() {"):script.index("finalize_run() {")]
        branch = body[body.index('if [[ "$outputs_rc" -eq 6 ]]'):]
        self.assertLess(branch.index('"collection_invalid:post_boundary_growth"'), branch.index("hold_for_capture"))

    def test_driver_stops_an_incomplete_run_before_collection(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        body = script[script.index("run_benchmark() {"):script.index("finalize_run() {")]
        branch = body[body.index("--wait-only"):body.index("== wait for >=1 completed checkpoint")]
        self.assertIn('--job-id "$job_id"', branch)
        self.assertIn('finalize_run "$run"', branch)
        self.assertNotIn("--canonical-oracle", branch)
        self.assertNotIn("hold_for_capture", branch)
        self.assertNotIn("outputs_not_quiesced", script)


def small_slice(count: int = 3600) -> list[TransactionEvent]:
    """One payment per second for an hour over 50 merchants: every merchant recurs every 50 s."""
    return [event(f"s{i:05d}", START + timedelta(hours=11, seconds=i), merchant=f"m-{i % 50}", user=f"u-{i}")
            for i in range(count)]


class CorrectnessSmallTest(unittest.TestCase):
    def build(self):
        events = small_slice()
        records, injections, selection, window = canonical.build_correctness_small(events)
        expected, injections = canonical.annotate(records, injections)
        return events, records, injections, selection, window, expected

    def test_selection_is_deterministic_and_respects_span_and_peers(self) -> None:
        events = small_slice()
        self.assertEqual(canonical.select_small_window(events), canonical.select_small_window(events))
        # A denser block with more peers but a span under 45 min is never chosen.
        dense = [event(f"d{i:05d}", START + timedelta(hours=3, milliseconds=200 * i), merchant=f"m-{i % 5}",
                       user=f"v-{i}") for i in range(3000)]
        sparse = [event(f"p{i:05d}", START + timedelta(hours=5, seconds=2 * i), merchant=f"q-{i}", user=f"w-{i}")
                  for i in range(3000)]
        begin, info = canonical.select_small_window(dense + sparse)
        self.assertGreaterEqual(info["event_time_span_s"], canonical.SMALL_MIN_SPAN.total_seconds())
        self.assertEqual(0, begin % canonical.SMALL_SCAN_STEP)
        self.assertGreater(begin, 0)  # the pure dense block (begin 0) spans 10 min only

    def test_counts_dispositions_and_window_impact(self) -> None:
        _events, records, injections, selection, window, expected = self.build()
        from collections import Counter
        self.assertEqual(canonical.SMALL_INJECTION_COUNTS, dict(Counter(row["type"] for row in injections)))
        self.assertEqual(3000 + 20 + 3, len(records))  # moved late events keep their count
        self.assertEqual({"ON_TIME": 2985, "DUPLICATE": 20, "LATE_ACCEPTED": 10, "TOO_LATE": 5, "DLQ": 3},
                         dict(Counter(item["expected"] for item in expected)))
        self.assertTrue(all(count > 0 for count in selection["window_impacting"].values()))
        self.assertEqual(selection["event_time_start"], window["start"])

    def test_duplicates_late_too_late_and_malformed(self) -> None:
        _events, records, injections, _s, _w, expected = self.build()
        plan = partition_plan(records, 12)
        for row in injections:
            item = expected[row["publish_index"]]
            if row["type"] == "DUPLICATE":
                original, duplicate = (json.loads(records[i][1]) for i in (row["original_publish_index"],
                                                                           row["publish_index"]))
                self.assertEqual(original["event_id"], duplicate["event_id"])
                self.assertEqual(original["transaction_id"], duplicate["transaction_id"])
                self.assertEqual(plan[row["original_publish_index"]], plan[row["publish_index"]])
                self.assertLess(row["original_publish_index"], row["publish_index"])
            elif row["type"] in ("LATE_ACCEPTED", "TOO_LATE"):
                behind = item["reference_watermark_ms"] - item["event_time_us"] // 1000
                self.assertGreater(behind, 0)
                if row["type"] == "LATE_ACCEPTED":
                    self.assertLessEqual(behind, oracle.ALLOWED_LATENESS_MS)
                else:
                    self.assertGreater(behind, oracle.ALLOWED_LATENESS_MS)
            else:
                self.assertEqual("DLQ", item["expected"])
                self.assertTrue(row["marker"].startswith("r2-malformed-"))

    def test_payload_digest_is_stable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first = canonical.write_workload(Path(tmp) / "a", "correctness-small", self.build()[1],
                                             kind="correctness", partitioning="keyed", extra={})
            second = canonical.write_workload(Path(tmp) / "b", "correctness-small", self.build()[1],
                                              kind="correctness", partitioning="keyed", extra={})
        self.assertEqual(first["payload_sha256"], second["payload_sha256"])
        self.assertEqual(first["records_file_sha256"], second["records_file_sha256"])
        self.assertTrue(first["keyed_source_watermark_model"]["passed"])
        self.assertEqual(30.0, first["default_rate_eps"])

    def test_oracle_on_perfect_outputs_shows_every_fault_and_no_false_o1(self) -> None:
        _events, records, injections, selection, window, expected = self.build()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            canonical.write_workload(root / "w", "correctness-small", records, kind="correctness",
                                     partitioning="keyed",
                                     extra={"slice": {"start": START.isoformat(), "events": 125_378},
                                            "replay_window": window, "selection": selection})
            (root / "w" / "injections.json").write_text(json.dumps(injections))
            with gzip.open(root / "dp3.jsonl.gz", "wt") as handle:
                handle.write("")
            eligible = oracle.eligible_events(records, expected)
            o2 = oracle.o2_expected(eligible)
            accepted, late, dlq = [], [], []
            for item in expected:
                if item["expected"] in ("ON_TIME", "LATE_ACCEPTED", "TOO_LATE"):
                    row = {"transaction_id": item["transaction_id"], "event_id": item["event_id"],
                           "disposition": item["expected"]}
                    accepted.append((item["transaction_id"], json.dumps(row), 0))
                    if item["expected"] == "TOO_LATE":
                        late.append((item["transaction_id"], json.dumps(row), 0))
                elif item["expected"] == "DLQ":
                    dlq.append(("k", json.dumps({"original_event": {"raw_payload": records[item["index"]][1]}}), 0))
            online = [(e, json.dumps(online_row(v, e, s, oracle.EPOCH + timedelta(microseconds=at), vals)), 0)
                      for (v, e, s), (at, vals) in o2.items()]
            report = bench_outputs.canonical_oracle({"accepted": accepted, "late": late, "dlq": dlq,
                                                     "online": online}, root / "w", root / "dp3.jsonl.gz")
        self.assertEqual({"O1": oracle.NOT_APPLICABLE_PARTIAL_REPLAY, "O2": "PASS", "O3": "PASS"},
                         report["verdicts"])
        self.assertTrue(report["passed"])
        demos = {demo["fault"]: demo for demo in report["demonstrations"]}
        self.assertEqual({"LATE_ACCEPTED", "TOO_LATE", "DUPLICATE"}, set(demos))
        for demo in demos.values():
            self.assertEqual("merchant_behavior", demo["view"])
            self.assertTrue(demo["features"]["merchant_tx_count_10m"]["flink_equals_o2"])
        # The late event is inside its peer's 10 min window; the too-late one is excluded by contract.
        roles = [e["role"] for e in demos["TOO_LATE"]["window_24h_events"]]
        self.assertTrue(any(r.startswith("TOO_LATE") for r in roles))


class OwnerScreenshotGateTest(unittest.TestCase):
    """Owner-managed capture: publishing waits for START; the hold records who released it."""

    def bash(self, run: Path, commands: str, **env):
        import os
        import subprocess
        prelude = ('FLINK_URL=http://localhost:18081\ncurl() { :; }\n'
                   'finalize_run() { echo "FINALIZED $*"; exit 1; }\n')
        return subprocess.run(["bash", "-c", prelude + _driver_functions(
            "die", "set_run_field", "hold_for_capture", "wait_for_owner_start") + "\n" + commands],
            capture_output=True, text=True, env={**os.environ, **env})

    def test_owner_start_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / "START").touch()
            ok = self.bash(run, f'wait_for_owner_start "{run}" j1', FLINK_BENCH_OWNER_START="1")
            self.assertEqual(0, ok.returncode, ok.stderr)
            self.assertIn("READY_FOR_OWNER_UI", ok.stdout)
            self.assertIn("started_at=", (run / "READY.txt").read_text())
            (run / "START").unlink()
            timeout = self.bash(run, f'wait_for_owner_start "{run}" j1', FLINK_BENCH_OWNER_START="1",
                                FLINK_BENCH_START_MAX_S="0")
            self.assertNotEqual(0, timeout.returncode)
            self.assertIn("FINALIZED", timeout.stdout)
            self.assertIn("owner_start_timeout", timeout.stdout)
            off = self.bash(run, f'wait_for_owner_start "{run}" j1; echo PASSED_THROUGH')
            self.assertIn("PASSED_THROUGH", off.stdout)

    def test_hold_records_owner_release_or_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / "run.json").write_text("{}")
            (run / "RELEASE").touch()
            self.bash(run, f'hold_for_capture "{run}" j1', FLINK_BENCH_HOLD="1")
            self.assertEqual("OWNER", json.loads((run / "run.json").read_text())["hold_released_by"])
            (run / "RELEASE").unlink()
            expired = self.bash(run, f'hold_for_capture "{run}" j1', FLINK_BENCH_HOLD="1", FLINK_BENCH_HOLD_MAX_S="0")
            self.assertIn("HOLD EXPIRED", expired.stdout)
            self.assertEqual("TIMEOUT", json.loads((run / "run.json").read_text())["hold_released_by"])
            self.assertIn("released_by=TIMEOUT", (run / "HOLD.txt").read_text())

    def test_retired_c1_and_small_workload_in_driver(self) -> None:
        script = (ROOT / "scripts/streaming/flink_bench.sh").read_text()
        self.assertIn("correctness-small) workload=correctness-small; mode=canonical-correctness", script)
        self.assertIn('correctness) die "the 125,681-record C1 is retired', script)


if __name__ == "__main__":
    unittest.main()
