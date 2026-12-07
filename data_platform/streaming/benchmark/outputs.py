"""Read one namespace's topics back and derive counts, latency and parity digests.

Processing latency here is broker LogAppendTime(accepted) - producer send time of
the first raw arrival (header ``x-bench-sent-ms``; the raw topic's own timestamp is
the payload event time) for the same transaction_id: it covers Flink processing plus
sink delivery. It is NOT event lateness (arrival_time - event_time), which the
generator injects on purpose and is reported separately.

``--canonical-oracle <workload>`` (R2 correctness runs) also dumps the output topics
and runs the independent oracles O1-O3 of ``oracle.py``.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from data_platform.streaming.benchmark.replay import BENCH_TOPICS, SENT_HEADER
from data_platform.streaming.contracts.topics import topic_name

CREATE_TIME = 1  # confluent_kafka.TIMESTAMP_CREATE_TIME


def read_topic(bootstrap_servers: str, topic: str, timeout: float = 30.0,
               record_times: list | None = None) -> list[tuple[str, str, int]]:
    """Return (key, value, timestamp_ms) up to the high watermarks seen at call time.

    The timestamp is the producer send time when the record carries ``SENT_HEADER``
    (benchmark raw topic), else the broker timestamp. ``record_times`` collects
    (Kafka timestamp type, Kafka timestamp, partition) of each record when given.
    """
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"ewallet-bench-reader-{topic}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error is not None:
            raise RuntimeError(f"{topic}: {metadata.error}")
        targets = {}
        for partition in metadata.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high > low:
                targets[partition] = high
        consumer.assign([TopicPartition(topic, p, 0) for p in targets])
        records: list[tuple[str, str, int]] = []
        done: set[int] = set()
        idle_polls = 0
        while len(done) < len(targets):
            message = consumer.poll(1.0)
            if message is None:
                idle_polls += 1
                if idle_polls > timeout:
                    raise TimeoutError(f"{topic}: stalled before high watermarks {targets}")
                continue
            idle_polls = 0
            if message.error():
                raise RuntimeError(str(message.error()))
            key = message.key().decode() if message.key() else ""
            kind, stamp = message.timestamp()
            sent = dict(message.headers() or []).get(SENT_HEADER)
            records.append((key, message.value().decode(), int(sent) if sent is not None else stamp))
            if record_times is not None:
                record_times.append((kind, stamp, message.partition()))
            if message.offset() + 1 >= targets[message.partition()]:
                done.add(message.partition())
        return records
    finally:
        consumer.close()


def high_watermarks(bootstrap_servers: str, topics: list[str]) -> int:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "ewallet-bench-probe"})
    try:
        total = 0
        for topic in topics:
            meta = consumer.list_topics(topic, timeout=10).topics[topic]
            for partition in meta.partitions:
                total += consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[1]
        return total
    finally:
        consumer.close()


def wait_for_quiescence(bootstrap_servers: str, namespace: str, stable_seconds: int, timeout_seconds: int) -> dict:
    """Wait until output topic offsets stop growing; report rather than guess on timeout."""
    import time

    topics = [topic_name(name, namespace) for name in ("accepted", "late", "dlq", "online", "retry")]
    started = time.monotonic()
    last, last_change = -1, started
    while True:
        current = high_watermarks(bootstrap_servers, topics)
        now = time.monotonic()
        if current != last:
            last, last_change = current, now
        if now - last_change >= stable_seconds:
            # Actual boundary for the phase classification (metrics.snapshot_phase).
            return {"quiesced": True, "output_offsets": current, "waited_seconds": round(now - started, 1),
                    "quiesced_at": datetime.now().astimezone().isoformat()}
        if now - started >= timeout_seconds:
            return {"quiesced": False, "output_offsets": current, "waited_seconds": round(now - started, 1)}
        time.sleep(2)


def raw_timestamp_contract(raw: list[tuple[str, str, int]], record_times: list) -> dict:
    """D1 runtime check: every raw record is CreateTime = its payload event time.

    The broker must keep the producer's (months old) timestamp: a LogAppendTime record
    or a rewritten timestamp fails. Records are compared individually; only malformed
    records, whose fallback depends on publish order, are excluded from the comparison
    (the record count itself is checked by functional_checks.raw_count_matches_input).
    """
    from data_platform.streaming.flink.job import SOURCE_NO_TIMESTAMP, source_event_time_ms

    observed = [(value, item[:2]) for (_key, value, _ts), item in zip(raw, record_times) if not _is_drain(value)]
    types = Counter("CreateTime" if kind == CREATE_TIME else f"type-{kind}" for _value, (kind, _stamp) in observed)
    bad, events = [], []
    for index, (value, (kind, stamp)) in enumerate(observed):
        want = source_event_time_ms(value)
        if kind != CREATE_TIME:
            bad.append(index)
        elif want != SOURCE_NO_TIMESTAMP:
            events.append(want)
            if stamp != want:
                bad.append(index)
    return {"checked": len(observed), "event_records": len(events), "timestamp_types": dict(sorted(types.items())),
            "mismatches": len(bad), "sample_indexes": bad[:20],
            "min_event_time_ms": min(events) if events else None,
            "max_event_time_ms": max(events) if events else None,
            "passed": bool(events) and not bad}


def raw_partition_distribution(raw: list[tuple[str, str, int]], record_times: list) -> dict[str, int]:
    """Records per raw partition as read back, drain markers excluded (D7 keyed layout)."""
    counts = Counter(item[2] for (_key, value, _ts), item in zip(raw, record_times)
                     if len(item) > 2 and not _is_drain(value))
    return {str(partition): counts[partition] for partition in sorted(counts)}


def _is_drain(value: str) -> bool:
    return '"kind":"BENCHMARK_WATERMARK"' in value


def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(0, math.ceil(q / 100 * len(ordered)) - 1)
    return ordered[rank]


def normalize_benchmark_raw(records: list[tuple[str, str, int]]) -> tuple[list[tuple[str, str, int]], int]:
    """Remove drain controls and unwrap benchmark-only event envelopes."""
    logical, controls = [], 0
    for key, value, timestamp in records:
        try:
            raw = json.loads(value)
        except json.JSONDecodeError:
            logical.append((key, value, timestamp))
            continue
        if raw.get("kind") == "BENCHMARK_WATERMARK":
            controls += 1
            continue
        if raw.get("kind") == "BENCHMARK_EVENT":
            value = json.dumps(raw["event"], sort_keys=True, separators=(",", ":"))
        logical.append((key, value, timestamp))
    return logical, controls


def digest(lines) -> str:
    result = hashlib.sha256()
    for line in sorted(lines):
        result.update(line.encode() + b"\n")
    return result.hexdigest()


def summarize(topics: dict[str, list[tuple[str, str, int]]], manifest: dict, *,
              raw_partition_distribution: dict | None = None) -> dict:
    raw, accepted = topics["raw"], topics["accepted"]
    first_raw = {}
    for key, _value, ts in raw:
        first_raw[key] = min(ts, first_raw.get(key, ts))
    latencies = [ts - first_raw[key] for key, _value, ts in accepted if key in first_raw]
    dispositions = Counter(json.loads(value).get("disposition", "") for _k, value, _t in accepted)
    accepted_keys = [key for key, _v, _t in accepted]
    online_lines = [value for _k, value, _t in topics["online"]]
    raw_event_times = {}
    for _key, value, timestamp in raw:
        try:
            event = json.loads(value)
            raw_event_times[event["event_id"]] = min(
                timestamp, raw_event_times.get(event["event_id"], timestamp)
            )
        except (KeyError, TypeError, json.JSONDecodeError):
            continue
    feature_latencies = []
    for _key, value, timestamp in topics["online"]:
        try:
            source_event_id = json.loads(value)["source_event_id"]
            if source_event_id in raw_event_times:
                feature_latencies.append(timestamp - raw_event_times[source_event_id])
        except (KeyError, TypeError, json.JSONDecodeError):
            continue
    window_s = None
    if raw and accepted:
        window_s = (max(ts for *_x, ts in accepted) - min(ts for *_x, ts in raw)) / 1000
    completion_rate = round(len(accepted) / window_s, 2) if window_s else None
    summary = {
        "record_counts": {name: len(records) for name, records in topics.items()},
        "accepted_unique_transactions": len(set(accepted_keys)),
        "accepted_duplicate_keys": len(accepted_keys) - len(set(accepted_keys)),
        "accepted_dispositions": dict(sorted(dispositions.items())),
        "processing_latency_ms": {
            "definition": "LogAppendTime(accepted) - producer send time (x-bench-sent-ms) of the first raw "
                          "record per transaction_id",
            "samples": len(latencies),
            "p50": percentile(latencies, 50),
            "p95": percentile(latencies, 95),
            "p99": percentile(latencies, 99),
            "max": max(latencies) if latencies else None,
        },
        # Accepted outputs / (last accepted - first send): publish, processing and drain
        # together. Not a Flink operator throughput (see numRecords*PerSecond in metrics).
        "end_to_end_completion_rate_eps": completion_rate,
        "end_to_end_completion_window_seconds": window_s,
        # Deprecated alias kept for older reports; same value, same meaning as above.
        "processing_throughput_eps": completion_rate,
        "feature_processing_latency_ms": {
            "definition": "LogAppendTime(online feature) - producer send time of the source raw event "
                          "(includes the event-time timer delay)",
            "samples": len(feature_latencies),
            "p50": percentile(feature_latencies, 50),
            "p95": percentile(feature_latencies, 95),
            "p99": percentile(feature_latencies, 99),
            "max": max(feature_latencies) if feature_latencies else None,
        },
        "parity": {
            "accepted_sha256": digest(f"{k}|{json.loads(v).get('disposition')}" for k, v, _t in accepted),
            "online_sha256": digest(online_lines),
            "late_sha256": digest(k for k, _v, _t in topics["late"]),
            "dlq_count": len(topics["dlq"]),
        },
    }
    summary["raw_partition_distribution"] = raw_partition_distribution
    summary["functional_checks"] = functional_checks(summary, manifest)
    return summary


def functional_checks(summary: dict, manifest: dict) -> dict:
    """Invariants that hold for any correct run of the bounded replay."""
    counts = summary["record_counts"]
    checks = {
        "raw_count_matches_input": counts["raw"] == manifest["emitted_records"],
        "dedup_exact_once_per_transaction": summary["accepted_unique_transactions"]
        == manifest["unique_transactions"]
        and summary["accepted_duplicate_keys"] == 0,
        "invalid_records_reach_dlq": counts["dlq"] == manifest["invalid_records"],
        "too_late_matches_injected": counts["late"] == manifest["late_arrival_transactions"],
        "online_features_emitted": counts["online"] > 0,
        "no_retry_records": counts["retry"] == 0,
    }
    planned = (manifest.get("publish") or {}).get("partition_distribution")
    if planned is not None:  # canonical keyed workloads: read-back layout = publish plan
        checks["raw_partition_distribution_matches_plan"] = summary.get("raw_partition_distribution") == planned
    return {"all_passed": all(checks.values()), **checks}


def acceptance_passed(summary: dict, *, require_oracle: bool) -> bool:
    """Return whether output evidence is complete for the requested run mode."""
    if summary.get("functional_checks", {}).get("all_passed") is not True:
        return False
    if not require_oracle:
        return True
    oracle = summary.get("feature_oracle")
    if not isinstance(oracle, dict):
        return False
    compared = oracle.get("compared")
    mismatch_count = oracle.get("mismatch_count")
    mismatch_count_sampled = oracle.get("mismatch_count_sampled")
    mismatches = oracle.get("mismatches")
    return (
        oracle.get("passed") is True
        and isinstance(compared, int)
        and not isinstance(compared, bool)
        and compared > 0
        and isinstance(mismatch_count, int)
        and not isinstance(mismatch_count, bool)
        and mismatch_count == 0
        and isinstance(mismatch_count_sampled, int)
        and not isinstance(mismatch_count_sampled, bool)
        and isinstance(mismatches, list)
        and mismatch_count_sampled == len(mismatches)
    )


def feature_oracle(topics: dict[str, list[tuple[str, str, int]]]) -> dict:
    """Recompute every emitted online update with the pure-Python reference state.

    Uses Flink's own dispositions as input, so it verifies window/feature math,
    not lateness classification. Only timestamps whose timers fired are compared.
    """
    from data_platform.streaming.contracts.events import TransactionEvent
    from data_platform.streaming.flink.feature_state import HistoricalFeatureState
    from data_platform.streaming.config.settings import BASELINE

    eligible = {}
    for _key, value, _ts in topics["accepted"]:
        record = json.loads(value)
        if record.get("disposition") != "TOO_LATE":
            eligible[record["transaction_id"]] = record
    raw_events = {}
    for _key, value, _ts in topics["raw"]:
        try:
            event = TransactionEvent.from_json(value)
        except ValueError:
            continue
        raw_events.setdefault(event.transaction_id, event)
    events = sorted((raw_events[tx] for tx in eligible), key=lambda e: (e.event_time, e.transaction_id))
    state = HistoricalFeatureState(history_ttl=BASELINE.history_ttl)
    expected = {}
    expected_timestamps = {}
    index = 0
    while index < len(events):
        group = [e for e in events[index:] if e.event_time == events[index].event_time]
        snapshots = state.snapshot_group(group)
        for event in group:
            for view, snapshot in snapshots[event.transaction_id].items():
                expected[(view, snapshot.entity_value, event.event_id)] = snapshot.values
                expected_timestamps[(view, snapshot.entity_value, event.event_id)] = snapshot.feature_timestamp
        index += len(group)
    mismatches = []
    mismatch_count = 0
    compared = 0
    seen = set()
    emitted_timestamps = []

    def record_mismatch(key, want, got) -> None:
        nonlocal mismatch_count
        mismatch_count += 1
        if len(mismatches) < 20:
            mismatches.append({"key": list(key), "expected": want, "actual": got})

    for _key, value, _ts in topics["online"]:
        item = json.loads(value)
        key = (item["view_name"], item["entity_value"], item["source_event_id"])
        compared += 1
        want = expected.get(key)
        got = item["values"]
        if item.get("feature_timestamp"):
            emitted_timestamps.append(datetime.fromisoformat(item["feature_timestamp"]))
        if key in seen or want is None or set(want) != set(got) or any(
            not _close(want[name], got[name]) for name in want
        ):
            record_mismatch(key, want, got)
        seen.add(key)
    if emitted_timestamps:
        finalized_through = max(emitted_timestamps)
        for key in sorted(expected.keys() - seen):
            if expected_timestamps[key] <= finalized_through:
                record_mismatch(key, expected[key], None)
    return {
        "compared": compared,
        "mismatch_count": mismatch_count,
        "mismatch_count_sampled": len(mismatches),
        "mismatches": mismatches,
        "passed": compared > 0 and mismatch_count == 0,
    }


def dump_topics(topics: dict[str, list[tuple[str, str, int]]], out: Path) -> dict:
    """Event-level raw evidence of a correctness run (gzip JSON lines per output topic)."""
    out.mkdir(parents=True, exist_ok=True)
    result = {}
    for name in ("accepted", "late", "dlq", "online", "retry"):
        path = out / f"{name}.jsonl.gz"
        with gzip.GzipFile(path, "wb", mtime=0) as handle:
            for key, value, ts in topics[name]:
                handle.write(json.dumps({"key": key, "value": value, "broker_ts_ms": ts},
                                        separators=(",", ":")).encode() + b"\n")
        result[name] = {"records": len(topics[name]), "file": path.name,
                        "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    return result


def _values(topics, name) -> list[dict]:
    return [json.loads(value) for _key, value, _ts in topics[name]]


def canonical_oracle(topics: dict[str, list[tuple[str, str, int]]], workload: Path, dp3_path: Path) -> dict:
    """O1-O3 of a canonical correctness run; nothing here reads Flink's own state."""
    from data_platform.streaming.benchmark import oracle
    from data_platform.streaming.benchmark.canonical import load_workload

    records, manifest = load_workload(workload)
    # Performance workloads have no injections; their O1-O3 are reported, not gated.
    path = workload / "injections.json"
    injections = json.loads(path.read_text()) if path.is_file() else []
    start_us = oracle.iso_us(manifest["slice"]["start"])
    expected = oracle.expected_dispositions(records)
    accepted, late, dlq, online = (_values(topics, name) for name in ("accepted", "late", "dlq", "online"))
    o3 = oracle.o3_dispositions(expected, injections, oracle.observed_routes(accepted, late, dlq, online))
    eligible = oracle.eligible_events(records, expected)
    o2_rows = oracle.o2_expected(eligible)
    o2 = oracle.o2_compare(o2_rows, online, start_us)
    too_late = [oracle._event_fields(records[item["index"]][1]) for item in expected if item["expected"] == "TOO_LATE"]
    dp3 = oracle.read_dp3(dp3_path)
    scope = oracle.replay_scope(manifest)
    if scope == "FULL_SLICE":
        o1 = oracle.o1_compare(dp3, online, start_us, too_late)
        o1_verdict = "PASS" if o1["passed"] else "FAIL"
    else:
        # DP3 holds the whole slice; a prefix replay misses later rows and the windows that
        # straddle its end, so comparing would be neither a valid PASS nor a valid FAIL.
        o1 = oracle.o1_not_applicable(manifest)
        o1_verdict = oracle.NOT_APPLICABLE_PARTIAL_REPLAY
    demonstrations = window_demonstrations(records, injections, eligible, online, dp3, o2_rows, start_us)
    applicable = [o2, o3] + ([o1] if o1_verdict != oracle.NOT_APPLICABLE_PARTIAL_REPLAY else [])
    passed = all(item["passed"] for item in applicable)
    return {
        "workload": manifest["workload"], "payload_sha256": manifest["payload_sha256"], "replay_scope": scope,
        "dp3_sha256": hashlib.sha256(dp3_path.read_bytes()).hexdigest(),
        "o1_dp3": o1, "o2_independent": o2, "o3_dispositions": o3, "demonstrations": demonstrations,
        "verdicts": {"O1": o1_verdict, "O2": "PASS" if o2["passed"] else "FAIL",
                     "O3": "PASS" if o3["passed"] else "FAIL"},
        # Shape read by acceptance_passed / compare.validate_run (applicable oracles only).
        "compared": sum(item.get("dp3_rows", item.get("online_rows", item.get("records_checked", 0)))
                        for item in applicable),
        "mismatch_count": sum(item["mismatch_count"] for item in applicable),
        "mismatches": [m for item in applicable for m in item["mismatches"]][:20],
        "mismatch_count_sampled": len([m for item in applicable for m in item["mismatches"]][:20]),
        "passed": passed,
    }


def window_demonstrations(records, injections, eligible, online, dp3, o2_rows, start_us) -> list[dict]:
    """Entity-level 'input events -> window -> feature' examples, one per fault type.

    For the first window-impacting injection of each type: the next eligible event of
    one of its entities (the peer), every event of the peer's 24 h window with its
    role, and per feature the independent value (O2), Flink's output and DP3's row.
    """
    from data_platform.streaming.benchmark import oracle

    index = oracle._history_index(eligible)
    flink = {(r["view_name"], r["entity_value"], r["source_event_id"]): r for r in online}
    result = []
    for kind in ("LATE_ACCEPTED", "TOO_LATE", "DUPLICATE"):
        row = next((r for r in injections if r["type"] == kind and r.get("window_impacting")), None)
        if row is None:
            continue
        source = oracle._event_fields(records[row["publish_index"]][1])
        demo = None
        for view, field in oracle.VIEW_ENTITY.items():
            history = index.get((view, source[field]), []) if source[field] is not None else []
            peers = [e for e in history if e["us"] > source["us"] and e["transaction_id"] != source["transaction_id"]]
            if not peers:
                continue
            peer = peers[0]
            if peer["us"] - source["us"] > oracle.WINDOW_US["24h"]:
                continue
            window = [e for e in history if peer["us"] - oracle.WINDOW_US["24h"] <= e["us"] < peer["us"]]
            if kind == "TOO_LATE":
                window = sorted(window + [source], key=lambda e: (e["us"], e["transaction_id"]))
            got = flink.get((view, source[field], peer["event_id"]))
            want = o2_rows.get((view, source[field], peer["event_id"]), (None, {}))[1]
            reference = dp3.get((view, source[field], peer["us"]), {})
            features = {}
            for feature, value in want.items():
                cover = oracle.coverage(view, feature, peer["us"], start_us, value)
                features[feature] = {"o2_expected": value, "flink": None if got is None else got["values"].get(feature),
                                     "dp3": reference.get(feature), "coverage": cover,
                                     "flink_equals_o2": got is not None and oracle.close(value, got["values"].get(feature))}
            demo = {
                "fault": kind, "injection": row, "view": view, "entity": source[field],
                "peer": {"event_id": peer["event_id"], "transaction_id": peer["transaction_id"],
                         "event_time": (oracle.EPOCH + timedelta(microseconds=peer["us"])).isoformat()},
                "window_24h_events": [
                    {"transaction_id": e["transaction_id"],
                     "event_time": (oracle.EPOCH + timedelta(microseconds=e["us"])).isoformat(),
                     "amount": e["amount"], "status": e["status"],
                     "role": ("TOO_LATE (excluded by contract; DP3 includes it)"
                              if kind == "TOO_LATE" and e["transaction_id"] == source["transaction_id"]
                              else "injected fault" if e["transaction_id"] == source["transaction_id"] else "canonical")}
                    for e in window],
                "flink_row_found": got is not None, "features": features,
            }
            break
        if demo is not None:
            result.append(demo)
    return result


def _close(a, b) -> bool:
    if a is None or b is None:
        return a is b
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-6)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--namespace", required=True)
    result.add_argument("--bootstrap-servers", default="redpanda:29092")
    result.add_argument("--run-dir", type=Path, required=True)
    result.add_argument("--oracle", action="store_true", help="functional mode: recompute features")
    result.add_argument("--canonical-oracle", type=Path, help="R2: prepared workload directory "
                        "(gated for correctness workloads, reported for performance workloads)")
    result.add_argument("--dp3", type=Path, help="R2: dp3_expected.jsonl.gz of the slice")
    result.add_argument("--wait-only", action="store_true", help="only wait for output quiescence")
    result.add_argument("--wait-stable-seconds", type=int, default=30)
    result.add_argument("--wait-timeout-seconds", type=int, default=900)
    return result


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    if args.wait_only:
        state = wait_for_quiescence(args.bootstrap_servers, args.namespace, args.wait_stable_seconds, args.wait_timeout_seconds)
        (args.run_dir / "quiescence.json").write_text(json.dumps(state, indent=2))
        print(json.dumps(state))
        return 0 if state["quiesced"] else 3
    manifest = json.loads((args.run_dir / "input" / "input_manifest.json").read_text())
    raw_times: list = []
    topics = {name: read_topic(args.bootstrap_servers, topic_name(name, args.namespace),
                               record_times=raw_times if name == "raw" else None) for name in BENCH_TOPICS}
    contract = raw_timestamp_contract(topics["raw"], raw_times)
    distribution = raw_partition_distribution(topics["raw"], raw_times)
    topics["raw"], control_records = normalize_benchmark_raw(topics["raw"])
    summary = summarize(topics, manifest, raw_partition_distribution=distribution)
    summary["benchmark_control_records"] = control_records
    summary["raw_timestamp_contract"] = contract
    summary["watermark_trace"] = [
        {
            key: item.get(key)
            for key in (
                "event_id", "transaction_id", "event_time", "arrival_time",
                "observed_watermark", "trace_id", "disposition",
            )
        }
        for _key, value, _timestamp in topics["late"][:50]
        for item in [json.loads(value)]
    ]
    if args.oracle:
        summary["feature_oracle"] = feature_oracle(topics)
    if args.canonical_oracle:
        if args.dp3 is None:
            raise SystemExit("--dp3 is required with --canonical-oracle")
        summary["output_dumps"] = dump_topics(topics, args.run_dir / "outputs")
        report = canonical_oracle(topics, args.canonical_oracle, args.dp3)
        (args.run_dir / "oracle_report.json").write_text(json.dumps(report, indent=2, sort_keys=True))
        (args.run_dir / "fault_receipts.json").write_text(
            json.dumps(report["o3_dispositions"]["injections"], indent=2, sort_keys=True))
        (args.run_dir / "window_demonstrations.json").write_text(
            json.dumps(report["demonstrations"], indent=2, sort_keys=True))
        summary["feature_oracle"] = {k: report[k] for k in (
            "compared", "mismatch_count", "mismatch_count_sampled", "mismatches", "passed", "verdicts")}
    summary["collected_at"] = datetime.now().astimezone().isoformat()
    (args.run_dir / "outputs_summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True))
    print(json.dumps({"record_counts": summary["record_counts"], "functional_checks": summary["functional_checks"]}))
    require = args.oracle or (bool(args.canonical_oracle) and manifest.get("kind") == "correctness")
    if not contract["passed"]:
        return 2
    return 0 if acceptance_passed(summary, require_oracle=require) else 2


if __name__ == "__main__":
    raise SystemExit(main())
