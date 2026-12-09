"""Snapshot Flink REST and consumer-group metrics for one run.

Container CPU/RAM is sampled on the host by run_benchmark.sh (docker stats),
because the bench container has no Docker socket.

Every value is copied from a real endpoint or command; anything unavailable is
recorded as an error string, never estimated.
"""

from __future__ import annotations

import argparse
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

from data_platform.streaming.contracts.topics import consumer_group, topic_name


VERTEX_METRICS = (
    "numRecordsIn",
    "numRecordsOut",
    "numRecordsInPerSecond",
    "numRecordsOutPerSecond",
    "busyTimeMsPerSecond",
    "backPressuredTimeMsPerSecond",
    "idleTimeMsPerSecond",
)

# Operator-scoped metrics, matched by suffix because Flink prefixes them with the
# (chained) operator name: the job's own counters (operators.py) and the KafkaSource
# backlog. pendingRecords is the source's own unread-record count per split (FLIP-33),
# independent of checkpoint commits, unlike committed-offset lag.
OPERATOR_METRIC_SUFFIXES = (
    "pendingRecords", "input_events_total", "dlq_total", "duplicates_detected_total",
    "duplicates_removed_total", "output_events_total", "on_time_total", "late_accepted_total",
    "too_late_total", "online_updates_total", "retry_total", "historical_records_total",
    "late_reconciliation_total", "currentInputWatermark", "currentOutputWatermark",
)

SNAPSHOT_FILE = re.compile(r"^snapshot_(\d+)\.json$")
MAX_OUT_OF_ORDERNESS_MS = 120_000


def next_snapshot_index(out: Path) -> int:
    """Return an append-only index without overwriting earlier telemetry."""
    indexes = [
        int(match.group(1))
        for path in out.iterdir()
        if (match := SNAPSHOT_FILE.fullmatch(path.name))
    ]
    return max(indexes, default=-1) + 1


def get_json(base: str, path: str):
    with urllib.request.urlopen(f"{base.rstrip('/')}{path}", timeout=15) as response:
        return json.loads(response.read())


def _safe(fn, *args):
    try:
        return fn(*args)
    except (urllib.error.URLError, OSError, ValueError, KeyError) as error:
        return {"error": f"{type(error).__name__}: {error}"}


def running_job_id(base: str) -> str:
    jobs = [job for job in get_json(base, "/jobs/overview")["jobs"] if job["state"] == "RUNNING"]
    if len(jobs) != 1:
        raise RuntimeError(f"expected exactly one RUNNING job, found {[j['jid'] for j in jobs]}")
    return jobs[0]["jid"]


def operator_metric_ids(available: list[dict]) -> list[str]:
    return sorted(item["id"] for item in available
                  if any(item["id"] == name or item["id"].endswith("." + name) for name in OPERATOR_METRIC_SUFFIXES))


def vertex_metrics(base: str, job_id: str) -> list[dict]:
    job = get_json(base, f"/jobs/{job_id}")
    result = []
    for vertex in job["vertices"]:
        path = f"/jobs/{job_id}/vertices/{vertex['id']}"
        query = ",".join(VERTEX_METRICS)
        aggregated = get_json(base, f"{path}/subtasks/metrics?get={query}&agg=sum,max,avg")
        available = _safe(get_json, base, f"{path}/subtasks/metrics")
        operator_ids = operator_metric_ids(available) if isinstance(available, list) else []
        query_ids = urllib.parse.quote(",".join(operator_ids), safe=",")
        operator = _safe(get_json, base, f"{path}/subtasks/metrics?get={query_ids}&agg=sum,min,max") if operator_ids else []
        operator = operator if isinstance(operator, list) else []
        result.append(
            {
                "id": vertex["id"],
                "name": vertex["name"],
                "parallelism": vertex["parallelism"],
                "metrics": {item["id"]: {k: v for k, v in item.items() if k != "id"} for item in aggregated},
                "operator_metrics": {item["id"]: {k: v for k, v in item.items() if k != "id"} for item in operator},
                # The endpoint behind the web UI's Watermarks tab: per-subtask input watermark.
                "watermarks": _safe(get_json, base, f"{path}/watermarks"),
                "rest_counters": vertex.get("metrics", {}),
            }
        )
    return result


def watermark_gate(snapshots: list[dict], min_event_ms: int, max_watermark_ms: int) -> dict:
    """D1 runtime check: every reported watermark lies in replay event time, never wall clock.

    Watermarks below ``min_event_ms`` (Flink's initial Long.MIN) are ignored; one above
    ``max_watermark_ms`` (the drain marker minus out-of-orderness) means watermarks did
    not come from event time.
    """
    values = []
    for snap in snapshots:
        for vertex in snap.get("vertices") or []:
            if not isinstance(vertex, dict):
                continue
            for item in vertex.get("watermarks") or []:
                if isinstance(item, dict):
                    try:
                        values.append(int(float(item.get("value"))))
                    except (TypeError, ValueError):
                        continue
    observed = [value for value in values if value >= min_event_ms]
    too_high = [value for value in observed if value > max_watermark_ms]
    # distinct_event_time_values >= 2 shows watermarks advancing during the run; 1 means the
    # only event-time watermark seen was the final drain (a single-partition run whose other
    # partitions hold the source watermark until the drain markers, see the R2 runbook).
    return {"samples": len(values), "event_time_samples": len(observed),
            "distinct_event_time_values": len(set(observed)),
            "min_observed_ms": min(observed, default=None), "max_observed_ms": max(observed, default=None),
            "allowed_max_ms": max_watermark_ms, "above_allowed": len(too_high),
            "passed": bool(observed) and not too_high}


STATE_OPERATOR = "managed-31-feature-state"  # the vertex whose input watermark drives feature timers


def _at(value):
    """Aware datetime of an ISO time; accepts a trailing Z (HOLD.txt) on Python 3.10."""
    if not value:
        return None
    return datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)


def snapshot_phase(snap: dict, boundaries: dict) -> str:
    """PUBLISHING / BOUNDARY / DRAINING / FINALIZED / HOLD from actual recorded boundaries.

    ``boundaries`` holds ISO times written by the run itself: ``publish_started`` (replay),
    ``drain_started`` (replay, after every event record was acknowledged), ``quiesced_at``
    (outputs --wait-only), ``hold_started`` / ``hold_released`` (HOLD.txt). A snapshot is
    PUBLISHING only if all of its REST reads completed before the drain started; one that
    straddles the drain start is BOUNDARY. Missing data gives UNKNOWN (never pre-drain).
    """
    taken, done = _at(snap.get("taken_at")), _at(snap.get("completed_at"))
    hold, released = _at(boundaries.get("hold_started")), _at(boundaries.get("hold_released"))
    if taken is None or done is None:
        return "UNKNOWN"
    if hold is not None and taken >= hold and (released is None or taken <= released):
        return "HOLD"
    quiesced = _at(boundaries.get("quiesced_at"))
    if quiesced is not None and taken >= quiesced:
        return "FINALIZED"
    drain, publish = _at(boundaries.get("drain_started")), _at(boundaries.get("publish_started"))
    if drain is None or publish is None:
        return "UNKNOWN"
    if done < drain:
        return "PUBLISHING" if taken >= publish else "PRE_PUBLISH"
    if taken < drain:
        return "BOUNDARY"
    return "DRAINING"


def _state_operator_watermarks(snap: dict) -> tuple[bool, list[int]]:
    found, values = False, []
    for vertex in snap.get("vertices") or []:
        if not isinstance(vertex, dict) or STATE_OPERATOR not in str(vertex.get("name", "")):
            continue
        found = True
        for item in vertex.get("watermarks") or []:
            if isinstance(item, dict):
                try:
                    values.append(int(float(item.get("value"))))
                except (TypeError, ValueError):
                    continue
    return found, values


def pre_drain_watermark_gate(snapshots: list[dict], boundaries: dict, *, min_event_ms: int | None,
                             max_event_ms: int | None, marker_ms: int | None,
                             timestamp_contract_passed: bool, no_record_loss: bool) -> dict:
    """P1_B_PRE_DRAIN_WATERMARK_GATE: the physical input watermark of the feature-state
    operator takes >= 2 distinct May-2026 event-time values while the producer is still
    publishing (before the drain started), and never a value beyond event time.

    Only PUBLISHING snapshots count toward progression; a pre-drain value must also be at
    most ``max event - 120 s - 1 ms`` (any larger value can only come from a drain marker).
    """
    reasons, phases, pre_drain, operator_seen = [], {}, [], False
    above = []
    if None in (min_event_ms, max_event_ms, marker_ms):
        reasons.append("missing event-time range or drain marker")
    for snap in snapshots:
        phase = snapshot_phase(snap, boundaries)
        phases[phase] = phases.get(phase, 0) + 1
        found, values = _state_operator_watermarks(snap)
        operator_seen = operator_seen or found
        if None in (min_event_ms, max_event_ms, marker_ms):
            continue
        event_values = [v for v in values if v >= min_event_ms]
        above += [v for v in event_values if v > marker_ms - MAX_OUT_OF_ORDERNESS_MS]
        if phase == "PUBLISHING":
            pre_drain += [v for v in event_values if v <= max_event_ms - MAX_OUT_OF_ORDERNESS_MS - 1]
    distinct = sorted(set(pre_drain))
    if not timestamp_contract_passed:
        reasons.append("Kafka timestamp contract not passed")
    if not no_record_loss:
        reasons.append("raw record count differs from the input (record loss)")
    if not operator_seen:
        reasons.append(f"no watermark metrics for vertex {STATE_OPERATOR}")
    if above:
        reasons.append(f"{len(above)} watermark samples beyond replay event time (wall clock?)")
    if len(distinct) < 2:
        reasons.append(f"{len(distinct)} distinct event-time watermark value(s) before the drain (need >= 2)")
    passed = not reasons
    return {"gate": "P1_B_PRE_DRAIN_WATERMARK_GATE", "operator": STATE_OPERATOR,
            "verdict": "PASS" if passed else "WATERMARK_PRE_DRAIN_GATE_FAILED", "passed": passed,
            "reasons": reasons, "snapshot_phases": phases, "pre_drain_samples": len(pre_drain),
            "pre_drain_distinct_values": len(distinct),
            "pre_drain_first_ms": distinct[0] if distinct else None,
            "pre_drain_last_ms": distinct[-1] if distinct else None,
            "event_time_range_ms": [min_event_ms, max_event_ms], "boundaries": boundaries}


def checkpoints(base: str, job_id: str) -> dict:
    data = get_json(base, f"/jobs/{job_id}/checkpoints")
    history = [
        {
            key: item.get(key)
            for key in ("id", "status", "is_savepoint", "end_to_end_duration", "state_size",
                        "checkpointed_size", "trigger_timestamp", "num_acknowledged_subtasks")
        }
        for item in data.get("history", [])
    ]
    return {"counts": data.get("counts"), "summary": data.get("summary"), "history": history}


def consumer_lag(bootstrap_servers: str, namespace: str) -> dict:
    """Committed-offset lag. Flink's KafkaSource commits only on checkpoint completion."""
    from confluent_kafka import Consumer, TopicPartition

    group, topics = consumer_group("flink", namespace), [topic_name("raw", namespace)]
    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": group, "enable.auto.commit": False})
    try:
        partitions = []
        for topic in topics:
            meta = consumer.list_topics(topic, timeout=10).topics[topic]
            partitions += [TopicPartition(topic, p) for p in meta.partitions]
        committed = consumer.committed(partitions, timeout=10)
        lag, rows = 0, []
        for tp in committed:
            _low, high = consumer.get_watermark_offsets(tp, timeout=10)
            offset = tp.offset if tp.offset >= 0 else None
            part_lag = high - offset if offset is not None else high
            lag += part_lag
            rows.append({"topic": tp.topic, "partition": tp.partition, "committed": offset, "high": high, "lag": part_lag})
        return {"group": group, "total_lag": lag, "partitions": rows,
                "note": "committed offsets advance only when a checkpoint completes"}
    finally:
        consumer.close()


def snapshot(base: str, bootstrap_servers: str, namespace: str, job_id: str | None) -> dict:
    job_id = job_id or running_job_id(base)
    data = {
        "taken_at": datetime.now().astimezone().isoformat(),
        "job_id": job_id,
        "job": _safe(get_json, base, f"/jobs/{job_id}"),
        "vertices": _safe(vertex_metrics, base, job_id),
        "checkpoints": _safe(checkpoints, base, job_id),
        "job_config": _safe(get_json, base, f"/jobs/{job_id}/config"),
        "taskmanagers": _safe(get_json, base, "/taskmanagers"),
        "consumer_lag": _safe(consumer_lag, bootstrap_servers, namespace),
    }
    # Every REST read of this snapshot happened in [taken_at, completed_at]; the phase
    # classification (snapshot_phase) needs both ends.
    data["completed_at"] = datetime.now().astimezone().isoformat()
    return data


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--flink-url", default="http://jobmanager:8081")
    result.add_argument("--bootstrap-servers", default="redpanda:29092")
    result.add_argument("--namespace", required=True)
    result.add_argument("--job-id")
    result.add_argument("--run-dir", type=Path, required=True)
    result.add_argument("--interval-seconds", type=float, default=10.0)
    result.add_argument("--samples", type=int, default=1)
    return result


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    if not 1 <= args.samples <= 720:
        raise SystemExit("--samples must be in [1, 720]")
    out = args.run_dir / "metrics"
    out.mkdir(parents=True, exist_ok=True)
    start_index = next_snapshot_index(out)
    for offset in range(args.samples):
        data = snapshot(args.flink_url, args.bootstrap_servers, args.namespace, args.job_id)
        args.job_id = data["job_id"]
        index = start_index + offset
        (out / f"snapshot_{index:04d}.json").write_text(json.dumps(data, indent=2, sort_keys=True))
        if offset + 1 < args.samples:
            time.sleep(args.interval_seconds)
    print(json.dumps({"job_id": args.job_id, "snapshots": args.samples, "dir": str(out)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
