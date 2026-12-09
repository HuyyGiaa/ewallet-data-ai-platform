"""Build a baseline-vs-optimized Markdown report from two evidence run dirs.

Only values present in the run evidence are printed; missing ones show as
``n/a``. No verdict beyond what the numbers show is generated.
"""

from __future__ import annotations

import argparse
import gzip
import json
from datetime import datetime, timedelta
from pathlib import Path

from data_platform.streaming.benchmark.metrics import pre_drain_watermark_gate, snapshot_phase, watermark_gate
from data_platform.streaming.benchmark.outputs import acceptance_passed

MODES = {"functional", "performance", "canonical-correctness", "canonical-performance"}
MAX_OUT_OF_ORDERNESS_MS = 120_000


def _load(path: Path):
    return json.loads(path.read_text()) if path.is_file() else {}


def _snapshots(run: Path) -> list[dict]:
    loaded = [(path, _load(path)) for path in (run / "metrics").glob("snapshot_*.json")]

    def chronological(item):
        path, snapshot = item
        try:
            return (1, datetime.fromisoformat(snapshot["taken_at"]).timestamp(), path.name)
        except (KeyError, TypeError, ValueError):
            return (0, path.name)

    return [snapshot for _path, snapshot in sorted(loaded, key=chronological)]


def _last_completed_checkpoint_snapshot(run: Path) -> dict:
    completed = [
        snapshot
        for snapshot in _snapshots(run)
        if (((snapshot.get("checkpoints") or {}).get("counts") or {}).get("completed") or 0) > 0
    ]
    return completed[-1] if completed else {}


def _vertex_max(snapshot: dict, metric: str):
    vertices = snapshot.get("vertices")
    if not isinstance(vertices, list):
        return None
    values = [(v.get("metrics") or {}).get(metric, {}).get("max") for v in vertices if isinstance(v, dict)]
    values = [x for x in values if isinstance(x, (int, float))]
    return max(values) if values else None


def _vertex_named_max(snapshot: dict, metric: str, token: str):
    vertices = snapshot.get("vertices")
    if not isinstance(vertices, list):
        return None
    values = [
        (vertex.get("metrics") or {}).get(metric, {}).get("max")
        for vertex in vertices
        if token.lower() in vertex.get("name", "").lower()
    ]
    values = [value for value in values if isinstance(value, (int, float))]
    return max(values) if values else None


def _operator_sum(snapshot: dict, suffix: str):
    """Sum over vertices of an operator metric (already summed over subtasks)."""
    total, found = 0, False
    for vertex in snapshot.get("vertices") or []:
        if not isinstance(vertex, dict):
            continue
        for name, value in (vertex.get("operator_metrics") or {}).items():
            if name.endswith("." + suffix) or name == suffix:
                try:
                    total += float(value.get("sum"))
                    found = True
                except (TypeError, ValueError):
                    continue
    return total if found else None


def run_watermark_gate(run: Path) -> dict:
    outputs, manifest = _load(run / "outputs_summary.json"), _load(run / "input" / "input_manifest.json")
    low = (outputs.get("raw_timestamp_contract") or {}).get("min_event_time_ms")
    marker = (manifest.get("drain") or {}).get("marker_event_time_ms")
    if low is None or marker is None:
        return {"passed": False, "reason": "missing raw timestamp contract or drain marker"}
    return watermark_gate(_snapshots(run), int(low), int(marker) - MAX_OUT_OF_ORDERNESS_MS)


def run_boundaries(run: Path) -> dict:
    """Phase boundaries the run itself recorded (replay manifest, quiescence, HOLD.txt)."""
    manifest = _load(run / "input" / "input_manifest.json")
    hold = {}
    path = run / "HOLD.txt"
    if path.is_file():
        for line in path.read_text().splitlines():
            for part in line.split():
                if "=" in part:
                    key, value = part.split("=", 1)
                    hold[key] = value
    return {"publish_started": (manifest.get("publish") or {}).get("started_at"),
            "publish_finished": (manifest.get("publish") or {}).get("finished_at"),
            "drain_started": (manifest.get("drain") or {}).get("started_at"),
            "quiesced_at": _load(run / "quiescence.json").get("quiesced_at"),
            "hold_started": hold.get("held_at"), "hold_released": hold.get("released_at")}


def run_pre_drain_gate(run: Path) -> dict:
    """P1_B_PRE_DRAIN_WATERMARK_GATE of one run (also reported for every canonical run)."""
    outputs, manifest = _load(run / "outputs_summary.json"), _load(run / "input" / "input_manifest.json")
    contract = outputs.get("raw_timestamp_contract") or {}
    drain = manifest.get("drain") or {}
    result = pre_drain_watermark_gate(
        _snapshots(run), run_boundaries(run), min_event_ms=contract.get("min_event_time_ms"),
        max_event_ms=drain.get("max_event_time_ms", contract.get("max_event_time_ms")),
        marker_ms=drain.get("marker_event_time_ms"), timestamp_contract_passed=contract.get("passed") is True,
        no_record_loss=(outputs.get("functional_checks") or {}).get("raw_count_matches_input") is True)
    meta = _load(run / "run.json")
    return {**result, "run": str(run), "namespace": meta.get("namespace"), "profile": meta.get("profile"),
            "workload": meta.get("workload"), "job_id": meta.get("job_id"), "git_sha": meta.get("git_sha"),
            "image_revision": meta.get("image_revision"),
            # INT-02: the receipt is valid only in the stack session that produced the run.
            "stack_session": meta.get("stack_session")}


def _maximum(values):
    measured = [value for value in values if isinstance(value, (int, float)) and not isinstance(value, bool)]
    return max(measured) if measured else None


def run_row(run: Path) -> dict:
    meta, manifest = _load(run / "run.json"), _load(run / "input" / "input_manifest.json")
    outputs, snapshots = _load(run / "outputs_summary.json"), _snapshots(run)
    snap = snapshots[-1] if snapshots else {}
    checkpoint_snap = _last_completed_checkpoint_snapshot(run)
    publish = manifest.get("publish", {})
    phase_snapshots = snapshots
    phases = manifest.get("phases") or {}
    if publish.get("started_at") and phases.get("warmup_seconds") is not None:
        steady_start = datetime.fromisoformat(publish["started_at"]) + timedelta(
            seconds=float(phases["warmup_seconds"])
        )
        steady_end = datetime.fromisoformat(publish["finished_at"])
        selected = [
            item for item in snapshots
            if item.get("taken_at")
            and steady_start <= datetime.fromisoformat(item["taken_at"]) <= steady_end
        ]
        if selected:
            phase_snapshots = selected
    checkpoints = (
        checkpoint_snap.get("checkpoints", {})
        if isinstance(checkpoint_snap.get("checkpoints"), dict)
        else {}
    )
    summary = checkpoints.get("summary") or {}
    counts = checkpoints.get("counts") or {}
    latency = outputs.get("processing_latency_ms", {})
    feature_latency = outputs.get("feature_processing_latency_ms", {})
    oracle = outputs.get("feature_oracle") or {}
    gate = run_watermark_gate(run)
    pre_drain = run_pre_drain_gate(run)
    return {
        "profile": meta.get("profile"),
        "mode": meta.get("mode"),
        "namespace": meta.get("namespace"),
        "image_id": (meta.get("images") or {}).get("flink_bench"),
        "image_revision": meta.get("image_revision"),
        "git_sha": meta.get("git_sha"),
        "config_sha256": meta.get("config_sha256"),
        "job_id": snap.get("job_id") or meta.get("job_id"),
        "input_sha256": manifest.get("payload_sha256"),
        "transport_input_sha256": manifest.get("transport_payload_sha256"),
        "target_rate_eps": publish.get("target_rate_eps"),
        "achieved_send_rate_eps": publish.get("achieved_send_rate_eps"),
        "input_records": outputs.get("record_counts", {}).get("raw"),
        "accepted_records": outputs.get("record_counts", {}).get("accepted"),
        "online_records": outputs.get("record_counts", {}).get("online"),
        "end_to_end_completion_rate_eps": outputs.get("end_to_end_completion_rate_eps",
                                                      outputs.get("processing_throughput_eps")),
        "latency_p50_ms": latency.get("p50"),
        "latency_p95_ms": latency.get("p95"),
        "latency_p99_ms": latency.get("p99"),
        "feature_latency_p50_ms": feature_latency.get("p50"),
        "feature_latency_p95_ms": feature_latency.get("p95"),
        "feature_latency_p99_ms": feature_latency.get("p99"),
        "warmup_seconds": phases.get("warmup_seconds"),
        "steady_state_seconds": phases.get("steady_state_seconds"),
        "telemetry_samples": len(snapshots),
        "steady_telemetry_samples": len(phase_snapshots),
        "max_pending_records": _maximum(_operator_sum(item, "pendingRecords") for item in phase_snapshots),
        "max_committed_offset_lag": _maximum(
            (item.get("consumer_lag") or {}).get("total_lag") for item in phase_snapshots),
        "max_source_rate_eps": _maximum(
            _vertex_named_max(item, "numRecordsOutPerSecond", "source") for item in phase_snapshots
        ),
        "max_sink_rate_eps": _maximum(
            _vertex_named_max(item, "numRecordsInPerSecond", "sink") for item in phase_snapshots
        ),
        "max_source_sink_rate_eps": _maximum(
            _vertex_max(item, metric)
            for item in phase_snapshots
            for metric in ("numRecordsInPerSecond", "numRecordsOutPerSecond")
        ),
        "max_busy_ms_per_s": _maximum(_vertex_max(item, "busyTimeMsPerSecond") for item in phase_snapshots),
        "max_backpressured_ms_per_s": _maximum(
            _vertex_max(item, "backPressuredTimeMsPerSecond") for item in phase_snapshots
        ),
        "checkpoints_completed": counts.get("completed"),
        "checkpoints_failed": counts.get("failed"),
        "checkpoint_duration_p50_ms": (summary.get("end_to_end_duration") or {}).get("p50"),
        "checkpoint_duration_max_ms": (summary.get("end_to_end_duration") or {}).get("max"),
        "checkpointed_size_max_bytes": (summary.get("checkpointed_size") or {}).get("max"),
        "state_size_max_bytes": (summary.get("state_size") or {}).get("max"),
        "functional_checks_passed": outputs.get("functional_checks", {}).get("all_passed"),
        "raw_timestamp_contract_passed": (outputs.get("raw_timestamp_contract") or {}).get("passed"),
        "watermark_in_event_time": gate.get("passed"),
        "watermark_distinct_event_time_values": gate.get("distinct_event_time_values"),
        "pre_drain_watermark_gate": pre_drain.get("verdict"),
        "pre_drain_distinct_watermarks": pre_drain.get("pre_drain_distinct_values"),
        "min_watermark_ms": gate.get("min_observed_ms"),
        "max_watermark_ms": gate.get("max_observed_ms"),
        "duplicates_removed_counter": _operator_sum(snap, "duplicates_removed_total"),
        "late_accepted_counter": _operator_sum(snap, "late_accepted_total"),
        "too_late_counter": _operator_sum(snap, "too_late_total"),
        "dlq_counter": _operator_sum(snap, "dlq_total"),
        "online_updates_counter": _operator_sum(snap, "online_updates_total"),
        "oracle_verdicts": oracle.get("verdicts"),
        "compose_sha256": meta.get("compose_sha256"),
        "uv_lock_sha256": meta.get("uv_lock_sha256"),
        "parity": outputs.get("parity", {}),
    }


def validate_run(run: Path) -> None:
    """Only runs the driver finalized as complete count as performance evidence."""
    meta = _load(run / "run.json")
    outputs = _load(run / "outputs_summary.json")
    problems = []
    if meta.get("status") != "complete":
        problems.append(f"status={meta.get('status')!r} failures={meta.get('failures')}")
    if meta.get("git_dirty") is True:
        problems.append("run source provenance is dirty")
    if not meta.get("git_sha") or meta.get("image_revision") != meta.get("git_sha"):
        problems.append(f"image revision {meta.get('image_revision')!r} is not the run's git sha")
    mode = meta.get("mode")
    if mode not in MODES:
        problems.append(f"unsupported or missing mode={mode!r}")
    if not outputs.get("functional_checks", {}).get("all_passed"):
        problems.append("functional checks missing or failed")
    elif mode in {"functional", "canonical-correctness"} and not acceptance_passed(outputs, require_oracle=True):
        problems.append("feature oracle missing, incomplete or failed")
    if not (outputs.get("raw_timestamp_contract") or {}).get("passed"):
        problems.append("raw topic timestamps are not the payload event time (D1 gate)")
    if not run_watermark_gate(run).get("passed"):
        problems.append("watermarks not observed in replay event time (D1 gate)")
    if not _last_completed_checkpoint_snapshot(run):
        problems.append("no completed checkpoint in metrics")
    if mode in {"performance", "canonical-performance"} and len(_snapshots(run)) < 2:
        problems.append("performance run lacks in-flight telemetry samples")
    if problems:
        raise ValueError(f"{run}: invalid run: {'; '.join(problems)}")


def _dump_values(run: Path, name: str) -> list[dict] | None:
    path = run / "outputs" / f"{name}.jsonl.gz"
    if not path.is_file():
        return None
    with gzip.open(path, "rt") as handle:
        return [json.loads(json.loads(line)["value"]) for line in handle]


def o4_detail(baseline: Path, optimized: Path) -> dict | None:
    """Record-level O4 diff when both runs dumped their outputs (correctness runs)."""
    from data_platform.streaming.benchmark import oracle

    streams = {}
    for run in (baseline, optimized):
        values = [_dump_values(run, name) for name in ("accepted", "late", "dlq", "online")]
        if any(item is None for item in values):
            return None
        streams[run] = oracle.normalized_outputs(*values)
    return oracle.o4_diff(streams[baseline], streams[optimized])


def report(baseline: Path, optimized: Path, *, require_valid: bool = True,
           allow_parity_mismatch: bool = False) -> str:
    if require_valid:
        for run in (baseline, optimized):
            validate_run(run)
    rows = {"baseline": run_row(baseline), "optimized": run_row(optimized)}
    same_input = rows["baseline"]["input_sha256"] == rows["optimized"]["input_sha256"] and rows["baseline"]["input_sha256"]
    if require_valid and not same_input:
        raise ValueError("logical input payload SHA-256 is missing or mismatched")
    if require_valid and rows["baseline"]["git_sha"] != rows["optimized"]["git_sha"]:
        raise ValueError("baseline and optimized ran different source revisions")
    if require_valid and rows["baseline"]["image_id"] != rows["optimized"]["image_id"]:
        raise ValueError("baseline and optimized ran different images")
    if require_valid and rows["baseline"]["mode"] != rows["optimized"]["mode"]:
        raise ValueError("baseline and optimized are different run modes")
    for key in ("compose_sha256", "uv_lock_sha256"):  # same resource allocation and dependencies
        if require_valid and rows["baseline"][key] != rows["optimized"][key]:
            raise ValueError(f"baseline and optimized differ in {key}")
    parity = {
        key: rows["baseline"]["parity"].get(key) == rows["optimized"]["parity"].get(key)
        for key in ("accepted_sha256", "online_sha256", "late_sha256", "dlq_count")
    }
    detail = o4_detail(baseline, optimized)
    # The summary fields above are lossy; O4 is decided by the normalized record-level diff.
    # Canonical runs always dump their outputs, so a missing dump fails O4 rather than passing it.
    if detail is not None:
        parity["record_level"] = bool(detail["identical"])
    elif str(rows["baseline"]["mode"]).startswith("canonical-") or str(rows["optimized"]["mode"]).startswith("canonical-"):
        parity["record_level_dumps_present"] = False
    if require_valid and not all(parity.values()) and not allow_parity_mismatch:
        failed = ", ".join(key for key, passed in parity.items() if not passed)
        raise ValueError(f"semantic output parity mismatch: {failed}")
    lines = [
        "# Flink baseline vs optimized — measured evidence",
        "",
    ]
    if not all(parity.values()):
        lines += ["**O4 PARITY MISMATCH — reported as a finding, not as a pass.**", ""]
    lines += [
        f"- Baseline run: `{baseline}` (job `{rows['baseline']['job_id']}`)",
        f"- Optimized run: `{optimized}` (job `{rows['optimized']['job_id']}`)",
        f"- Source revision: baseline `{rows['baseline']['git_sha']}`, optimized `{rows['optimized']['git_sha']}`",
        f"- Image: baseline `{rows['baseline']['image_id']}`, optimized `{rows['optimized']['image_id']}`",
        f"- Logical input SHA-256: `{rows['baseline']['input_sha256']}` / `{rows['optimized']['input_sha256']}`"
        f" (identical: **{bool(same_input)}**)",
        f"- Independent oracles (O1 DP3, O2 recomputation, O3 dispositions): baseline "
        f"{rows['baseline']['oracle_verdicts'] or 'n/a (performance run)'}, optimized "
        f"{rows['optimized']['oracle_verdicts'] or 'n/a (performance run)'}",
        f"- O4 output parity (consistency only, not an oracle): {', '.join(f'{k}={v}' for k, v in parity.items())}",
    ]
    if detail is not None:
        lines.append(f"- O4 record-level diff: identical={detail['identical']}; "
                     + "; ".join(f"{name}: {v['left']}/{v['right']} rows, only-baseline {v['only_left']}, "
                                 f"only-optimized {v['only_right']}" for name, v in detail["streams"].items()))
    lines += [
        "",
        "| Metric | Baseline | Optimized |",
        "|---|---|---|",
    ]
    for key in rows["baseline"]:
        if key in {"parity", "compose_sha256", "uv_lock_sha256"}:
            continue
        values = [rows[name][key] for name in ("baseline", "optimized")]
        lines.append(f"| {key} | {' | '.join('n/a' if v is None else str(v) for v in values)} |")
    lines += [
        "",
        "## Metric definitions",
        "",
        "- Input publish rate (`target_rate_eps`, `achieved_send_rate_eps`): what the replay producer sent.",
        "- `end_to_end_completion_rate_eps`: accepted outputs / (last accepted output − first raw send);",
        "  the window spans publishing, processing and drain. It is NOT a Flink operator throughput.",
        "- Flink operator throughput: `max_source_rate_eps`, `max_sink_rate_eps`, `max_source_sink_rate_eps`",
        "  (numRecordsOut/InPerSecond of the source and sink vertices, steady-state snapshots).",
        "- `max_pending_records`: KafkaSource pendingRecords (records not yet read).",
        "- `max_committed_offset_lag`: committed Kafka offsets, advanced only when a checkpoint completes,",
        "  so it depends on the checkpoint interval (120 s baseline vs 30 s optimized); not an independent lag.",
        "- `latency_*`: broker LogAppendTime(accepted) − producer send time (x-bench-sent-ms) of the first raw",
        "  arrival per transaction: processing up to the accepted sink, not event lateness.",
        "- `feature_latency_*`: online feature output − producer send time. It includes the event-time",
        "  timer delay by design (a snapshot is emitted when the watermark passes event + 600 s allowed",
        "  lateness, i.e. 720 s of event time divided by the replay's event-time speed-up); it is not",
        "  operator processing latency.",
        "- `checkpoint_*`: Flink checkpoint statistics; `max_busy_ms_per_s` / `max_backpressured_ms_per_s`: busiest vertex.",
        "- Watermark rows: `pre_drain_watermark_gate` counts only snapshots completed before the drain",
        "  started (recorded by the replay); drain and HOLD snapshots never count as progression.",
        "",
        "The profiles differ in three knobs at once (parallelism, checkpoint interval, incremental",
        "checkpoints). Differences are the combined effect of the profile; no share is attributed to a",
        "single knob without an ablation. Status: evidence for this pair of runs only.",
    ]
    if detail is not None:
        lines += ["", "## O4 record-level diff", "", "```json", json.dumps(detail, indent=2, sort_keys=True), "```"]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    args = argparse.ArgumentParser()
    args.add_argument("--baseline", type=Path)
    args.add_argument("--optimized", type=Path)
    args.add_argument("--out", type=Path, required=True)
    args.add_argument("--pre-drain-gate", type=Path, metavar="RUN",
                      help="evaluate P1_B_PRE_DRAIN_WATERMARK_GATE for one run and write it to --out (exit 4 on failure)")
    args.add_argument("--report-parity-mismatch", action="store_true",
                      help="write the report when O4 parity differs (exit 3) instead of refusing")
    parsed = args.parse_args(argv)
    if parsed.pre_drain_gate is not None:
        validate_run(parsed.pre_drain_gate)
        result = run_pre_drain_gate(parsed.pre_drain_gate)
        parsed.out.write_text(json.dumps(result, indent=2, sort_keys=True))
        print(json.dumps({k: result[k] for k in ("gate", "verdict", "reasons", "pre_drain_distinct_values")}))
        return 0 if result["passed"] else 4
    if parsed.baseline is None or parsed.optimized is None:
        raise SystemExit("--baseline and --optimized are required")
    text = report(parsed.baseline, parsed.optimized, allow_parity_mismatch=parsed.report_parity_mismatch)
    parsed.out.write_text(text)
    print(text)
    return 3 if "O4 PARITY MISMATCH" in text else 0


if __name__ == "__main__":
    raise SystemExit(main())
