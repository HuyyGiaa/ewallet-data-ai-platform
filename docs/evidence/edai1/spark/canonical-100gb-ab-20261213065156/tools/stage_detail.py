"""Per-attempt task statistics of selected stages, read offline from Spark event logs.

    python stage_detail.py --event-log <app>.zstd --label <name> --stages 126 127 [--event-log ... ]
    Output (stdout): JSON, one entry per (application, stage, attempt).

For each stage attempt it reports the task count, wall time, whether the attempt failed,
task duration and shuffle-records-read quantiles (min, median, max) over successful
tasks, the summed disk spill and the number of failed tasks. It reads the downloaded
``.zstd`` event logs only and changes nothing.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from collections import defaultdict


def quantiles(values: list[float]) -> list[float]:
    ordered = sorted(values)
    if not ordered:
        return []
    return [round(ordered[int(p * (len(ordered) - 1))], 1) for p in (0.0, 0.5, 1.0)]


def detail(path: str, stages: set[int]) -> list[dict[str, object]]:
    raw = subprocess.run(["zstd", "-dc", path], capture_output=True, check=True).stdout
    tasks: dict[tuple[int, int], list[tuple[float, int, int, bool]]] = defaultdict(list)
    attempts: dict[tuple[int, int], dict[str, object]] = {}
    for line in raw.splitlines():
        event = json.loads(line)
        kind = event.get("Event")
        if kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            key = (info["Stage ID"], info.get("Stage Attempt ID", 0))
            if key[0] in stages:
                attempts[key] = {
                    "tasks": info["Number of Tasks"],
                    "wall_seconds": round((info.get("Completion Time", 0) - info.get("Submission Time", 0)) / 1000, 1),
                    "failed": bool(info.get("Failure Reason")),
                }
        elif kind == "SparkListenerTaskEnd" and event["Stage ID"] in stages:
            metrics = event.get("Task Metrics") or {}
            read = metrics.get("Shuffle Read Metrics") or {}
            timing = event["Task Info"]
            tasks[(event["Stage ID"], event["Stage Attempt ID"])].append((
                (timing["Finish Time"] - timing["Launch Time"]) / 1000,
                read.get("Total Records Read", 0),
                metrics.get("Disk Bytes Spilled", 0),
                event["Task End Reason"]["Reason"] == "Success",
            ))
    rows = []
    for (stage, attempt), summary in sorted(attempts.items()):
        done = [t for t in tasks[(stage, attempt)] if t[3]]
        rows.append({
            "stage": stage, "attempt": attempt, **summary,
            "task_seconds_min_median_max": quantiles([t[0] for t in done]),
            "records_read_min_median_max": quantiles([t[1] for t in done]),
            "disk_spill_gib": round(sum(t[2] for t in done) / 2**30, 2),
            "failed_tasks": sum(not t[3] for t in tasks[(stage, attempt)]),
        })
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--event-log", action="append", required=True)
    parser.add_argument("--label", action="append", required=True)
    parser.add_argument("--stages", type=int, nargs="+", action="append", required=True)
    args = parser.parse_args()
    if not len(args.event_log) == len(args.label) == len(args.stages):
        parser.error("give one --label and one --stages per --event-log")
    out = {label: detail(log, set(stages)) for log, label, stages in zip(args.event_log, args.label, args.stages)}
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
