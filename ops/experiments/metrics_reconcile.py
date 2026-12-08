"""Reconcile the router's Prometheus series with the raw request log of one traffic window.

Every request of ``ml_ab_traffic`` is in ``requests.jsonl``. Over the window the counter
increase of ``fraud_ab_requests_total`` (by assigned/served arm, version, fallback, outcome)
must equal the raw counts exactly, and the latency histograms must agree with the raw
latencies: the server-side p95 (interpolated like ``histogram_quantile``) may not exceed the
upper bound of the bucket that holds the client-side p95, since a server time never exceeds
the client time of the same request. A counter reset inside the window fails the check.

    python -m ops.experiments.metrics_reconcile --requests requests.jsonl --experiment ID \\
      --job fraud-api-exp-pods --start 2026-12-09T00:00:00Z --end 2026-12-09T00:10:00Z --out reconcile.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import urllib.parse
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path

SETTLE_SECONDS = 40  # two 15 s scrapes after the last request
KEYS = ("assigned_arm", "served_arm", "model_version", "fallback", "outcome")
Query = Callable[[str, datetime], list[dict]]


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162 (Python 3.10)


def kubectl_query(context: str) -> Query:
    """Instant queries inside the Prometheus pod (a laptop port-forward can drop)."""
    base = ["kubectl", "--context", context, "-n", "ewallet-agents"]

    def query(promql: str, at: datetime) -> list[dict]:
        pod = subprocess.run([*base, "get", "pod", "-l", "app.kubernetes.io/name=prometheus", "-o",
                              "jsonpath={.items[0].metadata.name}"], check=True, capture_output=True, text=True).stdout
        url = ("http://localhost:9090/api/v1/query?query=" + urllib.parse.quote(promql)
               + f"&time={at.timestamp():.3f}")
        out = subprocess.run([*base, "exec", pod, "--", "wget", "-qO-", url], check=True, capture_output=True, text=True)
        body = json.loads(out.stdout)
        if body.get("status") != "success":
            raise RuntimeError(f"query failed: {promql}")
        return body["data"]["result"]

    return query


def _delta(query: Query, promql: str, by: tuple[str, ...], start: datetime, end: datetime) -> dict[tuple, float]:
    """Increase of a counter between start and end, per label tuple (absent = 0)."""
    grouped = f"sum by ({','.join(by)}) ({promql})"
    before = {tuple(r["metric"].get(k, "") for k in by): float(r["value"][1]) for r in query(grouped, start)}
    after = {tuple(r["metric"].get(k, "") for k in by): float(r["value"][1]) for r in query(grouped, end)}
    return {key: after[key] - before.get(key, 0.0) for key in after}  # zero buckets keep their bound


def quantile(q: float, buckets: dict[float, float]) -> float | None:
    """``histogram_quantile`` over cumulative bucket counts keyed by upper bound."""
    bounds = sorted(buckets)
    total = buckets.get(math.inf, 0.0)
    if total <= 0:
        return None
    rank, lower, below = q * total, 0.0, 0.0
    for bound in bounds:
        if buckets[bound] >= rank:
            if math.isinf(bound):
                return lower
            return lower + (bound - lower) * (rank - below) / max(buckets[bound] - below, 1e-12)
        lower, below = bound, buckets[bound]
    return lower


def raw_p95(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1)]


def _bucket_bound(value: float, bounds: list[float]) -> float:
    return next(b for b in sorted(bounds) if value <= b)


def latency_check(query: Query, series: str, selector: str, raw: list[float],
                  start: datetime, end: datetime) -> dict:
    deltas = _delta(query, f"{series}_bucket{{{selector}}}", ("le",), start, end)
    buckets = {float(le): count for (le,), count in deltas.items()}
    histogram_p95, client_p95 = quantile(0.95, buckets), raw_p95(raw)
    result = {"series": f"{series}{{{selector}}}", "samples": buckets.get(math.inf, 0.0), "raw_requests": len(raw),
              "histogram_p95_seconds": histogram_p95, "client_p95_seconds": client_p95}
    if histogram_p95 is None or client_p95 is None:
        result["consistent"] = histogram_p95 is None and client_p95 is None
        return result
    bound = _bucket_bound(client_p95, list(buckets))
    result["client_p95_bucket_le"] = bound
    result["consistent"] = histogram_p95 <= bound and result["samples"] == len(raw)
    return result


def reconcile(records: list[dict], experiment: str, job: str, start: datetime, end: datetime,
              query: Query) -> dict:
    settled = end + timedelta(seconds=SETTLE_SECONDS)
    before = start - timedelta(seconds=1)
    selector = f'experiment="{experiment}",job="{job}"'
    raw = Counter((r["assigned_arm"], r["served_arm"], str(r["model_version"]), str(r["fallback"]).lower(),
                   "success" if r["status"] == 200 else "error") for r in records)
    observed = _delta(query, f"fraud_ab_requests_total{{{selector}}}", KEYS, before, settled)
    resets = query(f"resets(fraud_ab_requests_total{{{selector}}}[{int((settled - before).total_seconds())}s])", settled)
    rows = [{**dict(zip(KEYS, key)), "raw": raw.get(key, 0), "prometheus": observed.get(key, 0.0)}
            for key in sorted(set(raw) | {k for k, v in observed.items() if v})]
    counts_equal = all(row["raw"] == row["prometheus"] for row in rows)
    no_reset = all(float(r["value"][1]) == 0 for r in resets)
    request_latency = latency_check(query, "fraud_inference_stage_latency_seconds", f'job="{job}",stage="request"',
                                    [r["latency_seconds"] for r in records if r["status"] == 200], before, settled)
    arms = {}
    for arm in sorted({r["served_arm"] for r in records if r["status"] == 200}):
        arms[arm] = latency_check(query, "fraud_ab_model_latency_seconds", f'{selector},served_arm="{arm}"',
                                  [r["latency_seconds"] for r in records if r["status"] == 200 and r["served_arm"] == arm],
                                  before, settled)
    passed = counts_equal and no_reset and request_latency["consistent"] and all(a["consistent"] for a in arms.values())
    return {"experiment": experiment, "job": job, "window": {"start": start.isoformat(), "end": end.isoformat(),
            "evaluated_at": settled.isoformat()}, "counts": rows, "counts_equal": counts_equal,
            "counter_reset_in_window": not no_reset, "request_latency": request_latency,
            "model_latency_by_served_arm": arms, "verdict": "PASS" if passed else "FAIL"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--requests", type=Path, required=True)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--job", required=True)
    parser.add_argument("--start", required=True, help="UTC, before the first request")
    parser.add_argument("--end", required=True, help="UTC, after the last request")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    records = [json.loads(line) for line in args.requests.read_text().splitlines() if line.strip()]
    result = reconcile(records, args.experiment, args.job, _ts(args.start), _ts(args.end),
                       kubectl_query(os.environ["KUBE_CONTEXT"]))
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: result[k] for k in ("counts_equal", "counter_reset_in_window", "verdict")}))
    return 0 if result["verdict"] == "PASS" else 3


if __name__ == "__main__":
    sys.exit(main())
