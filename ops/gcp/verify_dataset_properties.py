#!/usr/bin/env python3
"""Check that a published Source dataset carries the properties its generator config asks for.

The source gate (verify_source_dataset) proves identity and integrity: the plan,
the manifest, sizes and MD5s. This tool reads the Parquet columns and proves the
configured behaviour, shard by shard, then aggregates:

* offline duplicates: ``duplicate_rate_offline`` extra rows that repeat a
  transaction exactly (only ``ingested_at`` differs);
* schema evolution: V1 has no ``channel`` and ends before the cutover; V2 has it
  and starts at the cutover;
* the event-time range;
* hour skew (``skew_ratio_hour`` of transactions moved to peak hours), channel
  skew (``skew_ratio_channel`` x ``channel_loyal_weight`` app loyalty) and
  merchant skew (top ``merchant_skew_top_pct`` merchants get
  ``merchant_skew_traffic_pct`` of merchant traffic);
* fraud prevalence (``fraud.prevalence.target_rate``);
* SCD2 merchant history: the share of merchants with one and two changes.

Every shard of one table is read once, with only the columns needed. A full
read of canonical-100gb-v2 downloads about 45 GB. ``--sample-every N`` reads
every N-th shard; the report says which scope it used.

Usage, from the repository root:
  uv run --locked --project data_platform/generation python -m ops.gcp.verify_dataset_properties \\
    --dataset-version canonical-100gb-v2 --workers 8 --output properties.json
"""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY_ROOT))

from data_platform.config.dataset_identity import require_approved_dataset  # noqa: E402

PEAK_HOURS = (7, 8, 9, 12, 18, 19, 20)  # offline_generator.PEAK_HOURS
CHANNELS = ("app", "web", "atm")  # fintech_schema.Channel
TX_COLUMNS = ["transaction_id", "merchant_id", "amount", "timestamp"]


def _path(root: str, shard: int, table: str) -> str:
    """Published layout is <table>/shard-N.parquet; local staging is shard-N/<table>.parquet."""
    if not root.startswith("gs://") and Path(root, f"shard-{shard:05d}").is_dir():
        return f"{root}/shard-{shard:05d}/{table}.parquet"
    return f"{root}/{table}/shard-{shard:05d}.parquet"


def _open(root: str, shard: int, table: str):
    path = _path(root, shard, table)
    if path.startswith("gs://"):
        import pyarrow.fs as pafs

        return path[5:], pafs.GcsFileSystem()
    return path, None


def _read(root: str, shard: int, table: str, columns: list[str]):
    import pyarrow.parquet as pq

    path, filesystem = _open(root, shard, table)
    return pq.read_table(path, columns=columns, filesystem=filesystem).to_pandas()


def _schema(root: str, shard: int, table: str) -> list[str]:
    import pyarrow.parquet as pq

    path, filesystem = _open(root, shard, table)
    return list(pq.read_schema(path, filesystem=filesystem).names)


def profile_shard(root: str, shard: int, top_merchants: int) -> dict:
    """Counts for one shard; every value is additive across shards."""
    import pandas as pd

    v1_cols, v2_cols = _schema(root, shard, "transactions_v1"), _schema(root, shard, "transactions_v2")
    v1 = _read(root, shard, "transactions_v1", TX_COLUMNS)
    v2 = _read(root, shard, "transactions_v2", TX_COLUMNS + ["channel"])
    both = pd.concat([v1.assign(channel=None), v2], ignore_index=True)
    repeated = both[both["transaction_id"].duplicated(keep=False)]
    identical = bool((repeated.groupby("transaction_id")[["merchant_id", "amount", "timestamp", "channel"]]
                      .nunique(dropna=False) <= 1).all().all())
    logical = both.drop_duplicates("transaction_id")
    hours = logical["timestamp"].dt.hour.value_counts()
    merchants = logical["merchant_id"].dropna().value_counts()
    channels = logical["channel"].dropna().value_counts()
    fraud = _read(root, shard, "fraud_labels", ["label"])["label"]
    history = _read(root, shard, "merchant_history", ["merchant_id", "merchant_name", "category"])
    versions = history.drop_duplicates().groupby("merchant_id").size().value_counts()
    return {
        "shards": 1,
        "physical": len(both), "logical": len(logical), "duplicates": len(both) - len(logical),
        "duplicates_identical": identical,
        "v1_rows": len(v1), "v2_rows": len(v2),
        "v1_has_channel": "channel" in v1_cols, "v2_has_channel": "channel" in v2_cols,
        "v1_max_ts": str(v1["timestamp"].max()), "v2_min_ts": str(v2["timestamp"].min()),
        "min_ts": str(both["timestamp"].min()), "max_ts": str(both["timestamp"].max()),
        "hours": {int(h): int(c) for h, c in hours.items()},
        "merchant_rows": int(merchants.sum()), "top_merchant_rows": int(merchants.iloc[:top_merchants].sum()),
        "channels": {str(k): int(v) for k, v in channels.items()},
        "fraud_rows": len(fraud), "fraud_positive": int(fraud.sum()),
        "history_merchants": int(versions.sum()),
        "history_versions": {int(k): int(v) for k, v in versions.items()},
    }


def merge(profiles: list[dict]) -> dict:
    total: dict = {"duplicates_identical": True, "v1_has_channel": False, "v2_has_channel": True,
                   "hours": {}, "channels": {}, "history_versions": {}}
    for p in profiles:
        for key, value in p.items():
            if key in ("hours", "channels", "history_versions"):
                for k, v in value.items():
                    total[key][k] = total[key].get(k, 0) + v
            elif key in ("duplicates_identical", "v2_has_channel"):
                total[key] = total[key] and value
            elif key == "v1_has_channel":
                total[key] = total[key] or value
            elif key in ("v1_max_ts", "max_ts"):
                total[key] = max(total.get(key, value), value)
            elif key in ("v2_min_ts", "min_ts"):
                total[key] = min(total.get(key, value), value)
            else:
                total[key] = total.get(key, 0) + value
    return total


def evaluate(total: dict, cfg: dict, transactions_per_shard: int) -> dict:
    """Configured value, observed value and verdict for each property."""
    temporal, cutover = cfg["generation"]["temporal"], cfg["schema_evolution"]["cutover_timestamp"]
    start, end = (str(datetime.fromisoformat(temporal[k])) for k in ("start_timestamp", "end_timestamp"))
    cutover = str(datetime.fromisoformat(cutover))
    dup_rate = cfg["duplicate_rate_offline"]
    hour_ratio, peak_base = cfg["skew_ratio_hour"], len(PEAK_HOURS) / 24
    r, w = cfg["skew_ratio_channel"], cfg["channel_loyal_weight"]
    app_expected = r * w + (1 - r) / len(CHANNELS)
    top_pct, traffic = cfg["merchant_skew_top_pct"], cfg["merchant_skew_traffic_pct"]
    fraud_target = cfg["fraud"]["prevalence"]["target_rate"]
    one, two = cfg["merchant_history"]["one_change_probability"], cfg["merchant_history"]["two_change_probability"]

    def share(part, whole):
        return round(part / whole, 6) if whole else None

    hours_total = sum(total["hours"].values())
    peak = share(sum(total["hours"].get(h, 0) for h in PEAK_HOURS), hours_total)
    app = share(total["channels"].get("app", 0), sum(total["channels"].values()))
    merchant_top = share(total["top_merchant_rows"], total["merchant_rows"])
    fraud = share(total["fraud_positive"], total["fraud_rows"])
    hv, hm = total["history_versions"], total["history_merchants"]
    one_seen, two_seen = share(hv.get(2, 0), hm), share(hv.get(3, 0), hm)
    expected_dups = total["shards"] * int(transactions_per_shard * dup_rate)

    def row(configured, observed, passed):
        return {"configured": configured, "observed": observed, "pass": bool(passed)}

    return {
        "duplicate_rows": row(f"{dup_rate:.2%} of logical = {expected_dups:,}", total["duplicates"],
                              total["duplicates"] == expected_dups),
        "duplicate_rate": row(dup_rate, share(total["duplicates"], total["logical"]),
                              abs(total["duplicates"] / total["logical"] - dup_rate) < 0.0005),
        "duplicates_repeat_the_transaction": row("only ingested_at differs", total["duplicates_identical"],
                                                 total["duplicates_identical"]),
        "schema_v1_without_channel": row(False, total["v1_has_channel"], not total["v1_has_channel"]),
        "schema_v2_with_channel": row(True, total["v2_has_channel"], total["v2_has_channel"]),
        "schema_cutover": row(f"V1 < {cutover} <= V2", f"V1 max {total['v1_max_ts']}, V2 min {total['v2_min_ts']}",
                              total["v1_max_ts"] < cutover <= total["v2_min_ts"]),
        "event_time_range": row(f"{start} .. {end}", f"{total['min_ts']} .. {total['max_ts']}",
                                start <= total["min_ts"] and total["max_ts"] <= end),
        "hour_skew_peak_share": row(f">= {hour_ratio} (about {hour_ratio + (1 - hour_ratio) * peak_base:.3f})",
                                    peak, peak is not None and peak >= hour_ratio),
        "channel_skew_app_share": row(f"about {app_expected:.3f} (+-0.03)", app,
                                      app is not None and abs(app - app_expected) <= 0.03),
        "merchant_skew_top_share": row(f"top {top_pct:.0%} merchants about {traffic:.0%} (+-0.03)", merchant_top,
                                       merchant_top is not None and abs(merchant_top - traffic) <= 0.03),
        "fraud_prevalence": row(f"about {fraud_target} (+-0.005)", fraud,
                                fraud is not None and abs(fraud - fraud_target) <= 0.005),
        "merchant_history_one_change": row(f"about {one} (+-0.03)", one_seen,
                                           one_seen is not None and abs(one_seen - one) <= 0.03),
        "merchant_history_two_changes": row(f"about {two} (+-0.03)", two_seen,
                                            two_seen is not None and abs(two_seen - two) <= 0.03),
    }


def _job(args):
    return profile_shard(*args)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--root", help="Override the source root (a local directory for tests)")
    parser.add_argument("--transactions-per-shard", type=int, default=100_000)
    parser.add_argument("--merchants-per-shard", type=int, default=300)
    parser.add_argument("--shard-count", type=int, help="Defaults to the registered shard count")
    parser.add_argument("--sample-every", type=int, default=1)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)

    identity = require_approved_dataset(args.dataset_version)
    if identity.generator_config is None:
        raise SystemExit(f"{args.dataset_version} pins no generator config")
    cfg = yaml.safe_load((REPOSITORY_ROOT / identity.generator_config).read_text(encoding="utf-8"))
    root = (args.root or f"gs://{identity.data_bucket}/source/{args.dataset_version}").rstrip("/")
    shard_count = args.shard_count or identity.source_shard_count
    shards = list(range(0, shard_count, args.sample_every))
    started = datetime.now(timezone.utc)
    profiles = []
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        top = max(1, int(args.merchants_per_shard * cfg["merchant_skew_top_pct"]))
        jobs = [(root, s, top) for s in shards]
        for done, profile in enumerate(pool.map(_job, jobs, chunksize=4), start=1):
            profiles.append(profile)
            if done % 100 == 0 or done == len(shards):
                print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {done}/{len(shards)} shards", flush=True)
    total = merge(profiles)
    checks = evaluate(total, cfg, args.transactions_per_shard)
    status = "PASS" if all(c["pass"] for c in checks.values()) else "FAIL"
    report = {
        "dataset_version": args.dataset_version, "source_root": root,
        "generator_config": identity.generator_config,
        "scope": f"{len(shards)} of {shard_count} shards" + ("" if args.sample_every == 1 else f" (every {args.sample_every}th)"),
        "started_utc": started.isoformat(), "finished_utc": datetime.now(timezone.utc).isoformat(),
        "totals": {k: v for k, v in total.items() if k not in ("hours",)},
        "hour_distribution": dict(sorted(total["hours"].items())),
        "checks": checks, "status": status,
    }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"\n{args.dataset_version}  {report['scope']}  {root}")
    print(f"physical {total['physical']:,}  logical {total['logical']:,}  duplicates {total['duplicates']:,}")
    for name, c in checks.items():
        print(f"{'PASS' if c['pass'] else 'FAIL'}  {name:36} configured: {c['configured']}  observed: {c['observed']}")
    print(f"STATUS: {status}  report: {args.output}")
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
