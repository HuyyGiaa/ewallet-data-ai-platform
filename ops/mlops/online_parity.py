"""Redis Online vs canonical Delta Offline: compare, and the smallest correction.

Runs in the Feast 0.68 preparation environment (``ai_platform/ml/feast_prep``).

* ``compare``: for a deterministic sample of entities per FeatureView, read the
  online row (value + timestamp) and check it against the canonical Delta row
  of the same entity at the same ``event_timestamp``. Also reports entities
  missing online and online rows older than the latest canonical row (stale).
* ``materialize``: the correction when ``compare`` fails. Uses the existing
  Feast mechanism (``FeatureStore.materialize``) with the online FeatureView
  definitions of ``online_repo`` (same project, names and features the Fraud
  API reads), sourcing the canonical Delta tables. It writes only a bounded
  window and refuses Redis DB 0 and any non-empty database, so production-like
  online data is never overwritten. Reports Redis memory before and after
  (the shared Redis runs with ``noeviction``: keep the window small).
* ``drop``: empty the isolated database afterwards (refuses DB 0).
``compare`` registers the definitions in a pod-local registry file only (no
online-store infrastructure update), so it is read-only against Redis and can
check DB 0. Run both commands in one pod: the registry is a temporary file.

Every command prints one JSON document.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import pandas as pd

from ai_platform.features.feast.schema import FEATURE_SPECS

ONLINE_PROJECT = "ewallet_fraud_online"


def _redis_db(connection_string: str) -> int:
    for part in connection_string.split(",")[1:]:
        key, _, value = part.partition("=")
        if key.strip() == "db":
            return int(value)
    return 0


def with_db(connection_string: str, db: int | None) -> str:
    """The same Redis connection string, pointed at database ``db``."""
    if db is None:
        return connection_string
    parts = [p for p in connection_string.split(",") if p.partition("=")[0].strip() != "db"]
    return ",".join([*parts, f"db={db}"])


def online_store(features_root: str, registry: str, redis: str):
    """Feast store with the online_repo FeatureViews over the canonical Delta tables,
    registered in the registry only (no online-store infrastructure change)."""
    from feast import FeatureStore, FileSource
    from feast.data_format import DeltaFormat

    os.environ.setdefault("EWALLET_FEAST_OFFLINE_DATA_ROOT", features_root)
    from ai_platform.features.feast.online_repo.feature_definitions import (
        build_online_feature_objects,
    )

    work = Path(tempfile.mkdtemp(prefix="ml-r1-online-"))
    (work / "feature_store.yaml").write_text(
        f"project: {ONLINE_PROJECT}\nregistry:\n  path: {registry}\n  cache_ttl_seconds: 0\n"
        f"provider: local\noffline_store:\n  type: duckdb\n"
        f"online_store:\n  type: redis\n  connection_string: \"{redis}\"\n  key_ttl_seconds: null\n"
        "entity_key_serialization_version: 3\nauth:\n  type: no_auth\n",
        encoding="utf-8",
    )
    entities, _, push_sources, views = build_online_feature_objects(features_root)
    for view_name, spec in FEATURE_SPECS.items():
        delta = FileSource(
            name=f"{view_name}_source",
            path=f"{features_root.rstrip('/')}/{spec['table']}",
            file_format=DeltaFormat(),
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
        )
        push_sources[view_name].batch_source = delta
        views[view_name].batch_source = delta
    store = FeatureStore(repo_path=str(work))
    for entity in entities.values():
        store.registry.apply_entity(entity, ONLINE_PROJECT, commit=False)
    for source in push_sources.values():
        store.registry.apply_data_source(source, ONLINE_PROJECT, commit=False)
    for view in views.values():
        store.registry.apply_feature_view(view, ONLINE_PROJECT, commit=False)
    store.registry.commit()
    return store, entities, push_sources, views


def _duckdb():
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")  # baked into the image; no network at runtime
    return con


def _sample(
    features_root: str, view_name: str, as_of: datetime, size: int, since: datetime | None = None
) -> pd.DataFrame:
    """Latest canonical row per entity at ``as_of`` for a deterministic entity sample,
    optionally only entities whose latest row is at or after ``since``."""
    spec = FEATURE_SPECS[view_name]
    key = spec["entity_key"]
    path = f"{features_root.rstrip('/')}/{spec['table']}"
    frame = _duckdb().execute(
        f"""SELECT * FROM (
                SELECT * FROM delta_scan('{path}') WHERE event_timestamp <= ?
                QUALIFY row_number() OVER (PARTITION BY {key}
                                           ORDER BY event_timestamp DESC, created DESC) = 1)
            WHERE event_timestamp >= ?
            ORDER BY sha256(concat('{view_name}:', {key})) LIMIT {int(size)}""",
        [as_of, since or datetime(1970, 1, 1)],
    ).df()
    return frame


def _row_at(features_root: str, view_name: str, entity: str, at: pd.Timestamp) -> dict | None:
    spec = FEATURE_SPECS[view_name]
    frame = _duckdb().execute(
        f"""SELECT * FROM delta_scan('{features_root.rstrip('/')}/{spec['table']}')
            WHERE {spec['entity_key']} = ? AND date_trunc('second', event_timestamp) = ?
            ORDER BY event_timestamp DESC, created DESC LIMIT 1""",
        [entity, at.to_pydatetime()],
    ).df()
    return None if frame.empty else frame.iloc[0].to_dict()


def same_value(offline: object, online: object) -> bool:
    if offline is None or (isinstance(offline, float) and math.isnan(offline)):
        return online is None or (isinstance(online, float) and math.isnan(online))
    if online is None:
        return False
    return math.isclose(float(offline), float(online), rel_tol=1e-9, abs_tol=1e-9)


def compare(
    features_root: str, registry: str, redis: str, as_of: datetime, size: int,
    since: datetime | None = None,
) -> dict:
    store, *_ = online_store(features_root, registry, redis)
    views = []
    totals = {"comparisons": 0, "mismatches": 0, "missing_online": 0, "stale_online": 0}
    for view_name, spec in FEATURE_SPECS.items():
        key = spec["entity_key"]
        latest = _sample(features_root, view_name, as_of, size, since)
        refs = [f"{view_name}:{feature}" for feature in spec["features"]]
        online = store.get_online_features(
            features=refs, entity_rows=[{key: value} for value in latest[key]],
            full_feature_names=True,
        ).to_dict(include_event_timestamps=True)
        stamps = online[f"{view_name}__{spec['features'][0]}__ts"]
        mismatches, missing, stale = [], [], []
        for index, entity in enumerate(latest[key]):
            if not stamps[index]:  # Feast returns 0 (or None) for an absent key
                missing.append(entity)
                continue
            online_at = pd.Timestamp(stamps[index], unit="s", tz="UTC") if isinstance(
                stamps[index], int) else pd.Timestamp(stamps[index]).tz_convert("UTC")
            if online_at < pd.Timestamp(latest.iloc[index]["event_timestamp"]).floor("s"):
                stale.append(entity)
            reference = _row_at(features_root, view_name, entity, online_at)
            for feature in spec["features"]:
                totals["comparisons"] += 1
                offline_value = None if reference is None else reference[feature]
                if not same_value(offline_value, online[f"{view_name}__{feature}"][index]):
                    mismatches.append({"entity": entity, "feature": feature,
                                       "offline": None if offline_value is None else float(offline_value),
                                       "online": online[f"{view_name}__{feature}"][index]})
        totals["mismatches"] += len(mismatches)
        totals["missing_online"] += len(missing)
        totals["stale_online"] += len(stale)
        views.append({"view": view_name, "entities": len(latest), "missing_online": missing,
                      "stale_online": stale, "mismatches": mismatches[:20]})
    parity = totals["comparisons"] > 0 and not any(
        totals[k] for k in ("mismatches", "missing_online", "stale_online"))
    return {"status": "PASS" if parity else "FAIL", "as_of": as_of.isoformat(),
            "redis_db": _redis_db(redis), "registry": registry, **totals, "views": views}


def _isolated_client(redis: str):
    """Redis client for the connection's database; never DB 0 (production-like data)."""
    import redis as redis_client

    if _redis_db(redis) == 0:
        raise SystemExit("refusing Redis DB 0: write only into an isolated database")
    host, _, port = redis.split(",")[0].partition(":")
    password = next((p.split("=", 1)[1] for p in redis.split(",")[1:] if p.startswith("password=")), None)
    return redis_client.Redis(host=host, port=int(port or 6379), db=_redis_db(redis), password=password)


def _used_memory_mb(client) -> float:
    return round(client.info("memory")["used_memory"] / 2**20, 1)


def materialize(features_root: str, registry: str, redis: str, start: datetime, end: datetime) -> dict:
    client = _isolated_client(redis)
    if client.dbsize():
        raise SystemExit(f"Redis DB {_redis_db(redis)} is not empty; choose an unused database")
    memory_before = _used_memory_mb(client)
    store, entities, push_sources, views = online_store(features_root, registry, redis)
    with contextlib.redirect_stdout(sys.stderr):  # Feast progress; stdout stays JSON
        store.apply([*entities.values(), *push_sources.values(), *views.values()])
        store.materialize(start_date=start, end_date=end)
    return {"status": "MATERIALIZED", "redis_db": _redis_db(redis), "registry": registry,
            "start": start.isoformat(), "end": end.isoformat(), "keys": int(client.dbsize()),
            "used_memory_mb_before": memory_before, "used_memory_mb_after": _used_memory_mb(client)}


def drop(redis: str) -> dict:
    """Empty the isolated acceptance database after the comparison."""
    client = _isolated_client(redis)
    keys = int(client.dbsize())
    client.flushdb()
    return {"status": "DROPPED", "redis_db": _redis_db(redis), "keys_removed": keys,
            "used_memory_mb": _used_memory_mb(client)}


def _instant(value: str) -> datetime:
    parsed = pd.Timestamp(value)
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamps must include a UTC offset")
    return parsed.tz_convert("UTC").to_pydatetime()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--features-root", required=True)
    parser.add_argument("--registry", required=True, help="pod-local registry file, e.g. /tmp/registry.db")
    parser.add_argument("--redis", default=os.environ.get("EWALLET_REDIS_CONNECTION_STRING", ""),
                        help="Feast Redis connection string (host:port,db=N,password=...)")
    parser.add_argument("--db", type=int, default=None, help="override the database number")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("compare")
    check.add_argument("--as-of", type=_instant, required=True)
    check.add_argument("--sample-size", type=int, default=20)
    check.add_argument("--since", type=_instant, default=None,
                       help="only entities whose latest row is at/after this (a materialized window)")
    load = commands.add_parser("materialize")
    load.add_argument("--start", type=_instant, required=True)
    load.add_argument("--end", type=_instant, required=True)
    commands.add_parser("drop")
    args = parser.parse_args(argv)
    if not args.redis or urlsplit("redis://" + args.redis.split(",")[0]).hostname is None:
        raise SystemExit("--redis (or EWALLET_REDIS_CONNECTION_STRING) is required")
    args.redis = with_db(args.redis, args.db)
    if args.command == "compare":
        result = compare(args.features_root, args.registry, args.redis, args.as_of, args.sample_size, args.since)
    elif args.command == "materialize":
        result = materialize(args.features_root, args.registry, args.redis, args.start, args.end)
    else:
        result = drop(args.redis)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result.get("status", "PASS") != "FAIL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
