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
* ``bootstrap``: canonical bootstrap of an Online store from the canonical Delta
  tables, with the same Feast mechanism: the latest row per entity in a bounded
  window, written with its own ``event_timestamp`` (never a new one, so an old
  row stays old and the Fraud API's staleness check still rejects it). The target
  may hold data: Feast skips a row whose timestamp is not newer than the stored
  one, so a newer streaming value is never overwritten and a rerun is a no-op.
  DB 0 (production) is written only with ``--production-db0`` and
  ``EWALLET_DB0_BOOTSTRAP_APPROVED=yes``; it refuses a run that would leave less
  than 10 % of ``maxmemory`` free. ``--rollback-manifest`` (required for DB 0)
  lists the Feast keys of every canonical entity in the window: keys that already
  exist stop the run unless ``--allow-existing``, in which case their current
  value is saved (Redis DUMP) first; after the run the keys it added are recorded.
* ``rollback``: undo one bootstrap from its manifest: delete exactly the keys it
  added and restore the saved ones. No other key is touched.
* ``legacy-check``: read-only production cutover check. Scans the database for this
  Feast project's keys, decodes each entity, and counts the keys whose entity belongs
  to the canonical Delta feature tables. A canonical key that the bootstrap manifest
  (``--rollback-manifest``) did not add is a collision with an older (retired dataset)
  value; keys of other entities are left untouched and only counted.
* ``drop``: remove this Feast project's keys from an isolated database (refuses
  DB 0; never ``FLUSHDB``, so another owner's keys in that database stay).
``compare`` registers the definitions in a pod-local registry file only (no
online-store infrastructure update), so it is read-only against Redis and can
check DB 0. Run both commands in one pod: the registry is a temporary file.

Every command prints one JSON document.
"""

from __future__ import annotations

import argparse
import base64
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
    if _redis_db(redis) == 0:
        raise SystemExit("refusing Redis DB 0: write only into an isolated database")
    return _client(redis)


def _client(redis: str):
    import redis as redis_client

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


def window_keys(features_root: str, start: datetime, end: datetime) -> list[bytes]:
    """Feast Redis keys of every entity with a canonical row in ``[start, end]``."""
    from feast.infra.online_stores.helpers import _redis_key
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey
    from feast.protos.feast.types.Value_pb2 import Value

    keys = set()
    for spec in FEATURE_SPECS.values():
        key = spec["entity_key"]
        rows = _duckdb().execute(
            f"SELECT DISTINCT {key} FROM delta_scan('{features_root.rstrip('/')}/{spec['table']}') "
            "WHERE event_timestamp BETWEEN ? AND ?", [start, end]).fetchall()
        keys.update(_redis_key(ONLINE_PROJECT, EntityKey(join_keys=[key], entity_values=[Value(string_val=row[0])]),
                               entity_key_serialization_version=3) for row in rows)
    return sorted(keys)


def _existing(client, keys: list[bytes]) -> list[bytes]:
    pipe = client.pipeline(transaction=False)
    for key in keys:
        pipe.exists(key)
    return [key for key, found in zip(keys, pipe.execute()) if found]


def bootstrap(features_root: str, registry: str, redis: str, start: datetime, end: datetime, *,
              production_db0: bool = False, rollback_manifest: str | None = None,
              allow_existing: bool = False) -> dict:
    db = _redis_db(redis)
    if db == 0:
        if not production_db0 or os.environ.get("EWALLET_DB0_BOOTSTRAP_APPROVED") != "yes":
            raise SystemExit("refusing Redis DB 0 without --production-db0 and EWALLET_DB0_BOOTSTRAP_APPROVED=yes")
        if not rollback_manifest:
            raise SystemExit("refusing Redis DB 0 without --rollback-manifest")
        client = _client(redis)
    else:
        client = _isolated_client(redis)
    memory = client.info("memory")
    if memory.get("maxmemory_policy") != "noeviction" or not memory.get("maxmemory"):
        raise SystemExit("the Online store must run with bounded maxmemory and noeviction")
    if memory["used_memory"] > 0.9 * memory["maxmemory"]:
        raise SystemExit("less than 10% of Redis maxmemory is free; stop before writing")
    keys_before, memory_before = int(client.dbsize()), _used_memory_mb(client)
    targets = existing = []
    saved = {}
    if rollback_manifest:
        targets = window_keys(features_root, start, end)
        existing = _existing(client, targets)
        if existing and not allow_existing:
            raise SystemExit(f"{len(existing)} of {len(targets)} target keys already exist in DB {db}; "
                             "rerun with --allow-existing to save and overwrite them")
        saved = {key.hex(): base64.b64encode(client.dump(key)).decode() for key in existing}
    store, entities, push_sources, views = online_store(features_root, registry, redis)
    with contextlib.redirect_stdout(sys.stderr):  # Feast progress; stdout stays JSON
        store.apply([*entities.values(), *push_sources.values(), *views.values()])
        store.materialize(start_date=start, end_date=end)
    result = {"status": "BOOTSTRAPPED", "redis_db": db, "registry": registry, "start": start.isoformat(),
              "end": end.isoformat(), "keys_before": keys_before, "keys_after": int(client.dbsize()),
              "used_memory_mb_before": memory_before, "used_memory_mb_after": _used_memory_mb(client)}
    if rollback_manifest:
        known = set(existing)
        added = [key.hex() for key in _existing(client, [k for k in targets if k not in known])]
        Path(rollback_manifest).write_text(json.dumps(
            {"redis_db": db, "start": result["start"], "end": result["end"], "added": added, "saved": saved}))
        result.update({"target_keys": len(targets), "keys_added": len(added), "keys_saved": len(saved),
                       "rollback_manifest": rollback_manifest})
    return result


def rollback(redis: str, manifest: str) -> dict:
    """Undo one bootstrap: delete the keys it added, restore the values it saved."""
    record = json.loads(Path(manifest).read_text())
    if record["redis_db"] != _redis_db(redis):
        raise SystemExit(f"the manifest is for Redis DB {record['redis_db']}, not DB {_redis_db(redis)}")
    client = _client(redis)
    pipe = client.pipeline(transaction=False)
    for key in record["added"]:
        pipe.delete(bytes.fromhex(key))
    for key, value in record["saved"].items():
        pipe.restore(bytes.fromhex(key), 0, base64.b64decode(value), replace=True)
    pipe.execute()
    return {"status": "ROLLED_BACK", "redis_db": record["redis_db"], "keys_deleted": len(record["added"]),
            "keys_restored": len(record["saved"]), "keys_after": int(client.dbsize())}


def classify_keys(keys, canonical_ids: dict[str, set[str]], added_hex: set[str]) -> dict:
    """Split this project's Redis keys into canonical (bootstrap-added or colliding) and other."""
    from feast.infra.key_encoding_utils import deserialize_entity_key

    suffix = ONLINE_PROJECT.encode()
    counts = {"project_keys": 0, "undecodable": 0, "canonical_added_by_bootstrap": 0,
              "canonical_collisions": 0, "other_entities": 0}
    collisions = []
    for key in keys:
        if not key.endswith(suffix):
            continue
        counts["project_keys"] += 1
        try:
            entity = deserialize_entity_key(key[: -len(suffix)], entity_key_serialization_version=3)
            join_key, value = entity.join_keys[0], entity.entity_values[0].string_val
        except Exception:  # noqa: BLE001 - counted, never deleted
            counts["undecodable"] += 1
            continue
        if value not in canonical_ids.get(join_key, set()):
            counts["other_entities"] += 1
        elif key.hex() in added_hex:
            counts["canonical_added_by_bootstrap"] += 1
        else:
            counts["canonical_collisions"] += 1
            collisions.append(f"{join_key}={value}")
    return {**counts, "collision_sample": sorted(collisions)[:20]}


def legacy_check(features_root: str, redis: str, manifest: str | None) -> dict:
    """Read-only: do canonical entities collide with keys the bootstrap did not write?"""
    from feast.infra.key_encoding_utils import deserialize_entity_key

    client = _client(redis)
    suffix = ONLINE_PROJECT.encode()
    keys = list(client.scan_iter(match=b"*" + suffix, count=5000))
    candidates: dict[str, set[str]] = {}
    for key in keys:
        with contextlib.suppress(Exception):
            entity = deserialize_entity_key(key[: -len(suffix)], entity_key_serialization_version=3)
            candidates.setdefault(entity.join_keys[0], set()).add(entity.entity_values[0].string_val)
    canonical: dict[str, set[str]] = {}
    for spec in FEATURE_SPECS.values():
        join_key = spec["entity_key"]
        ids = pd.DataFrame({"id": sorted(candidates.get(join_key, set()))})
        con = _duckdb()
        con.register("ids", ids)
        canonical[join_key] = {row[0] for row in con.execute(
            f"SELECT DISTINCT {join_key} FROM delta_scan('{features_root.rstrip('/')}/{spec['table']}') "
            f"WHERE {join_key} IN (SELECT id FROM ids)").fetchall()}
    added = set(json.loads(Path(manifest).read_text())["added"]) if manifest else set()
    return {"status": "CHECKED", "redis_db": _redis_db(redis), "dbsize": int(client.dbsize()),
            **classify_keys(keys, canonical, added)}


def drop(redis: str) -> dict:
    """Remove this project's keys (``<entity key><project>``) from an isolated database."""
    client = _isolated_client(redis)
    removed = 0
    for key in client.scan_iter(match=b"*" + ONLINE_PROJECT.encode(), count=1000):
        removed += client.delete(key)
    return {"status": "DROPPED", "redis_db": _redis_db(redis), "keys_removed": removed,
            "keys_remaining": int(client.dbsize()), "used_memory_mb": _used_memory_mb(client)}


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
    boot = commands.add_parser("bootstrap")
    boot.add_argument("--start", type=_instant, required=True)
    boot.add_argument("--end", type=_instant, required=True)
    boot.add_argument("--production-db0", action="store_true",
                      help="allow DB 0; also needs EWALLET_DB0_BOOTSTRAP_APPROVED=yes")
    boot.add_argument("--rollback-manifest", help="file recording added and saved keys (required for DB 0)")
    boot.add_argument("--allow-existing", action="store_true",
                      help="overwrite target keys that already exist, after saving them in the manifest")
    undo = commands.add_parser("rollback")
    undo.add_argument("--manifest", required=True)
    commands.add_parser("drop")
    legacy = commands.add_parser("legacy-check")
    legacy.add_argument("--rollback-manifest", help="bootstrap manifest whose added keys are not collisions")
    args = parser.parse_args(argv)
    if not args.redis or urlsplit("redis://" + args.redis.split(",")[0]).hostname is None:
        raise SystemExit("--redis (or EWALLET_REDIS_CONNECTION_STRING) is required")
    args.redis = with_db(args.redis, args.db)
    if args.command == "compare":
        result = compare(args.features_root, args.registry, args.redis, args.as_of, args.sample_size, args.since)
    elif args.command == "materialize":
        result = materialize(args.features_root, args.registry, args.redis, args.start, args.end)
    elif args.command == "bootstrap":
        result = bootstrap(args.features_root, args.registry, args.redis, args.start, args.end,
                           production_db0=args.production_db0, rollback_manifest=args.rollback_manifest,
                           allow_existing=args.allow_existing)
    elif args.command == "rollback":
        result = rollback(args.redis, args.manifest)
    elif args.command == "legacy-check":
        result = legacy_check(args.features_root, args.redis, args.rollback_manifest)
    else:
        result = drop(args.redis)
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result.get("status", "PASS") != "FAIL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
