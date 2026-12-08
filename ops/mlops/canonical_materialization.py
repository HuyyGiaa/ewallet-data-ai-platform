"""Canonical Delta -> Feast Online (Redis) materialization operator (FS-01).

Runs in the Feast 0.68 image (``ai_platform/ml/feast_prep``) as one Kubernetes Job
per command, started by ``scripts/mlops/feast_online_job.sh`` for the
``feast_incremental_materialization`` DAG in ``source_kind=canonical`` mode. The
canonical tables are read in place through the read-only GCS FUSE mount
(``EWALLET_CANONICAL_FEATURES_ROOT``, default ``/data/features``); no export copy.

Commands (each prints one ``feast-online-operation-evidence-v1`` JSON document):

* ``claim``: claim an empty verification database for this campaign.
* ``inspect``: read-only source validation: four tables, 31 features, schema,
  Delta version, row count and event-time range.
* ``state``: read-only: recorded progress, current Delta versions, and commits
  since the recorded progress that would be historical corrections.
* ``materialize --end``: load the window through ``FeatureStore.materialize`` with
  the online FeatureViews over the Delta tables. The first load uses the
  request's explicit ``initial_start``; later loads continue from the recorded
  progress. Progress advances (compare-and-set) only after every view loaded and
  the Delta versions read are proven equivalent to the attested ones.
* ``parity``: Feast Online vs Feast Offline point-in-time values at the window
  end for a deterministic entity sample per view.

The request arrives base64-encoded in ``EWALLET_MATERIALIZATION_REQUEST_B64`` and
the attested versions in ``EWALLET_ATTESTED_VERSIONS_B64``; Redis credentials only
through ``EWALLET_REDIS_CONNECTION_STRING``. The policy is verification only: the
store must be the bound, claimed, non-zero database.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import math
import os
import resource
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Mapping

import pandas as pd

from ai_platform.features.feast.materialization_plan import (
    ONLINE_STORE_BINDINGS,
    STATE_KEY,
    MaterializationRequest,
    WindowError,
    parse_state,
    parse_utc,
    state_record,
    unsafe_commit_reasons,
    verify_online_store,
)
from ai_platform.features.feast.redis_isolation import (
    RedisIsolationError,
    claim as claim_redis,
    owner_record,
    read_owner,
    target_fingerprint,
)
from ai_platform.features.feast.schema import FEATURE_SPECS
from ops.mlops import online_parity

EVIDENCE_SCHEMA = "feast-online-operation-evidence-v1"
MISSING_ENTITY_PROBE = "__parity_missing_entity__"
_CAS_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if (current or '') ~= ARGV[1] then return 'CONFLICT' end
redis.call('SET', KEYS[1], ARGV[2])
return 'OK'
"""


class OperatorError(RuntimeError):
    """The operator cannot prove a safe result; nothing is recorded."""


def _b64_json(name: str, environment: Mapping[str, str]) -> object:
    return json.loads(base64.b64decode(environment[name]).decode("utf-8"))


class Run:
    """Everything one command needs, read once from the environment."""

    def __init__(self, environment: Mapping[str, str] = os.environ) -> None:
        self.request = MaterializationRequest.from_dict(
            _b64_json("EWALLET_MATERIALIZATION_REQUEST_B64", environment)  # type: ignore[arg-type]
        )
        if not self.request.canonical:
            raise OperatorError("this operator only serves source_kind=canonical")
        self.features_root = environment.get("EWALLET_CANONICAL_FEATURES_ROOT", "/data/features").rstrip("/")
        self.redis = environment["EWALLET_REDIS_CONNECTION_STRING"]
        self.secret_name = environment.get("EWALLET_REDIS_SECRET_NAME", "")
        self.run_id = environment.get("EWALLET_RUN_ID", "")
        self.attested: dict[str, int] | None = None
        if environment.get("EWALLET_ATTESTED_VERSIONS_B64"):
            raw = _b64_json("EWALLET_ATTESTED_VERSIONS_B64", environment)
            if not isinstance(raw, dict) or sorted(raw) != sorted(FEATURE_SPECS):
                raise OperatorError("attested versions must cover all four FeatureViews")
            self.attested = {name: int(version) for name, version in raw.items()}

    def local(self, view: str) -> str:
        return f"{self.features_root}/{FEATURE_SPECS[view]['table']}"

    def logical(self, view: str) -> str:
        return f"{self.request.snapshot_root}/{FEATURE_SPECS[view]['table']}"


# --- Delta -----------------------------------------------------------------------------


def delta_version(path: str) -> int:
    from deltalake import DeltaTable

    return int(DeltaTable(path).version())


def commit_actions(path: str, version: int) -> list[dict]:
    log = Path(path) / "_delta_log" / f"{version:020d}.json"
    if not log.is_file():
        raise OperatorError(f"{log} is missing; the commit cannot be classified")
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line.strip()]


def unsafe_since(path: str, after: int, until: int, boundary: datetime, strictly_after: bool) -> list[str]:
    """Reasons why commits ``after+1 .. until`` could change rows at/before ``boundary``."""

    if until < after:
        return [f"table version went back from {after} to {until}"]
    reasons = []
    for version in range(after + 1, until + 1):
        reasons += [f"v{version}: {reason}" for reason in unsafe_commit_reasons(
            commit_actions(path, version), boundary, strictly_after=strictly_after)]
    return reasons


def check_schema(path: str, view: str) -> list[str]:
    """Problems with one table's schema against the frozen four-view contract."""

    import pyarrow as pa
    from deltalake import DeltaTable

    spec = FEATURE_SPECS[view]
    schema = DeltaTable(path).schema().to_pyarrow()
    fields = {field.name: field.type for field in schema}
    problems = []
    if not pa.types.is_string(fields.get(spec["entity_key"], pa.null())) and not pa.types.is_large_string(
            fields.get(spec["entity_key"], pa.null())):
        problems.append(f"{spec['entity_key']} is not a string")
    for name in ("event_timestamp", "created"):
        kind = fields.get(name)
        if kind is None or not pa.types.is_timestamp(kind) or str(kind.tz) not in {"UTC", "+00:00"}:
            problems.append(f"{name} is not a UTC timestamp")
    for feature in spec["features"]:
        kind = fields.get(feature)
        integer = feature in spec["integer_features"]
        if kind is None:
            problems.append(f"{feature} is missing")
        elif integer and not pa.types.is_integer(kind):
            problems.append(f"{feature} is {kind}, expected an integer")
        elif not integer and not pa.types.is_floating(kind):
            problems.append(f"{feature} is {kind}, expected a float")
    return problems


def table_stats(path: str, cutover: datetime) -> dict[str, object]:
    row = online_parity._duckdb().execute(
        f"""SELECT count(*), min(event_timestamp), max(event_timestamp),
                   max(event_timestamp) FILTER (WHERE event_timestamp < ?)
            FROM delta_scan('{path}')""",
        [cutover],
    ).fetchone()

    def iso(value: object) -> str | None:
        return None if value is None else pd.Timestamp(value).tz_convert("UTC").isoformat()

    return {"rows": int(row[0]), "min_event_timestamp": iso(row[1]), "max_event_timestamp": iso(row[2]),
            "batch_max_event_timestamp": iso(row[3])}


# --- Redis -----------------------------------------------------------------------------


def _target(run: Run) -> tuple[str, int, int]:
    host, _, port = run.redis.split(",")[0].removeprefix("redis://").partition(":")
    return host, int(port or 6379), online_parity._redis_db(run.redis)


def check_binding(run: Run) -> None:
    """Refuse a target outside the request's approved binding, before any write."""

    binding = ONLINE_STORE_BINDINGS[run.request.online_store_id]
    host, port, database = _target(run)
    if database == 0 or not binding["requires_campaign_ownership"]:
        raise OperatorError("canonical materialization never writes production DB 0")
    if (run.secret_name != run.request.redis_secret or host != binding["redis_host"]
            or port != binding["redis_port"] or database not in binding["redis_dbs"]):
        raise OperatorError("Redis target differs from the approved binding")


def store_evidence(run: Run, client) -> dict[str, object]:
    host, port, database = _target(run)
    memory, server = client.info("memory"), client.info("server")
    ownership = read_owner(client)
    return {
        "logical_id": run.request.online_store_id,
        "secret_name": run.secret_name,
        "host": host,
        "port": port,
        "db": database,
        "server_run_id": server.get("run_id"),
        "target_fingerprint": target_fingerprint(host, port, database, str(server.get("run_id", ""))),
        "used_memory_bytes": int(memory["used_memory"]),
        "maxmemory_bytes": int(memory["maxmemory"]),
        "maxmemory_policy": str(memory["maxmemory_policy"]),
        "ownership": ownership,
        "isolation_status": "OWNED" if ownership else "UNCLAIMED",
        "dbsize": int(client.dbsize()),
    }


def guarded_client(run: Run):
    """Client for the bound, owned, bounded-capacity store, or an error."""

    check_binding(run)
    client = online_parity._client(run.redis)
    try:
        evidence = verify_online_store(run.request, store_evidence(run, client))
    except WindowError as error:
        raise OperatorError(str(error)) from error
    return client, evidence


def read_state(run: Run, client) -> tuple[str, dict | None]:
    raw = client.get(STATE_KEY)
    text = raw.decode("utf-8") if isinstance(raw, bytes) else (raw or "")
    try:
        return text, parse_state(text or None, run.request)
    except WindowError as error:
        raise OperatorError(str(error)) from error


def write_state(client, expected_raw: str, record: Mapping[str, object]) -> None:
    encoded = json.dumps(record, sort_keys=True, separators=(",", ":"))
    status = client.eval(_CAS_SCRIPT, 1, STATE_KEY, expected_raw, encoded)
    if (status.decode() if isinstance(status, bytes) else status) != "OK":
        raise OperatorError("materialization state changed during this run; another writer is active")


# --- commands --------------------------------------------------------------------------


def claim(run: Run) -> dict[str, object]:
    check_binding(run)
    client = online_parity._client(run.redis)
    host, port, database = _target(run)
    fingerprint = target_fingerprint(host, port, database, str(client.info("server").get("run_id", "")))
    request = run.request
    expected = owner_record(request.online_registry_id, request.dataset_version, request.registry_uri,
                            request.online_store_id, fingerprint, request.feature_run_id, request.feast_snapshot_id)
    try:
        status = claim_redis(client, expected)
    except RedisIsolationError as error:
        raise OperatorError(str(error)) from error
    return {"claim_status": status, "online_store": store_evidence(run, client)}


def inspect(run: Run) -> dict[str, object]:
    views = []
    for view, spec in FEATURE_SPECS.items():
        path = run.local(view)
        views.append({"view": view, "source_path": run.logical(view), "delta_version": delta_version(path),
                      "features": len(spec["features"]), "schema_problems": check_schema(path, view),
                      **table_stats(path, run.request.streaming_cutover)})
    ok = all(not view["schema_problems"] and view["rows"] > 0 for view in views)
    return {"status": "PASS" if ok else "FAIL", "source_root": run.request.snapshot_root,
            "historical_features": sum(len(spec["features"]) for spec in FEATURE_SPECS.values()),
            "delta_versions": {view["view"]: view["delta_version"] for view in views}, "views": views}


def state(run: Run) -> dict[str, object]:
    check_binding(run)
    client = online_parity._client(run.redis)
    _, record = read_state(run, client)
    views = []
    for view in FEATURE_SPECS:
        path, current = run.local(view), delta_version(run.local(view))
        recorded = (record or {}).get("views", {}).get(view)
        corrections = []
        if recorded:
            corrections = unsafe_since(path, int(recorded["delta_version"]), current,
                                       parse_utc(recorded["materialized_end"]), strictly_after=False)
        stats = table_stats(path, run.request.streaming_cutover)
        views.append({"view": view, "source_path": run.logical(view), "delta_version": current,
                      "materialized_end": recorded["materialized_end"] if recorded else None,
                      "recorded_delta_version": recorded["delta_version"] if recorded else None,
                      "corrections_since_progress": corrections,
                      "source_max_event_timestamp": stats["batch_max_event_timestamp"]})
    return {"online_store": store_evidence(run, client), "state": record, "views": views}


def _require_attested(run: Run) -> dict[str, int]:
    if run.attested is None:
        raise OperatorError("attested Delta versions are required for this command")
    return run.attested


def _drift(run: Run, attested: Mapping[str, int], end: datetime) -> dict[str, object]:
    """Current versions, and any commit since attestation that could change the window."""

    versions, reasons = {}, {}
    for view in FEATURE_SPECS:
        versions[view] = delta_version(run.local(view))
        found = unsafe_since(run.local(view), attested[view], versions[view], end, strictly_after=True)
        if found:
            reasons[view] = found
    return {"versions": versions, "unsafe_commits": reasons}


def _store(run: Run, work: Path):
    return online_parity.online_store(run.features_root, str(work / "registry.db"), run.redis)


def _parity_store(run: Run, work: Path):
    """Store for the parity read, with each view's TTL rounded up to whole days.

    Feast 0.68's DuckDB point-in-time join passes the TTL to ``ibis.literal``,
    which rejects the online views' mixed-unit 30 days 10 minutes. Every sampled
    entity's latest row lies inside the window (at most ``max_window`` before
    the cutover), so a longer TTL cannot change which row the join returns.

    The views are registered without ``FeatureStore.apply`` (which would touch the
    online store), so Feast never inferred their entity columns; without them the
    offline join ignores the entity key. They are set explicitly here.
    """

    from datetime import timedelta

    from feast import Field
    from feast.types import String

    store, entities, push_sources, views = _store(run, work)
    for name, view in views.items():
        if view.ttl and view.ttl.seconds:
            view.ttl = timedelta(days=view.ttl.days + 1)
        view.entity_columns = [Field(name=FEATURE_SPECS[name]["entity_key"], dtype=String)]
        store.registry.apply_feature_view(view, online_parity.ONLINE_PROJECT, commit=False)
    store.registry.commit()
    return store, entities, push_sources, views


def materialize(run: Run, end: datetime) -> dict[str, object]:
    if end != run.request.target_end:
        raise OperatorError("--end differs from the request's target_end")
    attested = _require_attested(run)
    client, preflight = guarded_client(run)
    expected_raw, record = read_state(run, client)
    before = _drift(run, attested, end)
    if before["unsafe_commits"]:
        raise OperatorError(f"Delta changed inside the window since attestation: {before['unsafe_commits']}")
    windows = {}
    for view in FEATURE_SPECS:
        if record is None:
            if run.request.initial_start is None:
                raise OperatorError("no recorded progress; an explicit initial_start is required")
            windows[view] = run.request.initial_start
        else:
            if run.request.initial_start is not None and any(
                    parse_utc(item["materialized_end"]) < end for item in record["views"].values()):
                raise OperatorError("initial_start was given but the store already records progress")
            windows[view] = parse_utc(record["views"][view]["materialized_end"])
    keys_before, memory_before = int(client.dbsize()), int(client.info("memory")["used_memory"])
    loaded = []
    with tempfile.TemporaryDirectory(prefix="fs01-") as work:
        store, entities, push_sources, views = _store(run, Path(work))
        with contextlib.redirect_stdout(sys.stderr):  # Feast progress; stdout stays JSON
            store.apply([*entities.values(), *push_sources.values(), *views.values()])
            for view, start in windows.items():
                if start >= end:
                    loaded.append({"view": view, "skipped": "already current", "end": start.isoformat()})
                    continue
                started = perf_counter()
                store.materialize(start_date=start, end_date=end, feature_views=[view])
                loaded.append({"view": view, "start": start.isoformat(), "end": end.isoformat(),
                               "seconds": round(perf_counter() - started, 3)})
    after = _drift(run, attested, end)
    if after["unsafe_commits"]:
        raise OperatorError(f"Delta changed inside the window during the load: {after['unsafe_commits']}; "
                            "progress was not recorded")
    progress = {view: {"materialized_end": max(windows[view], end).isoformat(),
                       "delta_version": after["versions"][view]} for view in FEATURE_SPECS}
    new_record = state_record(run.request, run.run_id, progress)
    write_state(client, expected_raw, new_record)
    return {
        "mode": "initial" if record is None else "incremental",
        "online_store_preflight": preflight,
        "attested_versions": attested,
        "versions_before": before["versions"],
        "versions_after": after["versions"],
        "views": loaded,
        "keys_before": keys_before, "keys_after": int(client.dbsize()),
        "used_memory_bytes_before": memory_before, "used_memory_bytes_after": int(client.info("memory")["used_memory"]),
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        "state_after": new_record,
    }


def _online_timestamp(value: object) -> pd.Timestamp | None:
    if value is None or value == 0:
        return None
    if isinstance(value, int):
        return pd.Timestamp(value, unit="s", tz="UTC")
    stamp = pd.Timestamp(value)
    return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")


def _same(left: object, right: object) -> bool:
    if left is None or (isinstance(left, float) and math.isnan(left)):
        return right is None or (isinstance(right, float) and math.isnan(right))
    if right is None:
        return False
    return math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=1e-9)


def parity(run: Run, cutover: datetime, sample_window_start: datetime, sample_size: int) -> dict[str, object]:
    attested = _require_attested(run)
    _client, _preflight = guarded_client(run)
    drift = _drift(run, attested, cutover)
    if drift["unsafe_commits"]:
        raise OperatorError(f"Delta changed inside the window since attestation: {drift['unsafe_commits']}")
    views, total, mismatches = [], 0, 0
    with tempfile.TemporaryDirectory(prefix="fs01-") as work:
        store, *_ = _parity_store(run, Path(work))
        for view, spec in FEATURE_SPECS.items():
            key = spec["entity_key"]
            refs = [f"{view}:{feature}" for feature in spec["features"]]
            sample = online_parity._sample(run.features_root, view, cutover, sample_size, sample_window_start)
            entities = [str(value) for value in sample[key]]
            if not entities:
                raise OperatorError(f"no {view} entities in the sample window")
            online = store.get_online_features(features=refs, entity_rows=[{key: e} for e in entities],
                                               full_feature_names=True).to_dict(include_event_timestamps=True)
            entity_df = pd.DataFrame({key: entities, "event_timestamp": [pd.Timestamp(cutover)] * len(entities)})
            with contextlib.redirect_stdout(sys.stderr):
                offline = store.get_historical_features(entity_df=entity_df, features=refs,
                                                        full_feature_names=True).to_df().set_index(key)
            stamps = online[f"{view}__{spec['features'][0]}__ts"]
            rows, superseded = [], []
            for index, entity in enumerate(entities):
                stamp = _online_timestamp(stamps[index])
                if stamp is not None and stamp >= pd.Timestamp(cutover):
                    superseded.append(entity)
                    continue
                for feature in spec["features"]:
                    column = f"{view}__{feature}"
                    offline_value = offline.at[entity, column]
                    offline_value = None if pd.isna(offline_value) else (
                        offline_value.item() if hasattr(offline_value, "item") else offline_value)
                    total += 1
                    if not _same(offline_value, online[column][index]):
                        mismatches += 1
                        rows.append({"entity": entity, "feature": column, "offline": offline_value,
                                     "online": online[column][index]})
            probe = store.get_online_features(features=refs, entity_rows=[{key: MISSING_ENTITY_PROBE}],
                                              full_feature_names=True).to_dict()
            views.append({
                "view": view, "entity_key": key, "entities": entities,
                "features_per_entity": len(spec["features"]),
                "online_event_timestamps": [s.isoformat() if (s := _online_timestamp(v)) is not None else None
                                            for v in stamps],
                "superseded_by_streaming": superseded,
                "missing_entity_all_null": all(probe[f"{view}__{f}"] == [None] for f in spec["features"]),
                "mismatches": rows,
            })
    passed = total > 0 and not mismatches and all(view["missing_entity_all_null"] for view in views)
    return {"cutover": cutover.isoformat(), "attested_versions": attested, "versions": drift["versions"],
            "historical_features": sum(len(spec["features"]) for spec in FEATURE_SPECS.values()),
            "comparisons": total, "mismatch_count": mismatches, "status": "PASS" if passed else "FAIL",
            "views": views}


def _instant(value: str) -> datetime:
    try:
        return parse_utc(value)
    except WindowError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("claim", "inspect", "state"):
        commands.add_parser(name)
    load = commands.add_parser("materialize")
    load.add_argument("--end", type=_instant, required=True)
    check = commands.add_parser("parity")
    check.add_argument("--cutover", type=_instant, required=True)
    check.add_argument("--sample-window-start", type=_instant, required=True)
    check.add_argument("--sample-size", type=int, default=5)
    args = parser.parse_args(argv)
    run = Run()
    started = datetime.now(timezone.utc)
    if args.command == "claim":
        result = claim(run)
    elif args.command == "inspect":
        result = inspect(run)
    elif args.command == "state":
        result = state(run)
    elif args.command == "materialize":
        result = materialize(run, args.end)
    else:
        result = parity(run, args.cutover, args.sample_window_start, args.sample_size)
    evidence = {
        "schema_version": EVIDENCE_SCHEMA,
        "command": args.command,
        "source_kind": "canonical",
        "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "registry": run.request.registry_uri,
        "registry_generation_before": None,
        "registry_generation_after": None,
        "offline_data_root": run.request.snapshot_root,
        "window_id": run.request.window_id,
        "git_sha": os.environ.get("EWALLET_GIT_SHA", "unknown"),
        "request_sha256": hashlib.sha256(json.dumps(run.request.as_dict(), sort_keys=True).encode()).hexdigest(),
        **result,
    }
    print(json.dumps(evidence, sort_keys=True, default=str))
    return 1 if evidence.get("status") == "FAIL" else 0


if __name__ == "__main__":
    sys.exit(main())
