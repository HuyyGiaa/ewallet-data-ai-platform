"""AB-3 sticky-assignment keys on a shared Redis: preflight, archive, experiment-scoped cleanup (inference interpreter).

The store is reached only through a **loopback** address (on GKE: an owner-run ``kubectl port-forward``) from the
same environment the Fraud API uses: ``EWALLET_AB_ASSIGNMENT_REDIS_URL`` (``redis://...`` or ``feast-online``
with ``EWALLET_REDIS_CONNECTION_STRING``). Credentials are never printed.

  preflight --experiment KEY --projected-units N [--bytes-per-unit B]
      standalone, AOF on and healthy, bounded ``noeviction`` memory, projected use < 90 % of maxmemory,
      and no key yet under ``ewallet:ab:KEY:`` (a fresh experiment). Exit 1 on any failed check.
  archive --experiment KEY --out FILE
      every key under the prefix with its value, plus a sha256; never modifies Redis.
  cleanup --experiment KEY --archive FILE --show FILE [--not-before ISO8601]
      only when the ``ab show`` record (PostgreSQL, read by the AB-2 CLI) is terminal with a known exposure, no
      open action and no reconciliation; when the archive verifies and still equals the live key set; and after
      the owner's retention date. Deletes with SCAN + UNLINK on exactly this prefix — never FLUSHDB/FLUSHALL.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys

from ai_platform.inference.ab_router import FEAST_ONLINE, redis_kwargs_from_feast

KEY = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$")
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
TERMINAL = {"ROLLED_BACK", "REJECTED", "PROMOTED_AND_VERIFIED", "RESTORED_AFTER_ACCEPTANCE"}
KNOWN_EXPOSURE = {"EXPOSED", "NOT_EXPOSED", "NOT_DEPLOYED"}
# measured locally on redis 7.4.2: MEMORY USAGE of one unit key = 152 B; a GKE preflight should re-measure
DEFAULT_BYTES_PER_UNIT = 200


class Refused(RuntimeError):
    pass


def client(environ=os.environ):
    import redis

    url = environ.get("EWALLET_AB_ASSIGNMENT_REDIS_URL", "")
    if url == FEAST_ONLINE:
        kwargs = redis_kwargs_from_feast(environ.get("EWALLET_REDIS_CONNECTION_STRING", ""))
    elif url.startswith("redis://"):
        from urllib.parse import urlsplit

        parts = urlsplit(url)
        kwargs = {"host": parts.hostname, "port": parts.port or 6379, "db": int((parts.path or "/0")[1:] or 0),
                  "password": parts.password, "username": parts.username}
    else:
        raise Refused("set EWALLET_AB_ASSIGNMENT_REDIS_URL (redis://... or feast-online)")
    if kwargs["host"] not in LOOPBACK:
        raise Refused("only a loopback address (port-forward) is accepted")
    return redis.Redis(socket_timeout=5.0, **{k: v for k, v in kwargs.items() if v is not None})


def prefix(experiment: str) -> str:
    if not KEY.fullmatch(experiment):
        raise Refused("experiment must be an experiment key like ab3-ml-fraud.r1")
    return f"ewallet:ab:{experiment}:"


def keys(redis, experiment: str) -> list[bytes]:
    head = prefix(experiment)
    found = [k for k in redis.scan_iter(match=head + "*", count=1000) if k.decode("utf-8", "replace").startswith(head)]
    return sorted(set(found))


def preflight(redis, experiment: str, projected_units: int, bytes_per_unit: int) -> dict:
    server, persistence, memory = redis.info("server"), redis.info("persistence"), redis.info("memory")
    used, maximum = int(memory["used_memory"]), int(memory.get("maxmemory", 0))
    projected = used + projected_units * bytes_per_unit
    existing = len(keys(redis, experiment))
    checks = {
        "standalone": server.get("redis_mode") == "standalone",
        "aof_enabled": int(persistence.get("aof_enabled", 0)) == 1,
        "aof_last_write_ok": persistence.get("aof_last_write_status") == "ok",
        "noeviction": memory.get("maxmemory_policy") == "noeviction",
        "bounded_memory": maximum > 0,
        "projected_below_90_percent": maximum > 0 and projected < 0.9 * maximum,
        "fresh_experiment_prefix": existing == 0,
    }
    return {"passed": all(checks.values()), "checks": checks, "redis_version": server.get("redis_version"),
            "used_memory": used, "maxmemory": maximum, "projected_bytes": projected,
            "projected_units": projected_units, "bytes_per_unit": bytes_per_unit,
            "keys_under_prefix": existing, "dbsize": redis.dbsize()}


def archive(redis, experiment: str, out: Path) -> dict:
    found = keys(redis, experiment)
    records = []
    for key in found:
        kind = redis.type(key).decode()
        value = redis.get(key) if kind == "string" else None
        records.append({"key": key.decode(), "type": kind, "ttl": redis.ttl(key),
                        "value": value.decode("utf-8", "replace") if value is not None else None})
    body = json.dumps({"experiment": experiment, "prefix": prefix(experiment), "keys": records,
                       "archived_at": datetime.now(timezone.utc).isoformat()}, sort_keys=True, indent=1)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(body + "\n", encoding="utf-8")
    digest = hashlib.sha256(out.read_bytes()).hexdigest()
    Path(str(out) + ".sha256").write_text(f"{digest}  {out.name}\n", encoding="utf-8")
    return {"archived": len(records), "file": str(out), "sha256": digest}


def cleanup(redis, experiment: str, archive_file: Path, show_file: Path, not_before: str | None,
            now: datetime | None = None) -> dict:
    show = json.loads(show_file.read_text(encoding="utf-8"))
    if show.get("experiment") != experiment:
        raise Refused("the ab show record is for another experiment")
    if show.get("state") not in TERMINAL:
        raise Refused(f"experiment is {show.get('state')}: only a terminal experiment is cleaned up")
    if show.get("exposure") not in KNOWN_EXPOSURE:
        raise Refused(f"exposure is {show.get('exposure')}: never clean up an unknown exposure")
    if show.get("open_action") or show.get("reconciliation_required"):
        raise Refused("an action is open or reconciliation is required")
    if not_before is not None and (now or datetime.now(timezone.utc)) < datetime.fromisoformat(not_before):
        raise Refused(f"audit retention runs until {not_before}")
    recorded = Path(str(archive_file) + ".sha256").read_text().split()[0]
    if hashlib.sha256(archive_file.read_bytes()).hexdigest() != recorded:
        raise Refused("the archive does not match its sha256")
    archived = json.loads(archive_file.read_text(encoding="utf-8"))
    if archived.get("experiment") != experiment:
        raise Refused("the archive is for another experiment")
    live = keys(redis, experiment)
    if sorted(k.decode() for k in live) != sorted(r["key"] for r in archived["keys"]):
        raise Refused("the live key set changed since the archive: archive again")
    before, head, deleted = redis.dbsize(), prefix(experiment), 0
    for start in range(0, len(live), 500):
        batch = [k for k in live[start:start + 500] if k.decode().startswith(head)]
        deleted += redis.unlink(*batch) if batch else 0
    remaining = len(keys(redis, experiment))
    return {"deleted": deleted, "remaining_under_prefix": remaining, "dbsize_before": before,
            "dbsize_after": redis.dbsize(), "other_keys_untouched": redis.dbsize() == before - deleted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("preflight")
    p.add_argument("--experiment", required=True)
    p.add_argument("--projected-units", type=int, required=True)
    p.add_argument("--bytes-per-unit", type=int, default=DEFAULT_BYTES_PER_UNIT)
    p = sub.add_parser("archive")
    p.add_argument("--experiment", required=True)
    p.add_argument("--out", type=Path, required=True)
    p = sub.add_parser("cleanup")
    p.add_argument("--experiment", required=True)
    p.add_argument("--archive", type=Path, required=True)
    p.add_argument("--show", type=Path, required=True, help="output of: python -m ops.abtest.cli show KEY")
    p.add_argument("--not-before", help="owner audit-retention date (ISO 8601 with offset)")
    args = parser.parse_args(argv)
    try:
        redis = client()
        if args.command == "preflight":
            result = preflight(redis, args.experiment, args.projected_units, args.bytes_per_unit)
        elif args.command == "archive":
            result = archive(redis, args.experiment, args.out)
        else:
            result = cleanup(redis, args.experiment, args.archive, args.show, args.not_before)
    except Refused as error:
        print(json.dumps({"refused": str(error)}), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=1, sort_keys=True))
    return 0 if result.get("passed", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
