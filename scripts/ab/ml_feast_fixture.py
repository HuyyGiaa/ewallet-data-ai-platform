"""AB-3 local stack: materialize the Feast fixture for N users into a disposable Redis (inference interpreter).

Feature values are fixtures (tests/integration): they make the Fraud API serve real requests through Feast and
KServe, and say nothing about model quality. Writes ``feast-env.json`` (the Fraud API Feast environment) and
``entities.jsonl`` (one valid payment per user) into ``--out``. Never flushes Redis: point it at an empty one.

It calls the online operator's ``apply`` and ``materialize`` functions directly, without the operator CLI's
ownership/capacity preflight: that preflight binds the governed production and verification online stores
(``ONLINE_STORE_BINDINGS``) and has no binding for a disposable loopback container. Loopback is enforced here.
"""

from __future__ import annotations

import argparse
import contextlib
from datetime import datetime
import io
import json
import os
from pathlib import Path

from ai_platform.features.feast import online_operator
from tests.integration.test_fraud_api_ab_e2e import _write_bulk_offline, entity


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis", required=True, help="host:port of the disposable AB-3 Redis (database 0)")
    parser.add_argument("--users", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not args.redis.startswith("127.0.0.1:"):
        raise SystemExit("ml_feast_fixture: only a loopback Redis is allowed")
    users = [f"ab3-user-{index}" for index in range(args.users)]
    root = args.out.resolve()
    _write_bulk_offline(root / "offline", users)
    (root / "registry").mkdir(parents=True, exist_ok=True)
    env = {"EWALLET_FEAST_REGISTRY": str(root / "registry/registry.db"),
           "EWALLET_FEAST_OFFLINE_DATA_ROOT": str(root / "offline"),
           "EWALLET_REDIS_CONNECTION_STRING": args.redis,
           "EWALLET_FEAST_REPO_PATH": str(online_operator.ONLINE_REPO)}
    os.environ.update(env)
    with contextlib.redirect_stdout(io.StringIO()):
        store = online_operator.get_online_store()
        online_operator.apply(store)
        online_operator.materialize(store, datetime.fromisoformat("2026-05-31T22:00:00+00:00"),
                                    datetime.fromisoformat("2026-06-01T00:00:00+00:00"))
    (root / "feast-env.json").write_text(json.dumps(env, indent=1) + "\n", encoding="utf-8")
    (root / "entities.jsonl").write_text("".join(json.dumps(entity(u)) + "\n" for u in users), encoding="utf-8")
    print(json.dumps({"users": len(users), "feast_env": str(root / "feast-env.json")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
