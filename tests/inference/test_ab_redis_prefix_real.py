"""AB-3 Redis prefix tool on a real Redis (opt-in, EWALLET_TEST_AB_REDIS_URL, empty disposable loopback database).

Seeds Feast-like binary keys and neighbouring experiment prefixes beside one experiment, then checks preflight,
archive and every cleanup refusal, and that a cleanup deletes exactly the experiment's keys (no FLUSHDB).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import uuid

import pytest

from scripts.ab import redis_ab_prefix as tool

URL = os.environ.get("EWALLET_TEST_AB_REDIS_URL", "")
pytestmark = pytest.mark.skipif(not URL.startswith("redis://127.0.0.1:"), reason="needs a loopback test Redis")


@pytest.fixture
def redis(monkeypatch):
    monkeypatch.setenv("EWALLET_AB_ASSIGNMENT_REDIS_URL", URL)
    r = tool.client()
    assert r.dbsize() == 0, "use an empty disposable database"
    yield r
    for k in r.scan_iter(match="*"):   # the test owns every key of this empty database
        r.unlink(k)


@pytest.fixture
def seeded(redis):
    exp = f"test-{uuid.uuid4().hex[:8]}.r1"
    for i in range(50):
        redis.set(f"ewallet:ab:{exp}:unit:{i:032x}", json.dumps(["control", "CANARY_10"]))
    redis.set(f"ewallet:ab:{exp}:candidate_requests", 7)
    redis.set(f"ewallet:ab:{exp}:exposure_epoch", "1")
    neighbours = [f"ewallet:ab:{exp[:-3]}.r10:unit:x", f"ewallet:ab:{exp}x:unit:y", "ewallet:ab:other.r1:unit:z"]
    for key in neighbours:
        redis.set(key, "keep")
    feast = [b"\x0a\x0buser_behavior\x12\x05ab3-u", b"\x00\x01\x02feast-binary-entity", b"fraud_project:user:1"]
    for key in feast:
        redis.hset(key, mapping={b"_ts:user": b"\x01\x02", b"f1": b"\x03"})
    return exp, neighbours, feast


def show(path: Path, exp: str, **changes) -> Path:
    body = {"experiment": exp, "state": "ROLLED_BACK", "exposure": "EXPOSED", "open_action": None,
            "reconciliation_required": False, **changes}
    path.write_text(json.dumps(body))
    return path


def test_archive_then_cleanup_removes_exactly_the_experiment_prefix(redis, seeded, tmp_path):
    exp, neighbours, feast = seeded
    archived = tool.archive(redis, exp, tmp_path / "a.json")
    assert archived["archived"] == 52
    assert all(r["ttl"] == -1 for r in json.loads((tmp_path / "a.json").read_text())["keys"])   # no TTL
    result = tool.cleanup(redis, exp, tmp_path / "a.json", show(tmp_path / "s.json", exp), None)
    assert (result["deleted"], result["remaining_under_prefix"], result["other_keys_untouched"]) == (52, 0, True)
    assert all(redis.get(k) == b"keep" for k in neighbours)                  # r10 / x-suffix / others kept
    assert all(redis.hget(k, b"f1") == b"\x03" for k in feast)               # Feast keys untouched


@pytest.mark.parametrize("changes, message", [
    ({"exposure": "UNKNOWN"}, "unknown exposure"),
    ({"state": "AB_50"}, "terminal"),
    ({"state": "RECONCILE_REQUIRED", "exposure": "EXPOSED"}, "terminal"),
    ({"state": "ROLLBACK_FAILED"}, "terminal"),
    ({"open_action": {"id": "x"}}, "open"),
    ({"reconciliation_required": True}, "reconciliation"),
    ({"experiment": "other.r1"}, "another experiment"),
])
def test_cleanup_refuses_unless_the_experiment_is_finished_and_its_exposure_known(redis, seeded, tmp_path,
                                                                                  changes, message):
    exp, _, _ = seeded
    tool.archive(redis, exp, tmp_path / "a.json")
    with pytest.raises(tool.Refused, match=message):
        tool.cleanup(redis, exp, tmp_path / "a.json", show(tmp_path / "s.json", exp, **changes), None)
    assert len(tool.keys(redis, exp)) == 52


def test_cleanup_refuses_a_stale_or_tampered_archive_and_respects_retention(redis, seeded, tmp_path):
    exp, _, _ = seeded
    tool.archive(redis, exp, tmp_path / "a.json")
    redis.set(f"ewallet:ab:{exp}:unit:{'f' * 32}", "late")                  # a key appeared after the archive
    with pytest.raises(tool.Refused, match="changed since the archive"):
        tool.cleanup(redis, exp, tmp_path / "a.json", show(tmp_path / "s.json", exp), None)
    tool.archive(redis, exp, tmp_path / "a.json")
    (tmp_path / "a.json").write_text((tmp_path / "a.json").read_text().replace("CANARY_10", "AB_50", 1))
    with pytest.raises(tool.Refused, match="sha256"):
        tool.cleanup(redis, exp, tmp_path / "a.json", show(tmp_path / "s.json", exp), None)
    tool.archive(redis, exp, tmp_path / "a.json")
    later = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    with pytest.raises(tool.Refused, match="retention"):
        tool.cleanup(redis, exp, tmp_path / "a.json", show(tmp_path / "s.json", exp), later)
    assert len(tool.keys(redis, exp)) == 53


def test_preflight_checks_standalone_persistence_memory_and_a_fresh_prefix(redis, seeded):
    exp, _, _ = seeded
    redis.config_set("appendonly", "no")
    redis.config_set("maxmemory", "0")
    failed = tool.preflight(redis, exp, 1000, tool.DEFAULT_BYTES_PER_UNIT)
    assert not failed["passed"]
    assert {k for k, ok in failed["checks"].items() if not ok} >= {"aof_enabled", "bounded_memory",
                                                                   "fresh_experiment_prefix"}
    redis.config_set("appendonly", "yes")
    redis.config_set("maxmemory", str(64 * 1024 * 1024))
    redis.config_set("maxmemory-policy", "noeviction")
    import time
    for _ in range(50):                                                     # AOF rewrite finishes
        if int(redis.info("persistence").get("aof_enabled", 0)) and not int(
                redis.info("persistence").get("aof_rewrite_in_progress", 0)):
            break
        time.sleep(0.1)
    fresh = tool.preflight(redis, "fresh-exp.r1", 1000, tool.DEFAULT_BYTES_PER_UNIT)
    assert fresh["passed"], fresh["checks"]
    too_big = tool.preflight(redis, "fresh-exp.r1", 10_000_000, tool.DEFAULT_BYTES_PER_UNIT)
    assert not too_big["checks"]["projected_below_90_percent"]
    redis.config_set("appendonly", "no")
    redis.config_set("maxmemory", "0")


def test_unit_key_memory_is_within_the_preflight_estimate(redis, seeded):
    exp, _, _ = seeded
    sample = next(iter(tool.keys(redis, exp)))
    assert redis.memory_usage(sample) <= tool.DEFAULT_BYTES_PER_UNIT


def test_only_loopback_addresses_and_valid_keys_are_accepted(monkeypatch):
    monkeypatch.setenv("EWALLET_AB_ASSIGNMENT_REDIS_URL", "redis://redis.feature-store.svc.cluster.local:6379/0")
    with pytest.raises(tool.Refused, match="loopback"):
        tool.client()
    monkeypatch.setenv("EWALLET_AB_ASSIGNMENT_REDIS_URL", "feast-online")
    monkeypatch.setenv("EWALLET_REDIS_CONNECTION_STRING", "redis.feature-store.svc.cluster.local:6379,password=x")
    with pytest.raises(tool.Refused, match="loopback"):
        tool.client()
    with pytest.raises(tool.Refused):
        tool.prefix("*")
