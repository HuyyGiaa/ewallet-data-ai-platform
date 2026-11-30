"""AB-3 sticky assignment on a real Redis (opt-in): atomicity, concurrency, restarts, namespace, outage.

Needs EWALLET_TEST_AB_REDIS_URL pointing at an **empty, disposable, loopback** Redis database, e.g.::

    docker run -d --rm --name ewallet-ab3-redis-test --label ewallet.io/ab3=disposable \\
      -p 127.0.0.1:16399:6379 redis:7.4.2-alpine redis-server --save "" --appendonly no
    EWALLET_TEST_AB_REDIS_URL=redis://127.0.0.1:16399/1 pytest tests/inference/test_ab_redis_real.py

The test refuses a non-loopback URL or a database that holds keys outside ``ewallet:ab:test-*``, and deletes
only the keys of its own experiment prefixes (never FLUSHDB).
"""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from ai_platform.inference.ab_router import ABRouter, AssignmentStoreError, RedisAssignmentStore
from tests.inference.test_ab_router import Backend, Recorder, vector
from ai_platform.inference.ab_assignment import TrafficSplit, WeightedArm

URL = os.environ.get("EWALLET_TEST_AB_REDIS_URL", "")
pytestmark = pytest.mark.skipif(not URL.startswith("redis://127.0.0.1:"), reason="needs a loopback test Redis")


def client():
    import redis.asyncio

    return redis.asyncio.Redis.from_url(URL)


async def _own_keys_only(prefix: str) -> None:
    redis = client()
    try:
        foreign = [k async for k in redis.scan_iter(match="*") if not k.decode().startswith("ewallet:ab:test-")]
        assert not foreign, "the test Redis holds foreign keys: use an empty disposable database"
    finally:
        await redis.aclose()


async def _cleanup(prefix: str) -> None:
    redis = client()
    try:
        keys = [k async for k in redis.scan_iter(match=f"ewallet:ab:{prefix}:*")]
        if keys:
            await redis.delete(*keys)
    finally:
        await redis.aclose()


@pytest.fixture
def experiment():
    name = f"test-{uuid.uuid4().hex[:10]}.r1"
    asyncio.run(_own_keys_only(name))
    yield name
    asyncio.run(_cleanup(name))


def split(name, weights):
    return TrafficSplit(name, "salt", (WeightedArm("control", weights[0]), WeightedArm("candidate", weights[1])))


def test_concurrent_first_assignments_with_different_plans_store_one_arm(experiment):
    async def race():
        stores = [RedisAssignmentStore(client()) for _ in range(8)]   # 8 connections, like 8 replicas
        results = await asyncio.gather(*(
            stores[i % 8].first_assignment(experiment, f"user-{u}", "candidate" if i % 2 else "control", "AB_50")
            for u in range(50) for i in range(8)))
        for store in stores:
            await store._redis.aclose()
        return results
    results = asyncio.run(race())
    by_user: dict[int, set] = {}
    created: dict[int, int] = {}
    for index, (arm, revision, new) in enumerate(results):
        user = index // 8
        by_user.setdefault(user, set()).add(arm)
        created[user] = created.get(user, 0) + int(new)
    assert all(len(arms) == 1 for arms in by_user.values())    # one arm per user, whatever each caller planned
    assert set(created.values()) == {1}                        # exactly one caller created each assignment


def test_two_replicas_on_different_weights_serving_the_same_user_concurrently_agree(experiment):
    async def race():
        a, b = Backend("1"), Backend("2")
        old = ABRouter(split(experiment, (90, 10)), {"control": a.client(), "candidate": b.client()},
                       telemetry=Recorder(), store=RedisAssignmentStore(client()), revision="CANARY_10")
        new = ABRouter(split(experiment, (50, 50)), {"control": a.client(), "candidate": b.client()},
                       telemetry=Recorder(), store=RedisAssignmentStore(client()), revision="AB_50")
        out = []
        for i in range(200):   # each user hits both replicas at the same time; users one after another
            out += await asyncio.gather(*(r.predict(vector(), correlation_id="c", routing_key=f"u{i}")
                                          for r in (old, new)))
        return out
    out = asyncio.run(race())
    pairs = [(out[i].attribution.assigned_arm, out[i + 1].attribution.assigned_arm) for i in range(0, len(out), 2)]
    assert all(x == y for x, y in pairs)


def test_assignments_survive_a_new_process_and_weight_changes_and_rollback_keeps_them(experiment):
    a, b = Backend("1"), Backend("2")

    async def serve(weights, revision, users):
        router = ABRouter(split(experiment, weights), {"control": a.client(), "candidate": b.client()},
                          telemetry=Recorder(), store=RedisAssignmentStore(client()), revision=revision,
                          initialize_exposure=revision == "PREPARED")
        await router.ready()
        return {u: (await router.predict(vector(), correlation_id="c", routing_key=u)).attribution for u in users}

    users = [f"user-{i}" for i in range(300)]
    asyncio.run(serve((100, 0), "PREPARED", []))                      # a new experiment creates its history
    canary = asyncio.run(serve((90, 10), "CANARY_10", users))          # every call: a fresh client ("restart")
    half = asyncio.run(serve((50, 50), "AB_50", users))
    verify = asyncio.run(serve((0, 100), "VERIFY_100", users))
    for u in users:
        assert canary[u].assigned_arm == half[u].assigned_arm == verify[u].assigned_arm
        assert half[u].cohort == verify[u].cohort == "sticky"
    rollback = asyncio.run(serve((100, 0), "ROLLBACK", users))
    assert {x.served_arm for x in rollback.values()} == {"control"}
    async def inspect():
        redis = client()
        try:
            keys = [k.decode() async for k in redis.scan_iter(match=f"ewallet:ab:{experiment}:*")]
            ttls = {await redis.ttl(k) for k in keys}
            return keys, ttls, await RedisAssignmentStore(redis).candidate_requests(experiment)
        finally:
            await redis.aclose()
    keys, ttls, counted = asyncio.run(inspect())
    assert len([k for k in keys if ":unit:" in k]) == 300           # history kept after rollback (audit)
    assert all(k.startswith(f"ewallet:ab:{experiment}:") for k in keys)  # one namespace per experiment key
    assert ttls == {-1}                                              # no TTL, by design (documented)
    assert counted == b.infer_calls                                  # attempts counted durably, never fewer


def test_a_lost_counter_reads_back_unknown_not_zero(experiment):
    async def run():
        redis = client()
        store = RedisAssignmentStore(redis)
        try:
            before = await store.candidate_requests(experiment)
            await store.initialize_exposure(experiment)
            await store.count_candidate_request(experiment)
            await store.initialize_exposure(experiment)              # never resets an existing counter
            kept = await store.candidate_requests(experiment)
            await redis.delete(f"ewallet:ab:{experiment}:candidate_requests")   # simulated history loss
            return before, kept, await store.candidate_requests(experiment)
        finally:
            await redis.aclose()
    assert asyncio.run(run()) == (None, 1, None)


def test_an_unreachable_redis_never_exposes_the_candidate():
    import redis.asyncio

    a, b = Backend("1"), Backend("2")
    dead = RedisAssignmentStore(redis.asyncio.Redis.from_url("redis://127.0.0.1:9/1", socket_timeout=0.5))
    telemetry = Recorder()
    router = ABRouter(split("test-dead.r1", (0, 100)), {"control": a.client(), "candidate": b.client()},
                      telemetry=telemetry, store=dead, revision="VERIFY_100")
    results = [asyncio.run(router.predict(vector(), correlation_id="c", routing_key=f"u{i}")).attribution
               for i in range(10)]
    assert {(x.served_arm, x.cohort) for x in results} == {("control", "unknown")}
    assert b.infer_calls == 0
    assert asyncio.run(router.ready()) is True                       # control serves; the outage is counted
    assert ("control", "assignment_store_error") in telemetry.failures
    with pytest.raises(AssignmentStoreError):
        asyncio.run(dead.candidate_requests("test-dead.r1"))


def test_exposure_history_lost_after_candidate_traffic_reads_back_unknown_after_a_restart(experiment):
    """Candidate served real requests, Redis lost the history, the Fraud API restarted: never "0 requests"."""
    from ai_platform.inference.app import RuntimeView
    from ai_platform.inference.config import InferenceSettings
    from pathlib import Path

    a, b = Backend("1"), Backend("2")
    settings = InferenceSettings(Path("."), 1.0, "http://127.0.0.1:1", "fraud-detector", "1", 1.0,
                                 runtime_execution_id="exec-canary")

    def router(weights, revision, **flags):
        return ABRouter(split(experiment, weights), {"control": a.client(), "candidate": b.client()},
                        telemetry=Recorder(), store=RedisAssignmentStore(client()), revision=revision, **flags)

    async def scenario():
        prepared = router((100, 0), "PREPARED", initialize_exposure=True)      # new experiment: counter created
        await prepared.ready()
        canary = router((90, 10), "CANARY_10")
        await canary.ready()
        for i in range(200):
            await canary.predict(vector(), correlation_id="c", routing_key=f"u{i}")
        view = RuntimeView(settings, None, None, RedisAssignmentStore(client()))
        before = ((await view.read(experiment))["candidate_requests"], b.infer_calls)
        redis = client()                                                      # history loss (this prefix only)
        keys = [k async for k in redis.scan_iter(match=f"ewallet:ab:{experiment}:*")]
        await redis.delete(*keys)
        await redis.aclose()
        restarted = router((90, 10), "CANARY_10")                             # Fraud API restart, same stage
        await restarted.ready()                                               # startup/ready initialization path
        after_restart = (await view.read(experiment))["candidate_requests"]
        for i in range(200, 260):                                             # traffic continues after the loss
            await restarted.predict(vector(), correlation_id="c", routing_key=f"u{i}")
        after_traffic = (await view.read(experiment))["candidate_requests"]
        return before, after_restart, after_traffic

    before, after_restart, after_traffic = asyncio.run(scenario())
    assert before[0] == before[1] and before[0] > 0   # every candidate attempt was counted
    assert after_restart is None            # unknown: never re-created as 0 by a restart
    assert after_traffic is None            # a counter re-created by INCR after the loss is not trusted either


CONTAINER = os.environ.get("EWALLET_TEST_AB_REDIS_CONTAINER", "")


@pytest.mark.skipif(not CONTAINER.startswith("ewallet-ab3-"), reason="needs the disposable test container name")
def test_a_real_redis_restart_mid_experiment_falls_back_safely_then_recovers_without_trusting_lost_history(experiment):
    import subprocess

    a, b = Backend("1"), Backend("2")

    async def scenario():
        store = RedisAssignmentStore(client())      # one long-lived client on one loop, like a Fraud API pod

        def router(weights, revision, **flags):
            return ABRouter(split(experiment, weights), {"control": a.client(), "candidate": b.client()},
                            telemetry=Recorder(), store=store, revision=revision, **flags)

        async def run(r, users):
            return [(await r.predict(vector(), correlation_id="c", routing_key=u)).attribution for u in users]

        await router((100, 0), "PREPARED", initialize_exposure=True).ready()
        half = router((50, 50), "AB_50")
        before = await run(half, [f"u{i}" for i in range(100)])
        exposed = await store.candidate_requests(experiment)
        subprocess.run(["docker", "stop", "-t", "1", CONTAINER], check=True, capture_output=True)
        during = await run(half, [f"u{i}" for i in range(100)])
        calls = b.infer_calls
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
        for _ in range(100):
            try:
                if await store._redis.ping():
                    break
            except Exception:
                await asyncio.sleep(0.2)
        after = await run(half, [f"v{i}" for i in range(50)])
        lost = await store.candidate_requests(experiment)
        await store._redis.aclose()
        return before, exposed, during, calls, after, lost

    before, exposed, during, calls, after, lost = asyncio.run(scenario())
    assert exposed and exposed > 0 and len({x.assigned_arm for x in before}) == 2
    assert {(x.served_arm, x.cohort) for x in during} == {("control", "unknown")}   # outage: control only
    assert b.infer_calls > calls                                                  # reconnected: candidate again
    assert {x.cohort for x in after} == {"new"}
    assert lost is None                     # the restart (no AOF here) lost the epoch: unknown, never 0
