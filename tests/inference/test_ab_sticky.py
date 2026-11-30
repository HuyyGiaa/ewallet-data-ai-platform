"""AB-3 sticky assignment, cohorts, durable exposure count and the runtime readback (real KServe client)."""

from __future__ import annotations

import asyncio
import json

import pytest

from ai_platform.inference.ab_router import ABExperimentConfig, ABRouter, AssignmentStoreError, RedisAssignmentStore
from tests.inference.test_ab_router import Backend, Recorder, split, vector


class MemoryRedis:
    """The three Redis calls RedisAssignmentStore makes, in memory."""

    def __init__(self, broken=False):
        self.data, self.broken = {}, broken

    async def set(self, key, value, nx=False):
        if self.broken:
            raise ConnectionError("down")
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    async def get(self, key):
        if self.broken:
            raise ConnectionError("down")
        return self.data.get(key)

    async def incr(self, key):
        if self.broken:
            raise ConnectionError("down")
        self.data[key] = int(self.data.get(key, 0)) + 1
        return self.data[key]


def router(a, b, weights, revision, redis):
    telemetry = Recorder()
    return ABRouter(split(*weights), {"model-a": a.client(), "model-b": b.client()}, telemetry=telemetry,
                    store=RedisAssignmentStore(redis), revision=revision), telemetry


def serve(r, user):
    return asyncio.run(r.predict(vector(), correlation_id="c", routing_key=user)).attribution


USERS = [f"user-{i}" for i in range(400)]


def test_existing_users_keep_their_arm_when_weights_change_and_only_new_users_follow_the_new_split():
    a, b, redis = Backend("1"), Backend("2"), MemoryRedis()
    canary, t1 = router(a, b, (90, 10), "CANARY_10", redis)
    first = {u: serve(canary, u).assigned_arm for u in USERS}
    assert len(t1.new_units) == len(USERS)
    half, t2 = router(a, b, (50, 50), "AB_50", redis)
    again = {u: serve(half, u) for u in USERS}
    assert all(again[u].assigned_arm == first[u] and again[u].cohort == "sticky" for u in USERS)
    assert t2.new_units == []                                  # nobody was assigned a second time
    fresh = [serve(half, f"new-{i}") for i in range(400)]
    assert {x.cohort for x in fresh} == {"new"}
    assert 150 < sum(x.assigned_arm == "model-b" for x in fresh) < 250


def test_verify_100_sends_new_users_to_the_candidate_and_keeps_sticky_control_users():
    a, b, redis = Backend("1"), Backend("2"), MemoryRedis()
    canary, _ = router(a, b, (90, 10), "CANARY_10", redis)
    control_users = [u for u in USERS if serve(canary, u).assigned_arm == "model-a"]
    verify, telemetry = router(a, b, (0, 100), "VERIFY_100", redis)
    assert {serve(verify, u).served_arm for u in control_users} == {"model-a"}
    assert {serve(verify, f"n{i}").served_arm for i in range(50)} == {"model-b"}
    assert set(telemetry.new_units) == {"model-b"}


def test_rollback_overrides_stickiness_and_counts_candidate_requests_durably():
    a, b, redis = Backend("1"), Backend("2"), MemoryRedis()
    store = RedisAssignmentStore(redis)
    asyncio.run(store.initialize_exposure("exp"))               # the experiment's PREPARED start
    half, _ = router(a, b, (50, 50), "AB_50", redis)
    candidates = [u for u in USERS if serve(half, u).served_arm == "model-b"]
    counted = asyncio.run(store.candidate_requests("exp"))
    assert counted == len(candidates) == b.infer_calls
    rollback, _ = router(a, b, (100, 0), "ROLLBACK", redis)
    calls = b.infer_calls
    after = [serve(rollback, u) for u in candidates]
    assert {(x.assigned_arm, x.served_arm, x.fallback) for x in after} == {("model-a", "model-a", False)}
    assert b.infer_calls == calls and asyncio.run(store.candidate_requests("exp")) == counted


def test_a_store_outage_serves_the_control_with_an_unknown_cohort():
    a, b = Backend("1"), Backend("2")
    r, telemetry = router(a, b, (50, 50), "AB_50", MemoryRedis(broken=True))
    results = [serve(r, u) for u in USERS[:20]]
    assert {(x.served_arm, x.cohort) for x in results} == {("model-a", "unknown")}
    assert b.infer_calls == 0 and telemetry.failures[0][1] == "assignment_store_error"
    with pytest.raises(AssignmentStoreError):
        asyncio.run(RedisAssignmentStore(MemoryRedis(broken=True)).candidate_requests("exp"))


def test_sticky_config_needs_a_revision():
    raw = json.loads((__import__("pathlib").Path(__file__).resolve().parents[2]
                      / "configs/experiments/ml-ab/split-90-10.json").read_text())
    with pytest.raises(Exception):
        ABExperimentConfig.from_mapping({**raw, "sticky": True})
    config = ABExperimentConfig.from_mapping({**raw, "sticky": True, "revision": "CANARY_10"})
    assert (config.sticky, config.revision) == (True, "CANARY_10")
    assert ABExperimentConfig.from_mapping(raw).sticky is False   # shipped P8 configs unchanged


def test_runtime_readback_without_a_config_reports_the_single_model(monkeypatch, tmp_path):
    from ai_platform.inference.app import RuntimeView
    from ai_platform.inference.config import InferenceSettings

    settings = InferenceSettings(tmp_path, 1.0, "http://127.0.0.1:1", "fraud-detector", "1", 1.0,
                                 runtime_execution_id="exec-1")
    store = RedisAssignmentStore(MemoryRedis())
    view = RuntimeView(settings, None, None, store)
    body = asyncio.run(view.read("ab3-ml.r1"))
    assert body["execution_id"] == "exec-1" and body["weights"] is None
    assert body["versions"] == {"control": "1"}
    assert body["candidate_requests"] is None                  # no counter: unknown, never "0 requests"
    asyncio.run(store.initialize_exposure("ab3-ml.r1"))
    assert asyncio.run(view.read("ab3-ml.r1"))["candidate_requests"] == 0
    down = asyncio.run(RuntimeView(settings, None, None, RedisAssignmentStore(MemoryRedis(True))).read("ab3-ml.r1"))
    assert down["candidate_requests"] is None                  # unknown, never reported as 0


def test_runtime_endpoint_refuses_a_malformed_experiment_key():
    from ai_platform.inference.app import create_app
    from tests.inference.test_service_and_app import RecordingTelemetry, StubService, asgi_request

    app = create_app(service=StubService(), telemetry=RecordingTelemetry())
    status, _, _ = asyncio.run(asgi_request(app, "GET", "/v1/runtime?experiment=bad%20key", None, {}))
    assert status == 422
    status, _, body = asyncio.run(asgi_request(app, "GET", "/v1/runtime", None, {}))
    assert status == 200 and body["execution_id"] is None


def test_only_a_zero_percent_sticky_config_may_initialize_exposure_history():
    raw = json.loads((__import__("pathlib").Path(__file__).resolve().parents[2]
                      / "configs/experiments/ml-ab/split-90-10.json").read_text())
    sticky = {**raw, "sticky": True, "revision": "CANARY_10"}
    with pytest.raises(Exception):
        ABExperimentConfig.from_mapping({**sticky, "initialize_exposure": True})   # candidate at 10 %
    prepared = {**sticky, "revision": "PREPARED", "initialize_exposure": True,
                "arms": [{**raw["arms"][0], "weight": 100}, {**raw["arms"][1], "weight": 0}]}
    assert ABExperimentConfig.from_mapping(prepared).initialize_exposure is True
    assert ABExperimentConfig.from_mapping(sticky).initialize_exposure is False


def test_a_restart_after_history_loss_does_not_report_zero_requests():
    a, b, redis = Backend("1"), Backend("2"), MemoryRedis()
    store = RedisAssignmentStore(redis)
    asyncio.run(store.initialize_exposure("exp"))
    canary, _ = router(a, b, (50, 50), "AB_50", redis)
    for u in USERS[:40]:
        serve(canary, u)
    assert asyncio.run(store.candidate_requests("exp")) == b.infer_calls > 0
    redis.data.clear()                                          # the whole history is gone
    restarted, _ = router(a, b, (50, 50), "AB_50", redis)
    asyncio.run(restarted.ready())
    assert asyncio.run(store.candidate_requests("exp")) is None
    serve(restarted, "after-loss-user")
    assert asyncio.run(store.candidate_requests("exp")) is None   # an INCR-recreated counter is not trusted


def test_feast_online_mode_reuses_the_feast_connection_string_without_leaking_it():
    from ai_platform.inference.ab_router import redis_kwargs_from_feast
    from ai_platform.inference.config import InferenceSettings
    from ai_platform.inference.errors import ConfigurationError

    assert redis_kwargs_from_feast("redis.feature-store.svc.cluster.local:6379,password=s3cr3t") == {
        "host": "redis.feature-store.svc.cluster.local", "port": 6379, "db": 0, "password": "s3cr3t"}
    assert redis_kwargs_from_feast("h:1,db=0,ssl=true")["ssl"] is True
    for bad in ("nohost", "h:x", "h:1,password", "h:1,socket_timeout=3"):
        with pytest.raises(ConfigurationError):
            redis_kwargs_from_feast(bad)
    settings = InferenceSettings(__import__("pathlib").Path("."), 1.0, "http://127.0.0.1:1", "m", "1", 1.0,
                                 ab_assignment_redis_url="redis://:pw-123@127.0.0.1:6379/0",
                                 feast_redis_connection_string="h:1,password=pw-456")
    assert "pw-123" not in repr(settings) and "pw-456" not in repr(settings)
