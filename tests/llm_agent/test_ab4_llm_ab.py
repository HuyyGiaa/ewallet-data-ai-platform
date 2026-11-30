"""AB-4: LLM inference A/B in the Coordinator — sticky caller-side alias selection and actual-backend attribution.

Runs the real Coordinator A2A path (``message/stream``) against an agentgateway-like mock that answers with a
``model`` and an ``x-ewallet-backend`` route label; the sticky store is the shared ``RedisAssignmentStore`` on
an in-memory Redis. The real gateway, vLLM and Redis are exercised by the AB-4 runbook.
"""

from __future__ import annotations

import asyncio
import json
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient

from ai_platform.inference.ab_assignment import RedisAssignmentStore
from ai_platform.llm_agent import byo_coordinator
from ai_platform.llm_agent.agent_ab import AgentExperiment, AgentExperimentError, ExperimentPlanner
from ai_platform.llm_agent.agent_metrics import llm_ab_outcome
from ai_platform.llm_agent.nl_intake import OpenAIToolPlanner, planner_from_env
from tests.llm_agent.test_n11_a2a_streaming import coordinator_app
from tests.llm_agent.test_n11_nl_intake import KEY, PROMPT, completion

EXPERIMENT = "ab4-llm-fraud.r1"
CONFIG = {
    "experiment_id": EXPERIMENT, "salt": "ab4-salt", "kind": "llm", "sticky": True, "revision": "CANARY_10",
    "variants": [
        {"name": "baseline", "weight": 90, "model": "ewallet-fraud-llm", "temperature": 0, "max_tokens": 384,
         "served_model": "ewallet-fraud-llm-v1", "backend": "primary"},
        {"name": "candidate", "weight": 10, "model": "ewallet-fraud-llm-candidate", "temperature": 0,
         "max_tokens": 384, "served_model": "ewallet-fraud-llm-8b", "backend": "qwen3-8b-l4"},
    ],
}


def config(**changes):
    doc = json.loads(json.dumps(CONFIG))
    weights = changes.pop("weights", None)
    if weights:
        for variant, weight in zip(doc["variants"], weights):
            variant["weight"] = weight
    doc.update(changes)
    return doc


class MemoryRedis:
    def __init__(self):
        self.data, self.broken = {}, False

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


class Gateway:
    """agentgateway-like: the alias picks a route; ``routes`` maps alias -> (served model, route label | None)."""

    def __init__(self, routes=None, status=None):
        self.routes = routes or {"ewallet-fraud-llm": ("ewallet-fraud-llm-v1", "primary"),
                                 "ewallet-fraud-llm-candidate": ("ewallet-fraud-llm-8b", "qwen3-8b-l4")}
        self.status = status or {}
        self.aliases = []

    def handler(self, request):
        alias = json.loads(request.content)["model"]
        self.aliases.append(alias)
        if alias in self.status:          # an int: the gateway itself answered; (code, route): a backend did
            code, route = self.status[alias] if isinstance(self.status[alias], tuple) else (self.status[alias], "")
            return httpx.Response(code, json={"error": "x"}, headers={"x-ewallet-backend": route} if route else {})
        served, label = self.routes[alias]
        headers = {"x-ewallet-backend": label} if label else {}
        return httpx.Response(200, json={**completion(), "model": served}, headers=headers)


def planner(doc, gateway, redis):
    experiment = AgentExperiment.from_json(json.dumps(doc))
    planners = {v.name: OpenAIToolPlanner(model=v.model, temperature=v.temperature, max_tokens=v.max_tokens,
                                          variant=v.name, key_reader=lambda: KEY,
                                          transport=httpx.MockTransport(gateway.handler))
                for v in experiment.variants}
    return ExperimentPlanner(experiment, planners, store=RedisAssignmentStore(redis))


def send(client, context_id, text=PROMPT):
    message_id = str(uuid4())
    payload = {"jsonrpc": "2.0", "id": message_id, "method": "message/stream",
               "params": {"message": {"role": "user", "messageId": message_id, "contextId": context_id,
                                      "parts": [{"kind": "text", "text": text}]}}}
    events = []
    with client.stream("POST", "/", json=payload) as response:
        for line in response.iter_lines():
            if line.startswith("data:"):
                events.append(json.loads(line[5:]))
    return events


class Recorded:
    """Captures what the Coordinator attributes (the real recorders also validate the label sets)."""

    def __init__(self):
        self.requests, self.units = [], []

    def __enter__(self):
        real = byo_coordinator.record_llm_ab
        self._patches = [
            patch.object(byo_coordinator, "record_llm_ab",
                         side_effect=lambda *a, **k: (self.requests.append(k), real(*a, **k))),
            patch.object(byo_coordinator, "record_llm_ab_new_unit", side_effect=lambda e, arm: self.units.append(arm)),
        ]
        for p in self._patches:
            p.start()
        return self

    def __exit__(self, *_):
        for p in self._patches:
            p.stop()


def run(doc, gateway, redis, contexts):
    app, _ = coordinator_app(planner=planner(doc, gateway, redis))
    with Recorded() as recorded, TestClient(app) as client:
        for context_id in contexts:
            send(client, context_id)
    return recorded


class ConfigurationTests(unittest.TestCase):
    def test_an_llm_ab_must_be_sticky_fair_and_identified(self):
        AgentExperiment.from_json(json.dumps(CONFIG))
        bad = {
            "not sticky": config(sticky=False),
            "no revision": config(revision=""),
            "sampling differs": {**config(), "variants": [CONFIG["variants"][0],
                                                          {**CONFIG["variants"][1], "temperature": 0.7}]},
            "same alias": {**config(), "variants": [CONFIG["variants"][0],
                                                    {**CONFIG["variants"][1], "model": "ewallet-fraud-llm"}]},
            "no identity": {**config(), "variants": [CONFIG["variants"][0],
                                                     {**CONFIG["variants"][1], "backend": ""}]},
            "same identity": {**config(), "variants": [CONFIG["variants"][0],
                                                       {**CONFIG["variants"][1], "served_model": "ewallet-fraud-llm-v1",
                                                        "backend": "primary"}]},
            "initialize at 10 %": config(initialize_exposure=True),
        }
        for name, doc in bad.items():
            with self.subTest(name), self.assertRaises(AgentExperimentError):
                AgentExperiment.from_json(json.dumps(doc))

    def test_the_control_alias_must_be_the_global_modelconfig_model(self):
        env = {"EWALLET_NL_INTAKE_ENABLED": "true", "EWALLET_LLM_MODEL": "ewallet-fraud-llm",
               "EWALLET_AB_ASSIGNMENT_REDIS_URL": "redis://127.0.0.1:1/1", "EWALLET_AGENT_AB_CONFIG": json.dumps(CONFIG)}
        with patch.dict(os.environ, env, clear=False):
            self.assertIsInstance(planner_from_env(), ExperimentPlanner)
        wrong = {**env, "EWALLET_LLM_MODEL": "something-else"}
        with patch.dict(os.environ, wrong, clear=False), self.assertRaises(AgentExperimentError):
            planner_from_env()
        no_store = {k: v for k, v in env.items() if k != "EWALLET_AB_ASSIGNMENT_REDIS_URL"}
        with patch.dict(os.environ, {**no_store, "EWALLET_AB_ASSIGNMENT_REDIS_URL": ""}, clear=False), \
                self.assertRaises(AgentExperimentError):
            planner_from_env()

    def test_429_503_and_the_gateway_timeout_stay_apart(self):
        self.assertEqual([llm_ab_outcome("llm_unavailable", 429), llm_ab_outcome("llm_unavailable", 503),
                          llm_ab_outcome("llm_unavailable", 504), llm_ab_outcome("llm_timeout"), llm_ab_outcome(None)],
                         ["rate_limited", "unavailable", "timeout", "timeout", "success"])

    def test_only_the_gateways_own_429_is_rate_limiting(self):
        self.assertEqual(llm_ab_outcome("llm_unavailable", 429, ""), "rate_limited")          # budget exhausted
        self.assertEqual(llm_ab_outcome("llm_unavailable", 429, "qwen3-8b-l4"), "unavailable")  # a backend refused


class StickyConversationTests(unittest.TestCase):
    CONTEXTS = [f"conversation-{i}" for i in range(120)]

    def test_existing_conversations_keep_their_arm_and_new_ones_follow_each_stage(self):
        redis, gateway = MemoryRedis(), Gateway()
        canary = run(config(), gateway, redis, self.CONTEXTS)
        first = {c: r["assigned_arm"] for c, r in zip(self.CONTEXTS, canary.requests)}
        self.assertEqual(len(canary.units), 120)
        self.assertTrue({"control", "candidate"} <= set(first.values()))
        half = run(config(revision="AB_50", weights=(50, 50)), gateway, redis, self.CONTEXTS)
        self.assertEqual([r["assigned_arm"] for r in half.requests], [first[c] for c in self.CONTEXTS])
        self.assertEqual({r["cohort"] for r in half.requests}, {"sticky"})
        self.assertEqual(half.units, [])                                   # nobody re-assigned
        verify = run(config(revision="VERIFY_100", weights=(0, 100)), gateway, redis,
                     self.CONTEXTS + [f"new-{i}" for i in range(20)])
        self.assertEqual([r["assigned_arm"] for r in verify.requests[:120]], [first[c] for c in self.CONTEXTS])
        self.assertEqual({r["assigned_arm"] for r in verify.requests[120:]}, {"candidate"})   # all new → candidate
        rollback = run(config(revision="ROLLBACK", weights=(100, 0)), gateway, redis, self.CONTEXTS)
        self.assertEqual({(r["assigned_arm"], r["served_arm"]) for r in rollback.requests}, {("control", "control")})
        self.assertEqual(gateway.aliases[-120:], ["ewallet-fraud-llm"] * 120)   # rollback is absolute

    def test_concurrent_requests_of_one_conversation_get_one_arm(self):
        redis, gateway = MemoryRedis(), Gateway()
        experiment = planner(config(weights=(50, 50), revision="AB_50"), gateway, redis)

        async def race():
            return await asyncio.gather(*(experiment.assign("same-conversation") for _ in range(30)))
        assignments = asyncio.run(race())
        self.assertEqual(len({a.variant for a in assignments}), 1)
        self.assertEqual(sum(a.created for a in assignments), 1)

    def test_a_store_outage_serves_the_control_with_an_unknown_cohort(self):
        redis, gateway = MemoryRedis(), Gateway()
        redis.broken = True
        out = run(config(weights=(0, 100), revision="VERIFY_100"), gateway, redis, ["a", "b", "c"])
        self.assertEqual({(r["served_arm"], r["cohort"]) for r in out.requests}, {("control", "unknown")})
        self.assertNotIn("ewallet-fraud-llm-candidate", gateway.aliases)


class AttributionTests(unittest.TestCase):
    def outcome(self, gateway, doc=None):
        out = run(doc or config(weights=(0, 100), revision="VERIFY_100"), gateway, MemoryRedis(), ["x"])
        return out.requests[0]

    def test_a_candidate_success_is_counted_only_when_the_candidate_answered(self):
        r = self.outcome(Gateway())
        self.assertEqual((r["assigned_arm"], r["served_arm"], r["fallback"], r["outcome"], r["version_mismatch"]),
                         ("candidate", "candidate", False, "success", False))

    def test_a_gateway_fallback_to_the_cpu_control_is_a_fallback_never_a_candidate_success(self):
        cpu = Gateway(routes={"ewallet-fraud-llm": ("ewallet-fraud-llm-v1", "primary"),
                              "ewallet-fraud-llm-candidate": ("ewallet-fraud-llm-v1", "primary")})
        r = self.outcome(cpu)
        self.assertEqual((r["assigned_arm"], r["served_arm"], r["fallback"]), ("candidate", "control", True))

    def test_missing_or_foreign_backend_identity_is_unknown(self):
        for routes in ({"ewallet-fraud-llm-candidate": ("ewallet-fraud-llm-8b", None)},
                       {"ewallet-fraud-llm-candidate": ("ewallet-fraud-llm-8b", "some-other-route")}):
            with self.subTest(routes):
                r = self.outcome(Gateway(routes={"ewallet-fraud-llm": ("ewallet-fraud-llm-v1", "primary"), **routes}))
                self.assertEqual(r["served_arm"], "unknown")

    def test_the_right_route_with_another_model_is_a_version_mismatch(self):
        r = self.outcome(Gateway(routes={"ewallet-fraud-llm": ("ewallet-fraud-llm-v1", "primary"),
                                         "ewallet-fraud-llm-candidate": ("Qwen3-4B-substitute", "qwen3-8b-l4")}))
        self.assertEqual((r["served_arm"], r["version_mismatch"]), ("candidate", True))

    def test_candidate_errors_are_classified_and_attributed_to_the_attempted_arm(self):
        for status, expected in ((429, "rate_limited"), ((429, "qwen3-8b-l4"), "unavailable"), (503, "unavailable"),
                                 (504, "timeout")):
            with self.subTest(status):
                r = self.outcome(Gateway(status={"ewallet-fraud-llm-candidate": status}))
                self.assertEqual((r["served_arm"], r["outcome"], r["fallback"]), ("candidate", expected, False))

    def test_the_candidate_attempt_is_counted_before_the_call(self):
        redis = MemoryRedis()
        doc = config(weights=(0, 100), revision="VERIFY_100")
        experiment = planner(doc, Gateway(status={"ewallet-fraud-llm-candidate": 503}), redis)
        app, _ = coordinator_app(planner=experiment)
        with TestClient(app) as client:
            send(client, "y")
        self.assertEqual(redis.data[f"ewallet:ab:{EXPERIMENT}:candidate_requests"], 1)   # even though it failed


class RuntimeReadbackTests(unittest.TestCase):
    def test_runtime_reports_routing_identities_prompt_pin_and_unknown_exposure(self):
        env = {"EWALLET_AGENT_AB_CONFIG": json.dumps(CONFIG), "EWALLET_RUNTIME_EXECUTION_ID": "exec-7",
               "EWALLET_AB_ASSIGNMENT_REDIS_URL": "redis://127.0.0.1:1/1"}
        with patch.dict(os.environ, env, clear=False):
            app, _ = coordinator_app(planner=planner(CONFIG, Gateway(), MemoryRedis()))
            with TestClient(app) as client:
                body = client.get("/v1/runtime").json()
                self.assertEqual(client.get("/v1/runtime", params={"experiment": "bad key"}).status_code, 422)
        self.assertEqual((body["execution_id"], body["experiment"], body["revision"]), ("exec-7", EXPERIMENT, "CANARY_10"))
        self.assertEqual(body["arms"]["candidate"]["alias"], "ewallet-fraud-llm-candidate")
        self.assertEqual(body["arms"]["control"]["backend"], "primary")
        self.assertIsNone(body["candidate_requests"])          # unreachable store: unknown, never 0


if __name__ == "__main__":
    unittest.main()
