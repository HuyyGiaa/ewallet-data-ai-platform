"""AB-5: the agent request-configuration A/B in the Coordinator — one champion model, one varied sampling parameter.

The Global ModelConfig is the only model authority (no variant names a model or route); both arms request the
same alias and differ only in the sampling the request carries; assignments are sticky per ``context_id`` through
the shared store; attribution comes from the sampling the request really carried and from what answered. Runs the
real Coordinator A2A path against an agentgateway-like mock; the real gateway, vLLM and Redis are exercised by the
AB-5 runbook.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import unittest
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from ai_platform.inference.ab_assignment import RedisAssignmentStore
from ai_platform.llm_agent.agent_ab import AgentExperiment, AgentExperimentError, ExperimentPlanner, sampling_version
from ai_platform.llm_agent.agent_metrics import ab_outcome, llm_ab_outcome, record_agent_ab
from ai_platform.llm_agent.nl_intake import IntakeFailure, OpenAIToolPlanner, plan, planner_from_env
from tests.llm_agent.ab5_support import CANDIDATE, CONTROL, MODEL, ROUTE, SERVED, config, variant
from tests.llm_agent.test_ab4_llm_ab import MemoryRedis, Recorded, send
from tests.llm_agent.test_n11_a2a_streaming import coordinator_app
from tests.llm_agent.test_n11_nl_intake import KEY, PROMPT, completion


class Gateway:
    """agentgateway-like: the ModelConfig alias reaches the champion; ``served`` overrides what answers."""

    def __init__(self, served=(SERVED, ROUTE), status=None):
        self.served, self.status, self.requests = served, status, []

    def handler(self, request):
        self.requests.append(json.loads(request.content))
        if self.status:
            return httpx.Response(self.status, json={"error": "x"})
        model, route = self.served
        return httpx.Response(200, json={**completion(), "model": model}, headers={"x-ewallet-backend": route})


def planners(experiment, gateway, model=MODEL):
    """What ``planner_from_env`` builds: the ModelConfig model on both arms, each arm's sampling and version."""
    return {v.name: OpenAIToolPlanner(model=model, temperature=v.temperature, max_tokens=v.max_tokens,
                                      variant=v.name, config_version=v.config_version, key_reader=lambda: KEY,
                                      transport=httpx.MockTransport(gateway.handler))
            for v in experiment.variants}


def sticky(doc, gateway, redis):
    experiment = AgentExperiment.from_json(json.dumps(doc))
    return ExperimentPlanner(experiment, planners(experiment, gateway), store=RedisAssignmentStore(redis))


def run(doc, gateway, redis, contexts, *, instances=1):
    """Send each context once; ``instances`` Coordinators share the store (replicas), round robin."""
    apps = [coordinator_app(planner=sticky(doc, gateway, redis))[0] for _ in range(instances)]
    with Recorded() as recorded:
        clients = [TestClient(app).__enter__() for app in apps]
        try:
            for index, context_id in enumerate(contexts):
                send(clients[index % instances], context_id)
        finally:
            for client in clients:
                client.__exit__(None, None, None)
    return recorded


class ConfigurationTests(unittest.TestCase):
    def test_a_valid_agent_experiment_varies_one_sampling_parameter_on_one_champion(self):
        experiment = AgentExperiment.from_json(json.dumps(config()))
        self.assertEqual([v.model for v in experiment.variants], ["", ""])
        self.assertNotEqual(*[v.config_version for v in experiment.variants])

    def test_invalid_experiments_are_refused(self):
        bad = {
            "a variant names a model (ModelConfig bypass)": {**config(), "variants": [
                {**variant("baseline", 90, CONTROL), "model": MODEL}, variant("candidate", 10, CANDIDATE)]},
            "two parameters differ": config(candidate={"temperature": 0.3, "max_tokens": 256}),
            "nothing differs": config(candidate=CONTROL),
            "wrong config version": {**config(), "variants": [
                variant("baseline", 90, CONTROL), {**variant("candidate", 10, CANDIDATE),
                                                   "config_version": sampling_version(CONTROL)}]},
            "missing config version": {**config(), "variants": [
                variant("baseline", 90, CONTROL), {**variant("candidate", 10, CANDIDATE), "config_version": ""}]},
            "another served model": {**config(), "variants": [
                variant("baseline", 90, CONTROL), {**variant("candidate", 10, CANDIDATE), "served_model": "other"}]},
            "no champion identity": {**config(), "variants": [
                {**variant("baseline", 90, CONTROL), "backend": ""}, {**variant("candidate", 10, CANDIDATE),
                                                                      "backend": ""}]},
            "not sticky": config(sticky=False),
            "no revision": config(revision=""),
            "temperature out of range": config(candidate={"temperature": 3.0, "max_tokens": 384}),
            "wrong order": {**config(), "variants": list(reversed(config()["variants"]))},
            "initialize at 10 %": config(initialize_exposure=True),
        }
        for name, doc in bad.items():
            with self.subTest(name), self.assertRaises(AgentExperimentError):
                AgentExperiment.from_json(json.dumps(doc))
        with self.assertRaises(AgentExperimentError):
            AgentExperiment.from_json("{")

    def test_the_config_version_is_content_addressed(self):
        self.assertEqual(sampling_version({"temperature": 0, "max_tokens": 384}), sampling_version(CONTROL))
        self.assertNotEqual(sampling_version(CONTROL), sampling_version(CANDIDATE))


class ModelConfigAuthorityTests(unittest.TestCase):
    ENV = {"EWALLET_NL_INTAKE_ENABLED": "true", "EWALLET_LLM_MODEL": MODEL,
           "EWALLET_AB_ASSIGNMENT_REDIS_URL": "redis://127.0.0.1:1/1"}

    def test_both_arms_request_the_modelconfig_model_on_the_approved_route(self):
        with patch.dict(os.environ, {**self.ENV, "EWALLET_AGENT_AB_CONFIG": json.dumps(config())}):
            experiment = planner_from_env()
        self.assertIsInstance(experiment, ExperimentPlanner)
        requests = [experiment.planner(name).request_config for name in ("baseline", "candidate")]
        self.assertEqual([r["model"] for r in requests], [MODEL, MODEL])
        self.assertEqual([r["temperature"] for r in requests], [0.0, 0.3])
        urls = {experiment.planner(name)._url for name in ("baseline", "candidate")}
        self.assertEqual(urls, {"http://agentgateway.ewallet-agents.svc.cluster.local:3000/v1/chat/completions"})

    def test_a_different_modelconfig_model_moves_both_arms(self):
        with patch.dict(os.environ, {**self.ENV, "EWALLET_LLM_MODEL": "ewallet-fraud-llm-8b",
                                     "EWALLET_AGENT_AB_CONFIG": json.dumps(config())}):
            experiment = planner_from_env()
        self.assertEqual({experiment.planner(n).request_config["model"] for n in ("baseline", "candidate")},
                         {"ewallet-fraud-llm-8b"})

    def test_an_invalid_config_or_no_store_stops_the_coordinator(self):
        bad = {**config(), "variants": [variant("baseline", 90, CONTROL),
                                        {**variant("candidate", 10, CANDIDATE), "config_version": "sc-000000000000"}]}
        with patch.dict(os.environ, {**self.ENV, "EWALLET_AGENT_AB_CONFIG": json.dumps(bad)}), \
                self.assertRaises(AgentExperimentError):
            planner_from_env()
        with patch.dict(os.environ, {**self.ENV, "EWALLET_AB_ASSIGNMENT_REDIS_URL": "",
                                     "EWALLET_AGENT_AB_CONFIG": json.dumps(config())}), \
                self.assertRaises(AgentExperimentError):
            planner_from_env()

    def test_arms_share_prompt_tools_and_alias_and_differ_only_in_temperature(self):
        gateway = Gateway()
        experiment = sticky(config(weights=(50, 50), revision="AB_50"), gateway, MemoryRedis())
        for name in ("baseline", "candidate"):
            asyncio.run(plan(PROMPT, planner=experiment.planner(name), context_id=name, message_id="m"))
        control, candidate = gateway.requests
        differing = {key for key in control if control[key] != candidate[key]}
        self.assertEqual(differing, {"temperature"})
        self.assertEqual((control["temperature"], candidate["temperature"]), (0.0, 0.3))


class StickyConversationTests(unittest.TestCase):
    CONTEXTS = [f"conversation-{i}" for i in range(120)]

    def test_stages_move_only_new_conversations_and_rollback_is_absolute(self):
        redis, gateway = MemoryRedis(), Gateway()
        canary = run(config(), gateway, redis, self.CONTEXTS)
        first = {c: r["assigned_arm"] for c, r in zip(self.CONTEXTS, canary.requests)}
        self.assertTrue({"control", "candidate"} <= set(first.values()))
        self.assertEqual([r["served_arm"] for r in canary.requests], list(first.values()))   # attributed by sampling
        half = run(config((50, 50), "AB_50"), gateway, redis, self.CONTEXTS)
        self.assertEqual([r["assigned_arm"] for r in half.requests], [first[c] for c in self.CONTEXTS])
        self.assertEqual(({r["cohort"] for r in half.requests}, half.units), ({"sticky"}, []))
        verify = run(config((0, 100), "VERIFY_100"), gateway, redis, self.CONTEXTS + [f"new-{i}" for i in range(20)])
        self.assertEqual([r["assigned_arm"] for r in verify.requests[:120]], [first[c] for c in self.CONTEXTS])
        self.assertEqual({r["assigned_arm"] for r in verify.requests[120:]}, {"candidate"})
        gateway.requests.clear()
        rollback = run(config((100, 0), "ROLLBACK"), gateway, redis, self.CONTEXTS)
        self.assertEqual({(r["assigned_arm"], r["served_arm"]) for r in rollback.requests}, {("control", "control")})
        self.assertEqual({(r["model"], r["temperature"]) for r in gateway.requests}, {(MODEL, 0.0)})  # baseline restored

    def test_replicas_and_restarts_keep_each_conversation_on_one_arm(self):
        redis, gateway = MemoryRedis(), Gateway()
        contexts = self.CONTEXTS[:40]
        first = run(config((50, 50), "AB_50"), gateway, redis, contexts, instances=3)
        again = run(config((50, 50), "AB_50"), gateway, redis, contexts, instances=2)    # restarted replicas
        self.assertEqual([r["assigned_arm"] for r in first.requests], [r["assigned_arm"] for r in again.requests])
        self.assertEqual((len(first.units), again.units), (40, []))

    def test_concurrent_and_repeated_messages_of_one_conversation_get_one_arm(self):
        experiment = sticky(config((50, 50), "AB_50"), Gateway(), MemoryRedis())

        async def race():
            return await asyncio.gather(*(experiment.assign("same-conversation") for _ in range(30)))
        assignments = asyncio.run(race()) + asyncio.run(race())
        self.assertEqual(len({a.variant for a in assignments}), 1)
        self.assertEqual(sum(a.created for a in assignments), 1)

    def test_a_missing_context_or_a_store_outage_serves_the_baseline_unknown(self):
        redis, gateway = MemoryRedis(), Gateway()
        experiment = sticky(config((0, 100), "VERIFY_100"), gateway, redis)
        self.assertEqual((asyncio.run(experiment.assign("")).variant, asyncio.run(experiment.assign("")).cohort),
                         ("baseline", "unknown"))
        redis.broken = True
        out = run(config((0, 100), "VERIFY_100"), gateway, redis, ["a", "b"])
        self.assertEqual({(r["served_arm"], r["cohort"]) for r in out.requests}, {("control", "unknown")})
        self.assertEqual({r["temperature"] for r in gateway.requests}, {0.0})


class AttributionTests(unittest.TestCase):
    def outcome(self, gateway, doc=None):
        return run(doc or config((0, 100), "VERIFY_100"), gateway, MemoryRedis(), ["x"]).requests[0]

    def test_the_candidate_is_attributed_from_the_sampling_its_request_carried(self):
        r = self.outcome(Gateway())
        self.assertEqual((r["assigned_arm"], r["served_arm"], r["fallback"], r["version_mismatch"]),
                         ("candidate", "candidate", False, False))

    def test_an_answer_from_another_model_or_route_is_a_version_mismatch(self):
        for served in (("ewallet-fraud-llm-8b", ROUTE), (SERVED, "qwen3-8b-l4")):
            with self.subTest(served):
                self.assertTrue(self.outcome(Gateway(served=served))["version_mismatch"])

    def test_a_sampling_of_no_arm_or_no_route_label_is_unknown(self):
        experiment = sticky(config(), Gateway(), MemoryRedis())
        self.assertEqual(experiment.attribute("candidate", SERVED, ROUTE, {"temperature": 0.7, "max_tokens": 384})
                         .served_arm, "unknown")
        self.assertEqual(experiment.attribute("candidate", SERVED, "", CANDIDATE).served_arm, "unknown")
        wrong = experiment.attribute("candidate", SERVED, ROUTE, CONTROL)      # the request carried the control's
        self.assertEqual((wrong.served_arm, wrong.fallback), ("control", True))

    def test_errors_are_attributed_to_the_attempted_arm(self):
        r = self.outcome(Gateway(status=503))
        self.assertEqual((r["served_arm"], r["outcome"]), ("candidate", "unavailable"))

    def test_audit_and_runtime_show_the_applied_configuration(self):
        env = {"EWALLET_AGENT_AB_CONFIG": json.dumps(config()), "EWALLET_RUNTIME_EXECUTION_ID": "exec-5",
               "EWALLET_AB_ASSIGNMENT_REDIS_URL": "redis://127.0.0.1:1/1"}
        doc = config((0, 100), "VERIFY_100")
        with patch.dict(os.environ, env), self.assertLogs("ewallet.agent.audit", logging.INFO) as logs:
            app, _ = coordinator_app(planner=sticky(doc, Gateway(), MemoryRedis()))
            with TestClient(app) as client:
                send(client, "audited")
                body = client.get("/v1/runtime").json()
        selected = next(line for line in logs.output if "coordinator.llm_tool_selected" in line)
        self.assertIn(f"ab_config_version={sampling_version(CANDIDATE)}", selected)
        self.assertIn("request_temperature=0.3", selected)
        arm = body["arms"]["candidate"]
        self.assertEqual((body["kind"], arm["alias"], arm["temperature"], arm["config_version"]),
                         ("agent", MODEL, 0.3, sampling_version(CANDIDATE)))
        self.assertEqual(arm["tool_contract_sha256"], body["arms"]["control"]["tool_contract_sha256"])


class GroundingTests(unittest.TestCase):
    def test_grounding_still_rejects_invented_arguments_on_the_candidate(self):
        arguments = json.loads(completion()["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"])
        invented = completion({**arguments, "user_id": "00000000-0000-4000-8000-000000000000"})

        def handler(request):
            return httpx.Response(200, json={**invented, "model": SERVED}, headers={"x-ewallet-backend": ROUTE})
        experiment = AgentExperiment.from_json(json.dumps(config()))
        candidate = OpenAIToolPlanner(model=MODEL, temperature=0.3, variant="candidate", key_reader=lambda: KEY,
                                      transport=httpx.MockTransport(handler))
        with self.assertRaises(IntakeFailure) as caught:
            asyncio.run(plan(PROMPT, planner=candidate, context_id="c", message_id="m"))
        self.assertEqual((caught.exception.code, experiment.kind), ("ungrounded_argument", "agent"))


class MetricTests(unittest.TestCase):
    def test_every_failure_maps_to_a_bounded_outcome(self):
        self.assertEqual("selected", ab_outcome(None))
        self.assertEqual("no_tool", ab_outcome("unsupported_request"))
        self.assertEqual("invalid_tool", ab_outcome("unauthorized_tool"))
        self.assertEqual("invalid_arguments", ab_outcome("ungrounded_argument"))
        self.assertEqual("llm_error", ab_outcome("llm_timeout"))

    def test_a_tool_selection_failure_is_never_a_serving_error(self):
        self.assertEqual(llm_ab_outcome("incomplete_tool_selection"), "invalid_tool")   # not error_rate
        self.assertEqual(llm_ab_outcome("ungrounded_argument"), "invalid_arguments")

    def test_unknown_variant_is_refused(self):
        with self.assertRaises(ValueError):
            record_agent_ab("other", "selected", latency_seconds=0.1)


if __name__ == "__main__":
    unittest.main()
