"""AB-4: LLM inference adapters of the AB-2 controller (queries, planner, offline artifact, executor config)."""

from __future__ import annotations

import argparse
import ipaddress
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

from ops.abtest.controller import EvidenceUnavailable
from ops.abtest.executor import ClaimedAction
from ops.abtest.local_runtime import ServingHealth, verify_serving
from ops.abtest.ml_local import LocalFraudRuntime
from ops.abtest.evaluate import OfflineArtifact, evaluate_offline
from ops.abtest.llm import LLM_QUERIES, LlmPlanner, Routing, offline_artifact, runtime_document
from ops.abtest.llm_local import (ADDRESSES, CHART, DYNAMIC_RANGE, SIM, SUBNET, LocalError, Stack, budget_remaining,
                                  build_arms, experiment_config, local_gateway_config, token_budget)
from ops.abtest.ml_local import sha256_file
from ops.abtest.state import ActionKind, ApprovalMode, State
from tests.abtest.test_state_policy import definition

PROMPT = {"source": "langfuse", "version": "fraud-coordinator-intake/v2", "sha256": "c" * 64, "langfuse_version": "1"}
ROUTING = {"control": Routing("ewallet-fraud-llm", "primary"),
           "candidate": Routing("ewallet-fraud-llm-candidate", "qwen3-8b-l4")}


class Exp:
    def __init__(self) -> None:
        self.definition = definition("llm")
        self.key = self.definition.key
        self.baseline_snapshot = {"experiment": None, "model": "ewallet-fraud-llm", "prompt": PROMPT}


def record(case: str, variant: str, served: str, *, success: bool = True, category: str = "business") -> dict:
    return {"id": case, "category": category, "variant": variant, "served_model": served, "backend": "x",
            "task_success": success, "correct_tool": success, "tool_calls": 1 if category == "business" else 0,
            "outcome": "selected" if success else "invalid_arguments", "latency_seconds": 1.0,
            "completion_tokens": 10}


class QueryContractTests(unittest.TestCase):
    def test_counts_are_window_bounded_scoped_to_the_collector_job_and_have_timestamp_companions(self):
        for spec in (LLM_QUERIES.new_units, LLM_QUERIES.served, LLM_QUERIES.version_mismatches):
            self.assertIn("[$range]", spec.value)
            self.assertIn('job="otel-collector"', spec.value)
            self.assertIn("timestamp(", spec.observed)
            self.assertIn("offset $range", spec.value)    # a series born in the window (new instance) still counts
        self.assertIn("offset $range", LLM_QUERIES.metrics["latency_p95_s"].value)   # histograms: no zero-init
        self.assertIn("served_arm", LLM_QUERIES.served.value)    # what answered, never the plan
        for name, spec in LLM_QUERIES.metrics.items():
            self.assertIn("timestamp(", spec.observed, name)


class PlannerTests(unittest.TestCase):
    def planner(self, live=None):
        return LlmPlanner(lambda _: live, ROUTING, {"temperature": 0.0, "max_tokens": 384})

    def test_targets_keep_the_baseline_prompt_the_policy_served_names_and_one_sampling_policy(self):
        exp = Exp()
        target = self.planner().target_runtime(exp, State.CANARY_10)
        self.assertEqual(target["prompt"], PROMPT)
        self.assertEqual({arm: a["weight"] for arm, a in target["arms"].items()}, {"control": 90, "candidate": 10})
        self.assertEqual(target["arms"]["candidate"]["served_model"], exp.definition.candidate.fields["served_name"])
        self.assertEqual({(a["temperature"], a["max_tokens"]) for a in target["arms"].values()}, {(0.0, 384)})
        with self.assertRaises(EvidenceUnavailable):
            self.planner().target_runtime(exp, State.PROMOTED_AND_VERIFIED)   # never planned by the controller
        self.assertIsNone(self.planner(None).current_revision(exp))             # unreadable: no precondition

    def test_the_executor_config_realises_the_target_and_initialises_exposure_only_at_prepared(self):
        exp = Exp()
        for stage, initialise in ((State.PREPARED, True), (State.AB_50, False)):
            config = experiment_config(self.planner().target_runtime(exp, stage))
            self.assertEqual((config["kind"], config["sticky"], config["initialize_exposure"]), ("llm", True, initialise))
            self.assertEqual([v["model"] for v in config["variants"]], ["ewallet-fraud-llm", "ewallet-fraud-llm-candidate"])

    def test_the_runtime_document_ignores_stamp_and_counters(self):
        view = {"experiment": "e.r1", "revision": "AB_50", "salt": "s", "arms": {}, "model": None, "prompt": PROMPT,
                "execution_id": "x", "candidate_requests": 3, "config_sha256": "f" * 64}
        self.assertEqual(runtime_document(view), runtime_document({**view, "execution_id": "y", "candidate_requests": 9}))


class OfflineArtifactTests(unittest.TestCase):
    def artifact(self, candidate_served: str):
        exp = Exp()
        control = exp.definition.control.fields["served_name"]
        records = [record(f"c{i}", "baseline", control, success=i % 3 > 0) for i in range(20)] + \
                  [record(f"c{i}", "candidate", candidate_served) for i in range(20)] + \
                  [record("o1", "baseline", control, category="off_topic"),
                   record("o1", "candidate", candidate_served, category="off_topic")]
        doc = offline_artifact(exp, records, suite_sha256="a" * 64, suite_cases=21, provenance={})
        art = OfflineArtifact("labelled_eval", "file:///x", "e" * 64, "e" * 64, True, doc["rows"],
                              doc["arm_identity_sha256"], None, doc["metrics"])
        return exp, doc, evaluate_offline(exp.definition, {"labelled_eval": art}, verified_at=0, now=120)

    def test_metrics_cover_quality_safety_latency_and_tokens(self):
        _, doc, _ = self.artifact(Exp().definition.candidate.fields["served_name"])
        self.assertEqual(set(doc["metrics"]), {"task_success_rate", "correct_tool_rate", "invalid_arguments_rate",
                                               "off_topic_tool_calls", "llm_error_rate", "latency_p95_s",
                                               "completion_tokens_mean"})
        self.assertEqual(doc["arms"]["candidate"]["cases"], 21)

    def test_an_evaluation_with_gateway_failures_is_refused_never_scored_as_quality(self):
        exp = Exp()
        control = exp.definition.control.fields["served_name"]
        rate_limited = {**record("c0", "baseline", ""), "outcome": "llm_error", "task_success": False}
        records = [rate_limited] + [record(f"c{i}", "baseline", control) for i in range(1, 20)] + \
                  [record(f"c{i}", "candidate", exp.definition.candidate.fields["served_name"]) for i in range(20)]
        with self.assertRaisesRegex(ValueError, "OFFLINE_INFRA_ERRORS"):
            offline_artifact(exp, records, suite_sha256="a" * 64, suite_cases=20, provenance={})

    def test_a_candidate_answered_by_another_model_fails_the_identity_check(self):
        _, doc, result = self.artifact("ab4-protocol-sim")
        self.assertEqual(result.decision.value, "FAIL")
        self.assertIn("ARM_IDENTITY_MISMATCH", {r.code for r in result.reasons})


class GatewayConfigTests(unittest.TestCase):
    def test_the_local_container_keeps_the_service_contract_of_an_authenticated_port_3000(self):
        rendered = "gateways:\n  default:\n    port: 4000\nroutes:\n  - backends:\n      - host: 127.0.0.1:3000\nllm:\n  port: 3000\n"
        local = local_gateway_config(rendered)
        self.assertIn("port: 3000", local.split("routes")[0])          # the authenticated entry
        self.assertIn("host: 127.0.0.1:3001", local)
        with self.assertRaises(Exception):
            local_gateway_config("gateways: {}\n")                          # layout changed: refuse, never guess

    def test_a_restarted_backend_keeps_its_address(self):
        # a container started while a backend is stopped must not take its address (the gateway keeps the
        # address it resolved; observed live in the D2 drill): fixed, distinct, outside the dynamic range
        subnet, dynamic = ipaddress.ip_network(SUBNET), ipaddress.ip_network(DYNAMIC_RANGE)
        fixed = [ipaddress.ip_address(a) for a in ADDRESSES.values()]
        self.assertEqual(len(set(fixed)), len(fixed))
        self.assertTrue(all(a in subnet and a not in dynamic for a in fixed))
        self.assertTrue({"vllm-primary", "candidate-sim", "agentgateway", "coordinator"} <= set(ADDRESSES))


class ArmIdentityTests(unittest.TestCase):
    def arms(self, overlay: str, **candidate: str) -> dict:
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch) / "arms.json"
            build_arms(argparse.Namespace(overlay=CHART / "c7" / overlay, out=out, **{
                f"candidate_{k}": candidate.get(k) for k in ("repo", "revision", "image")}))
            return json.loads(out.read_text())

    def test_the_simulator_is_identified_by_its_own_hash_and_a_real_candidate_only_explicitly(self):
        arms = self.arms("llm-ab4-local-sim.yaml")
        self.assertEqual(arms["control"]["served_name"], "ewallet-fraud-llm-v1")      # the chart's ModelConfig backend
        self.assertEqual(arms["candidate"]["model_revision"], sha256_file(SIM))
        self.assertNotIn("Qwen", arms["candidate"]["model_repo"])                     # never named as a real model
        with self.assertRaises(LocalError):
            self.arms("llm-ab4-qwen3-8b-l4.yaml")                                      # no guessed revision or image
        real = self.arms("llm-ab4-qwen3-8b-l4.yaml", repo="Qwen/Qwen3-8B", revision="r", image="i@sha256:" + "0" * 64)
        self.assertEqual((real["candidate"]["accelerator"], real["candidate"]["served_name"]),
                         ("nvidia-l4", "ewallet-fraud-llm-8b"))


def claimed(kind: ActionKind, target: dict, stamp: str = "x-1") -> ClaimedAction:
    return ClaimedAction("a", stamp, "e.r1", kind, State.CANARY_10, State.ROLLED_BACK, target, {}, "owner",
                         ApprovalMode.LOCAL_SIMULATION, "ref", "executor", 0.0)


class ServingVerificationTests(unittest.TestCase):
    """D2: routing back to the control is not recovery; the control must serve, end to end."""

    BASE = {"experiment": None, "model": "ewallet-fraud-llm"}

    def verify(self, health, *, kind=ActionKind.ROLLBACK, runtime=None, conclusive=True, stamp="x-1"):
        calls = []
        readback = {"conclusive": conclusive, "execution_id": stamp, "runtime": runtime or self.BASE}
        out = verify_serving(readback, claimed(kind, self.BASE), lambda: calls.append(1) or health)
        return out, calls

    def test_route_restored_and_control_healthy_is_conclusive(self):
        out, _ = self.verify(ServingHealth(True, "", {"status": 200}))
        self.assertEqual((out["conclusive"], out["routing_verified"]), (True, True))

    def test_route_restored_but_control_unhealthy_is_inconclusive_and_keeps_the_routing(self):
        for problem in ("rate_limited", "timeout", "identity_mismatch", "telemetry_unavailable"):
            out, _ = self.verify(ServingHealth(False, problem))
            self.assertEqual((out["conclusive"], out["routing_verified"], out["control_serving"]["problem"]),
                             (False, True, problem))
            self.assertEqual(out["runtime"], self.BASE)

    def test_no_probe_when_routing_did_not_reach_the_target_or_is_unreadable_or_not_a_restore(self):
        for case in ({"runtime": {"experiment": "e.r1"}}, {"conclusive": False}, {"stamp": "someone-else"},
                     {"kind": ActionKind.SET_WEIGHTS}):
            out, calls = self.verify(ServingHealth(False, "rate_limited"), **case)
            self.assertEqual(calls, [], case)                     # routing alone decides, exactly as before
            self.assertNotIn("routing_verified", out)

    def test_the_ml_probe_needs_a_real_prediction_from_the_target_version(self):
        action = claimed(ActionKind.ROLLBACK, {"champion": {"mlflow_version": "1"}})
        self.assertEqual(LocalFraudRuntime._control_serving(action, "1").healthy, True)
        self.assertEqual(LocalFraudRuntime._control_serving(action, "2").problem, "identity_mismatch")
        self.assertEqual(LocalFraudRuntime._control_serving(action, None).problem, "unavailable")

    def test_the_llm_probe_classifies_gateway_outcomes_and_telemetry(self):
        with tempfile.TemporaryDirectory() as scratch:
            stack = Stack(Path(scratch))
            stack.conf = {"chart": {"control_model": "ewallet-fraud-llm"}}
            fresh = {"data": {"result": [{"value": [0, str(time.time() - 5)]}]}}
            cases = [((200, "ewallet-fraud-llm-v1", "primary"), fresh, ""),
                     ((429, "", ""), fresh, "rate_limited"), ((503, "", ""), fresh, "unavailable"),
                     ((0, "", ""), fresh, "timeout"), ((504, "", "primary"), fresh, "timeout"),
                     ((200, "ab4-protocol-sim", "primary"), fresh, "identity_mismatch"),
                     ((200, "ewallet-fraud-llm-v1", "primary"), {"data": {"result": []}}, "telemetry_unavailable")]
            for reply, telemetry, problem in cases:
                with self.subTest(reply=reply, problem=problem), \
                        mock.patch("ops.abtest.llm_local.gateway_call", return_value=reply), \
                        mock.patch("ops.abtest.llm_local._http", return_value=(200, telemetry)):
                    health = stack.control_serving_health()
                    self.assertEqual((health.healthy, health.problem), (problem == "", problem))


class GatewayBudgetTests(unittest.TestCase):
    CONFIG = ("binds:\n- policies:\n    localRateLimit:\n    - {maxTokens: 12, tokensPerFill: 12, fillInterval: 1s, "
              "type: requests}\n    - {maxTokens: 24000, tokensPerFill: 24000, fillInterval: 1h, type: tokens}\n")

    def metrics(self, used: float) -> str:
        return ('agentgateway_gen_ai_client_token_usage_sum{gen_ai_token_type="input",gen_ai_request_model="m"} '
                f'{used * 0.75}\nagentgateway_gen_ai_client_token_usage_sum{{gen_ai_token_type="output",'
                f'gen_ai_request_model="m"}} {used * 0.25}\n')

    def test_the_remaining_budget_counts_from_the_last_refill_of_the_running_config(self):
        with tempfile.TemporaryDirectory() as scratch:
            stack = Stack(Path(scratch))
            (stack.dir / "config").mkdir()
            (stack.dir / "config/agentgateway.yaml").write_text(self.CONFIG)
            stack.conf = {"chart": {}}
            self.assertEqual(token_budget(stack), (24000.0, 3600.0))
            for at, used, left in ((1000.0, 100, 23900), (2000.0, 21700, 2300), (4700.0, 21800, 24000),
                                   (5000.0, 30000, 15800)):
                with mock.patch("ops.abtest.llm_local._http", return_value=(200, self.metrics(used))), \
                        mock.patch("ops.abtest.llm_local.time.time", return_value=at):
                    remaining, refill = budget_remaining(stack, "m")
                self.assertAlmostEqual(remaining, left)
            self.assertEqual(refill, 1000.0 + 2 * 3600)             # anchored at the first check
            self.assertEqual(json.loads((stack.dir / "stack.json").read_text())["budget"]["period"], 1)


if __name__ == "__main__":
    unittest.main()
