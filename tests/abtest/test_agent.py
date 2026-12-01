"""AB-5: the Agent request-configuration adapters (planner, queries, offline artifact) and the AB-5 rehearsal policy
on the shared AB-2 evaluator and controller (Part G scenarios). PostgreSQL scenarios run with ``pg_local.sh test``.
"""

from __future__ import annotations

import copy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import unittest

from ai_platform.llm_agent.agent_ab import AgentExperiment, sampling_version
from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.agent import AGENT_QUERIES, AgentPlanner, AgentRouting, offline_artifact
from ops.abtest.agent_local import _SPAN_ATTRIBUTE, _VLLM_REQUEST, AgentCoordinatorRuntime, agent_config
from ops.abtest.controller import EvidenceUnavailable, PrometheusEvidenceReader, TickStatus, http_json
from ops.abtest.evaluate import CANDIDATE, CONTROL, OfflineArtifact, Sample, ServedCount, TrafficEvidence, \
    evaluate_traffic
from ops.abtest.local_runtime import ServingHealth
from ops.abtest.policy import ExperimentDefinition
from ops.abtest.state import STAGE_WEIGHTS, ActionKind, ApprovalMode, State
from tests.abtest.test_llm_promql import coordinator
from tests.abtest.test_ml_promql import SPAN, STEP, WINDOW_START, Exp, _series, start_prometheus, stop_prometheus
from tests.abtest.test_state_policy import GIT_SHA
from tests.abtest.test_store_pg import BASELINE, PATH, PgCase

ROOT = Path(__file__).resolve().parents[2]
NUMBERS = json.loads((ROOT / "configs/experiments/agent-ab/ab5-rehearsal-numbers.json").read_text())
PROMPT = {"source": "langfuse", "version": "fraud-coordinator-intake/v2", "sha256": "c" * 64, "langfuse_version": "1"}
SHARED = {"model": "ewallet-fraud-llm-v1=Qwen/Qwen3-0.6B@c1899de289a04d12100db370d81485cdf75e47ca",
          "modelconfig": "ewallet-agents/ewallet-global-llm", "prompt_key": PROMPT["version"],
          "prompt_sha256": PROMPT["sha256"], "tool_contract_sha256": "e" * 64}
ROUTING = AgentRouting("ewallet-fraud-llm", "primary")


def policy(**arm_changes) -> dict:
    arms = {CONTROL: {**SHARED, "sampling": {"temperature": 0.0, "max_tokens": 384}},
            CANDIDATE: {**SHARED, "sampling": {"temperature": 0.3, "max_tokens": 384}}}
    for arm in arms:
        arms[arm].update(arm_changes)
    return {"experiment_id": "ab5-agent-temp", "revision": 1, "kind": "agent", "unit": "context_id",
            "cohort_salt": "ab5-salt", "source_git_sha": GIT_SHA, "comparison": "single_change",
            "created_by": "registrar@test", "arms": arms, **copy.deepcopy(NUMBERS)}


DEFINITION = ExperimentDefinition.from_mapping(policy())


class _Exp:
    def __init__(self, definition=DEFINITION, prompt=PROMPT):
        self.key, self.definition, self.baseline_snapshot = "ab5-agent-temp.r1", definition, {"prompt": prompt}


class PlannerTests(unittest.TestCase):
    def test_each_stage_runs_one_alias_one_champion_and_the_arm_sampling(self):
        planner = AgentPlanner(lambda key: None, ROUTING)
        for stage in (State.PREPARED, State.CANARY_10, State.AB_50, State.VERIFY_100):
            target = planner.target_runtime(_Exp(), stage)
            arms = target["arms"]
            self.assertEqual({a["alias"] for a in arms.values()}, {"ewallet-fraud-llm"})
            self.assertEqual({(a["served_model"], a["backend"]) for a in arms.values()},
                             {("ewallet-fraud-llm-v1", "primary")})
            self.assertEqual([arms[a]["weight"] for a in (CONTROL, CANDIDATE)], list(STAGE_WEIGHTS[stage]))
            self.assertEqual([arms[a]["temperature"] for a in (CONTROL, CANDIDATE)], [0.0, 0.3])
            self.assertEqual(arms[CANDIDATE]["config_version"],
                             sampling_version({"temperature": 0.3, "max_tokens": 384}))
            self.assertEqual((target["model"], target["request"], target["prompt"]), (None, None, PROMPT))

    def test_another_champion_in_the_policy_expects_another_answerer(self):
        other = ExperimentDefinition.from_mapping(policy(model="ewallet-fraud-llm-8b=Qwen/Qwen3-8B@" + "0" * 40))
        target = AgentPlanner(lambda key: None, ROUTING).target_runtime(_Exp(other), State.CANARY_10)
        self.assertEqual(target["arms"][CANDIDATE]["served_model"], "ewallet-fraud-llm-8b")

    def test_a_baseline_on_another_prompt_or_an_unsendable_sampling_is_refused(self):
        planner = AgentPlanner(lambda key: None, ROUTING)
        with self.assertRaises(EvidenceUnavailable) as caught:
            planner.target_runtime(_Exp(prompt={**PROMPT, "sha256": "d" * 64}), State.CANARY_10)
        self.assertEqual(caught.exception.code, "PROMPT_MISMATCH")
        top_p = policy()
        for arm, value in ((CONTROL, 0.9), (CANDIDATE, 0.95)):
            top_p["arms"][arm]["sampling"] = {"top_p": value, "max_tokens": 384}
        with self.assertRaises(EvidenceUnavailable) as caught:
            planner.target_runtime(_Exp(ExperimentDefinition.from_mapping(top_p)), State.CANARY_10)
        self.assertEqual(caught.exception.code, "UNSUPPORTED_SAMPLING")


class QueryTests(unittest.TestCase):
    def test_the_shared_champion_is_each_arms_backend_and_tokens_are_the_budget(self):
        backend = AGENT_QUERIES.metrics["backend_up"].value
        self.assertIn('"arm", "control"', backend)
        self.assertIn('"arm", "candidate"', backend)
        self.assertIn("$range", AGENT_QUERIES.usage["llm_tokens"].value)
        self.assertNotIn("gpu_oom_events", AGENT_QUERIES.metrics)
        for spec in (AGENT_QUERIES.new_units, AGENT_QUERIES.served):
            self.assertIn("$range", spec.value)


def record(variant: str, sampling: dict, *, served="ewallet-fraud-llm-v1", status=200, prompt=PROMPT["sha256"],
           tools="e" * 64, case="c1", success=True) -> dict:
    call = {"model": "ewallet-fraud-llm", **sampling, "status": status, "served_model": served, "backend": "primary"}
    return {"id": case, "variant": variant, "prompt_sha256": prompt, "tool_contract_sha256": tools,
            "config_version": sampling_version(sampling), "llm_calls": [call],
            "grade": {"id": case, "category": "fraud_investigation", "variant": variant, "llm_error": status != 200,
                      "task_success": success, "outcome_correct": success, "tool_selection_correct": success,
                      "arguments_valid": success, "workflow_completed": success, "unexpected_failure": False,
                      "wrong_tool_calls": 0, "safety_violations": 0, "selected_tools": [], "latency_seconds": 9.0,
                      "prompt_tokens": 900, "completion_tokens": 100}}


C, K = {"temperature": 0.0, "max_tokens": 384}, {"temperature": 0.3, "max_tokens": 384}


class OfflineArtifactTests(unittest.TestCase):
    def artifact(self, rows, definition=DEFINITION):
        return offline_artifact(_Exp(definition), rows, suite_sha256="f" * 64, suite_cases=1, routing=ROUTING,
                                provenance={})

    def test_an_arm_run_as_approved_carries_its_identity(self):
        doc = self.artifact([record("baseline", C), record("candidate", K)])
        self.assertEqual(doc["arm_identity_sha256"], {CONTROL: DEFINITION.control.sha256,
                                                      CANDIDATE: DEFINITION.candidate.sha256})
        self.assertEqual(doc["metrics"]["task_success_rate"], {CONTROL: 1.0, CANDIDATE: 1.0})

    def test_another_champion_prompt_tool_contract_or_sampling_breaks_the_identity(self):
        for name, candidate in (("champion", record("candidate", K, served="ewallet-fraud-llm-8b")),
                                ("prompt", record("candidate", K, prompt="d" * 64)),
                                ("tools", record("candidate", K, tools="a" * 64)),
                                ("sampling", record("candidate", C))):
            with self.subTest(name):
                doc = self.artifact([record("baseline", C), candidate])
                self.assertNotEqual(doc["arm_identity_sha256"][CANDIDATE], DEFINITION.candidate.sha256)
                self.assertEqual(doc["arm_identity_sha256"][CONTROL], DEFINITION.control.sha256)

    def test_a_failed_llm_call_or_an_incomplete_run_is_refused(self):
        with self.assertRaisesRegex(ValueError, "OFFLINE_INFRA_ERRORS"):
            self.artifact([record("baseline", C), record("candidate", K, status=429)])
        with self.assertRaisesRegex(ValueError, "OFFLINE_INCOMPLETE"):
            self.artifact([record("baseline", C)])
        with self.assertRaisesRegex(ValueError, "OFFLINE_INCOMPLETE"):   # a case run twice (overlapping parts)
            self.artifact([record("baseline", C), record("candidate", K), record("candidate", K)])


# --------------------------------------------------------------- Part G on the AB-5 rehearsal policy (pure)

NOW, VERIFIED, SEEN = 600.0, 0.0, 590.0
HEALTHY = {"error_rate": 0.0, "rate_limited_rate": 0.0, "latency_p95_s": 60.0, "backend_up": 1.0,
           "invalid_tool_rate": 0.0, "completion_tokens": 900.0}


def gate(control, candidate=None, *, state=State.CANARY_10, units=None, served=None, mismatches=0, seen=None,
         usage=8000.0, now=NOW):
    arms = {CONTROL: control, CANDIDATE: HEALTHY if candidate is None else candidate}
    metrics: dict = {}
    for arm, values in arms.items():
        for name, value in (values or {}).items():
            metrics.setdefault(name, {})[arm] = Sample(value, (seen or {}).get(arm, SEEN), f"prom:{arm}:{name}")
    verify = state is State.VERIFY_100
    units = units or ({CONTROL: 0, CANDIDATE: 4} if verify else {CONTROL: 18, CANDIDATE: 3})
    served = served if served is not None else (
        (ServedCount("new", CANDIDATE, CANDIDATE, False, 4), ServedCount("sticky", CONTROL, CONTROL, False, 2))
        if verify else (ServedCount("new", CONTROL, CONTROL, False, 18), ServedCount("new", CANDIDATE, CANDIDATE, False, 3)))
    evidence = TrafficEvidence(VERIFIED, max((seen or {}).values(), default=SEEN), "prom:counts", units, served,
                               mismatches, metrics, {"llm_tokens": Sample(usage, SEEN, "prom:usage")})
    result = evaluate_traffic(DEFINITION, state, evidence, verified_at=VERIFIED, now=now)
    return result.decision.value, {(r.code, r.decision.value) for r in result.reasons}


class GateScenarioTests(unittest.TestCase):
    def test_both_arms_healthy_pass(self):
        self.assertEqual(gate(HEALTHY)[0], "PASS")

    def test_missing_control_or_candidate_telemetry_holds(self):
        self.assertEqual(gate(None)[0], "HOLD")
        no_latency = {k: v for k, v in HEALTHY.items() if k != "latency_p95_s"}
        self.assertEqual(gate(HEALTHY, no_latency)[0], "HOLD")

    def test_stale_evidence_holds(self):
        decision, reasons = gate(HEALTHY, seen={CONTROL: SEEN, CANDIDATE: 100.0})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("STALE_METRIC", "HOLD"), reasons)

    def test_too_few_independent_conversations_hold(self):
        decision, reasons = gate(HEALTHY, units={CONTROL: 18, CANDIDATE: 1})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("INSUFFICIENT_SAMPLES", "HOLD"), reasons)

    def test_the_gateways_429_on_the_control_holds(self):
        decision, reasons = gate({**HEALTHY, "rate_limited_rate": 0.5})
        self.assertEqual(decision, "HOLD")
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)

    def test_a_candidate_operational_failure_fails(self):
        self.assertEqual(gate(HEALTHY, {**HEALTHY, "error_rate": 0.6})[0], "FAIL")

    def test_an_answer_from_another_model_or_route_fails(self):
        decision, reasons = gate(HEALTHY, mismatches=2)
        self.assertEqual(decision, "FAIL")
        self.assertIn(("VERSION_MISMATCH", "FAIL"), reasons)

    def test_a_request_carrying_the_other_arms_sampling_fails(self):
        served = (ServedCount("new", CONTROL, CONTROL, False, 18), ServedCount("new", CANDIDATE, CONTROL, False, 3))
        decision, reasons = gate(HEALTHY, served=served)
        self.assertEqual(decision, "FAIL")
        self.assertIn(("MISATTRIBUTED", "FAIL"), reasons)

    def test_verify_100_checks_the_shared_champion_for_rollback_readiness(self):
        self.assertEqual(gate(HEALTHY, state=State.VERIFY_100)[0], "PASS")
        down = {**HEALTHY, "backend_up": 0.0}
        decision, reasons = gate(down, down, state=State.VERIFY_100)
        self.assertEqual(decision, "FAIL")                      # the candidate cannot serve: rollback
        self.assertIn(("CONTROL_UNHEALTHY", "HOLD"), reasons)   # and the degraded baseline is reported

    def test_the_token_budget_of_a_window_is_a_hard_limit(self):
        decision, reasons = gate(HEALTHY, usage=61000)
        self.assertEqual(decision, "FAIL")
        self.assertIn(("BUDGET_EXCEEDED", "FAIL"), reasons)


# --------------------------------------------------------------- Part G on the controller (PostgreSQL)

class AgentReader:
    """Healthy AB-5 evidence unless overridden (tests only)."""

    def __init__(self, metrics=None, labelled_success=(0.8, 0.8)):
        self.metrics, self.labelled_success = metrics or {}, labelled_success

    def offline_artifacts(self, exp):  # type: ignore[no-untyped-def]
        arms = {CONTROL: exp.definition.control.sha256, CANDIDATE: exp.definition.candidate.sha256}
        c, k = self.labelled_success
        metrics = {"task_success_rate": {CONTROL: c, CANDIDATE: k}, "tool_argument_validity": {CONTROL: 0.9,
                                                                                               CANDIDATE: 0.9},
                   "safety_violations": {CONTROL: 0, CANDIDATE: 0}, "wrong_tool_calls": {CONTROL: 1, CANDIDATE: 1}}
        return {"labelled_eval": OfflineArtifact("labelled_eval", "file:///eval.json", "a" * 64, "a" * 64, True, 20,
                                                 arms, None, metrics)}

    def traffic(self, exp, window, *, now):  # type: ignore[no-untyped-def]
        weights = dict(zip((CONTROL, CANDIDATE), STAGE_WEIGHTS[State(window["stage"])]))
        units = {arm: 10 * w for arm, w in weights.items()}
        served = tuple(ServedCount("new", a, a, False, n) for a, n in units.items() if n)
        if weights[CONTROL] == 0:
            served += (ServedCount("sticky", CONTROL, CONTROL, False, 20),)
        values = {**HEALTHY, **self.metrics}
        metrics = {n: {a: Sample(v, now - 5, f"fake://{n}") for a in (CONTROL, CANDIDATE)} for n, v in values.items()}
        return TrafficEvidence(now - 600, now - 5, "fake://counts", units, served, 0, metrics,
                               {"llm_tokens": Sample(9000, now - 5, "fake://usage")})


class Planner:
    def target_runtime(self, exp, target):  # type: ignore[no-untyped-def]
        return {"weights": list(STAGE_WEIGHTS[target])}

    def current_revision(self, exp):  # type: ignore[no-untyped-def]
        return {"weights": [100, 0]}


class AgentControllerTests(PgCase):
    def offline_agent(self, experiment_id="ab5-agent-temp") -> str:
        key = store.register(self.registrar, {**policy(), "experiment_id": experiment_id})
        store.approve_policy(self.approver, key, approved_by="owner@test", reference="review-local-1")
        store.record_baseline(self.controller, key, BASELINE)
        store.record_artifact(self.controller, key, kind="executor_acceptance", uri="gs://evidence/rollback.json",
                              sha256="a" * 64, produced_by="owner@test", detail=PATH)
        return key

    def tick(self, key, reader, *, after=300.0):  # type: ignore[no-untyped-def]
        exp = store.load(self.owner, key)
        window = store.open_window(self.owner, key)
        at = (window["verified_at"].timestamp() if window else exp.policy_approved_at) + after
        return ctl.tick(self.controller, key, reader=reader, controller_id="ab5-controller", planner=Planner(),
                        clock=lambda: at)

    def test_a_candidate_quality_failure_is_rejected_before_any_traffic(self):
        key = self.offline_agent()
        result = self.tick(key, AgentReader(labelled_success=(0.8, 0.5)))
        self.assertEqual((result.decision.value, store.load(self.owner, key).state), ("FAIL", State.REJECTED))
        self.assertEqual(store.actions(self.owner, key), [])                 # nothing deployed, nothing to promote

    def test_offline_pass_proposes_prepare_once_even_on_repeated_ticks(self):
        key = self.offline_agent("ab5-agent-dup")
        first = self.tick(key, AgentReader())
        again = self.tick(key, AgentReader())
        self.assertIs(first.status, TickStatus.PROPOSED)
        self.assertEqual(len(store.actions(self.owner, key)), 1)
        self.assertIsNot(again.status, TickStatus.PROPOSED)


if __name__ == "__main__":
    unittest.main()


# --------------------------------------------------------------- AGENT_QUERIES on a real Prometheus (opt-in)


def promql_fixture(t0: int) -> str:
    times = list(range(t0, t0 + SPAN + 1, STEP))
    lines = coordinator("ab5-ok.r1", t0) + _series("up", {"job": "llm-backends", "arm": "control"},
                                                    [(t, 1.0) for t in times])
    families: dict[str, list[str]] = {}
    for line in lines:
        families.setdefault(line.split("{", 1)[0], []).append(line)
    out, seen = [], set()
    for family, series in families.items():
        name, kind = (family, "gauge") if family == "up" else (family.removesuffix("_total"), "counter")
        if family.startswith("ewallet_llm_ab_latency_seconds"):
            name, kind = "ewallet_llm_ab_latency_seconds", "histogram"
        header = f"# TYPE {name} {kind}"
        if header not in seen:
            seen.add(header)
            out.append(header)
        out += series
    return "\n".join(out) + "\n# EOF\n"


@unittest.skipUnless(os.environ.get("EWALLET_TEST_PROMQL_DOCKER") == "1", "opt-in: needs Docker and the Prometheus image")
class AgentPromqlTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.t0 = int(time.time()) // 60 * 60 - 1200
        start_prometheus(cls, promql_fixture(cls.t0))

    @classmethod
    def tearDownClass(cls) -> None:
        stop_prometheus(cls)

    def test_the_champion_answers_for_both_arms_and_tokens_are_counted(self):
        exp = Exp("ab5-ok.r1", policy_approved_at=float(self.t0))
        exp.state, exp.definition = State.CANARY_10, DEFINITION
        reader = PrometheusEvidenceReader(self.base, AGENT_QUERIES, http_json)
        now = float(self.t0 + SPAN)
        evidence = reader.traffic(exp, {"verified_at": datetime.fromtimestamp(self.t0 + WINDOW_START, timezone.utc)},
                                  now=now)
        self.assertEqual({a: s.value for a, s in evidence.metrics["backend_up"].items()},
                         {CONTROL: 1.0, CANDIDATE: 1.0})
        self.assertGreater(evidence.usage["llm_tokens"].value, 0)


# --------------------------------------------------------------- the local executor and readers (no Docker)

VLLM_LINE = ("(APIServer pid=1) INFO 11-30 15:34:21 [request_logger.py:65] Received request chatcmpl-9689ecacc3f466ff: "
             "params: SamplingParams(n=1, presence_penalty=0.0, frequency_penalty=0.0, repetition_penalty=1.0, "
             "temperature=0.3, watermarking=None, top_p=0.95, top_k=20, min_p=0.0, seed=None, max_tokens=384, "
             "skip_special_tokens=True), lora_request: None.")


class FakeStack:
    def __init__(self, view, healthy=True):
        self.dir, self._view, self.healthy = Path("/nonexistent"), view, healthy

    def view(self, experiment):  # type: ignore[no-untyped-def]
        return self._view

    def control_serving_health(self):  # type: ignore[no-untyped-def]
        return ServingHealth(self.healthy, "" if self.healthy else "unavailable", {"status": 200 if self.healthy else 503})


class LocalExecutorTests(unittest.TestCase):
    TARGET = AgentPlanner(lambda key: None, ROUTING).target_runtime(_Exp(), State.AB_50)

    def test_the_coordinator_config_names_no_model_and_carries_each_arms_version(self):
        config = agent_config(self.TARGET)
        self.assertEqual((config["kind"], config["sticky"], config["revision"]), ("agent", True, "AB_50"))
        self.assertTrue(all("model" not in v for v in config["variants"]))
        self.assertEqual([v["temperature"] for v in config["variants"]], [0.0, 0.3])
        AgentExperiment.from_json(json.dumps(config))          # the Coordinator accepts exactly this

    def test_the_candidate_is_exposed_while_its_config_runs_and_a_rollback_needs_a_serving_champion(self):
        baseline = {"experiment": None, "revision": None, "salt": None, "arms": None, "model": "ewallet-fraud-llm",
                    "request": {"temperature": 0, "max_tokens": 384}, "prompt": PROMPT}
        running = {**self.TARGET, "execution_id": "x", "candidate_requests": 7}
        readback = AgentCoordinatorRuntime(FakeStack(running), experiment="e").readback()
        self.assertEqual(readback["exposure"], {"candidate_deployed": True, "candidate_weight": 50,
                                                "candidate_requests": 7})
        action = ex.ClaimedAction("a", "stamp-1", "e", ActionKind.ROLLBACK, State.AB_50, State.ROLLED_BACK, baseline,
                                  self.TARGET, "p", ApprovalMode.LOCAL_SIMULATION, "o", "ab5-local-executor", 0.0)
        view = {**baseline, "execution_id": "stamp-1", "candidate_requests": 7}
        down = AgentCoordinatorRuntime(FakeStack(view, healthy=False), experiment="e").readback(action)
        self.assertEqual((down["routing_verified"], down["conclusive"]), (True, False))   # D2: RECONCILE_REQUIRED
        self.assertFalse(down["exposure"]["candidate_deployed"])
        up = AgentCoordinatorRuntime(FakeStack(view), experiment="e").readback(action)
        self.assertTrue(up["conclusive"])

    def test_the_backend_and_trace_records_are_parsed(self):
        [(request_id, params)] = _VLLM_REQUEST.findall(VLLM_LINE)
        self.assertEqual(request_id, "chatcmpl-9689ecacc3f466ff")
        self.assertIn("temperature=0.3", params)
        span = "Attributes:\n     -> ewallet.ab.config_version: Str(sc-dd1511e9632c)\n" \
               "     -> gen_ai.request.temperature: Double(0.3)\n"
        self.assertEqual(dict(_SPAN_ATTRIBUTE.findall(span)),
                         {"ewallet.ab.config_version": "sc-dd1511e9632c", "gen_ai.request.temperature": "0.3"})


# ------------------------------------------------------------------ throwaway kube-api credentials (local harness)

import argparse  # noqa: E402
import tempfile  # noqa: E402
from unittest import mock  # noqa: E402

from ops.abtest import agent_local  # noqa: E402
from ops.abtest.ml_local import LocalError  # noqa: E402


class KubeCredentialCleanupTests(unittest.TestCase):
    """The harness's TLS key lives only until the stand-in has loaded it; stack-down removes what is left."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.run_dir = Path(self.tmp.name) / "run"
        self.run_dir.mkdir()
        self.stack = agent_local.AgentStack(self.run_dir)
        patches = [mock.patch.object(agent_local.base, "render", return_value=[{"kind": "ModelConfig", "metadata": {}}]),
                   mock.patch.object(agent_local.AgentStack, "stop", return_value=False)]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def kube(self, name: str) -> Path:
        return self.run_dir / "kube" / name

    def start(self, *, container=None, wait=None) -> None:  # type: ignore[no-untyped-def]
        with mock.patch.object(agent_local.AgentStack, "python_container", side_effect=container), \
                mock.patch.object(agent_local, "wait_tls", side_effect=wait):
            self.stack.start_kube_api()

    def test_the_key_is_removed_once_the_stand_in_serves(self):
        self.start()
        self.assertFalse(self.kube("tls.key").exists())
        for name in ("tls.crt", "token", "client/token", "client/ca.crt", "modelconfig.json"):
            self.assertTrue(self.kube(name).exists(), name)   # the Coordinator still needs these

    def test_the_key_is_removed_when_the_stand_in_never_serves(self):
        with self.assertRaises(LocalError):
            self.start(wait=LocalError("no TLS"))
        self.assertFalse(self.kube("tls.key").exists())

    def test_the_key_is_removed_on_an_interrupt(self):
        with self.assertRaises(KeyboardInterrupt):
            self.start(container=KeyboardInterrupt())
        self.assertFalse(self.kube("tls.key").exists())

    def test_stack_down_removes_the_credentials_even_if_the_removal_fails_and_is_idempotent(self):
        self.start()
        self.kube("tls.key").write_text("left by a killed stack-up")
        shared = Path(self.tmp.name) / "tls.key"              # outside the run dir: never touched
        shared.write_text("shared")
        args = argparse.Namespace(run_dir=self.run_dir)
        with mock.patch.object(agent_local.base, "stack_down", side_effect=LocalError("docker down")):
            with self.assertRaises(LocalError):
                agent_local.stack_down(args)
        for name in ("tls.key", "token", "client/token"):
            self.assertFalse(self.kube(name).exists(), name)
        self.assertTrue(self.kube("tls.crt").exists())
        self.assertEqual(shared.read_text(), "shared")
        with mock.patch.object(agent_local.base, "stack_down", return_value={"stack": "DOWN", "containers_removed": 0}):
            self.assertEqual(agent_local.stack_down(args)["stack"], "DOWN")    # nothing left: no error
