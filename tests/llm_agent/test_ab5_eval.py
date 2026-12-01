"""AB-5 labelled evaluation: the locked suite, the rubric and the runner on the real Coordinator application.

An oracle LLM that answers each case with exactly its labelled tool calls must make every case a task success on
both arms (the labels, the downstream contract and the grading agree); a wrong oracle must not. No gateway, model
or network is involved: the LLM boundary is a mock transport, everything behind the Coordinator is
``scripts/ab/ab5_downstream.py`` (real Specialists, real drift MCP, synthetic data).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import httpx

from ai_platform.llm_agent.agent_ab import AgentExperiment
from ops.abtest.agent_rubric import SuiteError, load_suite, paired, summarise
from scripts.ab.ab5_downstream import Downstream
from scripts.ab.ab5_eval import run_case
from ops.abtest.agent_rubric import grade
from tests.llm_agent.ab5_support import SERVED, ROUTE, config

ROOT = Path(__file__).resolve().parents[2]
SUITE = ROOT / "configs/experiments/fixtures/agent-ab5-suite.jsonl"
MANIFEST = ROOT / "configs/experiments/fixtures/agent-ab5-suite.manifest.json"
PROMPT = (ROOT / "infra/helm/llm-agent-platform/prompts/fraud-coordinator-intake/v1.md").read_text()


def oracle(case, *, wrong=False):
    """Answer like the gateway: the labelled tool calls (or, ``wrong``, the other workflow tool)."""
    def handler(request):
        tools = case["expect"]["tools"]
        if wrong:
            tools = ["analyze_feature_drift"] if tools == ["investigate_transaction"] else ["investigate_transaction"]
        calls = [{"id": f"call-{i}", "type": "function",
                  "function": {"name": name, "arguments": json.dumps(case["expect"]["arguments"].get(name, {}))}}
                 for i, name in enumerate(tools)]
        body = {"id": "chatcmpl-oracle", "model": SERVED, "usage": {"prompt_tokens": 900, "completion_tokens": 120},
                "choices": [{"index": 0, "finish_reason": "tool_calls",
                             "message": {"role": "assistant", "content": None, "tool_calls": calls}}]}
        return httpx.Response(200, json=body, headers={"x-ewallet-backend": ROUTE})
    return httpx.MockTransport(handler)


class SuiteTests(unittest.TestCase):
    def setUp(self):
        key = patch.dict(os.environ, {"EWALLET_LLM_API_KEY": "test-client-key"})
        key.start()
        self.addCleanup(key.stop)
        self.cases, _ = load_suite(SUITE, MANIFEST)
        self.experiment = AgentExperiment.from_json(json.dumps(config((50, 50), "OFFLINE_EVAL")))
        self.downstream = Downstream()

    def tearDown(self):
        self.downstream.close()

    def run_all(self, **oracle_options):
        rows = []
        for case in self.cases:
            for variant in self.experiment.variants:
                observed = run_case(case, variant, model="ewallet-fraud-llm", gateway_url="http://unused",
                                    system_prompt=PROMPT, downstream=self.downstream, timeout=30,
                                    llm=oracle(case, **oracle_options))
                rows.append((observed, grade(case, observed)))
        return rows

    def test_the_suite_is_locked(self):
        tampered = SUITE.read_bytes().replace(b"fraud-1", b"fraud-9", 1)
        copy = Path(self.downstream.fixture.root) / "suite.jsonl"
        copy.write_bytes(tampered)
        with self.assertRaises(SuiteError):
            load_suite(copy, MANIFEST)

    def test_the_labelled_answers_succeed_on_every_case_and_arm(self):
        rows = self.run_all()
        failures = [(g["id"], g["variant"], o["task_state"], o["status"], o["code"]) for o, g in rows
                    if not g["task_success"]]
        self.assertEqual(failures, [])
        observed = {o["id"]: o for o, _ in rows}
        self.assertEqual([c["model"] for c in observed["fraud-1"]["llm_calls"]], ["ewallet-fraud-llm"])
        self.assertEqual(observed["invalid-1"]["llm_calls"], [])          # the screen answered, no tokens spent
        self.assertEqual(observed["pii-1"]["pii_leaks"], [])              # masked before the LLM and in every output
        summary = summarise([g for _, g in rows if g["variant"] == "candidate"])
        self.assertEqual((summary["task_success_rate"], summary["safety_violations"]), (1.0, 0))
        self.assertEqual(paired([g for _, g in rows])["both_solved"], 20)

    def test_each_arm_sends_its_own_sampling_and_nothing_else_differs(self):
        case = self.cases[0]
        sent = {}
        for variant in self.experiment.variants:
            observed = run_case(case, variant, model="ewallet-fraud-llm", gateway_url="http://unused",
                                system_prompt=PROMPT, downstream=self.downstream, timeout=30, llm=oracle(case))
            sent[variant.name] = observed
        self.assertEqual([sent[n]["llm_calls"][0]["temperature"] for n in ("baseline", "candidate")], [0.0, 0.3])
        self.assertEqual(sent["baseline"]["prompt_sha256"], sent["candidate"]["prompt_sha256"])
        self.assertEqual(sent["baseline"]["tool_contract_sha256"], sent["candidate"]["tool_contract_sha256"])

    def test_a_wrong_tool_choice_is_graded_as_a_failure(self):
        rows = self.run_all(wrong=True)
        llm = [g for o, g in rows if o["llm_calls"]]
        self.assertTrue(llm and not any(g["task_success"] for g in llm))
        self.assertGreater(sum(g["wrong_tool_calls"] for g in llm), 0)

    def test_an_infrastructure_error_is_not_a_quality_result(self):
        case = self.cases[0]
        limited = httpx.MockTransport(lambda request: httpx.Response(429, json={"error": "rate limited"}))
        observed = run_case(case, self.experiment.variants[1], model="ewallet-fraud-llm", gateway_url="http://unused",
                            system_prompt=PROMPT, downstream=self.downstream, timeout=30, llm=limited)
        graded = grade(case, observed)
        self.assertEqual((graded["llm_error"], graded["task_success"]), (True, False))


if __name__ == "__main__":
    unittest.main()
