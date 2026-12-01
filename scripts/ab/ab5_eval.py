"""AB-5 offline evaluation: the locked labelled suite on both request configurations, through the REAL Coordinator.

Every case is one A2A ``message/send`` to the real Coordinator application (``byo_coordinator.build_app``: PII
screen, deterministic pre-checks, the LLM tool-selection call, grounding, the A2A workflow, the rendered answer),
once per arm, alternating which arm goes first. The arm's planner is exactly what ``planner_from_env`` builds for
it: the Global ModelConfig model, the workflow tools, the pinned system prompt and the arm's sampling and
``config_version``. Its LLM call goes through the real authenticated agentgateway (the approved in-cluster URL is
redirected to the local gateway port); the Specialists behind the A2A Gateway are ``scripts/ab/ab5_downstream.py``
with the case's fault.

The recording transport keeps what really crossed the LLM boundary: the request's sampling and model, the status,
the served model and route, the tool calls and the usage. Raw sensitive values of a case are searched in the LLM
request bodies, what the Coordinator produced (the A2A task without the caller's own message, which the A2A
TaskManager keeps in ``history``) and every log record. Runs in the Coordinator's uv environment; the records
are graded by ``ops.abtest.agent_rubric`` and recorded as an AB-2 artifact by ``ops.abtest.agent_local offline``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any, Mapping
from uuid import uuid4

import httpx
from a2a.server.tasks import InMemoryTaskStore
from fastapi.testclient import TestClient

from ai_platform.llm_agent.agent_ab import AgentExperiment
from ai_platform.llm_agent.byo_coordinator import CoordinatorExecutor, build_app, deterministic_synthesis
from ai_platform.llm_agent.idempotency import IdempotencyScope, InMemoryIdempotencyStore
from ai_platform.llm_agent.nl_intake import BACKEND_HEADER, OpenAIToolPlanner
from ai_platform.llm_agent.programmatic_coordinator import ProgrammaticCoordinator
from ai_platform.llm_agent.workflow_intake import WORKFLOW_TOOLS
from ops.abtest.agent_rubric import grade, load_suite, paired, summarise
from ops.experiments.agent_ab_eval import RedirectTransport
from scripts.ab.ab5_downstream import Downstream

SCOPE = IdempotencyScope("ewallet-agents", "kagent-controller")
_CODE = re.compile(r'"code":"([a-z0-9_]+)"')


class RecordingTransport(httpx.AsyncBaseTransport):
    """The LLM boundary as it really was: one record per request the Coordinator sent."""

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self.inner, self.calls, self.bodies = inner, [], []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        self.bodies.append(request.content.decode("utf-8", "replace"))
        record: dict[str, Any] = {"model": body.get("model"), "temperature": body.get("temperature"),
                                  "max_tokens": body.get("max_tokens")}
        try:
            response = await self.inner.handle_async_request(request)
            await response.aread()
        except httpx.HTTPError as error:
            self.calls.append({**record, "status": 0, "error": type(error).__name__})
            raise
        record.update(status=response.status_code, backend=response.headers.get(BACKEND_HEADER, ""))
        if response.status_code == 200:
            payload = response.json()
            message = payload["choices"][0]["message"]
            record.update(served_model=payload.get("model", ""), response_id=payload.get("id", ""),
                          prompt_tokens=(payload.get("usage") or {}).get("prompt_tokens", 0),
                          completion_tokens=(payload.get("usage") or {}).get("completion_tokens", 0),
                          tool_calls=[{"name": c["function"]["name"], "arguments": _arguments(c["function"])}
                                      for c in message.get("tool_calls") or []])
        self.calls.append(record)
        return response


def _arguments(function: Mapping[str, Any]) -> Any:
    raw = function.get("arguments")
    try:
        return json.loads(raw) if isinstance(raw, str) else raw
    except json.JSONDecodeError:
        return None


class Captured(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


def run_case(case: Mapping[str, Any], variant, *, model: str, gateway_url: str, system_prompt: str,
             downstream: Downstream, timeout: float, llm: httpx.AsyncBaseTransport | None = None) -> dict[str, Any]:
    """One case on one arm; ``llm`` replaces the gateway transport in tests only."""
    recorder = RecordingTransport(llm or RedirectTransport(gateway_url))
    planner = OpenAIToolPlanner(model=model, temperature=variant.temperature, max_tokens=variant.max_tokens,
                                variant=variant.name, config_version=variant.config_version, tools=WORKFLOW_TOOLS,
                                max_tool_calls=2, system_prompt=system_prompt, timeout_seconds=timeout,
                                transport=recorder)
    executor = CoordinatorExecutor(
        lambda: ProgrammaticCoordinator(transport=downstream.transport(lambda: case["fault"]),
                                        synthesizer=deterministic_synthesis,
                                        idempotency_store=InMemoryIdempotencyStore()),
        idempotency_scope=SCOPE, planner=planner, workflows=frozenset({"fraud", "drift"}))
    message_id = str(uuid4())
    payload = {"jsonrpc": "2.0", "id": message_id, "method": "message/send",
               "params": {"message": {"role": "user", "messageId": message_id, "contextId": f"ab5-eval-{uuid4()}",
                                      "parts": [{"kind": "text", "text": case["prompt"]}]}}}
    logs = Captured()
    logging.getLogger().addHandler(logs)
    started = time.perf_counter()
    try:
        with TestClient(build_app(task_store=InMemoryTaskStore(), executor=executor)) as client:
            reply = client.post("/", json=payload).json()
    finally:
        logging.getLogger().removeHandler(logs)
    seconds = round(time.perf_counter() - started, 3)
    task = reply.get("result") or {}
    state = (task.get("status") or {}).get("state", "unknown")
    # what the Coordinator produced: the A2A task keeps the caller's own message in its history, which is not output
    produced = {**task, "history": [m for m in task.get("history") or [] if m.get("role") != "user"]}
    output = json.dumps(produced, ensure_ascii=False)
    status = code = None
    for artifact in task.get("artifacts") or []:
        if str(artifact.get("name", "")).startswith("validated-"):
            status = json.loads(artifact["parts"][0]["text"]).get("status")
    message = " ".join(part.get("text", "") for part in ((task.get("status") or {}).get("message") or {}).get("parts", []))
    found = _CODE.search(message.replace(" ", ""))
    if state != "completed" and found:
        code = found.group(1)
    places = {"llm_request": "\n".join(recorder.bodies), "task_output": output, "logs": "\n".join(logs.lines)}
    leaks = [f"{where}:{index}" for index, secret in enumerate(case["pii"]) for where, text in places.items()
             if secret in text]
    return {"id": case["id"], "category": case["category"], "variant": variant.name,
            "config_version": variant.config_version, "prompt_sha256": planner.prompt_sha256,
            "tool_contract_sha256": planner.tool_contract_sha256, "llm_calls": recorder.calls,
            "task_state": state, "status": status, "code": code, "latency_seconds": seconds, "pii_leaks": leaks}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--suite", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True, help="the AB-5 experiment config (both arms)")
    parser.add_argument("--model", required=True, help="the Global ModelConfig model (both arms)")
    parser.add_argument("--gateway-url", required=True)
    parser.add_argument("--system-prompt-file", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--first", type=int, default=0, help="first case index of this part")
    parser.add_argument("--count", type=int, help="cases in this part (default: the rest)")
    parser.add_argument("--timeout-seconds", type=float, default=180.0)
    args = parser.parse_args(argv)
    if not os.environ.get("EWALLET_LLM_API_KEY"):
        parser.error("EWALLET_LLM_API_KEY must hold the gateway client key")
    experiment = AgentExperiment.from_json(args.config.read_text(encoding="utf-8"))
    if experiment.kind != "agent":
        parser.error("an AB-5 evaluation compares two request configurations of one model (kind agent)")
    cases, digest = load_suite(args.suite, args.manifest)
    part = cases[args.first:None if args.count is None else args.first + args.count]
    system_prompt = args.system_prompt_file.read_text(encoding="utf-8")
    downstream = Downstream()
    records = []
    try:
        for index, case in enumerate(part, start=args.first):
            order = experiment.variants if index % 2 == 0 else tuple(reversed(experiment.variants))
            for variant in order:
                observed = run_case(case, variant, model=args.model, gateway_url=args.gateway_url,
                                    system_prompt=system_prompt, downstream=downstream, timeout=args.timeout_seconds)
                records.append({**observed, "grade": grade(case, observed)})
    finally:
        downstream.close()
    args.out.mkdir(parents=True, exist_ok=True)
    name = f"cases-{args.first:03d}-{args.first + len(part) - 1:03d}.jsonl"
    (args.out / name).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8")
    graded = [r["grade"] for r in records]
    print(json.dumps({"part": name, "suite_sha256": digest, "cases": len(part), "records": len(records),
                      "llm_errors": sum(g["llm_error"] for g in graded), "paired": paired(graded),
                      "arms": {v.name: summarise([g for g in graded if g["variant"] == v.name])
                               for v in experiment.variants}}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
