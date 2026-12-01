"""AB-5 local rehearsal: the Agent request-configuration A/B on real local processes. Never GKE, never a shared service.

Reuses the AB-4 local stack (``ops.abtest.llm_local``: containers ``ewallet-ab4-*`` on ``ab4net``, the REAL
Qwen3-0.6B CPU vLLM, the REAL agentgateway with the chart-rendered config, Redis, the collector and Prometheus) with:

* ONE champion behind the Global ModelConfig route answering both arms — LOCAL_CHAMPION_SIMULATION: the CPU
  Qwen3-0.6B stands in for whatever the AB-4 live acceptance selects; it establishes no GKE champion identity.
  No candidate backend and no extra gateway route exist;
* vLLM request logging (``--enable-log-requests``: request id and sampling parameters at INFO, never the prompt) —
  the backend-side record of the sampling each request really ran with;
* ``kube-api`` (``scripts/ab/ab5_kube_api.py``) serving the chart-rendered ModelConfig to the Coordinator's REAL
  resolver (``EWALLET_LLM_CONFIG_SOURCE=modelconfig``): the model, URL and timeout come from the CR only;
* ``downstream`` (``scripts/ab/ab5_downstream.py``) as the A2A Gateway: REAL Specialists and drift MCP behind it;
* the Coordinator with workflows ``fraud,drift``, the pinned Langfuse prompt and OTLP traces to the collector
  (debug exporter ``detailed`` locally, so the trace attributes are in the collector log).

``AgentCoordinatorRuntime`` is the real local ``RuntimeExecutor``: precondition on the live ``/v1/runtime``, journal,
the experiment config as ``EWALLET_AGENT_AB_CONFIG``, a Coordinator restart stamped with the action's
``execution_id``, readback of what the live planners send. A baseline-restoring readback also needs the champion
to serve through the gateway (D2). An Agent rollback restores the baseline request configuration on the SAME
champion; it never touches the model (that is the AB-4 rollback).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import secrets
import socket
import ssl
import subprocess
import sys
import time
from typing import Any, Mapping, Sequence
from urllib.error import URLError

import yaml

from ai_platform.llm_agent.agent_ab import sampling_version
from ai_platform.llm_agent.nl_intake import OpenAIToolPlanner
from ai_platform.llm_agent.workflow_intake import WORKFLOW_TOOLS
from ops.abtest import cli, local_runtime, store
from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import llm_local as base
from ops.abtest.agent import AGENT_QUERIES, AgentPlanner, AgentRouting, arm_sampling, champion_served_name, \
    offline_artifact
from ops.abtest.agent_rubric import load_suite
from ops.abtest.evaluate import CANDIDATE, CONTROL, evaluate_traffic
from ops.abtest.llm import LlmEvidenceReader, runtime_document
from ops.abtest.local_runtime import LocalRuntimeBase
from ops.abtest.ml import HashedArtifactReader
from ops.abtest.ml_local import LocalError, _json, _write, sha256_file
from ops.abtest.state import State

MODE = "LOCAL_REAL_PROCESSES"
SCOPE = "LOCAL_CHAMPION_SIMULATION"
ROOT, CHART, NS = base.ROOT, base.CHART, base.NS
SUITE = ROOT / "configs/experiments/fixtures/agent-ab5-suite.jsonl"
SUITE_LOCK = ROOT / "configs/experiments/fixtures/agent-ab5-suite.manifest.json"
COORDINATOR_VENV = ROOT / "infra/docker/g3-byo-coordinator/.venv"
TRAFFIC_CATEGORIES = ("fraud_investigation", "drift_investigation", "combined")
KUBE_HOST, KUBE_PORT, TOKEN_DIR = "kubernetes.default.svc", 6443, "/var/run/secrets/ewallet/kube-api"
# the throwaway credentials this harness creates for the kube-api stand-in (never shared material, never evidence)
TLS_KEY, KUBE_TOKENS = Path("kube/tls.key"), (Path("kube/token"), Path("kube/client/token"))
DOWNSTREAM_FAULTS = ("ok", "a2a-unrouted", "mcp-denied", "mcp-tool-error", "drift-data-missing")
_VLLM_REQUEST = re.compile(r"Received request (chatcmpl-\S+?):? params: SamplingParams\((.*?)\), lora_request")


def _values() -> dict[str, Any]:
    return yaml.safe_load((CHART / "values.yaml").read_text())


class AgentStack(base.Stack):
    """The AB-4 stack, with the Coordinator reading the Global ModelConfig and delegating to the downstream."""

    def coordinator_env(self, execution_id: str) -> dict[str, str]:
        env = super().coordinator_env(execution_id)
        env.pop("EWALLET_LLM_MODEL")             # a second model authority would stop the resolver
        mc = _values()["modelConfig"]
        env.update({"EWALLET_LLM_CONFIG_SOURCE": "modelconfig", "EWALLET_LLM_MODELCONFIG_NAME": mc["name"],
                    "EWALLET_LLM_MODELCONFIG_NAMESPACE": "ewallet-agents", "EWALLET_KUBE_API_TOKEN_DIR": TOKEN_DIR,
                    "KUBERNETES_SERVICE_HOST": KUBE_HOST, "KUBERNETES_SERVICE_PORT": str(KUBE_PORT),
                    "EWALLET_LLM_API_KEY_SECRET_REF": f"{mc['apiKeySecret']['name']}/{mc['apiKeySecret']['key']}",
                    "EWALLET_COORDINATOR_WORKFLOWS": "fraud,drift", "OTEL_TRACING_ENABLED": "true",
                    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://otel-collector:4317"})
        return env

    def coordinator_mounts(self) -> list[str]:
        return [*super().coordinator_mounts(), f"{self.dir / 'kube/client'}:{TOKEN_DIR}:ro"]

    def start_kube_api(self) -> None:
        """The chart-rendered ModelConfig (status Accepted, as kagent would set it) behind a TLS API stand-in."""
        kube = self.dir / "kube"
        (kube / "client").mkdir(parents=True, exist_ok=True)
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                        "-keyout", str(kube / "tls.key"), "-out", str(kube / "tls.crt"), "-subj", f"/CN={KUBE_HOST}",
                        "-addext", f"subjectAltName=DNS:{KUBE_HOST}"], check=True, capture_output=True)
        token = secrets.token_hex(24)
        for path, text in ((kube / "token", token), (kube / "client/token", token),
                           (kube / "client/namespace", "ewallet-agents"),
                           (kube / "client/ca.crt", (kube / "tls.crt").read_text())):
            path.write_text(text)
        [document] = [d for d in base.render("templates/modelconfig.yaml") if d.get("kind") == "ModelConfig"]
        document["metadata"].update(uid="ab5-local-modelconfig", generation=1, resourceVersion="1")
        document["status"] = {"observedGeneration": 1, "conditions": [{"type": "Accepted", "status": "True"}]}
        _write(kube / "modelconfig.json", document)
        for path in kube.rglob("*"):
            os.chmod(path, 0o755 if path.is_dir() else 0o644)
        os.chmod(kube, 0o755)
        os.chmod(kube / "tls.key", 0o600)          # the container runs as this user
        try:
            self.stop("kube-api")
            self.python_container("kube-api", str(COORDINATOR_VENV), ["scripts.ab.ab5_kube_api", "--dir", "/kube"],
                                  alias=KUBE_HOST, port=(18511, KUBE_PORT), env={}, mounts=[f"{kube}:/kube:ro"],
                                  limits=["--cpus", "0.5", "--memory", "128m"])
            wait_tls(18511, kube / "tls.crt", 60)  # a handshake = the server has loaded its key
        finally:                                   # success, failure or interrupt: the key never outlives startup
            self.remove_credentials(TLS_KEY)

    def remove_credentials(self, *paths: Path) -> list[str]:
        """Delete the throwaway credentials this harness created (idempotent); only the given run-dir paths."""
        removed = []
        for path in paths:
            target = self.dir / path
            if target.exists():
                target.unlink()
                removed.append(str(path))
        return removed

    def start_downstream(self) -> None:
        (self.dir / "downstream").mkdir(parents=True, exist_ok=True)
        self.set_fault("ok")
        os.chmod(self.dir / "downstream", 0o777)
        self.stop("downstream")
        self.python_container("downstream", str(COORDINATOR_VENV),
                              ["scripts.ab.ab5_downstream", "--port", "8083", "--fault-file", "/fault/fault.json"],
                              alias=f"a2a-gateway.{NS}", port=(18512, 8083), env={},
                              mounts=[f"{self.dir / 'downstream'}:/fault"], limits=["--cpus", "1", "--memory", "512m"])
        base.wait_http("http://127.0.0.1:18512/healthz", 120)

    def set_fault(self, mode: str) -> None:
        if mode not in DOWNSTREAM_FAULTS:
            raise LocalError(f"unknown downstream fault {mode}")
        (self.dir / "downstream/fault.json").write_text(json.dumps({"mode": mode}))


def agent_config(target: Mapping[str, Any]) -> dict[str, Any]:
    """The Coordinator's ``EWALLET_AGENT_AB_CONFIG`` for one planned runtime document (no model: the ModelConfig's)."""
    arms = target["arms"]
    return {"experiment_id": target["experiment"], "salt": target["salt"], "kind": "agent", "sticky": True,
            "revision": target["revision"], "initialize_exposure": target["revision"] == "PREPARED",
            "variants": [{"name": name, "weight": arms[arm]["weight"], "temperature": arms[arm]["temperature"],
                          "max_tokens": int(arms[arm]["max_tokens"]), "served_model": arms[arm]["served_model"],
                          "backend": arms[arm]["backend"], "config_version": arms[arm]["config_version"]}
                         for name, arm in (("baseline", CONTROL), ("candidate", CANDIDATE))]}


class AgentCoordinatorRuntime(LocalRuntimeBase):
    executor_id = "ab5-local-executor"

    def __init__(self, stack: AgentStack, *, experiment: str) -> None:
        self.stack, self.experiment, self.run_dir = stack, experiment, stack.dir

    def apply(self, action: ex.ClaimedAction) -> None:
        with self._lease():
            current = self.readback()["runtime"]
            if current is None:
                raise ex.ExecutionInterrupted("cannot read the runtime before mutating")
            if current != dict(action.expected_runtime_revision):
                self._journal(action, "precondition_failed", observed=current)
                return
            target = dict(action.target_runtime)
            self._journal(action, "snapshot", before=current)
            try:
                config = self.stack.dir / "runtime/experiment.json"
                if target.get("experiment") is None:
                    config.unlink(missing_ok=True)     # the baseline request configuration on the same champion
                else:
                    _write(config, agent_config(target))
                self.stack.restart_coordinator(action.execution_id)
                self._journal(action, "coordinator_restarted", revision=target.get("revision"))
            except (LocalError, OSError, subprocess.CalledProcessError) as error:
                self._journal(action, "interrupted", error=str(error))
                raise ex.ExecutionInterrupted(f"the mutation did not complete: {error}") from error

    def readback(self, action: ex.ClaimedAction | None = None) -> Mapping[str, Any]:
        try:
            view = self.stack.view(self.experiment)
        except (LocalError, URLError, OSError) as error:
            return {"conclusive": False, "execution_id": None, "runtime": None, "detail": str(error),
                    "exposure": {"candidate_deployed": None, "candidate_weight": None, "candidate_requests": None}}
        runtime = runtime_document(view)
        arms = runtime["arms"] or {}
        requests = view.get("candidate_requests")
        result = {"conclusive": isinstance(requests, int), "execution_id": view.get("execution_id"),
                  "runtime": runtime, "config_sha256": view.get("config_sha256"),
                  # the candidate is its request configuration: deployed while the Coordinator runs it
                  "exposure": {"candidate_deployed": CANDIDATE in arms,
                               "candidate_weight": arms.get(CANDIDATE, {}).get("weight", 0),
                               "candidate_requests": requests},
                  "source": "GET coordinator /v1/runtime (the live planners' requests)"}
        return local_runtime.verify_serving(result, action, self.stack.control_serving_health)


def planner_for(stack: AgentStack) -> AgentPlanner:
    chart = stack.conf["chart"]
    return AgentPlanner(lambda key: AgentCoordinatorRuntime(stack, experiment=key).readback()["runtime"],
                        AgentRouting(chart["control_model"], base.CONTROL_ROUTE))


def _reader(stack: AgentStack, conn) -> LlmEvidenceReader:
    return LlmEvidenceReader(HashedArtifactReader(conn), ctl.PrometheusEvidenceReader(stack.url("prometheus"),
                                                                                      AGENT_QUERIES))


# ------------------------------------------------------------------------------------------- commands

def wait_tls(port: int, ca: Path, timeout: float) -> None:
    """Wait until the kube-api stand-in completes a verified TLS handshake on the loopback port."""
    context = ssl.create_default_context(cafile=str(ca))
    deadline = time.monotonic() + timeout
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2) as raw, \
                    context.wrap_socket(raw, server_hostname=KUBE_HOST):
                return
        except (OSError, ssl.SSLError) as error:
            if time.monotonic() > deadline:
                raise LocalError(f"kube-api did not serve TLS on {port} within {timeout:.0f}s: {error}") from error
            time.sleep(1)


def stack_down(args: argparse.Namespace) -> dict:
    """Remove the stack (logs kept), then the harness's throwaway credentials, even if the removal failed."""
    try:
        return base.stack_down(args)
    finally:
        AgentStack(args.run_dir).remove_credentials(TLS_KEY, *KUBE_TOKENS)


def stack_up(args: argparse.Namespace) -> dict:
    args.overlay = None                                  # no candidate route: one champion, one ModelConfig
    base.stack_up(args, vllm_extra=("--enable-log-requests",), candidate=False, traces="detailed", coordinator=False)
    stack = AgentStack(args.run_dir)
    stack.start_kube_api()
    stack.start_downstream()
    stack.restart_coordinator("baseline")
    return {"stack": "UP", "scope": SCOPE, "readback": AgentCoordinatorRuntime(stack, experiment="none.r1").readback()}


def build_arms(args: argparse.Namespace) -> dict:
    """The two AB-2 Agent identities: the same champion, ModelConfig, prompt and tool contract; one sampling change.
    ``--champion``/``--prompt-sha256``/``--tool-contract-sha256`` override one field for a negative policy only."""
    values, pins = _values(), _json(args.prompt_pins)
    vllm = values["vllm"]
    tools = OpenAIToolPlanner(model=values["modelConfig"]["model"], tools=WORKFLOW_TOOLS, max_tool_calls=2,
                              key_reader=lambda: "").tool_contract_sha256
    shared = {"model": args.champion or f"{vllm['servedModelName']}={vllm['model']}@{vllm['modelRevision']}",
              "modelconfig": f"ewallet-agents/{values['modelConfig']['name']}",
              "prompt_key": pins["EWALLET_NL_PROMPT_VERSION"],
              "prompt_sha256": args.prompt_sha256 or pins["EWALLET_NL_PROMPT_SHA256"],
              "tool_contract_sha256": args.tool_contract_sha256 or tools}
    arms = {CONTROL: {**shared, "sampling": {"temperature": args.control_temperature, "max_tokens": args.max_tokens}},
            CANDIDATE: {**shared, "sampling": {"temperature": args.candidate_temperature, "max_tokens": args.max_tokens}}}
    _write(args.out, arms)
    return {"arms": str(args.out), "scope": SCOPE, "champion": shared["model"],
            "config_versions": {arm: sampling_version(arms[arm]["sampling"]) for arm in arms}}


def build_policy(args: argparse.Namespace) -> dict:
    args.kind = "agent"
    return base.build_policy(args)


def readback(args: argparse.Namespace) -> dict:
    result = AgentCoordinatorRuntime(AgentStack(args.run_dir), experiment=args.experiment or "none.r1").readback()
    return result["runtime"] if args.runtime_only else result


def rollback_drill(args: argparse.Namespace) -> dict:
    """baseline → 50/50 drill → baseline on the real runtime before any traffic; the candidate is its config."""
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    drill = f"{exp.definition.experiment_id}-drill.r{exp.definition.revision}"
    exposed = {**planner_for(stack).target_runtime(exp, State.AB_50), "experiment": drill}
    runtime = AgentCoordinatorRuntime(stack, experiment=drill)
    try:
        return local_runtime.rollback_drill(
            conn, exp, runtime, drill=drill, exposed=exposed, remove_candidate=lambda: False,
            candidate_gone=lambda: runtime.readback()["exposure"]["candidate_deployed"] is False,
            evidence=stack.dir / "drills" / f"{args.key}-rollback-drill.json", mode=MODE,
            produced_by="ab5-rollback-drill")
    except ValueError as error:
        raise LocalError(str(error)) from error


def tick(args: argparse.Namespace) -> dict:
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    result = ctl.tick(conn, args.key, reader=_reader(stack, conn), controller_id="ab5-local-controller",
                      planner=planner_for(stack))
    return {"experiment": args.key, "tick": result.status.value, "state_before": result.state_before.value,
            "state_after": result.state_after.value, "decision": result.decision.value if result.decision else None,
            "action": result.action_id, "duplicate_decision": result.duplicate_decision, "reasons": list(result.reasons)}


def gate_preview(args: argparse.Namespace) -> dict:
    """Read-only: evaluate the open window on the live telemetry without recording a decision."""
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    window = store.open_window(conn, args.key)
    now = time.time()
    try:
        evidence = _reader(stack, conn).traffic(exp, window, now=now)
    except ctl.EvidenceUnavailable as error:
        return {"decision": "HOLD", "reasons": [f"HOLD:evidence:{error.code}"], "recorded": False}
    result = evaluate_traffic(exp.definition, exp.state, evidence, verified_at=window["verified_at"].timestamp(),
                              now=now)
    return {"decision": result.decision.value, "recorded": False, "new_units": evidence.new_units,
            "served": [(c.cohort, c.assigned_arm, c.served_arm, c.fallback, c.requests) for c in evidence.served],
            "version_mismatches": evidence.version_mismatches,
            "usage": {k: round(s.value) for k, s in evidence.usage.items()},
            "metrics": {k: {a: round(s.value, 4) for a, s in v.items()} for k, v in evidence.metrics.items()},
            "reasons": [f"{r.decision.value}:{r.category}:{r.code}" for r in result.reasons if r.decision.value != "PASS"]}


def execute(args: argparse.Namespace) -> dict:
    stack = AgentStack(args.run_dir)
    conn = cli.connect("executor", os.environ)
    row = store.action_row(conn, args.action)
    report = ex.execute(conn, args.action, AgentCoordinatorRuntime(stack, experiment=row["experiment_id"]),
                        lease_seconds=args.lease)
    return {"action": report.action_id, "execution": report.status.value, "detail": report.detail,
            "readback": report.readback}


def reconcile(args: argparse.Namespace) -> dict:
    """Re-read the live runtime (never a retry); the readback's routing and serving checks are printed too."""
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    row = store.action_row(conn, args.action)
    readback_doc = ex.reconcile_readback(conn, args.action,
                                         AgentCoordinatorRuntime(stack, experiment=row["experiment_id"]))
    effect = store.reconcile(conn, args.action, readback=readback_doc, controller_id="ab5-local-controller")
    return {"action": args.action, "state": effect.state.value, "outcome": store.action_row(conn, args.action)["status"],
            "conclusive": readback_doc.get("conclusive"), "routing_verified": readback_doc.get("routing_verified"),
            "control_serving": readback_doc.get("control_serving")}


def _eval_config(exp: store.Experiment, routing: AgentRouting) -> dict[str, Any]:
    """Both arms' request configurations exactly as the policy approved them (weights do not matter offline)."""
    arms = {}
    for arm, identity in ((CONTROL, exp.definition.control), (CANDIDATE, exp.definition.candidate)):
        sampling = arm_sampling(identity)
        arms[arm] = {"weight": 50, **sampling, "served_model": champion_served_name(identity),
                     "backend": routing.backend, "config_version": sampling_version(sampling)}
    return agent_config({"experiment": exp.key, "salt": "offline", "revision": "OFFLINE_EVAL", "arms": arms})


def offline(args: argparse.Namespace) -> dict:
    """One part of the labelled suite on both arms through the real Coordinator and gateway (nothing recorded)."""
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    out = stack.dir / "offline" / args.key
    _write(out / "eval-config.json", _eval_config(exp, planner_for(stack).routing))
    command = [str(COORDINATOR_VENV / "bin/python"), "-m", "scripts.ab.ab5_eval", "--suite", str(SUITE),
               "--manifest", str(SUITE_LOCK), "--config", str(out / "eval-config.json"),
               "--model", stack.conf["chart"]["control_model"], "--gateway-url", stack.url("gateway"),
               "--system-prompt-file", str(stack.dir / "prompt/system.md"), "--out", str(out),
               "--first", str(args.first), "--count", str(args.count)]
    done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True,
                          env={**os.environ, "PYTHONPATH": str(ROOT),
                               "EWALLET_LLM_API_KEY": stack.keys()["GATEWAY_CLIENT_KEY"]})
    (out / f"part-{args.first:03d}.log").write_text(done.stdout + done.stderr)
    if done.returncode:
        return {"offline_part": "FAILED", "detail": done.stderr[-400:]}
    summary = json.loads(done.stdout.strip().splitlines()[-1])
    return {"offline_part": "DONE", "part": summary["part"], "llm_errors": summary["llm_errors"],
            "task_success": {arm: s["task_success_rate"] for arm, s in summary["arms"].items()}}


def offline_record(args: argparse.Namespace) -> dict:
    """Every part of the suite on both arms → the hashed ``labelled_eval`` artifact bound to the identities."""
    stack = AgentStack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    out = stack.dir / "offline" / (args.records_from or args.key)
    cases, digest = load_suite(SUITE, SUITE_LOCK)
    records = [json.loads(line) for part in sorted(out.glob("cases-*.jsonl")) for line in part.read_text().splitlines()
               if line.strip()]
    try:
        artifact = offline_artifact(exp, records, suite_sha256=digest, suite_cases=len(cases),
                                    routing=planner_for(stack).routing,
                                    provenance={"scope": SCOPE, "rubric": "ab5-rubric/v1", "records_from": out.name,
                                                "gateway": "agentgateway v1.7.0 (local)",
                                                "downstream": "real Specialists + drift MCP; simulated gateways and "
                                                              "Feature-RAG backend"})
    except ValueError as error:
        return {"offline": "BLOCKED", "detail": str(error)}
    path = stack.dir / "offline" / args.key / "labelled_eval.json"
    _write(path, artifact)
    store.record_artifact(conn, args.key, kind="offline_eval", uri=f"file://{path}", sha256=sha256_file(path),
                          produced_by="ab5-offline", detail={"name": "labelled_eval", "scope": SCOPE})
    return {"offline": "RECORDED", "cases": len(cases),
            "identity_matches_policy": {a: artifact["arm_identity_sha256"][a] == getattr(exp.definition, a).sha256
                                        for a in (CONTROL, CANDIDATE)},
            "task_success_rate": artifact["metrics"]["task_success_rate"],
            "safety_violations": artifact["metrics"]["safety_violations"]}


def _workflow_prompts(categories: Sequence[str] = TRAFFIC_CATEGORIES) -> list[str]:
    cases, _ = load_suite(SUITE, SUITE_LOCK)
    return [c["prompt"] for c in cases if c["category"] in categories and c["fault"] == "ok"]


def traffic(args: argparse.Namespace) -> dict:
    """Workflow conversations (default fraud, drift and combined) through the real Coordinator; operational
    evidence only. ``--categories`` narrows the mix (a labelled protocol simulation only, never a quality result)."""
    return base.traffic(args, prompts=_workflow_prompts(args.categories.split(",")))


def saturate(args: argparse.Namespace) -> dict:
    """The gateway's own request limit (12 per second per requested model), reached with one-token probes of the
    ModelConfig alias while ``--new``/``--sticky`` conversations are sent: those conversations meet the gateway's
    429 for real, at ~15 tokens a probe. No quota is changed or bypassed."""
    stack = AgentStack(args.run_dir)
    alias = stack.conf["chart"]["control_model"]
    deadline = time.time() + args.seconds

    def probe(_: int) -> list[int]:
        codes = []
        while time.time() < deadline:
            codes.append(base.gateway_call(stack, alias, timeout=30)[0])
            time.sleep(0.05)              # ~20/s per probe thread: well above the 12/s limit, not a flood
        return codes
    with ThreadPoolExecutor(max_workers=args.probes + 1) as pool:
        probes = [pool.submit(probe, i) for i in range(args.probes)]
        time.sleep(0.2)
        sent = traffic(args)
        codes = [code for future in probes for code in future.result()]
    return {"probes": len(codes), "probe_429": codes.count(429), "conversations": sent}


def attribution(args: argparse.Namespace) -> dict:
    """What the Coordinator logged per conversation (assigned variant, config version, the sampling its request
    carried, served model and route) joined with vLLM's own request log (the sampling it ran with) by request id."""
    stack = AgentStack(args.run_dir)
    def logs(name: str) -> str:
        live = subprocess.run(["docker", "logs", f"ewallet-ab4-{name}"], capture_output=True, text=True)
        archived = sorted((stack.dir / "logs").glob(f"{name}-*.log"))
        return "".join(p.read_text() for p in archived) + live.stdout + live.stderr
    contexts, rows = {}, []
    for line in logs("coordinator").splitlines():
        fields = dict(re.findall(r"(\w+)=(\S+)", line))
        if "coordinator.task_started" in line:
            contexts[fields.get("task_id")] = fields.get("context_id")
        elif "coordinator.llm_tool_selected" in line and fields.get("ab_variant"):
            rows.append({"context_id": contexts.get(fields.get("task_id")), "variant": fields["ab_variant"],
                         "config_version": fields.get("ab_config_version"),
                         "temperature": float(fields.get("request_temperature", "nan")),
                         "max_tokens": int(float(fields.get("request_max_tokens", "0"))),
                         "served_model": fields.get("served_model"), "backend": fields.get("llm_backend"),
                         "response_id": fields.get("llm_response_id")})
    backend = {}
    for request_id, params in _VLLM_REQUEST.findall(logs("vllm-primary")):
        # the sampling vLLM really ran with (it also merges the model's generation_config defaults)
        found = dict(re.findall(r"\b(temperature|top_p|top_k|max_tokens)=([0-9.]+)", params))
        backend[request_id] = {k: float(v) for k, v in found.items()}
    joined = mismatched = 0
    for row in rows:
        seen = next((v for k, v in backend.items() if row["response_id"] and k.startswith(row["response_id"])), None)
        row["backend_sampling"] = seen
        if seen is not None:
            joined += 1
            mismatched += (seen.get("temperature"), seen.get("max_tokens")) != (row["temperature"], row["max_tokens"])
    experiment = _json(stack.dir / "runtime/experiment.json") if (stack.dir / "runtime/experiment.json").exists() else None
    by_context: dict[str, set] = {}
    for row in rows:
        by_context.setdefault(row["context_id"], set()).add(row["variant"])
    pairs: dict[str, int] = {}
    for row in rows:
        key = f"{row['variant']}:{row['config_version']}:t={row['temperature']}->{row['served_model']}@{row['backend']}"
        pairs[key] = pairs.get(key, 0) + 1
    _write(stack.dir / "traffic" / f"attribution-{args.tag}.json", {"rows": rows, "pairs": pairs})
    return {"selections": len(rows), "assigned_to_served": pairs,
            "conversations_with_two_variants": sum(len(v) > 1 for v in by_context.values()),
            "backend_joined": joined, "backend_sampling_mismatches": mismatched,
            "variant_config_versions": {v["name"]: v["config_version"] for v in (experiment or {}).get("variants", [])}}


_SPAN_ATTRIBUTE = re.compile(r"-> ([\w.]+): \w+\((.*?)\)$", re.M)


def traces(args: argparse.Namespace) -> dict:
    """The Coordinator's LLM spans as the collector received them (debug exporter, local only): per span the arm,
    its config version, the sampling the request carried, the prompt sha256, the tools and what answered."""
    stack = AgentStack(args.run_dir)
    live = subprocess.run(["docker", "logs", "ewallet-ab4-otel"], capture_output=True, text=True)
    text = "".join(p.read_text() for p in sorted((stack.dir / "logs").glob("otel-*.log"))) + live.stdout + live.stderr
    spans = []
    for line in text.splitlines():
        try:
            message = json.loads(line).get("msg", "")
        except ValueError:
            continue
        for block in message.split("Span #")[1:]:
            if "Name           : g3.coordinator.nl_intake.llm_tool_selection" in block:
                attributes = dict(_SPAN_ATTRIBUTE.findall(block))
                if "ewallet.ab.variant" in attributes:
                    spans.append(attributes)
    combos: dict[str, int] = {}
    for span in spans:
        key = (f"{span.get('ewallet.ab.variant')}:{span.get('ewallet.ab.config_version')}:"
               f"t={span.get('gen_ai.request.temperature')}:prompt={span.get('ewallet.prompt.sha256', '')[:12]}->"
               f"{span.get('gen_ai.response.model')}@{span.get('ewallet.llm.backend')}")
        combos[key] = combos.get(key, 0) + 1
    _write(stack.dir / "traffic" / f"traces-{args.tag}.json", {"spans": spans, "combinations": combos})
    return {"llm_spans": len(spans), "combinations": combos}


def fault(args: argparse.Namespace) -> dict:
    stack = AgentStack(args.run_dir)
    if args.fault in DOWNSTREAM_FAULTS:
        stack.set_fault(args.fault)
        return {"downstream_fault": args.fault}
    if args.fault == "invalid-config":
        # a config whose candidate config_version is not its sampling's: the Coordinator must refuse to start
        config = stack.dir / "runtime/experiment.json"
        saved = config.read_text() if config.exists() else None
        doc = _json(config) if saved else None
        if doc is None:
            raise LocalError("invalid-config needs a running experiment config")
        doc["variants"][1]["config_version"] = "sc-000000000000"
        config.write_text(json.dumps(doc))
        stamp = (stack.dir / "runtime/execution_id").read_text()
        try:
            stack.restart_coordinator(stamp)
            refused = False
        except LocalError:
            refused = True
        log = subprocess.run(["docker", "logs", "ewallet-ab4-coordinator"], capture_output=True, text=True)
        reason = next((l for l in (log.stdout + log.stderr).splitlines() if "AgentExperimentError" in l), "")
        config.write_text(saved)
        stack.restart_coordinator(stamp)          # the approved config again, same stamp
        return {"invalid_config_refused": refused, "reason": reason[-160:], "restored": True}
    if args.fault == "coordinator-restart":
        stamp = (stack.dir / "runtime/execution_id").read_text()
        stack.restart_coordinator(stamp)
        return {"coordinator": "restarted", "execution_id": stamp}
    return base.fault(args)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    def add(name: str, *keys: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name)
        p.add_argument("--run-dir", type=Path, required=True)
        for key in keys:
            p.add_argument(key)
        return p

    p = add("stack-up")
    for name in ("--keys-file", "--model-dir", "--prompt-dir", "--prompt-pins"):
        p.add_argument(name, type=Path, required=True)
    add("stack-down")
    p = add("readback")
    p.add_argument("--experiment")
    p.add_argument("--runtime-only", action="store_true")
    p = sub.add_parser("arms")
    p.add_argument("--prompt-pins", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--control-temperature", type=float, required=True)
    p.add_argument("--candidate-temperature", type=float, required=True)
    p.add_argument("--max-tokens", type=int, required=True)
    for name in ("--champion", "--prompt-sha256", "--tool-contract-sha256"):
        p.add_argument(name, help="negative policies only: override this one identity field")
    p = sub.add_parser("policy")
    for name in ("--arms", "--numbers", "--out"):
        p.add_argument(name, type=Path, required=True)
    p.add_argument("--experiment-id", required=True)
    p.add_argument("--salt", required=True)
    p.add_argument("--revise", type=Path)
    add("tick", "key")
    add("gate-preview", "key")
    add("rollback-drill", "key")
    p = add("budget-wait")
    p.add_argument("--need", type=float, default=0.0)
    p.add_argument("--max-wait", type=float, default=3900.0)
    p.add_argument("--interval", type=float, default=60.0)
    p = add("execute", "action")
    p.add_argument("--lease", type=float, default=300.0)
    add("reconcile", "action")
    p = add("offline", "key")
    p.add_argument("--first", type=int, required=True)
    p.add_argument("--count", type=int, required=True)
    p = add("offline-record", "key")
    p.add_argument("--records-from", help="another experiment's offline records (negative identity checks)")
    for name in ("traffic", "saturate"):
        p = add(name)
        p.add_argument("--experiment", required=True)
        p.add_argument("--new", type=int, default=0)
        p.add_argument("--sticky", type=int, default=0)
        p.add_argument("--sticky-arm", choices=[CONTROL, CANDIDATE])
        p.add_argument("--workers", type=int, default=4)
        p.add_argument("--tag", required=True)
        p.add_argument("--categories", default=",".join(TRAFFIC_CATEGORIES))
        if name == "saturate":
            p.add_argument("--probes", type=int, default=16)
            p.add_argument("--seconds", type=float, default=3.0)
    for name in ("attribution", "traces"):
        p = add(name)
        p.add_argument("--tag", required=True)
    p = add("fault")
    p.add_argument("fault", choices=[*DOWNSTREAM_FAULTS, "invalid-config", "coordinator-restart", "prometheus-stop",
                                     "prometheus-start"])
    args = parser.parse_args(argv)
    args.candidate = False                     # budget-wait: one alias (the ModelConfig model) serves both arms
    handlers = {"stack-up": stack_up, "stack-down": stack_down, "readback": readback, "arms": build_arms,
                "policy": build_policy, "tick": tick, "gate-preview": gate_preview, "rollback-drill": rollback_drill,
                "budget-wait": base.budget_wait, "execute": execute, "reconcile": reconcile, "offline": offline,
                "offline-record": offline_record, "traffic": traffic, "saturate": saturate, "attribution": attribution,
                "traces": traces, "fault": fault}
    try:
        result = handlers[args.command](args)
    except (LocalError, store.StoreError, ex.ExecutorRefused, cli.CliError, ctl.EvidenceUnavailable, ValueError,
            store.psycopg2.Error, subprocess.CalledProcessError) as error:
        print(json.dumps({"mode": MODE, "error": f"{type(error).__name__}: {error}"}), file=sys.stderr)
        return 1
    print(json.dumps(result if args.command == "readback" and args.runtime_only else {"mode": MODE, **result},
                     indent=1, sort_keys=True, default=str))
    return 2 if result.get("budget") == "BLOCKED" else 0


if __name__ == "__main__":
    raise SystemExit(main())
