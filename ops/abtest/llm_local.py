"""AB-4 local rehearsal: the LLM inference A/B on real local processes. Never GKE, never a shared service.

Isolated Docker network ``ab4net`` (a fixed address per container, see ``ADDRESSES``); every container is
labelled ``ewallet.io/ab4=disposable``, binds loopback ports only and uses the in-cluster DNS names its real
configuration expects (network aliases), so the Coordinator keeps its compiled-in approved gateway URL:

* ``vllm-primary.ewallet-agents.svc.cluster.local`` — REAL Qwen3-0.6B on CPU vLLM (pinned image and weights).
* ``vllm-candidate.ewallet-agents.svc.cluster.local`` — the candidate backend. Locally a PROTOCOL SIMULATION
  (``scripts/ab/llm_candidate_sim.py``, served model ``ab4-protocol-sim``); Qwen3-8B on an L4 is GKE_NOT_RUN.
* ``agentgateway.ewallet-agents.svc.cluster.local:3000`` — REAL agentgateway v1.7.0 with the chart-rendered
  config (API key strict; the entry listener on 3000 as the Service maps it).
* ``otel-collector`` (chart-rendered config) → Prometheus (job ``otel-collector``) and the backends' own
  ``/metrics`` (job ``llm-backends``, static ``arm`` labels).
* ``fraud-coordinator`` — the REAL BYO Coordinator (repository code in its own uv environment), Redis for
  idempotency (db 2) and sticky assignments (db 1), the pinned system prompt mounted when given.

``LocalCoordinatorRuntime`` is the real local ``RuntimeExecutor``: precondition on the live ``/v1/runtime``,
journal, the experiment config as ``EWALLET_AGENT_AB_CONFIG``, a Coordinator restart stamped with the action's
``execution_id`` (the local stand-in for a Deployment rollout), readback.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import uuid

from ops.abtest import cli, local_runtime
from ops.abtest.local_runtime import LocalRuntimeBase
from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.evaluate import CANDIDATE, CONTROL, evaluate_traffic
from ops.abtest.llm import LLM_QUERIES, LlmEvidenceReader, LlmPlanner, Routing, offline_artifact, runtime_document
from ops.abtest.ml import HashedArtifactReader
from ops.abtest.policy import ExperimentDefinition
from ops.abtest.ml_local import PROM_IMAGE, REDIS_IMAGE, LocalError, _docker, _http, _json, _write, sha256_file
from ops.abtest.state import ActionKind, State

from ai_platform.inference.ab_assignment import RedisAssignmentStore
from ai_platform.llm_agent.nl_intake import BACKEND_HEADER
from ai_platform.llm_agent.agent_ab import ARM_OF

import yaml

MODE = "LOCAL_REAL_PROCESSES"
ROOT = Path(__file__).resolve().parents[2]
LABEL = "ewallet.io/ab4=disposable"
NET = "ab4net"
# A fixed address per container, as a Kubernetes Service keeps its ClusterIP: a container started while a backend
# is stopped must not take the backend's address (the gateway keeps the address it resolved). Dynamic addresses
# come from the upper half only.
SUBNET, DYNAMIC_RANGE = "172.31.44.0/24", "172.31.44.128/25"
ADDRESSES = {name: f"172.31.44.{10 + i}" for i, name in enumerate(
    ("redis", "vllm-primary", "agentgateway", "otel", "prometheus", "candidate-sim", "coordinator", "downstream",
     "kube-api"))}
NS = "ewallet-agents.svc.cluster.local"
RUNTIME_IMAGE = "postgres:17"     # a glibc base only: runs the repository's own uv environments read-only
PORTS = {"vllm": 18501, "candidate": 18502, "gateway": 18503, "gateway_metrics": 18504, "otel": 18505,
         "prometheus": 18507, "redis": 18508, "coordinator": 18510}
CHART = ROOT / "infra/helm/llm-agent-platform"
LOCAL_PROFILE = CHART / "values-local.yaml"
SIM = ROOT / "scripts/ab/llm_candidate_sim.py"
CONTROL_ROUTE = "primary"          # the agentgateway route label of the ModelConfig backend (chart)
TELEMETRY_FRESH_S = 60.0
LOCAL_OVERLAY = CHART / "c7/llm-ab4-local-sim.yaml"
# Host-resource override for the laptop (not a serving parameter): the chart's ``auto`` binding pins vLLM's
# OpenMP pool to one core on this host; latency measured here is never a GKE number.
LOCAL_VLLM_THREADS = {"OMP_NUM_THREADS": "4", "VLLM_CPU_OMP_THREADS_BIND": "12-15"}
EXPERIMENT_KEY = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$")


def render(template: str, overlay: Path | None = None) -> list[dict]:
    """``helm template`` of one chart template with the local profile (and the experiment overlay)."""
    command = ["helm", "template", "ab4", str(CHART), "-f", str(LOCAL_PROFILE), "--show-only", template,
               "--set", "otelCollector.enabled=true"]
    if overlay:
        command += ["-f", str(overlay)]   # later values files override earlier ones
    done = subprocess.run(command, capture_output=True, text=True)
    if done.returncode:
        raise LocalError(f"helm template {template}: {done.stderr.strip()[-300:]}")
    return [doc for doc in yaml.safe_load_all(done.stdout) if doc]


def chart_runtime(overlay: Path | None) -> dict[str, Any]:
    """Everything the chart owns: images, the vLLM primary container, the gateway and collector configs,
    the experiment's candidate route and alias (none without an overlay: AB-5 adds no route), the control
    (ModelConfig) model and the Coordinator identity."""
    vllm = next(d for d in render("templates/vllm.yaml") if d["kind"] == "Deployment"
                and d["metadata"]["name"] == "vllm-primary")["spec"]["template"]["spec"]["containers"][0]
    gateway = render("templates/agentgateway.yaml", overlay)
    otel = render("templates/otel-collector.yaml")
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    experiment = yaml.safe_load(overlay.read_text())["modelExperiments"] if overlay else None
    container = lambda docs, kind: next(d for d in docs if d["kind"] == kind)  # noqa: E731
    return {
        "vllm": {"image": vllm["image"], "args": vllm["args"],
                 "env": {e["name"]: e["value"] for e in vllm["env"] if "value" in e}},
        "gateway": {"image": container(gateway, "Deployment")["spec"]["template"]["spec"]["containers"][0]["image"],
                    "config": container(gateway, "ConfigMap")["data"]["config.yaml"]},
        "otel": {"image": container(otel, "Deployment")["spec"]["template"]["spec"]["containers"][0]["image"],
                 "config": container(otel, "ConfigMap")["data"]["config.yaml"]},
        "control_model": values["modelConfig"]["model"],
        "candidate_alias": experiment["virtualModels"][0]["name"] if experiment else None,
        "candidate_backend": experiment["models"][0]["backendLabel"] if experiment else None,
        "candidate_served_model": experiment["models"][0]["servedModel"] if experiment else None,
        "idempotency": values["idempotencyRedis"]["coordinator"],
    }


def local_gateway_config(config: str) -> str:
    """The k8s Service maps port 3000 to the container's authenticated entry (4000); without a Service the
    container keeps that contract itself: entry on 3000 (API key strict), the internal LLM listener on 3001."""
    if config.count("port: 4000") != 1 or config.count("port: 3000") != 1 or config.count("host: 127.0.0.1:3000") != 1:
        raise LocalError("the rendered agentgateway config no longer has the expected listener layout")
    return config.replace("port: 3000", "port: 3001").replace("host: 127.0.0.1:3000", "host: 127.0.0.1:3001") \
        .replace("port: 4000", "port: 3000")


class Stack:
    def __init__(self, run_dir: Path) -> None:
        self.dir = run_dir.resolve()
        self.conf = _json(self.dir / "stack.json") if (self.dir / "stack.json").exists() else {}

    def keys(self) -> dict[str, str]:
        out = {}
        for line in Path(self.conf["keys_file"]).read_text().splitlines():
            name, _, value = line.partition("=")
            out[name] = value
        return out

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{PORTS[name]}"

    def running(self, name: str) -> bool:
        return _docker("ps", "-q", "--filter", f"name=^ewallet-ab4-{name}$", check=False) != ""

    def stop(self, name: str) -> bool:
        """Remove a container, keeping its log as evidence (``<run>/logs/<name>-<ns>.log``)."""
        was = self.running(name)
        logs = subprocess.run(["docker", "logs", f"ewallet-ab4-{name}"], capture_output=True, text=True)
        if logs.returncode == 0 and (logs.stdout or logs.stderr):
            (self.dir / "logs").mkdir(parents=True, exist_ok=True)
            (self.dir / "logs" / f"{name}-{time.time_ns()}.log").write_text(logs.stdout + logs.stderr)
        _docker("rm", "-f", f"ewallet-ab4-{name}", check=False)
        return was

    def run(self, name: str, image: str, args: Sequence[str] = (), *, alias: str | None = None,
            port: tuple[int, int] | None = None, env: Mapping[str, str] | None = None,
            mounts: Sequence[str] = (), extra: Sequence[str] = ()) -> None:
        command = ["run", "-d", "--name", f"ewallet-ab4-{name}", "--label", LABEL, "--network", NET]
        if alias:
            command += ["--network-alias", alias]
        if name in ADDRESSES:
            command += ["--ip", ADDRESSES[name]]
        if port:
            command += ["-p", f"127.0.0.1:{port[0]}:{port[1]}"]
        for key in (env or {}):
            command += ["-e", key]
        for mount in mounts:
            command += ["-v", mount]
        _docker(*command, *extra, image, *args, check=True) if not env else subprocess.run(
            ["docker", *command, *extra, image, *args], env={**os.environ, **env}, check=True, capture_output=True)

    def python_container(self, name: str, venv: str, module_args: Sequence[str], *, alias: str, port: tuple[int, int],
                         env: Mapping[str, str], mounts: Sequence[str] = (), limits: Sequence[str] = ()) -> None:
        python = Path(venv) / "bin/python"
        # uv's managed-python directory: the venv links through a version alias (cpython-3.12-...) to it
        interpreter = Path(os.path.realpath(python)).parents[2]
        self.run(name, RUNTIME_IMAGE, ["-m", *module_args], alias=alias, port=port,
                 env={"PYTHONPATH": str(ROOT), "HOME": "/tmp", "PYTHONDONTWRITEBYTECODE": "1", **env},
                 mounts=[f"{interpreter}:{interpreter}:ro", f"{Path(venv).resolve()}:{Path(venv).resolve()}:ro",
                         f"{ROOT}:{ROOT}:ro", *mounts],
                 extra=["--user", f"{os.getuid()}:{os.getgid()}", "--workdir", str(ROOT), "--entrypoint", str(python),
                        *limits])

    # --- components
    def start_candidate(self) -> None:
        self.stop("candidate-sim")
        sim_dir = self.dir / "sim"
        sim_dir.mkdir(parents=True, exist_ok=True)
        (sim_dir / "fault.json").write_text('{"mode": "ok"}')
        os.chmod(sim_dir, 0o777)
        venv = str(ROOT / "infra/docker/llm-agent-tooling/.venv")
        python = Path(venv) / "bin/python"
        interpreter = Path(os.path.realpath(python)).parents[1]
        self.run("candidate-sim", RUNTIME_IMAGE, [str(SIM), "--port", "8000",
                                                  "--fault-file", "/sim/fault.json"],
                 alias=f"vllm-candidate.{NS}", port=(PORTS["candidate"], 8000),
                 mounts=[f"{interpreter}:{interpreter}:ro", f"{ROOT}:{ROOT}:ro", f"{sim_dir}:/sim"],
                 extra=["--user", f"{os.getuid()}:{os.getgid()}", "--entrypoint", str(Path(os.path.realpath(python))),
                        "--cpus", "1", "--memory", "256m"])
        wait_http(f"{self.url('candidate')}/v1/models", 60)

    def control_serving_health(self) -> local_runtime.ServingHealth:
        """The control end to end: one bounded completion on the ModelConfig alias through the real gateway (the
        Coordinator's own path) must answer 200 from the control's served model on its route, and the control
        backend's scrape must be fresh and up. A 429/503/timeout or another identity is not a recovery."""
        status, served, route = gateway_call(self, self.conf["chart"]["control_model"], timeout=170.0)
        expected = yaml.safe_load((CHART / "values.yaml").read_text())["vllm"]["servedModelName"]
        checks: dict[str, Any] = {"status": status, "served_model": served, "route": route,
                                  "expected": [expected, CONTROL_ROUTE]}
        problem = {429: "rate_limited", 0: "timeout", 504: "timeout"}.get(status, "" if status == 200 else "unavailable")
        if not problem and (served, route) != (expected, CONTROL_ROUTE):
            problem = "identity_mismatch"
        try:
            up = 'up{job="llm-backends",arm="control"}'
            code, body = _http(self.url("prometheus") + "/api/v1/query?" +
                               urlencode({"query": f"timestamp({up}) and {up} == 1"}))
            seen = [float(r["value"][1]) for r in body["data"]["result"]] if code == 200 else []
        except (URLError, OSError, KeyError, TypeError, ValueError):
            seen = []
        checks["telemetry_age_s"] = round(time.time() - max(seen), 1) if seen else None
        if not problem and (not seen or time.time() - max(seen) > TELEMETRY_FRESH_S):
            problem = "telemetry_unavailable"
        return local_runtime.ServingHealth(not problem, problem, checks)

    def assigned_arm(self, experiment: str, context_id: str) -> str | None:
        """The arm the Coordinator stored for a conversation (read-only ``GET`` of the sticky assignment)."""
        stored = _docker("exec", "-e", f"REDISCLI_AUTH={self.keys()['REDIS_PASSWORD']}", "ewallet-ab4-redis",
                         "redis-cli", "-n", "1", "GET", RedisAssignmentStore.unit_key(experiment, context_id))
        return ARM_OF.get(json.loads(stored)[0]) if stored else None

    def candidate_probe(self) -> bool | None:
        if not self.running("candidate-sim"):
            return False
        try:
            _http(f"{self.url('candidate')}/v1/models", timeout=3)
            return True                       # any answer: the backend is deployed
        except (URLError, OSError):
            return None

    def coordinator_env(self, execution_id: str) -> dict[str, str]:
        keys, chart = self.keys(), self.conf["chart"]
        env = {"EWALLET_NL_INTAKE_ENABLED": "true", "EWALLET_LLM_API_KEY": keys["GATEWAY_CLIENT_KEY"],
               "EWALLET_LLM_MODEL": chart["control_model"],
               "EWALLET_IDEMPOTENCY_TENANT": chart["idempotency"]["tenant"],
               "EWALLET_IDEMPOTENCY_PRINCIPAL": chart["idempotency"]["principal"],
               # the production stores require an authenticated Redis (password from the mode-600 keys file)
               "EWALLET_IDEMPOTENCY_REDIS_URL": f"redis://:{keys['REDIS_PASSWORD']}@redis:6379/2",
               "EWALLET_AB_ASSIGNMENT_REDIS_URL": f"redis://:{keys['REDIS_PASSWORD']}@redis:6379/1",
               "EWALLET_RUNTIME_EXECUTION_ID": execution_id, "EWALLET_OTEL_METRICS_ENABLED": "true",
               "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "http://otel-collector:4317",
               "EWALLET_OTEL_METRICS_INTERVAL_MS": "5000", "EWALLET_AGENT_PORT": "8080"}
        prompt = self.dir / "prompt/prompt.json"
        if prompt.exists():
            pins = _json(self.dir / "prompt-pins.json")
            env.update({"EWALLET_NL_PROMPT_SOURCE": "langfuse", **pins})
        config = self.dir / "runtime/experiment.json"
        if config.exists():
            env["EWALLET_AGENT_AB_CONFIG"] = config.read_text().strip()
        return env

    def coordinator_mounts(self) -> list[str]:
        return [f"{self.dir / 'prompt'}:/var/run/ewallet/prompt:ro"] if (self.dir / "prompt").exists() else []

    def restart_coordinator(self, execution_id: str) -> None:
        self.stop("coordinator")
        (self.dir / "runtime").mkdir(parents=True, exist_ok=True)
        (self.dir / "runtime/execution_id").write_text(execution_id)
        mounts = self.coordinator_mounts()
        self.python_container("coordinator", str(ROOT / "infra/docker/g3-byo-coordinator/.venv"),
                              ["ai_platform.llm_agent.byo_coordinator"], alias=f"fraud-coordinator.{NS}",
                              port=(PORTS["coordinator"], 8080), env=self.coordinator_env(execution_id),
                              mounts=mounts, limits=["--cpus", "2", "--memory", "1g"])
        wait_http(f"{self.url('coordinator')}/ready", 120)

    def view(self, experiment: str | None) -> Mapping[str, Any]:
        query = f"?experiment={experiment}" if experiment and EXPERIMENT_KEY.fullmatch(experiment) else ""
        status, body = _http(self.url("coordinator") + "/v1/runtime" + query)
        if status != 200 or not isinstance(body, Mapping):
            raise LocalError(f"/v1/runtime answered {status}")
        return body


def wait_http(url: str, timeout: float) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if _http(url, timeout=3)[0] in (200, 401):
                return
        except (URLError, OSError, LocalError):
            pass
        time.sleep(1)
    raise LocalError(f"{url} not ready after {timeout:.0f}s")


def experiment_config(target: Mapping[str, Any]) -> dict[str, Any]:
    """The Coordinator's ``EWALLET_AGENT_AB_CONFIG`` for one planned runtime document."""
    arms = target["arms"]
    variant = {CONTROL: "baseline", CANDIDATE: "candidate"}
    return {"experiment_id": target["experiment"], "salt": target["salt"], "kind": "llm", "sticky": True,
            "revision": target["revision"], "initialize_exposure": target["revision"] == "PREPARED",
            "variants": [{"name": variant[arm], "weight": arms[arm]["weight"], "model": arms[arm]["alias"],
                          "temperature": arms[arm]["temperature"], "max_tokens": arms[arm]["max_tokens"],
                          "served_model": arms[arm]["served_model"], "backend": arms[arm]["backend"]}
                         for arm in (CONTROL, CANDIDATE)]}


class LocalCoordinatorRuntime(LocalRuntimeBase):
    executor_id = "ab4-local-executor"

    def __init__(self, stack: Stack, *, experiment: str) -> None:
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
                    config.unlink(missing_ok=True)
                else:
                    if action.kind is ActionKind.PREPARE or not self.stack.running("candidate-sim"):
                        self.stack.start_candidate()
                        self._journal(action, "candidate_backend_started", backend="protocol-simulation")
                    _write(config, experiment_config(target))
                self.stack.restart_coordinator(action.execution_id)
                self._journal(action, "coordinator_restarted", revision=target.get("revision"))
                if action.kind is ActionKind.CLEANUP:
                    self.stack.stop("candidate-sim")
                    self._journal(action, "candidate_removed")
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
        probe = self.stack.candidate_probe()
        weight = (runtime["arms"] or {}).get(CANDIDATE, {}).get("weight", 0) if runtime["arms"] else 0
        requests = view.get("candidate_requests")
        result = {"conclusive": probe is not None and isinstance(requests, int), "execution_id": view.get("execution_id"),
                  "runtime": runtime, "config_sha256": view.get("config_sha256"),
                  "exposure": {"candidate_deployed": None if probe is None else bool(probe or weight > 0),
                               "candidate_weight": weight, "candidate_requests": requests},
                  "source": "GET coordinator /v1/runtime + candidate backend probe"}
        return local_runtime.verify_serving(result, action, self.stack.control_serving_health)


# ------------------------------------------------------------------------------------------- commands

def stack_up(args: argparse.Namespace, *, vllm_extra: Sequence[str] = (), candidate: bool = True,
             traces: str = "basic", coordinator: bool = True) -> dict:
    """The shared local stack. AB-5 (``ops.abtest.agent_local``) reuses it with: extra vLLM flags (request logging),
    no candidate backend scrape (one champion serves both arms), detailed collector traces and its own Coordinator."""
    stack = Stack(args.run_dir)
    if stack.conf:
        raise LocalError(f"{stack.dir} already holds a stack")
    if _docker("ps", "-aq", "--filter", f"label={LABEL}"):
        raise LocalError("an AB-4 container already exists: stack-down it first")
    stack.dir.mkdir(parents=True, exist_ok=True)
    chart = chart_runtime(args.overlay)
    (stack.dir / "config").mkdir(parents=True, exist_ok=True)
    (stack.dir / "config/agentgateway.yaml").write_text(local_gateway_config(chart["gateway"]["config"]))
    otel = chart["otel"]["config"]
    if traces != "basic":   # local evidence only: the debug exporter prints span attributes (redaction still applies)
        if otel.count("verbosity: basic") != 1:
            raise LocalError("the rendered collector config no longer has one debug exporter")
        otel = otel.replace("verbosity: basic", f"verbosity: {traces}")
    (stack.dir / "config/otel-collector.yaml").write_text(otel)
    for path in (stack.dir / "config").iterdir():
        os.chmod(path, 0o644)
    conf = {"keys_file": str(args.keys_file), "model_dir": str(args.model_dir),
            "overlay": str(args.overlay) if args.overlay else None,
            "chart": {k: v for k, v in chart.items() if k not in ("gateway", "otel")} | {
                "gateway_image": chart["gateway"]["image"], "otel_image": chart["otel"]["image"]},
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    _write(stack.dir / "stack.json", conf)
    stack.conf = conf
    keys = stack.keys()
    if not _docker("network", "ls", "-q", "--filter", f"name=^{NET}$", check=False):
        _docker("network", "create", "--label", LABEL, "--subnet", SUBNET, "--ip-range", DYNAMIC_RANGE, NET)
    stack.run("redis", REDIS_IMAGE, ["sh", "-ec", 'exec redis-server --requirepass "$REDIS_PASSWORD" --save "" '
                                     "--appendonly no"], alias="redis", port=(PORTS["redis"], 6379),
              env={"REDIS_PASSWORD": keys["REDIS_PASSWORD"]}, extra=["--tmpfs", "/data"])
    vllm = chart["vllm"]
    model_mount = f"{args.model_dir}:/models/{Path(vllm['args'][vllm['args'].index('--model') + 1]).parts[2]}:ro"
    stack.run("vllm-primary", vllm["image"], [*vllm["args"], *vllm_extra], alias=f"vllm-primary.{NS}",
              port=(PORTS["vllm"], 8000),
              env={**vllm["env"], **LOCAL_VLLM_THREADS, "VLLM_API_KEY": keys["VLLM_API_KEY"]},
              mounts=[model_mount], extra=["--cpuset-cpus", "12-16", "--memory", "6g", "--shm-size", "1g"])
    stack.run("agentgateway", chart["gateway"]["image"], ["-f", "/config/config.yaml"], alias=f"agentgateway.{NS}",
              port=(PORTS["gateway"], 3000),
              env={"VLLM_API_KEY": keys["VLLM_API_KEY"], "GATEWAY_CLIENT_KEY": keys["GATEWAY_CLIENT_KEY"]},
              mounts=[f"{stack.dir / 'config/agentgateway.yaml'}:/config/config.yaml:ro"],
              extra=["-p", f"127.0.0.1:{PORTS['gateway_metrics']}:15020", "--cpus", "1", "--memory", "256m"])
    stack.run("otel", chart["otel"]["image"], ["--config=/conf/config.yaml"], alias="otel-collector",
              port=(PORTS["otel"], 8889), mounts=[f"{stack.dir / 'config/otel-collector.yaml'}:/conf/config.yaml:ro"],
              extra=["--cpus", "1", "--memory", "512m"])
    prom = {"global": {"scrape_interval": "5s", "evaluation_interval": "5s"}, "scrape_configs": [
        {"job_name": "otel-collector", "static_configs": [{"targets": ["otel-collector:8889"]}]},
        {"job_name": "llm-backends", "static_configs": [
            {"targets": [f"vllm-primary.{NS}:8000"], "labels": {"arm": CONTROL}},
            *([{"targets": [f"vllm-candidate.{NS}:8000"], "labels": {"arm": CANDIDATE}}] if candidate else [])]},
        {"job_name": "agentgateway", "static_configs": [{"targets": [f"agentgateway.{NS}:15020"]}]}]}
    _write(stack.dir / "prometheus/prometheus.json", prom)
    os.chmod(stack.dir / "prometheus", 0o755)
    start_prometheus(stack)
    if args.prompt_dir:
        subprocess.run(["cp", "-r", str(args.prompt_dir), str(stack.dir / "prompt")], check=True)
        _write(stack.dir / "prompt-pins.json", _json(args.prompt_pins))
    wait_http(f"{stack.url('vllm')}/health", 600)
    if not coordinator:
        return {"stack": "UP"}
    stack.restart_coordinator("baseline")
    return {"stack": "UP", "readback": LocalCoordinatorRuntime(stack, experiment="none.r1").readback()}


def start_prometheus(stack: Stack) -> None:
    stack.run("prometheus", PROM_IMAGE, ["--config.file=/etc/ab4/prometheus.json", "--storage.tsdb.path=/prometheus"],
              port=(PORTS["prometheus"], 9090), mounts=[f"{stack.dir / 'prometheus'}:/etc/ab4:ro"],
              extra=["--tmpfs", "/prometheus:rw,mode=1777"])
    wait_http(f"{stack.url('prometheus')}/-/ready", 60)


def stack_down(args: argparse.Namespace) -> dict:
    names = _docker("ps", "-a", "--filter", f"label={LABEL}", "--format", "{{.Names}}").split()
    stack = Stack(args.run_dir)
    for name in names:                       # Stack.stop keeps each container's log as evidence
        stack.stop(name.removeprefix("ewallet-ab4-"))
    _docker("network", "rm", NET, check=False)
    path = Path(args.run_dir) / "stack.json"
    if path.exists():
        path.rename(path.with_name(f"stack.{int(time.time())}.down.json"))
    return {"stack": "DOWN", "containers_removed": len(names)}


def build_arms(args: argparse.Namespace) -> dict:
    """The AB-2 arm identities from the chart: control = ``values.yaml`` ``vllm`` (the ModelConfig backend);
    candidate = the overlay's served model — the protocol simulation (its identity is the simulator's own
    sha256) or a real backend whose repo, pinned revision and image digest are given explicitly."""
    vllm = yaml.safe_load((CHART / "values.yaml").read_text())["vllm"]
    overlay = yaml.safe_load(args.overlay.read_text())
    served = overlay["modelExperiments"]["models"][0]["servedModel"]
    control = {"model_repo": vllm["model"], "model_revision": vllm["modelRevision"],
               "served_name": vllm["servedModelName"], "image_digest": vllm["image"], "accelerator": "cpu"}
    if "vllmCandidate" not in overlay:          # the local overlay: the candidate route is the simulator
        digest = sha256_file(SIM)
        candidate = {"model_repo": "protocol-simulation/ab4-candidate-sim", "model_revision": digest,
                     "served_name": served, "image_digest": f"local-sim@sha256:{digest}", "accelerator": "cpu"}
    else:
        if not (args.candidate_repo and args.candidate_revision and args.candidate_image):
            raise LocalError("a real candidate needs --candidate-repo, --candidate-revision and --candidate-image")
        accelerator = {"gpu": "nvidia-l4", "cpu": "cpu"}[overlay["vllmCandidate"]["accelerator"]]
        candidate = {"model_repo": args.candidate_repo, "model_revision": args.candidate_revision,
                     "served_name": served, "image_digest": args.candidate_image, "accelerator": accelerator}
    _write(args.out, {CONTROL: control, CANDIDATE: candidate})
    return {"arms": str(args.out), "candidate": candidate["model_repo"]}


def build_policy(args: argparse.Namespace) -> dict:
    """Revision 1, or with ``--revise`` the next revision of a registered policy file (its sha256 is the parent)."""
    numbers = _json(args.numbers)
    if set(numbers) != {"stages", "budget", "approval_deadline_s", "envelope"}:
        raise LocalError("the numbers file holds exactly stages, budget, approval_deadline_s and envelope")
    git = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True)
    lineage = {"revision": 1}
    if args.revise:
        parent = ExperimentDefinition.from_mapping(_json(args.revise))
        if parent.experiment_id != args.experiment_id:
            raise LocalError("a revision keeps its parent's experiment_id")
        lineage = {"revision": parent.revision + 1, "parent_sha256": parent.policy_sha256}
    kind = getattr(args, "kind", "llm")      # AB-5 (ops.abtest.agent_local) builds kind agent: single_change
    policy = {"experiment_id": args.experiment_id, **lineage, "kind": kind, "unit": "context_id",
              "cohort_salt": args.salt, "source_git_sha": git.stdout.strip(),
              "comparison": {"llm": "deployment_configuration", "agent": "single_change"}[kind],
              "created_by": "local-rehearsal", "arms": _json(args.arms), **numbers}
    _write(args.out, policy)
    return {"policy": str(args.out), "sha256": sha256_file(args.out), "revision": lineage["revision"]}


def planner_for(stack: Stack) -> LlmPlanner:
    """Routing from the chart (control = the ModelConfig model on route ``primary``; candidate = the overlay's
    alias and route); the sampling policy is the Coordinator's single-model default, shared by both arms."""
    chart = stack.conf["chart"]
    routing = {CONTROL: Routing(chart["control_model"], CONTROL_ROUTE),
               CANDIDATE: Routing(chart["candidate_alias"], chart["candidate_backend"])}
    return LlmPlanner(lambda key: LocalCoordinatorRuntime(stack, experiment=key).readback()["runtime"],
                      routing, {"temperature": 0.0, "max_tokens": 384})


def rollback_drill(args: argparse.Namespace) -> dict:
    """Prove the rollback path on the real runtime before any traffic: baseline → 50/50 drill → baseline."""
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    drill = f"{exp.definition.experiment_id}-drill.r{exp.definition.revision}"
    exposed = {**planner_for(stack).target_runtime(exp, State.AB_50), "experiment": drill}
    try:
        return local_runtime.rollback_drill(
            conn, exp, LocalCoordinatorRuntime(stack, experiment=drill), drill=drill, exposed=exposed,
            remove_candidate=lambda: stack.stop("candidate-sim"),
            candidate_gone=lambda: stack.candidate_probe() is False,
            evidence=stack.dir / "drills" / f"{args.key}-rollback-drill.json", mode=MODE,
            produced_by="ab4-rollback-drill")
    except ValueError as error:
        raise LocalError(str(error)) from error


def tick(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    reader = LlmEvidenceReader(HashedArtifactReader(conn),
                               ctl.PrometheusEvidenceReader(stack.url("prometheus"), LLM_QUERIES))
    result = ctl.tick(conn, args.key, reader=reader, controller_id="ab4-local-controller",
                      planner=planner_for(stack))
    return {"experiment": args.key, "tick": result.status.value, "state_before": result.state_before.value,
            "state_after": result.state_after.value, "decision": result.decision.value if result.decision else None,
            "action": result.action_id, "duplicate_decision": result.duplicate_decision, "reasons": list(result.reasons)}


def gate_preview(args: argparse.Namespace) -> dict:
    """Read-only: evaluate the open window on the live telemetry without recording a decision."""
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    window = store.open_window(conn, args.key)
    reader = LlmEvidenceReader(HashedArtifactReader(conn),
                               ctl.PrometheusEvidenceReader(stack.url("prometheus"), LLM_QUERIES))
    now = time.time()
    try:
        evidence = reader.traffic(exp, window, now=now)
    except ctl.EvidenceUnavailable as error:
        return {"decision": "HOLD", "reasons": [f"HOLD:evidence:{error.code}"], "recorded": False}
    result = evaluate_traffic(exp.definition, exp.state, evidence, verified_at=window["verified_at"].timestamp(),
                              now=now)
    return {"decision": result.decision.value, "recorded": False, "new_units": evidence.new_units,
            "served": [(c.cohort, c.assigned_arm, c.served_arm, c.fallback, c.requests) for c in evidence.served],
            "version_mismatches": evidence.version_mismatches,
            "metrics": {k: {a: round(s.value, 4) for a, s in v.items()} for k, v in evidence.metrics.items()},
            "reasons": [f"{r.decision.value}:{r.category}:{r.code}" for r in result.reasons if r.decision.value != "PASS"]}


def execute(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("executor", os.environ)
    row = store.action_row(conn, args.action)
    report = ex.execute(conn, args.action, LocalCoordinatorRuntime(stack, experiment=row["experiment_id"]),
                        lease_seconds=args.lease)
    return {"action": report.action_id, "execution": report.status.value, "detail": report.detail,
            "readback": report.readback}


def reconcile(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    row = store.action_row(conn, args.action)
    readback = ex.reconcile_readback(conn, args.action, LocalCoordinatorRuntime(stack, experiment=row["experiment_id"]))
    effect = store.reconcile(conn, args.action, readback=readback, controller_id="ab4-local-controller")
    return {"action": args.action, "state": effect.state.value, "outcome": store.action_row(conn, args.action)["status"]}


def readback(args: argparse.Namespace) -> dict:
    result = LocalCoordinatorRuntime(Stack(args.run_dir), experiment=args.experiment or "none.r1").readback()
    return result["runtime"] if args.runtime_only else result


def _a2a(stack: Stack, context_id: str, text: str) -> dict:
    message_id = str(uuid.uuid4())
    payload = {"jsonrpc": "2.0", "id": message_id, "method": "message/send",
               "params": {"message": {"role": "user", "messageId": message_id, "contextId": context_id,
                                      "parts": [{"kind": "text", "text": text}]}}}
    started = time.perf_counter()
    try:
        status, body = _http(stack.url("coordinator") + "/", body=payload, timeout=400)
    except (URLError, OSError) as error:
        status, body = 0, {"error": str(error)}
    task = (body or {}).get("result") or {}
    return {"context_id": context_id, "status": status, "task_id": task.get("id"),
            "state": (task.get("status") or {}).get("state"), "seconds": round(time.perf_counter() - started, 2)}


def gateway_call(stack: Stack, model: str, *, timeout: float = 120.0) -> tuple[int, str, str]:
    """One bounded completion (``max_tokens`` 1, ~15 tokens) through the real authenticated gateway: the HTTP
    status, the served ``model`` and the route label. A timeout is reported as status 0."""
    body = json.dumps({"model": model, "max_tokens": 1, "messages": [{"role": "user", "content": "ok"}]}).encode()
    headers = {"content-type": "application/json", "authorization": f"Bearer {stack.keys()['GATEWAY_CLIENT_KEY']}"}
    try:
        with urlopen(Request(f"{stack.url('gateway')}/v1/chat/completions", body, headers), timeout=timeout) as reply:
            served = json.loads(reply.read() or b"{}").get("model", "")
            return reply.status, str(served), reply.headers.get(BACKEND_HEADER, "")
    except HTTPError as error:
        return error.code, "", error.headers.get(BACKEND_HEADER, "") if error.headers else ""
    except TimeoutError:
        return 0, "", ""


def _seconds(duration: str) -> float:
    match = re.fullmatch(r"(\d+)([hms])", str(duration))
    if not match:
        raise LocalError(f"unsupported fillInterval {duration!r}")
    return int(match[1]) * {"h": 3600, "m": 60, "s": 1}[match[2]]


def token_budget(stack: Stack) -> tuple[float, float]:
    """(capacity, refill interval in s) of the per-model token limit in the gateway config that is running."""
    def limits(node: Any) -> list:
        if isinstance(node, Mapping):
            return list(node.get("localRateLimit") or []) + [x for v in node.values() for x in limits(v)]
        return [x for v in node for x in limits(v)] if isinstance(node, list) else []
    tokens = [x for x in limits(yaml.safe_load((stack.dir / "config/agentgateway.yaml").read_text()))
              if x.get("type") == "tokens"]
    if len(tokens) != 1 or tokens[0]["tokensPerFill"] != tokens[0]["maxTokens"]:
        raise LocalError("expected one full-refill token limit in the gateway config")
    return float(tokens[0]["maxTokens"]), _seconds(tokens[0]["fillInterval"])


def tokens_used(stack: Stack, served_model: str) -> float:
    """Prompt + completion tokens the gateway has counted for one served model since it started."""
    code, text = _http(stack.url("gateway_metrics") + "/metrics")
    if code != 200 or not isinstance(text, str):
        raise LocalError("gateway metrics unreadable")
    pattern = re.compile(r'^agentgateway_gen_ai_client_token_usage_sum\{[^}]*gen_ai_request_model="'
                         + re.escape(served_model) + r'"[^}]*\} ([0-9.e+]+)$', re.M)
    return sum(float(v) for v in pattern.findall(text))


def budget_remaining(stack: Stack, served_model: str) -> tuple[float, float]:
    """(tokens left in the current refill period, next refill time). The period is anchored at the first
    budget check of this gateway (agentgateway refills a bucket every interval from its first use)."""
    capacity, interval = token_budget(stack)
    used, now = tokens_used(stack, served_model), time.time()
    book = stack.conf.setdefault("budget", {})
    book.setdefault("anchor", now)
    book.setdefault("period", 0)
    book.setdefault("used_at_start", 0.0)
    period = int((now - book["anchor"]) // interval)
    if period != book["period"]:                      # refilled since the last check: count from here
        book.update(period=period, used_at_start=used)
    _write(stack.dir / "stack.json", stack.conf)
    return capacity - (used - book["used_at_start"]), book["anchor"] + (period + 1) * interval


def budget_wait(args: argparse.Namespace) -> dict:
    """Whether the gateway budget covers the next phase. One real call per alias (control, and the candidate with
    ``--candidate``) must answer 200, and the control model's tokens left in this refill period must cover
    ``--need``; otherwise wait for the next refill, until ``--max-wait`` → BLOCKED (a campaign without budget stops;
    it never sends traffic that can only be rate-limited). Any other gateway answer is an error."""
    stack = Stack(args.run_dir)
    aliases = [stack.conf["chart"]["control_model"]] + ([stack.conf["chart"]["candidate_alias"]] if args.candidate else [])
    served = yaml.safe_load((CHART / "values.yaml").read_text())["vllm"]["servedModelName"]
    started = time.time()
    while True:
        statuses = {alias: gateway_call(stack, alias)[0] for alias in aliases}
        if any(code not in (200, 429) for code in statuses.values()):
            raise LocalError(f"budget probe: gateway answered {statuses}")
        remaining, refill = budget_remaining(stack, served)
        if all(code == 200 for code in statuses.values()) and remaining >= args.need:
            return {"budget": "AVAILABLE", "remaining_tokens": round(remaining), "need": args.need,
                    "waited_s": round(time.time() - started)}
        if time.time() - started >= args.max_wait:
            return {"budget": "BLOCKED", "remaining_tokens": round(remaining), "need": args.need,
                    "statuses": statuses, "waited_s": round(time.time() - started)}
        time.sleep(max(1.0, min(args.interval if 429 in statuses.values() else refill + 30 - time.time(),
                                args.max_wait)))


def traffic(args: argparse.Namespace, *, prompts: Sequence[str] | None = None) -> dict:
    """``--new`` never-seen conversations and ``--sticky`` earlier ones of this experiment, ``--workers`` at once.
    ``prompts``: the conversation texts (AB-5 passes its workflow prompts); default the AB-4 business cases."""
    stack = Stack(args.run_dir)
    cases = [{"prompt": text} for text in prompts] if prompts else \
        [json.loads(l) for l in (ROOT / "configs/experiments/fixtures/agent-ab-suite.jsonl").read_text().splitlines()
         if l.strip() and json.loads(l)["category"] == "business"]
    ledger_path = stack.dir / "traffic/ledger.json"
    ledger = _json(ledger_path) if ledger_path.exists() else {}
    mine = ledger.setdefault(args.experiment, [])
    fresh = [f"{args.experiment}-c{len(mine) + i:04d}" for i in range(args.new)]
    earlier = [c for c in mine if stack.assigned_arm(args.experiment, c) == args.sticky_arm] if args.sticky_arm else mine
    sticky = earlier[:: max(1, len(earlier) // max(1, args.sticky))][: args.sticky] if args.sticky else []
    if len(sticky) < args.sticky:
        raise LocalError(f"only {len(sticky)} earlier conversations match, {args.sticky} requested")
    pick = lambda c: cases[int(hashlib.sha256(c.encode()).hexdigest(), 16) % len(cases)]["prompt"]   # noqa: E731
    jobs = [(c, pick(c)) for c in [*fresh, *sticky]]
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        records = list(pool.map(lambda job: _a2a(stack, *job), jobs))
    mine.extend(fresh)
    _write(ledger_path, ledger)
    out = stack.dir / "traffic" / f"{args.tag}.jsonl"
    out.write_text("".join(json.dumps({**r, "kind": "new" if r["context_id"] in fresh else "sticky"}) + "\n"
                           for r in records))
    return {"tag": args.tag, "requests": len(records), "http_failed": sum(r["status"] != 200 for r in records),
            "seconds_max": max((r["seconds"] for r in records), default=0), "new": len(fresh), "sticky": len(sticky)}


def attribution(args: argparse.Namespace) -> dict:
    """What the Coordinator really logged — every instance of the run, restarts included: assigned variant,
    served model and gateway route per conversation; a conversation seen on two variants breaks stickiness."""
    logs = subprocess.run(["docker", "logs", "ewallet-ab4-coordinator"], capture_output=True, text=True)
    archived = sorted((Path(args.run_dir) / "logs").glob("coordinator-*.log"))
    text = "".join(p.read_text() for p in archived) + logs.stdout + logs.stderr
    contexts, selected = {}, {}
    for line in text.splitlines():   # audit records: "<event> key=value key=value ..."
        fields = dict(re.findall(r"(\w+)=(\S+)", line))
        if "coordinator.task_started" in line:
            contexts[fields.get("task_id")] = fields.get("context_id")
        elif "coordinator.llm_tool_selected" in line:
            selected[fields.get("task_id")] = (fields.get("ab_variant"), fields.get("served_model"),
                                               fields.get("llm_backend"))
    rows = [{"context_id": contexts.get(t), "variant": v, "served_model": m, "backend": b}
            for t, (v, m, b) in selected.items()]
    by_context: dict[str, set] = {}
    for row in rows:
        by_context.setdefault(row["context_id"], set()).add(row["variant"])
    pairs: dict[str, int] = {}
    for row in rows:
        key = f"{row['variant']}->{row['served_model']}@{row['backend']}"
        pairs[key] = pairs.get(key, 0) + 1
    _write(Path(args.run_dir) / "traffic" / f"attribution-{args.tag}.json", {"rows": rows, "pairs": pairs})
    return {"selections": len(rows), "assigned_to_served": pairs,
            "conversations_with_two_variants": sum(len(v) > 1 for v in by_context.values())}


def offline(args: argparse.Namespace) -> dict:
    """The labelled suite on both arms through the real gateway (the same pinned prompt), then the artifact."""
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    out = stack.dir / "offline" / args.key
    chart = stack.conf["chart"]
    control_served = yaml.safe_load((CHART / "values.yaml").read_text())["vllm"]["servedModelName"]
    config = {"experiment_id": args.key, "salt": "offline", "kind": "llm", "sticky": True, "revision": "OFFLINE_EVAL",
              "variants": [
                  {"name": "baseline", "weight": 50, "model": chart["control_model"], "temperature": 0,
                   "max_tokens": 384, "served_model": control_served, "backend": CONTROL_ROUTE},
                  {"name": "candidate", "weight": 50, "model": chart["candidate_alias"], "temperature": 0,
                   "max_tokens": 384, "served_model": chart["candidate_served_model"],
                   "backend": chart["candidate_backend"]}]}
    _write(out / "eval-config.json", config)
    command = [sys.executable, "-m", "ops.experiments.agent_ab_eval", "--config", str(out / "eval-config.json"),
               "--gateway-url", stack.url("gateway"), "--out", str(out), "--timeout-seconds", "180"]
    if (stack.dir / "prompt/system.md").exists():
        command += ["--system-prompt-file", str(stack.dir / "prompt/system.md")]
    if args.limit:
        command += ["--limit", str(args.limit)]
    # the candidate backend answers the evaluation only (no Coordinator config routes traffic to it); a backend
    # this command started is removed again, as AB-3's offline predictors are
    started = not stack.running("candidate-sim")
    if started:
        stack.start_candidate()
    try:
        done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True,
                              env={**os.environ, "EWALLET_LLM_API_KEY": stack.keys()["GATEWAY_CLIENT_KEY"]})
    finally:
        if started:
            stack.stop("candidate-sim")
    if done.returncode:
        return {"offline": "BLOCKED", "detail": done.stderr[-500:]}
    summary = _json(out / "summary.json")
    records = [json.loads(l) for l in (out / "cases.jsonl").read_text().splitlines() if l]
    artifact = offline_artifact(exp, records, suite_sha256=summary["suite_sha256"], suite_cases=summary["cases"],
                                provenance={"system_prompt_sha256": summary.get("system_prompt_sha256"),
                                            "scope": args.scope, "gateway": "agentgateway v1.7.0 (local)"})
    path = out / "labelled_eval.json"
    _write(path, artifact)
    store.record_artifact(conn, args.key, kind="offline_eval", uri=f"file://{path}", sha256=sha256_file(path),
                          produced_by="ab4-offline", detail={"name": "labelled_eval", "scope": args.scope})
    return {"offline": "RECORDED", "cases": summary["cases"], "arms": artifact["arms"],
            "identity_matches_policy": {a: artifact["arm_identity_sha256"][a] == getattr(exp.definition, a).sha256
                                        for a in (CONTROL, CANDIDATE)}}


def fault(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    if args.fault in ("ok", "timeout", "rate_limited", "unavailable", "wrong_model", "oom"):
        (stack.dir / "sim/fault.json").write_text(json.dumps({"mode": args.fault}))
        return {"candidate_sim_mode": args.fault}
    if args.fault == "candidate-down":
        return {"stopped": stack.stop("candidate-sim")}
    if args.fault == "prometheus-stop":
        return {"stopped": stack.stop("prometheus")}
    if args.fault == "prometheus-start":
        start_prometheus(stack)
        return {"prometheus": "started (TSDB lost)"}
    if args.fault == "coordinator-restart":
        stamp = (stack.dir / "runtime/execution_id").read_text()
        stack.restart_coordinator(stamp)
        return {"coordinator": "restarted", "execution_id": stamp}
    raise LocalError(f"unknown fault {args.fault}")   # pragma: no cover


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
    for name in ("--keys-file", "--model-dir"):
        p.add_argument(name, type=Path, required=True)
    p.add_argument("--overlay", type=Path, default=LOCAL_OVERLAY, help="the experiment's chart values overlay")
    p.add_argument("--prompt-dir", type=Path)
    p.add_argument("--prompt-pins", type=Path)
    add("stack-down")
    p = add("readback")
    p.add_argument("--experiment")
    p.add_argument("--runtime-only", action="store_true")
    p = sub.add_parser("arms")
    p.add_argument("--overlay", type=Path, default=LOCAL_OVERLAY)
    p.add_argument("--out", type=Path, required=True)
    for name in ("--candidate-repo", "--candidate-revision", "--candidate-image"):
        p.add_argument(name)
    p = sub.add_parser("policy")
    for name in ("--arms", "--numbers", "--out"):
        p.add_argument(name, type=Path, required=True)
    p.add_argument("--experiment-id", required=True)
    p.add_argument("--salt", required=True)
    p.add_argument("--revise", type=Path, help="the parent revision's policy file")
    add("tick", "key")
    add("gate-preview", "key")
    add("rollback-drill", "key")
    p = add("budget-wait")
    p.add_argument("--need", type=float, default=0.0, help="control-model tokens the next phase will spend")
    p.add_argument("--candidate", action="store_true", help="also probe the candidate alias")
    p.add_argument("--max-wait", type=float, default=3900.0, help="seconds; then BLOCKED")
    p.add_argument("--interval", type=float, default=60.0)
    p = add("execute", "action")
    p.add_argument("--lease", type=float, default=300.0)
    add("reconcile", "action")
    p = add("traffic")
    p.add_argument("--experiment", required=True)
    p.add_argument("--new", type=int, default=0)
    p.add_argument("--sticky", type=int, default=0)
    p.add_argument("--sticky-arm", choices=[CONTROL, CANDIDATE], help="replay only conversations stored on this arm")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--tag", required=True)
    p = add("attribution")
    p.add_argument("--tag", required=True)
    p = add("offline", "key")
    p.add_argument("--scope", required=True, help="e.g. PROTOCOL_SIMULATION_CANDIDATE")
    p.add_argument("--limit", type=int)
    p = add("fault")
    p.add_argument("fault", choices=["ok", "timeout", "rate_limited", "unavailable", "wrong_model", "oom",
                                     "candidate-down", "prometheus-stop", "prometheus-start", "coordinator-restart"])
    args = parser.parse_args(argv)
    handlers = {"stack-up": stack_up, "stack-down": stack_down, "readback": readback, "arms": build_arms, "policy": build_policy,
                "tick": tick, "gate-preview": gate_preview, "rollback-drill": rollback_drill, "execute": execute, "reconcile": reconcile,
                "traffic": traffic, "budget-wait": budget_wait, "attribution": attribution, "offline": offline, "fault": fault}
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
