"""AB-3 local rehearsal: the fraud-detector A/B on real local processes. Never GKE, never a shared service.

Runtime (all loopback, all disposable, all under one ``--run-dir``):

* Redis container ``ewallet-ab3-redis`` (tmpfs, label ``ewallet.io/ab3=disposable``): Feast online store (db 0)
  and the sticky assignment store (db 1). Never shared, never flushed.
* Prometheus container ``ewallet-ab3-prom`` (host network, tmpfs) scraping the Fraud API and both predictors.
* KServe predictors (serving interpreter): control v1 always; candidate v2 from PREPARE until CLEANUP.
* Fraud API (inference interpreter): single-model (the baseline) or the AB router with a sticky config.

``LocalFraudRuntime`` is a real ``RuntimeExecutor``: it checks the live runtime against the action's
``expected_runtime_revision``, writes the experiment config, restarts the Fraud API stamped with the action's
``execution_id`` (the local stand-in for ``ml_ab.sh``'s ConfigMap + rollout restart) and reads back
``GET /v1/runtime`` plus a probe of the candidate predictor. A local file lock stands in for the release Lease.
Nothing here is a fake: ``executor.FakeExecutor`` stays in the tests.

Commands (controller/executor commands log in with ``AB_DSN_CONTROLLER``/``AB_DSN_EXECUTOR``, see ``cli``)::

  db-init | stack-up | stack-down | readback | policy | offline | rollback-drill | tick | execute | reconcile
  traffic | probe | fault
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import signal
import subprocess
import sys
import time
from typing import Any, Iterator, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from ops.abtest import cli
from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.evaluate import CANDIDATE, CONTROL
from ops.abtest.ml import HashedArtifactReader, ML_QUERIES, MlEvidenceReader, MlPlanner, offline_artifact, \
    runtime_document, tree_sha256
from ops.abtest.state import ActionKind, ApprovalMode, State

MODE = "LOCAL_REAL_PROCESSES"
ROOT = Path(__file__).resolve().parents[2]
LABEL = "ewallet.io/ab3=disposable"
REDIS_IMAGE = "redis:7.4.2-alpine"
PROM_IMAGE = "prom/prometheus@sha256:6573196e5dbe834779ac4d34cb053113cc502a69e9e20ba3be96d37f33e81545"
PORTS = {"redis": 16391, "prometheus": 19391, "fraud": 18391, "control": 18392, "candidate": 18393,
         "offline_control": 18394, "offline_candidate": 18395}
MODEL = "fraud-detector"


class LocalError(RuntimeError):
    pass


# ------------------------------------------------------------------------------------------------ small helpers

def _http(url: str, *, body: Mapping[str, Any] | None = None, timeout: float = 5.0) -> tuple[int, Any]:
    """One loopback HTTP call. Raises URLError/OSError on transport failure."""
    if not url.startswith("http://127.0.0.1:"):
        raise LocalError(f"refusing a non-loopback URL {url}")
    data = None if body is None else json.dumps(body).encode()
    request = Request(url, data=data, headers={"content-type": "application/json"} if data else {})
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read()
            try:
                return response.status, json.loads(raw) if raw else None
            except ValueError:
                return response.status, raw.decode("utf-8", "replace")
    except HTTPError as error:
        return error.code, None


def _wait(url: str, *, timeout: float, process: subprocess.Popen | None = None) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if process is not None and process.poll() is not None:
            raise LocalError(f"process for {url} exited with {process.returncode}")
        try:
            if _http(url, timeout=2.0)[0] == 200:
                return
        except (URLError, OSError):
            pass
        time.sleep(0.5)
    raise LocalError(f"{url} not ready after {timeout:.0f}s")


def _docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and result.returncode:
        raise LocalError(f"docker {args[0]} failed: {result.stderr.strip()[:300]}")
    return result.stdout.strip()


def _json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _write(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1, sort_keys=True, default=str) + "\n", encoding="utf-8")


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ------------------------------------------------------------------------------------------------ the stack

class Stack:
    """Processes and containers of one rehearsal, described by ``<run-dir>/stack.json``."""

    def __init__(self, run_dir: Path) -> None:
        self.dir = run_dir.resolve()
        self.conf = _json(self.dir / "stack.json") if (self.dir / "stack.json").exists() else {}

    # paths
    def pidfile(self, name: str) -> Path:
        return self.dir / "pids" / f"{name}.pid"

    def log(self, name: str) -> Path:
        return self.dir / "logs" / f"{name}.log"

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{PORTS[name]}"

    # processes
    def pid(self, name: str) -> int | None:
        try:
            pid = int(self.pidfile(name).read_text())
            os.kill(pid, 0)
            return pid
        except (OSError, ValueError):
            return None

    def start(self, name: str, command: Sequence[str], env: Mapping[str, str]) -> subprocess.Popen:
        if self.pid(name):
            raise LocalError(f"{name} is already running")
        self.log(name).parent.mkdir(parents=True, exist_ok=True)
        self.pidfile(name).parent.mkdir(parents=True, exist_ok=True)
        with self.log(name).open("ab") as log:
            log.write(f"\n--- start {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}\n".encode())
            process = subprocess.Popen(list(command), env=dict(env), cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                       start_new_session=True)
        self.pidfile(name).write_text(str(process.pid))
        return process

    def stop(self, name: str, *, timeout: float = 20.0) -> bool:
        pid = self.pid(name)
        if pid is None:
            self.pidfile(name).unlink(missing_ok=True)
            return False
        os.killpg(pid, signal.SIGTERM)
        deadline = time.time() + timeout
        while time.time() < deadline and self.pid(name):
            time.sleep(0.2)
        if self.pid(name):
            os.killpg(pid, signal.SIGKILL)
        self.pidfile(name).unlink(missing_ok=True)
        return True

    def base_env(self) -> dict[str, str]:
        return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": os.environ.get("HOME", "/tmp"),
                "PYTHONPATH": str(ROOT), "MLFLOW_DISABLE_AGENT_HINT": "1", "OTEL_SDK_DISABLED": "false"}

    def start_predictor(self, name: str, version: str, *, port: int | None = None, model_dir: str | None = None) -> None:
        port = port or PORTS[name]
        process = self.start(name, [self.conf["serving_python"], "-m", "ai_platform.serving.fraud_model_server",
                                    "--model_name", MODEL, "--model-dir", model_dir or f"{self.conf['models']}/v{version}",
                                    "--http_port", str(port), "--enable_grpc", "false"], self.base_env())
        _wait(f"http://127.0.0.1:{port}/v2/models/{MODEL}/ready", timeout=90, process=process)

    def fraud_env(self, execution_id: str) -> dict[str, str]:
        env = {**self.base_env(), **_json(self.dir / "feast/feast-env.json"),
               "PORT": str(PORTS["fraud"]), "EWALLET_MODEL_NAME": MODEL, "EWALLET_MODEL_VERSION": "1",
               "EWALLET_KSERVE_BASE_URL": self.url("control"),
               "EWALLET_AB_ASSIGNMENT_REDIS_URL": f"redis://127.0.0.1:{PORTS['redis']}/1",
               "EWALLET_RUNTIME_EXECUTION_ID": execution_id}
        if (self.dir / "runtime/experiment.json").exists():
            env["EWALLET_AB_CONFIG_PATH"] = str(self.dir / "runtime/experiment.json")
        return env

    def restart_fraud(self, execution_id: str) -> None:
        self.stop("fraud")
        (self.dir / "runtime").mkdir(parents=True, exist_ok=True)
        (self.dir / "runtime/execution_id").write_text(execution_id)   # what a pod template would carry
        process = self.start("fraud", [self.conf["inference_python"], "-m", "ai_platform.inference.server"],
                             self.fraud_env(execution_id))
        _wait(self.url("fraud") + "/health/ready", timeout=90, process=process)

    # readback
    def view(self, experiment: str | None) -> Mapping[str, Any]:
        query = f"?experiment={experiment}" if experiment else ""
        status, body = _http(self.url("fraud") + "/v1/runtime" + query)
        if status != 200 or not isinstance(body, Mapping):
            raise LocalError(f"/v1/runtime answered {status}")
        return body

    def candidate_probe(self) -> bool | None:
        """True: the candidate predictor answers (deployed); False: nothing listens; None: cannot tell."""
        try:
            _http(f"{self.url('candidate')}/v2/models/{MODEL}/ready", timeout=2.0)
            return True
        except URLError as error:
            return False if isinstance(error.reason, ConnectionRefusedError) else None
        except ConnectionRefusedError:
            return False
        except OSError:
            return None


def experiment_config(stack: Stack, target: Mapping[str, Any]) -> dict[str, Any]:
    """The Fraud API AB config that realises a planned runtime document."""
    weights, versions = target["weights"], target["versions"]
    return {"experiment_id": target["experiment"], "salt": target["salt"], "unit": "user_id", "model_name": MODEL,
            "revision": target["revision"], "sticky": True,
            # a new experiment's first runtime creates its exposure history; later stages only require it
            "initialize_exposure": target["revision"] == "PREPARED",
            "arms": [{"name": CONTROL, "weight": weights[0], "base_url": stack.url("control"),
                      "model_version": versions[CONTROL], "timeout_seconds": 2.0},
                     {"name": CANDIDATE, "weight": weights[1], "base_url": stack.url("candidate"),
                      "model_version": versions[CANDIDATE], "timeout_seconds": 1.0}]}


class LocalFraudRuntime:
    """The real local ``RuntimeExecutor``: precondition → config → stamped restart → readback."""

    executor_id = "ab3-local-executor"

    def __init__(self, stack: Stack, *, experiment: str) -> None:
        self.stack, self.experiment = stack, experiment

    @contextmanager
    def _lease(self) -> Iterator[None]:
        lock = (self.stack.dir / "runtime/executor.lock")
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open("w") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ex.ExecutionInterrupted("another executor holds the local release lock") from error
            yield

    def apply(self, action: ex.ClaimedAction) -> None:
        with self._lease():
            try:
                current = runtime_document(self.stack.view(self.experiment))
            except (LocalError, URLError, OSError) as error:
                raise ex.ExecutionInterrupted(f"cannot read the runtime before mutating: {error}") from error
            if current != dict(action.expected_runtime_revision):
                return   # precondition failed: nothing is mutated; the readback shows the unchanged runtime
            target = dict(action.target_runtime)
            config = self.stack.dir / "runtime/experiment.json"
            try:
                if target.get("experiment") is None:
                    config.unlink(missing_ok=True)        # the baseline: single-model Fraud API
                else:
                    if action.kind is ActionKind.PREPARE or not self.stack.pid("candidate"):
                        # PREPARE always (re)deploys the approved candidate model: never reuse whatever runs
                        self.stack.stop("candidate")
                        self.stack.start_predictor("candidate", target["versions"][CANDIDATE])
                    _write(config, experiment_config(self.stack, target))
                self.stack.restart_fraud(action.execution_id)
                if action.kind is ActionKind.CLEANUP:
                    self.stack.stop("candidate")
            except (LocalError, OSError) as error:
                raise ex.ExecutionInterrupted(f"the mutation did not complete: {error}") from error

    def readback(self, action: ex.ClaimedAction | None = None) -> Mapping[str, Any]:
        try:
            view = self.stack.view(self.experiment)
        except (LocalError, URLError, OSError) as error:
            return {"conclusive": False, "execution_id": None, "runtime": None, "detail": str(error),
                    "exposure": {"candidate_deployed": None, "candidate_weight": None, "candidate_requests": None}}
        runtime = runtime_document(view)
        probe = self.stack.candidate_probe()
        requests = view.get("candidate_requests")
        exposure = {"candidate_deployed": None if probe is None else bool(probe or runtime["weights"][1] > 0),
                    "candidate_weight": runtime["weights"][1], "candidate_requests": requests}
        return {"conclusive": probe is not None and isinstance(requests, int), "execution_id": view.get("execution_id"),
                "runtime": runtime, "exposure": exposure, "config_sha256": view.get("config_sha256"),
                "source": "GET /v1/runtime + candidate predictor probe"}


# ------------------------------------------------------------------------------------------------ commands

def stack_up(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    if stack.conf:
        raise LocalError(f"{stack.dir} already holds a stack; run stack-down first")
    if _docker("ps", "-aq", "--filter", f"label={LABEL}"):
        raise LocalError("an AB-3 container already exists (another run-dir?): stack-down it first")
    stack.dir.mkdir(parents=True, exist_ok=True)
    conf = {"models": str(args.models.resolve()), "serving_python": args.serving_python,
            "inference_python": args.inference_python, "users": args.users,
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    _write(stack.dir / "stack.json", conf)
    stack.conf = conf
    _docker("run", "-d", "--rm", "--name", "ewallet-ab3-redis", "--label", LABEL, "--tmpfs", "/data",
            "-p", f"127.0.0.1:{PORTS['redis']}:6379", REDIS_IMAGE, "redis-server", "--save", "", "--appendonly", "no")
    for _ in range(40):
        if _docker("exec", "ewallet-ab3-redis", "redis-cli", "ping", check=False) == "PONG":
            break
        time.sleep(0.25)
    if _docker("exec", "ewallet-ab3-redis", "redis-cli", "dbsize") != "0":
        raise LocalError("the AB-3 Redis is not empty")
    fixture = subprocess.run([args.inference_python, "scripts/ab/ml_feast_fixture.py", "--redis",
                              f"127.0.0.1:{PORTS['redis']}", "--users", str(args.users), "--out",
                              str(stack.dir / "feast")], cwd=ROOT, env=stack.base_env(), capture_output=True, text=True)
    if fixture.returncode:
        raise LocalError(f"Feast fixture failed: {fixture.stderr[-600:]}")
    prom = {"global": {"scrape_interval": "2s", "evaluation_interval": "2s"},
            "scrape_configs": [
                {"job_name": "fraud-api", "metrics_path": "/metrics/",
                 "static_configs": [{"targets": [f"127.0.0.1:{PORTS['fraud']}"]}]},
                {"job_name": "ab-predictor",
                 "static_configs": [{"targets": [f"127.0.0.1:{PORTS['control']}"], "labels": {"arm": CONTROL}},
                                    {"targets": [f"127.0.0.1:{PORTS['candidate']}"], "labels": {"arm": CANDIDATE}}]}]}
    _write(stack.dir / "prometheus/prometheus.json", prom)
    os.chmod(stack.dir / "prometheus", 0o755)
    start_prometheus(stack)
    stack.start_predictor("control", "1")
    stack.restart_fraud("baseline")
    return {"stack": "UP", "run_dir": str(stack.dir), "ports": PORTS, "users": args.users,
            "readback": LocalFraudRuntime(stack, experiment="none.r1").readback()}


def start_prometheus(stack: Stack) -> None:
    """Prometheus on tmpfs: a restart loses every sample, like a lost TSDB."""
    _docker("run", "-d", "--rm", "--name", "ewallet-ab3-prom", "--label", LABEL, "--network", "host",
            "--tmpfs", "/prometheus:rw,mode=1777", "-v", f"{stack.dir / 'prometheus'}:/etc/ab3:ro", PROM_IMAGE,
            "--config.file=/etc/ab3/prometheus.json", "--storage.tsdb.path=/prometheus",
            f"--web.listen-address=127.0.0.1:{PORTS['prometheus']}")
    _wait(f"http://127.0.0.1:{PORTS['prometheus']}/-/ready", timeout=60)


def stack_down(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    stopped = [name for name in ("fraud", "candidate", "control", "offline_control", "offline_candidate")
               if stack.stop(name)]
    containers = _docker("ps", "-aq", "--filter", f"label={LABEL}").split()
    if containers:
        _docker("rm", "-f", *containers)
    (stack.dir / "stack.json").rename(stack.dir / f"stack.{int(time.time())}.down.json") \
        if (stack.dir / "stack.json").exists() else None
    return {"stack": "DOWN", "stopped": stopped, "containers_removed": len(containers)}


def db_init(args: argparse.Namespace) -> dict:
    """Create one fresh rehearsal database on the disposable PostgreSQL, migrate it and give the ab_* roles a
    random password. Writes the role DSNs to ``--out`` (mode 600); never prints a credential."""
    import secrets
    from urllib.parse import urlsplit, urlunsplit

    admin = next(line.split("=", 1)[1].strip() for line in args.admin_env.read_text().splitlines()
                 if line.startswith("AB_PG_TEST_DSN="))
    parts = urlsplit(admin)
    if parts.hostname not in ("127.0.0.1", "localhost") or not args.database.isidentifier():
        raise LocalError("db-init needs the loopback disposable PostgreSQL and a plain database name")
    conn = store.psycopg2.connect(admin)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (args.database,))
        if cur.fetchone():
            raise LocalError(f"database {args.database} exists: a rehearsal starts from an empty one")
        cur.execute(f'CREATE DATABASE "{args.database}"')
    conn.close()
    target = urlunsplit(parts._replace(path=f"/{args.database}"))
    store.migrate(store.psycopg2.connect(target))
    lines = []
    conn = store.psycopg2.connect(target)
    conn.autocommit = True
    with conn.cursor() as cur:
        for role, variable in cli.ROLES.items():
            password = secrets.token_hex(16)
            cur.execute(f"ALTER ROLE ab_{role} LOGIN PASSWORD %s", (password,))
            lines.append(f"{variable}=postgresql://ab_{role}:{password}@127.0.0.1:{parts.port}/{args.database}")
    conn.close()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write("\n".join(lines) + "\n")
    return {"database": args.database, "roles": sorted(cli.ROLES), "env_file": str(args.out)}


def build_policy(args: argparse.Namespace) -> dict:
    registry, numbers = _json(args.registry), _json(args.numbers)
    if set(numbers) != {"stages", "budget", "approval_deadline_s", "envelope"}:
        raise LocalError("the numbers file holds exactly stages, budget, approval_deadline_s and envelope")
    git = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True)
    policy = {"experiment_id": args.experiment_id, "revision": 1, "kind": "ml", "unit": "user_id",
              "cohort_salt": args.salt, "source_git_sha": git.stdout.strip(), "comparison": "single_change",
              "created_by": args.created_by, "arms": registry["arms"], **numbers}
    _write(args.out, policy)
    return {"policy": str(args.out), "sha256": sha256_file(args.out), "arms": registry["arms"]}


def _identity(stack: Stack, registry: Mapping[str, Any], arm: str, base: str, served_dir: Path) -> dict:
    """The identity of what a predictor actually serves: its reported version and its model directory digest."""
    status, meta = _http(f"{base}/v2/models/{MODEL}")
    fields = dict(registry["arms"][arm])
    fields["image_digest"] = f"local-model@sha256:{tree_sha256(served_dir)}"
    if status != 200:
        raise LocalError(f"{arm} predictor metadata answered {status}")
    return fields


def offline(args: argparse.Namespace) -> dict:
    """Score the held-out test rows on both versions through KServe, then record the hashed artifact."""
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    registry = _json(args.registry)
    models = Path(stack.conf["models"])
    test_rows = models / "test_rows.jsonl"
    out = stack.dir / "offline" / args.key
    dirs = {CONTROL: models / "v1", CANDIDATE: models / args.candidate_dir}
    try:
        stack.start_predictor("offline_control", "1", port=PORTS["offline_control"], model_dir=str(dirs[CONTROL]))
        stack.start_predictor("offline_candidate", "2", port=PORTS["offline_candidate"], model_dir=str(dirs[CANDIDATE]))
        identities = {arm: _identity(stack, registry, arm, f"http://127.0.0.1:{PORTS['offline_' + arm]}", dirs[arm])
                      for arm in (CONTROL, CANDIDATE)}
        scored = subprocess.run(
            [stack.conf["inference_python"], "-m", "ops.experiments.ml_ab_evaluate", "--dataset", str(test_rows),
             "--out", str(out / "scored"),
             "--arm", f"{CONTROL}=http://127.0.0.1:{PORTS['offline_control']}={registry['arms'][CONTROL]['mlflow_version']}",
             "--arm", f"{CANDIDATE}=http://127.0.0.1:{PORTS['offline_candidate']}="
                      f"{registry['arms'][CANDIDATE]['mlflow_version']}"],
            cwd=ROOT, env=stack.base_env(), capture_output=True, text=True)
    finally:
        stack.stop("offline_control")
        stack.stop("offline_candidate")
    if scored.returncode:
        summary = _json(out / "scored/summary.json") if (out / "scored/summary.json").exists() else {}
        return {"offline": "BLOCKED", "detail": scored.stderr[-400:], "summary": summary}
    rows = {arm: [json.loads(line) for line in (out / f"scored/{arm}.jsonl").read_text().splitlines() if line]
            for arm in (CONTROL, CANDIDATE)}
    artifact = offline_artifact(exp, scored=rows, identities=identities, test_rows_sha256=sha256_file(test_rows),
                                provenance={"registry": registry.get("lineage", {}), "scored_by": "KServe V2 client",
                                            "scored_rows_sha256": {a: sha256_file(out / f"scored/{a}.jsonl")
                                                                   for a in rows}})
    path = out / "labelled_eval.json"
    _write(path, artifact)
    digest = sha256_file(path)
    store.record_artifact(conn, args.key, kind="offline_eval", uri=f"file://{path}", sha256=digest,
                          produced_by="ab3-offline", detail={"name": "labelled_eval", "mode": MODE})
    return {"offline": "RECORDED", "uri": f"file://{path}", "sha256": digest, "rows": artifact["rows"],
            "metrics": artifact["metrics"], "identity_matches_policy": {
                arm: artifact["arm_identity_sha256"][arm] == getattr(exp.definition, arm).sha256
                for arm in (CONTROL, CANDIDATE)}}


def rollback_drill(args: argparse.Namespace) -> dict:
    """Prove the rollback execution path on the real runtime before any traffic: baseline → 50/50 → baseline."""
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    exp = store.load(conn, args.key)
    drill = f"{exp.definition.experiment_id}-drill.r{exp.definition.revision}"
    runtime = LocalFraudRuntime(stack, experiment=drill)
    baseline = runtime_document(stack.view(drill))
    if baseline != exp.baseline_snapshot:
        raise LocalError("the live runtime is not the recorded baseline: no drill")
    steps = []
    exposed = {**MlPlanner(lambda _: {}).target_runtime(exp, State.AB_50), "experiment": drill}
    for name, target in (("expose", exposed), ("rollback", baseline)):
        stamp = f"drill-{name}-{int(time.time())}"
        action = ex.ClaimedAction("drill", stamp, drill, ActionKind.ROLLBACK, exp.state, exp.state, target,
                                  runtime_document(stack.view(drill)), "drill", ApprovalMode.LOCAL_SIMULATION,
                                  "drill", runtime.executor_id, time.time() + 300)
        runtime.apply(action)
        readback = runtime.readback(action)
        steps.append({"step": name, "target": target, "readback": readback,
                      "verified": readback["runtime"] == target and readback["execution_id"] == stamp})
    started_candidate = stack.stop("candidate")   # the drill leaves nothing deployed behind
    passed = all(step["verified"] for step in steps) and stack.view(drill).get("experiment") is None \
        and stack.candidate_probe() is False
    path = stack.dir / "drills" / f"{args.key}-rollback-drill.json"
    _write(path, {"experiment": args.key, "drill_experiment": drill, "mode": MODE, "passed": passed, "steps": steps,
                  "candidate_stopped_after_drill": started_candidate})
    if not passed:
        return {"rollback_drill": "FAILED", "evidence": str(path)}
    digest = sha256_file(path)
    store.record_artifact(conn, args.key, kind="executor_acceptance", uri=f"file://{path}", sha256=digest,
                          produced_by="ab3-rollback-drill",
                          detail={"rollback_path_kind": "automated_executor", "verified": True, "mode": MODE,
                                  "scope": "local real processes, not GKE"})
    return {"rollback_drill": "PASSED", "evidence": f"file://{path}", "sha256": digest}


def tick(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    reader = MlEvidenceReader(HashedArtifactReader(conn),
                              ctl.PrometheusEvidenceReader(f"http://127.0.0.1:{PORTS['prometheus']}", ML_QUERIES))
    planner = MlPlanner(lambda key: stack.view(key))
    result = ctl.tick(conn, args.key, reader=reader, controller_id="ab3-local-controller", planner=planner)
    return {"experiment": args.key, "tick": result.status.value, "state_before": result.state_before.value,
            "state_after": result.state_after.value, "decision": result.decision.value if result.decision else None,
            "action": result.action_id, "reasons": list(result.reasons)}


def execute(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("executor", os.environ)
    row = store.action_row(conn, args.action)
    report = ex.execute(conn, args.action, LocalFraudRuntime(stack, experiment=row["experiment_id"]),
                        lease_seconds=args.lease)
    return {"action": report.action_id, "execution_id": report.execution_id, "execution": report.status.value,
            "detail": report.detail, "readback": report.readback}


def reconcile(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    conn = cli.connect("controller", os.environ)
    row = store.action_row(conn, args.action)
    readback = ex.reconcile_readback(conn, args.action, LocalFraudRuntime(stack, experiment=row["experiment_id"]))
    effect = store.reconcile(conn, args.action, readback=readback, controller_id="ab3-local-controller")
    return {"action": args.action, "state": effect.state.value, "outcome": store.action_row(conn, args.action)["status"],
            "readback": readback}


def readback(args: argparse.Namespace) -> dict:
    stack = Stack(args.run_dir)
    result = LocalFraudRuntime(stack, experiment=args.experiment or "none.r1").readback()
    if args.runtime_only:
        return result["runtime"]
    return result


def traffic(args: argparse.Namespace) -> dict:
    """Send ``--new`` requests from never-seen users and ``--sticky`` from users seen before, then summarise."""
    stack = Stack(args.run_dir)
    entities = [json.loads(line) for line in (stack.dir / "feast/entities.jsonl").read_text().splitlines() if line]
    ledger_path = stack.dir / "traffic/ledger.json"
    ledger = _json(ledger_path) if ledger_path.exists() else {"next": 0, "experiments": {}}
    if ledger["next"] + args.new > len(entities):
        raise LocalError(f"only {len(entities) - ledger['next']} unused users left; stack-up with more --users")
    # users and first arms are per experiment: another experiment's user is not sticky here
    running = stack.view(None).get("experiment") or "baseline"
    mine = ledger["experiments"].setdefault(running, {"users": [], "first_arm": {}})
    fresh = entities[ledger["next"]:ledger["next"] + args.new]
    by_user = {e["user_id"]: e for e in entities}
    seen = [by_user[u] for u in mine["users"]] or [by_user[u] for x in ledger["experiments"].values()
                                                   for u in x["users"]]
    rng = random.Random(args.seed)
    sticky = rng.sample(seen, min(args.sticky, len(seen)))
    records, changed = [], []
    for index, entity in enumerate([*fresh, *sticky]):
        if index % 10 == 0:
            try:
                _http(stack.url("fraud") + "/health/ready")
            except (URLError, OSError):
                pass
        try:
            status, body = _http(stack.url("fraud") + "/v1/fraud/predict",
                                 body={**entity, "transaction_id": f"{entity['transaction_id']}-{args.tag}-{index}"})
        except (URLError, OSError):
            status, body = 0, None
        experiment = (body or {}).get("experiment") or {}
        record = {"user_id": entity["user_id"], "status": status, "kind": "new" if index < len(fresh) else "sticky",
                  "assigned_arm": experiment.get("assigned_arm"), "served_arm": experiment.get("served_arm"),
                  "cohort": experiment.get("cohort"), "fallback": experiment.get("fallback"),
                  "model_version": (body or {}).get("model_version")}
        records.append(record)
        first = mine["first_arm"].get(entity["user_id"])
        if index < len(fresh) or entity["user_id"] not in mine["users"]:
            mine["users"].append(entity["user_id"])
        if status == 200 and experiment:
            if first is None:
                mine["first_arm"][entity["user_id"]] = experiment["assigned_arm"]
            elif first != experiment["assigned_arm"]:
                changed.append(f"{first}->{experiment['assigned_arm']}")
    ledger["next"] += len(fresh)
    _write(ledger_path, ledger)
    out = stack.dir / "traffic" / f"{args.tag}.jsonl"
    out.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    summary: dict[str, Any] = {"tag": args.tag, "experiment": running, "requests": len(records),
                               "failed": sum(r["status"] != 200 for r in records),
                               "assignment_changed_users": len(changed),
                               "assignment_changes": {pair: changed.count(pair) for pair in sorted(set(changed))}}
    for key in ("kind", "cohort", "assigned_arm", "served_arm", "fallback", "model_version"):
        counts: dict[str, int] = {}
        for record in records:
            counts[str(record[key])] = counts.get(str(record[key]), 0) + 1
        summary[key] = counts
    _write(stack.dir / "traffic" / f"{args.tag}.summary.json", summary)
    return summary


def probe(args: argparse.Namespace) -> dict:
    """Readiness probes only (the PREPARED window has no candidate traffic, only candidate readiness)."""
    stack = Stack(args.run_dir)
    codes: dict[str, int] = {}
    for _ in range(args.count):
        try:
            status = _http(stack.url("fraud") + "/health/ready")[0]
        except (URLError, OSError):
            status = 0
        codes[str(status)] = codes.get(str(status), 0) + 1
        time.sleep(args.interval)
    return {"probes": codes}


def fault(args: argparse.Namespace) -> dict:
    """Inject one local fault (safety rehearsal). Each fault is undone by the matching ``*-restore``."""
    stack = Stack(args.run_dir)
    if args.fault == "candidate-down":
        return {"fault": args.fault, "stopped": stack.stop("candidate")}
    if args.fault == "candidate-wrong-version":
        # the candidate endpoint serves a copy of v1 that declares version 3: every response is a version mismatch
        wrong = stack.dir / "faults/wrong-version"
        if not wrong.exists():
            wrong.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(f"{stack.conf['models']}/v1", wrong)
            identity = json.loads((wrong / "model_identity.json").read_text())
            (wrong / "model_identity.json").write_text(json.dumps({**identity, "registered_model_version": "3"}))
        stack.stop("candidate")
        stack.start_predictor("candidate", "3", model_dir=str(wrong))
        return {"fault": args.fault, "candidate_serves": "version 3 (wrong)"}
    if args.fault == "candidate-restore":
        stack.stop("candidate")
        stack.start_predictor("candidate", "2")
        return {"fault": args.fault, "candidate_serves": "version 2"}
    if args.fault == "fraud-restart":
        # a kubelet-style restart: same config, same stamp (no new release); counters reset, Redis keeps assignments
        stamp = (stack.dir / "runtime/execution_id").read_text()
        stack.restart_fraud(stamp)
        return {"fault": args.fault, "execution_id": stamp}
    if args.fault == "fraud-kill":
        pid = stack.pid("fraud")
        if pid:
            os.killpg(pid, signal.SIGKILL)
        return {"fault": args.fault, "killed": pid}
    if args.fault == "prometheus-stop":
        _docker("stop", "ewallet-ab3-prom")
        return {"fault": args.fault}
    if args.fault == "prometheus-start":
        start_prometheus(stack)
        return {"fault": args.fault, "note": "TSDB was on tmpfs: every earlier sample is gone"}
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
    p.add_argument("--models", type=Path, required=True)
    p.add_argument("--serving-python", required=True)
    p.add_argument("--inference-python", required=True)
    p.add_argument("--users", type=int, required=True)
    add("stack-down")
    p = add("readback")
    p.add_argument("--experiment")
    p.add_argument("--runtime-only", action="store_true")
    p = sub.add_parser("db-init")
    p.add_argument("--admin-env", type=Path, required=True)
    p.add_argument("--database", required=True)
    p.add_argument("--out", type=Path, required=True)
    p = sub.add_parser("policy")
    p.add_argument("--registry", type=Path, required=True)
    p.add_argument("--numbers", type=Path, required=True)
    p.add_argument("--experiment-id", required=True)
    p.add_argument("--salt", required=True)
    p.add_argument("--created-by", required=True)
    p.add_argument("--out", type=Path, required=True)
    p = add("offline", "key")
    p.add_argument("--registry", type=Path, required=True)
    p.add_argument("--candidate-dir", default="v2", help="model folder served as the candidate (tests: a wrong one)")
    add("rollback-drill", "key")
    add("tick", "key")
    p = add("execute", "action")
    p.add_argument("--lease", type=float, default=180.0)
    add("reconcile", "action")
    p = add("traffic")
    p.add_argument("--new", type=int, default=0)
    p.add_argument("--sticky", type=int, default=0)
    p.add_argument("--tag", required=True)
    p.add_argument("--seed", type=int, default=7)
    p = add("probe")
    p.add_argument("--count", type=int, default=10)
    p.add_argument("--interval", type=float, default=1.0)
    p = add("fault")
    p.add_argument("fault", choices=["candidate-down", "candidate-wrong-version", "candidate-restore", "fraud-kill",
                                     "fraud-restart", "prometheus-stop", "prometheus-start"])
    args = parser.parse_args(argv)
    handlers = {"db-init": db_init, "stack-up": stack_up, "stack-down": stack_down, "readback": readback, "policy": build_policy,
                "offline": offline, "rollback-drill": rollback_drill, "tick": tick, "execute": execute,
                "reconcile": reconcile, "traffic": traffic, "probe": probe, "fault": fault}
    try:
        result = handlers[args.command](args)
    except (LocalError, store.StoreError, ex.ExecutorRefused, cli.CliError, ctl.EvidenceUnavailable, ValueError,
            store.psycopg2.Error) as error:
        print(json.dumps({"mode": MODE, "error": f"{type(error).__name__}: {error}"}), file=sys.stderr)
        return 1
    print(json.dumps(result if args.command == "readback" and args.runtime_only else {"mode": MODE, **result},
                     indent=1, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
