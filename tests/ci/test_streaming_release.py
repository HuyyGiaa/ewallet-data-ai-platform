"""Streaming stateful production release: readback gates, C1 sequence, rollback cases A-E, contract and RBAC.

A simulated cluster (workloads, the JobManager Pod, Flink jobs, Kafka offsets and groups) answers
the executor's Runtime protocol; faults are injected per scenario. Nothing touches a cluster.
"""

from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import unittest

import yaml

from data_platform.streaming.flink import state_contract
from scripts.ci import production_release, streaming_release
from scripts.ci.release_lock import OwnershipUncertain
from scripts.ci.release_units import load_release_units

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = streaming_release.load_contract(ROOT / streaming_release.CONTRACT)
REGISTRY = "asia-southeast1-docker.pkg.dev/p/ewallet-platform"
FLINK_OLD, FLINK_NEW = f"{REGISTRY}/flink-block-a@sha256:{'1' * 64}", f"{REGISTRY}/flink-block-a@sha256:{'2' * 64}"
SINKS_OLD, SINKS_NEW = f"{REGISTRY}/streaming-sinks@sha256:{'3' * 64}", f"{REGISTRY}/streaming-sinks@sha256:{'4' * 64}"
POD = CONTRACT["flink"]["jobmanager"]["pod"]
WRITER_GROUP, ONLINE = CONTRACT["writer"]["group"], CONTRACT["writer"]["topic"]
SAVEPOINTS = "gs://bucket/streaming-state/flink/savepoints"
BASELINE = CONTRACT["baselines"][0]
P1_FLINK, P1_SINKS = BASELINE["images"]["flink-block-a"], BASELINE["images"]["streaming-sinks"]
LEGACY_NAME = BASELINE["legacy_job_names"]["features"]
NAMES = {"jobmanager": CONTRACT["flink"]["jobmanager"]["name"], "taskmanager": CONTRACT["flink"]["taskmanager"]["name"],
         "writer": CONTRACT["writer"]["name"]}
CONTAINERS = {"jobmanager": "jobmanager", "taskmanager": "taskmanager", "writer": CONTRACT["writer"]["container"]}


def sources() -> dict[str, str]:
    return {path: (ROOT / path).read_text(encoding="utf-8") for path in state_contract.FILES}


def flink_version() -> str:
    return state_contract.flink_version_of_dockerfile(
        (ROOT / streaming_release.FLINK_DOCKERFILE).read_text(encoding="utf-8")) or ""


class Cluster:
    """The Runtime protocol over an in-memory ml-platform."""

    namespace = "ml-platform"

    def __init__(self) -> None:
        self.images = {"jobmanager": FLINK_OLD, "taskmanager": FLINK_OLD, "writer": SINKS_OLD}
        self.generation = {name: 3 for name in self.images}
        self.jobmanager_kind = "StatefulSet"
        self.strategy, self.replicas = "Recreate", 1
        self.env = dict(CONTRACT["writer"]["required_env"])
        self.granted = {("create", "pods", "exec", POD)}
        self.files: dict[str, str | None] = sources()
        self.files_requested: list[str] = []
        self.version = flink_version()
        self.faults: set = set()
        self.log: list[tuple] = []
        self.t = 0.0
        self.serial = 0
        topics = set(CONTRACT["kafka"]["output_topics"]) | {t for j in CONTRACT["flink"]["jobs"] for t in j["source_topics"]}
        self.end = {topic: {"0": 100, "1": 100} for topic in topics}
        self.committed = {job["group"]: {t: {"0": 90, "1": 90} for t in job["source_topics"]}
                          for job in CONTRACT["flink"]["jobs"]}
        self.committed[WRITER_GROUP] = {ONLINE: {"0": 100, "1": 100}}
        self.members = {WRITER_GROUP: [{"client_id": "writer", "host": "/10.0.0.5", "partitions": []}]}
        self.writer_patched_at: float | None = None
        self.annotations: dict | None = None  # JobManager StatefulSet metadata.annotations (release receipt)
        self.jm_stuck = False  # the failed Pod -0 is never replaced after the revert (see jm_ready)
        self.jobs = [self.job("features", f"{SAVEPOINTS}/features/savepoint-0"),
                     self.job("cdc-landing", f"{SAVEPOINTS}/cdc-landing/savepoint-0")]

    # ------------------------------------------------------------------ model
    def job(self, key: str, restored: str, state: str = "RUNNING", image: str = FLINK_OLD,
            name: str | None = None) -> dict:
        self.serial += 1
        spec = next(j for j in CONTRACT["flink"]["jobs"] if j["key"] == key)
        landing_output = key == "cdc-landing" and image == FLINK_NEW and "landing_checkpoint_on_new" in self.faults
        status = "RUNNING" if state == "RUNNING" else state
        # Plan descriptions as Flink prints them (tree mode) and chained vertex names.
        operators, vertices = ((["[1]:Source: redpanda<br/>+- [2]:canonical-parse-and-validate<br/>",
                                 "[5]:transaction-dedup<br/>+- [6]:event-time-disposition<br/>",
                                 "[9]:managed-31-feature-state<br/>:- [10]:Sink: Writer<br/>"],
                                ["Source: redpanda -> canonical-parse-and-validate",
                                 "transaction-dedup -> event-time-disposition", "managed-31-feature-state -> Sink: Writer"])
                               if key == "features" else
                               (["[1]:TableSourceScan(table=[[transactions_cdc]])<br/>+- [2]:Sink: bronze<br/>"],
                                ["Source: transactions_cdc -> Sink: bronze"]))
        return {"id": f"{self.serial:032x}", "name": name or spec["name"], "state": state, "image": image, "key": key,
                "operators": operators,
                "vertices": [{"name": vertex, "status": status} for vertex in vertices],
                "checkpoints": {"completed": 0 if key == "cdc-landing" and image == FLINK_NEW and not landing_output else 3,
                                "latest_completed": {"id": 9, "path": "gs://bucket/chk-9"},
                                "restored": {"id": 8, "path": restored}}}

    def jm_ready(self, name: str = "jobmanager") -> bool:
        """("jm_broken", image): that Flink image never becomes Ready (cannot pull, cannot start, or never
        Ready: the same for the controller). "jm_rollback_stuck": the broken Pod -0 is not replaced when the
        template is reverted (OrderedReady, or a controller that waits for an unhealthy Pod)."""

        if name == "jobmanager" and self.jm_stuck:
            return False
        return ("jm_broken", self.images[name]) not in self.faults

    def writer_ready(self) -> bool:
        if self.images["writer"] != SINKS_NEW:
            return True
        if "writer_crash" in self.faults:
            return False
        if "writer_crash_after_join" in self.faults and self.t > (self.writer_patched_at or 0) + 30:
            return False
        return True

    def workload(self, name: str) -> dict:
        image = self.images[name]
        ready = int(self.writer_ready() if name == "writer" else self.jm_ready(name))
        kind = self.jobmanager_kind if name == "jobmanager" else "Deployment"
        spec: dict = {"replicas": self.replicas if name == "writer" else 1,
                      "template": {"spec": {"containers": [{"name": "sidecar", "image": "busybox"},
                                                           {"name": CONTAINERS[name], "image": image}]}}}
        if name == "writer":
            spec["strategy"] = {"type": self.strategy}
            spec["template"]["spec"]["containers"][1]["env"] = [{"name": k, "value": v} for k, v in self.env.items()]
        metadata = {"name": NAMES[name], "uid": f"uid-{name}", "generation": self.generation[name]}
        if name == "jobmanager" and self.annotations is not None:
            metadata["annotations"] = dict(self.annotations)
        return {"kind": kind, "metadata": metadata, "spec": spec,
                "status": {"observedGeneration": self.generation[name], "replicas": 1, "readyReplicas": ready,
                           "updatedReplicas": 1, "availableReplicas": ready, "currentRevision": "r",
                           "updateRevision": "r"}}

    # ------------------------------------------------------------------ Runtime protocol
    def get(self, kind: str, name: str) -> dict:
        if kind == "Pod" and name == POD and self.jobmanager_kind == "StatefulSet":
            digest = self.images["jobmanager"].rsplit("@", 1)[1]
            return {"metadata": {"name": POD}, "status": {
                "conditions": [{"type": "Ready", "status": str(self.jm_ready()).capitalize()}],
                "containerStatuses": [{"name": "jobmanager", "ready": self.jm_ready(),
                                       "imageID": f"{REGISTRY}/flink-block-a@{digest}"}]}}
        for key, workload in NAMES.items():
            item = self.workload(key)
            if workload == name and item["kind"] == kind:
                return item
        raise LookupError(f"HTTP 404: {kind} {name} not found")

    def patch(self, kind: str, name: str, operations: list) -> dict:
        key = next(k for k, v in NAMES.items() if v == name)
        item = self.workload(key)
        if "patch_rejected" in self.faults:
            raise RuntimeError("HTTP 422: the server rejected the patch")
        for op in operations:
            if op["op"] == "test":
                parts = op["path"].strip("/").split("/")
                value = item
                for part in parts:
                    value = value[int(part)] if isinstance(value, list) else value[part]
                if value != op["value"]:
                    raise RuntimeError(f"HTTP 422: test {op['path']} failed")
        if all(op["path"].startswith("/metadata/") for op in operations):  # the release receipt, no rollout
            assert key == "jobmanager" and [op["op"] for op in operations] == ["test", "add"], operations
            if "receipt_rejected" in self.faults:
                raise RuntimeError("HTTP 403: patch forbidden")
            add = operations[1]
            if add["path"] == "/metadata/annotations":
                self.annotations = dict(add["value"])
            else:
                assert self.annotations is not None
                self.annotations[add["path"].split("/")[-1].replace("~1", "/")] = add["value"]
            self.log.append(("receipt", key, add["value"]))
            return item
        replace = [op for op in operations if op["op"] == "replace"]
        assert len(replace) == 1 and replace[0]["path"].endswith("/containers/1/image"), operations
        assert all(op["op"] in {"test", "replace"} for op in operations)
        self.images[key] = replace[0]["value"]
        self.generation[key] += 1
        if key == "jobmanager" and ("jm_broken", self.images[key]) in self.faults and "jm_rollback_stuck" in self.faults:
            self.jm_stuck = True
        self.log.append(("patch", key, self.images[key]))
        if key == "writer":
            if self.images[key] == SINKS_NEW:
                self.writer_patched_at = self.t
                if "writer_crash" in self.faults:
                    self.members[WRITER_GROUP] = []
                else:
                    self.members[WRITER_GROUP] = [{"client_id": "writer", "host": "/10.0.0.9", "partitions": []}]
                    for partition in self.end[ONLINE]:
                        if "writer_crash_after_join" in self.faults:
                            self.end[ONLINE][partition] += 3
                        self.committed[WRITER_GROUP][ONLINE][partition] = self.end[ONLINE][partition]
            else:
                self.members[WRITER_GROUP] = [{"client_id": "writer", "host": "/10.0.0.7", "partitions": []}]
        return item

    def allowed(self, verb: str, resource: str, subresource: str, name: str) -> bool:
        return (verb, resource, subresource, name) in self.granted

    def exec_jm(self, argv, stdin, timeout):  # type: ignore[no-untyped-def]
        if self.jobmanager_kind != "StatefulSet":
            return 1, "", f'Error from server (NotFound): pods "{POD}" not found'
        if not self.jm_ready():
            return 1, "", 'error: unable to upgrade connection: container not found ("jobmanager")'
        if argv[0] == "env":
            return self.submit(list(argv))
        assert argv[:2] == [CONTRACT["flink"]["python"], "-"] and stdin, argv
        command, payload = argv[2], json.loads(argv[3])
        if command == "kafka" and "kafka_down_after_flink_patch" in self.faults and self.images["jobmanager"] == FLINK_NEW:
            return 1, json.dumps({"error": "KafkaException: transport failure"}), ""
        result = getattr(self, f"probe_{command}")(payload)
        return 0, json.dumps(result), ""

    def sleep(self, seconds: float) -> None:
        self.t += seconds

    def now(self) -> float:
        return self.t

    # ------------------------------------------------------------------ probe commands
    def probe_overview(self, _payload: dict) -> dict:
        running = [j for j in self.jobs if j["state"] not in streaming_release.TERMINAL]
        for job in running:  # a running job completes its next checkpoint
            points = job["checkpoints"]
            if job["state"] == "RUNNING" and not points["completed"] and "no_checkpoint" not in self.faults:
                points["completed"] = 1
        return {"flink_version": self.version, "savepoints_dir": SAVEPOINTS,
                "checkpoints_dir": "gs://bucket/streaming-state/flink/checkpoints", "taskmanagers": 1,
                "slots_total": 4, "slots_available": 4 if not running else 0,
                "jobs": [{k: v for k, v in j.items() if k not in {"image", "key"}} for j in self.jobs]}

    def probe_stop(self, payload: dict) -> dict:
        job = next(j for j in self.jobs if j["id"] == payload["job"])
        self.log.append(("stop", job["key"], job["image"]))
        if ("stop_fails", job["key"]) in self.faults:
            return {"status": "FAILED", "cause": "checkpoint declined"}
        if ("stop_lost", job["key"]) in self.faults:
            job["state"] = "FAILED"
            return {"status": "TIMEOUT"}
        job["state"] = "FINISHED"
        return {"status": "COMPLETED", "location": f"{payload['directory']}/savepoint-{job['id'][-6:]}"}

    def probe_cancel(self, payload: dict) -> dict:
        job = next(j for j in self.jobs if j["id"] == payload["job"])
        self.log.append(("cancel", job["key"], job["image"]))
        job["state"] = "CANCELED"
        return {"status": "CANCELED"}

    def probe_kafka(self, payload: dict) -> dict:
        return {"end": {t: dict(self.end[t]) for t in payload["topics"]},
                "committed": {g: copy.deepcopy(self.committed.get(g, {})) for g in payload["groups"]},
                "members": {g: list(self.members.get(g, [])) for g in payload["groups"]},
                "group_state": {g: "Stable" for g in payload["groups"]}}

    def probe_files(self, payload: dict) -> dict:
        assert payload["root"] == CONTRACT["flink"]["source_root"]
        self.files_requested += payload["paths"]
        return {path: self.files.get(path) for path in payload["paths"]}

    def submit(self, argv: list[str]) -> tuple[int, str, str]:
        assert argv[1] == f"JVM_ARGS={CONTRACT['flink']['client_jvm_args']}" and argv[2:5] == [
            CONTRACT["flink"]["flink"], "run", "-d"], argv
        key = "features" if argv[argv.index("-py") + 1].endswith("/job.py") else "cdc-landing"
        savepoint = argv[argv.index("--savepoint-path" if key == "features" else "-s") + 1]
        image = self.images["jobmanager"]
        self.log.append(("submit", key, image, tuple(argv)))
        failing = ("submit_fails", image) in self.faults or ("submit_fails", key, image) in self.faults
        # Without -D pipeline.name (the P1 resume, or a client that ignored it) Flink names the statement set.
        stable = key == "cdc-landing" or (f"pipeline.name={CONTRACT['flink']['jobs'][0]['name']}" in argv
                                          and ("ignore_pipeline_name", image) not in self.faults)
        job = self.job(key, savepoint, "FAILED" if failing else "RUNNING", image, None if stable else LEGACY_NAME)
        if ("output_on_new" in self.faults and image == FLINK_NEW) or ("output_on", image) in self.faults:
            self.end[ONLINE]["0"] += 5  # the new feature job wrote online updates, then failed
            job["state"] = "FAILED"
        self.jobs.append(job)
        return 0, f"Job has been submitted with JobID {job['id']}\n", ""


def template(name: str) -> list[dict]:
    """A manifest template with its envsubst variables replaced by their names."""

    text = (ROOT / "infra/kubernetes/streaming-block-a" / name).read_text(encoding="utf-8")
    return [d for d in yaml.safe_load_all(re.sub(r"\$\{(\w+)\}", r"\1", text)) if d]


def p1_cluster() -> Cluster:
    """The P1 runtime at first adoption: the attested build's images, the feature job under its legacy name."""

    cluster = Cluster()
    cluster.images = {"jobmanager": P1_FLINK, "taskmanager": P1_FLINK, "writer": P1_SINKS}
    cluster.jobs = [cluster.job("features", f"{SAVEPOINTS}/features/savepoint-4ce065", image=P1_FLINK, name=LEGACY_NAME),
                    cluster.job("cdc-landing", f"{SAVEPOINTS}/cdc-landing/savepoint-993918", image=P1_FLINK)]
    return cluster


def unit(flink: str = FLINK_NEW, sinks: str = SINKS_NEW) -> dict:
    units = load_release_units(ROOT / "jenkins/catalog/release-units.json")
    return {**units.units["streaming-production"].to_plan(), "images": {"flink-block-a": flink, "streaming-sinks": sinks}}


class Harness:
    def __init__(self, cluster: Cluster, *, approved: bool = True, release_root: Path = ROOT,
                 checkpoint=None, rollback_baseline: str = "") -> None:  # type: ignore[no-untyped-def]
        self.cluster, self.events, self.checkpoints = cluster, [], 0

        def emit(event: str, **fields) -> None:  # type: ignore[no-untyped-def]
            self.events.append((event, fields))
            cluster.log.append(("event", event))

        def check() -> None:
            self.checkpoints += 1
            if checkpoint:
                checkpoint(self.checkpoints)

        self.release = streaming_release.Release(unit(), runtime=cluster, contract=CONTRACT, release_root=release_root,
                                                 approved=approved, emit=emit, checkpoint=check, probe="# probe",
                                                 rollback_baseline=rollback_baseline, release_sha="a" * 40)

    def run(self, **images: str) -> streaming_release.Outcome:
        if images:
            self.release.unit = unit(**images)
        return self.release.run()


def mutations(cluster: Cluster) -> list[tuple]:
    return [entry[:3] for entry in cluster.log if entry[0] in {"patch", "stop", "submit", "cancel"}]


class ReadbackGateTests(unittest.TestCase):
    """Everything here is BLOCKED before any mutation (case A)."""

    def blocked(self, cluster: Cluster, code: str, **images: str) -> streaming_release.Outcome:
        outcome = Harness(cluster).run(**images)
        self.assertEqual(("BLOCKED", code), (outcome.status, outcome.code), outcome.failure)
        self.assertFalse(outcome.changed)
        self.assertEqual([], mutations(cluster))
        return outcome

    def test_the_current_jobmanager_deployment_is_refused(self) -> None:
        # Today's JobManager is a Deployment: the executor needs the StatefulSet's stable Pod name.
        cluster = Cluster()
        cluster.jobmanager_kind = "Deployment"
        self.blocked(cluster, "WORKLOAD_UNREADABLE")

    def test_no_running_job_is_never_a_bootstrap(self) -> None:
        cluster = Cluster()
        for job in cluster.jobs:
            job["state"] = "FINISHED"
        outcome = self.blocked(cluster, "NO_ACTIVE_JOBS")
        self.assertIn("owner step", outcome.failure)

    def test_ambiguous_jobs(self) -> None:
        duplicate = Cluster()
        duplicate.jobs.append(duplicate.job("features", "gs://x"))
        self.blocked(duplicate, "AMBIGUOUS_JOBS")
        stray = Cluster()
        stray.jobs.append({**stray.job("cdc-landing", "gs://x"), "name": "someone-elses-job"})
        self.blocked(stray, "UNKNOWN_JOB")
        restarting = Cluster()
        restarting.jobs[1]["state"] = "RESTARTING"
        self.blocked(restarting, "RUNTIME_NOT_READY")

    def test_inconsistent_or_unready_runtime(self) -> None:
        cluster = Cluster()
        cluster.images["taskmanager"] = FLINK_NEW
        self.blocked(cluster, "INCONSISTENT_RUNTIME")
        cluster = Cluster()
        cluster.images["writer"] = SINKS_NEW
        cluster.faults.add("writer_crash")
        self.blocked(cluster, "RUNTIME_NOT_READY", sinks=f"{REGISTRY}/streaming-sinks@sha256:{'5' * 64}")

    def test_writer_must_be_one_recreate_replica_bound_to_the_canonical_store(self) -> None:
        cluster = Cluster()
        cluster.strategy = "RollingUpdate"  # maxSurge 0 still does not wait for the old Pod to terminate
        self.blocked(cluster, "WRITER_TOPOLOGY")
        cluster = Cluster()
        cluster.replicas = 2
        self.blocked(cluster, "WRITER_TOPOLOGY")
        cluster = Cluster()
        cluster.env["EWALLET_ONLINE_STORE_ID"] = "rehearsal-online"
        self.blocked(cluster, "WRITER_BINDING")

    def test_identity_must_be_exactly_the_reviewed_one(self) -> None:
        cluster = Cluster()
        cluster.granted = set()
        self.blocked(cluster, "IDENTITY_INSUFFICIENT")
        for broader in streaming_release.DENIED_PROBES:
            with self.subTest(broader):
                cluster = Cluster()
                cluster.granted.add(broader)
                self.blocked(cluster, "BROADER_IDENTITY")

    def test_a_state_change_is_class_c2(self) -> None:
        cluster = Cluster()
        path = state_contract.OPERATORS
        cluster.files[path] = cluster.files[path].replace('"transaction-seen"', '"transaction-seen-old"')
        outcome = self.blocked(cluster, "BLOCKED_STATE_INCOMPATIBLE")
        self.assertIn("descriptors", outcome.failure)
        cluster = Cluster()
        cluster.version = "1.0.0"
        self.blocked(cluster, "BLOCKED_STATE_INCOMPATIBLE")
        cluster = Cluster()
        cluster.files[state_contract.RECORDS] = None  # the running image cannot answer: not a match
        self.blocked(cluster, "BLOCKED_STATE_COMPATIBILITY_UNVERIFIED")

    def test_a_release_checkout_that_differs_from_the_reviewed_contract_is_stale(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for path in [*state_contract.FILES, streaming_release.FLINK_DOCKERFILE]:
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / path, root / path)
            job = root / state_contract.JOB
            job.write_text(job.read_text().replace("block-a-transaction-dedup-v1", "block-a-transaction-dedup-v2"))
            cluster = Cluster()
            outcome = Harness(cluster, release_root=root).run()
        self.assertEqual(("BLOCKED", "STATE_CONTRACT_STALE"), (outcome.status, outcome.code))
        self.assertEqual([], mutations(cluster))

    def test_plan_images_must_be_immutable_digests(self) -> None:
        self.blocked(Cluster(), "PLAN_IMAGES", flink=f"{REGISTRY}/flink-block-a:latest")

    def test_equal_digests_change_nothing_and_unapproved_runs_only_check(self) -> None:
        cluster = Cluster()
        outcome = Harness(cluster).run(flink=FLINK_OLD, sinks=SINKS_OLD)
        self.assertEqual("NOT_CHANGED", outcome.status)
        self.assertEqual([], mutations(cluster))
        cluster = Cluster()
        outcome = Harness(cluster, approved=False).run()
        self.assertEqual("CHECKED_NOT_EXECUTED", outcome.status)
        self.assertEqual([], mutations(cluster))


class ReleaseSequenceTests(unittest.TestCase):
    def test_c1_release_writer_first_then_stop_patch_restore(self) -> None:
        cluster = Cluster()
        harness = Harness(cluster)
        outcome = harness.run()
        self.assertEqual("RELEASED", outcome.status, outcome.failure)
        self.assertEqual(["writer", "flink"], outcome.released)
        self.assertEqual([("patch", "writer", SINKS_NEW), ("stop", "features", FLINK_OLD),
                          ("stop", "cdc-landing", FLINK_OLD), ("patch", "jobmanager", FLINK_NEW),
                          ("patch", "taskmanager", FLINK_NEW), ("submit", "features", FLINK_NEW),
                          ("submit", "cdc-landing", FLINK_NEW)], mutations(cluster))
        submits = {entry[1]: list(entry[3]) for entry in cluster.log if entry[0] == "submit"}
        for key, argv in submits.items():
            self.assertNotIn("--allowNonRestoredState", argv)
            self.assertNotIn("FIRST_DEPLOY_BOOTSTRAP", argv)
            self.assertNotIn("--drain", argv)
            self.assertIn(outcome.savepoints[key], argv)  # exactly the savepoint this release took
        self.assertIn("pipeline.name=ewallet-feature-state", submits["features"])
        self.assertEqual("NORMAL_STREAMING", submits["features"][submits["features"].index("--mode") + 1])
        self.assertTrue(all(path.startswith(SAVEPOINTS) for path in outcome.savepoints.values()))
        self.assertEqual({"jobs", "names", "restored", "offsets", "new_input_records", "image",
                          "online_output_advanced"}, set(outcome.verification["flink"]))
        self.assertEqual(1, outcome.verification["writer"]["members"])
        # Every mutation is journaled first and preceded by an ownership/identity checkpoint.
        log = [entry for entry in cluster.log if entry[0] in {"patch", "stop", "submit", "event"}]
        for index, entry in enumerate(log):
            if entry[0] == "patch":
                self.assertEqual(("event", "streaming-patch-attempted"), log[index - 1])
            if entry[0] == "submit":
                self.assertEqual(("event", "streaming-submit-attempted"), log[index - 1])
            if entry[0] == "stop":
                self.assertEqual(("event", "streaming-stop-attempted"), log[index - 1])
        self.assertGreaterEqual(harness.checkpoints, 7)
        self.assertEqual("streaming-result", harness.events[-1][0])

    def test_flink_only_release_leaves_the_writer_alone(self) -> None:
        cluster = Cluster()
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual(("RELEASED", ["flink"]), (outcome.status, outcome.released))
        self.assertNotIn("writer", [entry[1] for entry in mutations(cluster) if entry[0] == "patch"])

    def test_writer_only_release_never_stops_flink(self) -> None:
        cluster = Cluster()
        outcome = Harness(cluster).run(flink=FLINK_OLD)
        self.assertEqual(("RELEASED", ["writer"]), (outcome.status, outcome.released))
        self.assertEqual([("patch", "writer", SINKS_NEW)], mutations(cluster))

    def test_the_probe_stops_without_drain_and_never_writes_kafka(self) -> None:
        probe = (ROOT / "scripts/ci/streaming_probe.py").read_text(encoding="utf-8")
        self.assertIn('"drain": False', probe)
        self.assertNotIn('"drain": True', probe)
        for forbidden in ("allowNonRestoredState", "alter_consumer_group_offsets", "delete_", "produce(",
                          "commit("):
            self.assertNotIn(forbidden, probe)


class RollbackTests(unittest.TestCase):
    def test_case_a_savepoint_failure_changes_nothing(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("stop_fails", "features"))
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual(("BLOCKED", "SAVEPOINT_FAILED"), (outcome.status, outcome.code))
        self.assertFalse(outcome.changed)
        self.assertEqual([("stop", "features", FLINK_OLD)], mutations(cluster))

    def test_case_b_landing_stop_failure_resumes_only_the_feature_job_on_the_old_image(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("stop_fails", "cdc-landing"))
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("ROLLED_BACK", outcome.status, outcome.rollback_errors)
        self.assertEqual([("stop", "features", FLINK_OLD), ("stop", "cdc-landing", FLINK_OLD),
                          ("submit", "features", FLINK_OLD)], mutations(cluster))
        self.assertEqual(FLINK_OLD, cluster.images["jobmanager"])
        running = [j for j in cluster.jobs if j["state"] == "RUNNING"]
        self.assertEqual({"features", "cdc-landing"}, {j["key"] for j in running})

    def test_case_c_restore_failure_without_output_rolls_back_images_and_release_savepoints(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("submit_fails", FLINK_NEW))
        outcome = Harness(cluster).run()
        self.assertEqual("ROLLED_BACK", outcome.status, (outcome.failure, outcome.rollback_errors))
        self.assertIsNone(outcome.side_effects)
        self.assertEqual({"jobmanager": FLINK_OLD, "taskmanager": FLINK_OLD, "writer": SINKS_OLD}, cluster.images)
        restored = [entry for entry in cluster.log if entry[0] == "submit" and entry[2] == FLINK_OLD]
        self.assertEqual(["features", "cdc-landing"], [entry[1] for entry in restored])
        for entry in restored:
            self.assertIn(outcome.savepoints[entry[1]], entry[3])
        self.assertEqual([], outcome.released)  # the verified writer was restored as well
        self.assertEqual({"features", "cdc-landing"}, {j["key"] for j in cluster.jobs if j["state"] == "RUNNING"})

    def test_case_c_a_running_new_job_without_output_is_stopped_before_the_rollback(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("submit_fails", "cdc-landing", FLINK_NEW))
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("ROLLED_BACK", outcome.status, (outcome.failure, outcome.rollback_errors))
        self.assertIn(("stop", "features", FLINK_NEW), mutations(cluster))
        stop_new = mutations(cluster).index(("stop", "features", FLINK_NEW))
        self.assertEqual(("patch", "taskmanager", FLINK_OLD), mutations(cluster)[stop_new + 1])
        # The rollback restores from the release savepoints, never from the new image's savepoint.
        restore = [e for e in cluster.log if e[0] == "submit" and e[1] == "features" and e[2] == FLINK_OLD][-1]
        self.assertIn(outcome.savepoints["features"], restore[3])

    def test_case_d_output_of_the_new_image_requires_recovery_without_mutation(self) -> None:
        cluster = Cluster()
        cluster.faults.add("output_on_new")
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("RECOVERY_REQUIRED", outcome.status)
        self.assertIn("output topics advanced", outcome.side_effects)
        last = mutations(cluster)[-1]
        self.assertEqual(("submit", "features", FLINK_NEW), last)  # nothing after the failure
        self.assertEqual(FLINK_NEW, cluster.images["jobmanager"])
        self.assertTrue(any("--allowNonRestoredState" in line for line in outcome.recovery))

    def test_case_d_a_landing_checkpoint_is_a_bronze_commit(self) -> None:
        cluster = Cluster()
        cluster.faults |= {"landing_checkpoint_on_new", ("submit_fails", "features", "never")}
        # The landing job checkpoints on the new image, then verification fails on the JobManager digest.
        harness = Harness(cluster)
        original = cluster.get

        def wrong_digest(kind, name):  # type: ignore[no-untyped-def]
            item = original(kind, name)
            if kind == "Pod" and cluster.images["jobmanager"] == FLINK_NEW and any(
                    e[0] == "submit" and e[1] == "cdc-landing" for e in cluster.log):
                item["status"]["containerStatuses"][0]["imageID"] = f"{REGISTRY}/flink-block-a@sha256:{'9' * 64}"
            return item

        cluster.get = wrong_digest  # type: ignore[method-assign]
        outcome = harness.run(sinks=SINKS_OLD)
        self.assertEqual("RECOVERY_REQUIRED", outcome.status, outcome.failure)
        self.assertIn("landing job completed a checkpoint", outcome.side_effects)

    def test_case_d_unmeasurable_output_requires_recovery(self) -> None:
        cluster = Cluster()
        cluster.faults |= {("submit_fails", FLINK_NEW), "kafka_down_after_flink_patch"}
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("RECOVERY_REQUIRED", outcome.status)
        self.assertIn("unmeasurable", outcome.side_effects)
        self.assertEqual(FLINK_NEW, cluster.images["jobmanager"])

    def test_a_lost_stop_is_unknown_state_and_requires_recovery(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("stop_lost", "features"))
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("RECOVERY_REQUIRED", outcome.status)
        self.assertEqual([("stop", "features", FLINK_OLD)], mutations(cluster))

    def test_case_e_lost_ownership_propagates_and_stops_every_mutation(self) -> None:
        def lose(count: int) -> None:
            if count == 3:
                raise OwnershipUncertain("lease renewed by another holder", "LOCK_LOST")

        cluster = Cluster()
        harness = Harness(cluster, checkpoint=lose)
        with self.assertRaises(OwnershipUncertain):
            harness.run()
        before = len(mutations(cluster))
        self.assertLessEqual(before, 2)
        self.assertTrue(harness.release.out.changed)  # the transaction maps it to RECOVERY_REQUIRED

    def test_a_failed_rollback_is_rollback_failed_with_every_error(self) -> None:
        cluster = Cluster()
        cluster.faults |= {("submit_fails", FLINK_NEW), ("submit_fails", FLINK_OLD)}
        outcome = Harness(cluster).run(sinks=SINKS_OLD)
        self.assertEqual("ROLLBACK_FAILED", outcome.status)
        self.assertTrue(outcome.rollback_errors and all(e.startswith("flink rollback") for e in outcome.rollback_errors))


class JobManagerRolloutTests(unittest.TestCase):
    """A JobManager image that never becomes Ready (P2-B final): rollback success means verified recovery."""

    def test_a_broken_jobmanager_image_is_rolled_back_without_reading_through_it(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("jm_broken", FLINK_NEW))
        outcome = Harness(cluster).run()
        self.assertEqual("ROLLED_BACK", outcome.status, (outcome.failure, outcome.rollback_errors))
        self.assertIn("Flink rollout", outcome.failure)
        self.assertEqual({"jobmanager": FLINK_OLD, "taskmanager": FLINK_OLD, "writer": SINKS_OLD}, cluster.images)
        submits = [entry for entry in cluster.log if entry[0] == "submit"]
        self.assertEqual([("features", FLINK_OLD), ("cdc-landing", FLINK_OLD)], [entry[1:3] for entry in submits])
        for entry in submits:  # exactly the savepoints this release took, never an older one
            self.assertIn(outcome.savepoints[entry[1]], entry[3])
        self.assertEqual({"features", "cdc-landing"}, {j["key"] for j in cluster.jobs if j["state"] == "RUNNING"})

    def test_a_stuck_jobmanager_rollback_is_never_reported_as_rolled_back(self) -> None:
        cluster = Cluster()
        cluster.faults |= {("jm_broken", FLINK_NEW), "jm_rollback_stuck"}
        outcome = Harness(cluster).run()
        self.assertEqual("ROLLBACK_FAILED", outcome.status)
        self.assertIn("Flink rollback rollout", " ".join(outcome.rollback_errors))
        # The template is back on the previous image (desired state), but nothing was submitted on any image:
        # the jobs stay stopped at the release savepoints for the owner's recovery.
        self.assertEqual(FLINK_OLD, cluster.images["jobmanager"])
        self.assertFalse([entry for entry in cluster.log if entry[0] == "submit"])
        self.assertEqual({"features", "cdc-landing"}, set(outcome.savepoints))

    def test_the_stuck_rollback_journal_keeps_what_the_owner_recovery_needs(self) -> None:
        cluster = Cluster()
        cluster.faults |= {("jm_broken", FLINK_NEW), "jm_rollback_stuck"}
        report = TransactionTests().transaction(cluster)
        self.assertEqual(("ROLLBACK_FAILED", True), (report["verdict"], report["recovery"]["recovery_required"]))
        action = next(a for a in report["recovery"]["actions"] if a["action"] == "streaming-recovery")
        self.assertEqual({"features", "cdc-landing"}, {s["job"] for s in action["savepoints"]})
        jobmanager = [p for p in action["image_patches"] if p["workload"] == f"StatefulSet/{NAMES['jobmanager']}"]
        self.assertEqual((FLINK_OLD, FLINK_NEW), (jobmanager[0]["previous_image"], jobmanager[0]["target_image"]))
        self.assertTrue(action["output_boundary"])
        steps = " ".join(action["jobmanager"])
        for required in (POD, "previous_image", "never two JobManagers", "HA ConfigMaps", "--allowNonRestoredState",
                         "checkpoint after the restore"):
            self.assertIn(required, steps)

    def test_a_rollback_restore_must_complete_a_checkpoint(self) -> None:
        cluster = Cluster()
        cluster.faults.add(("jm_broken", FLINK_NEW))
        original = cluster.job

        def without_checkpoint(*args, **kwargs):  # type: ignore[no-untyped-def]
            job = original(*args, **kwargs)
            job["checkpoints"]["latest_completed"] = job["checkpoints"]["restored"]
            return job
        cluster.job = without_checkpoint  # type: ignore[method-assign]
        outcome = Harness(cluster).run()
        self.assertEqual("ROLLBACK_FAILED", outcome.status)
        self.assertIn("checkpoint after the rollback restore", " ".join(outcome.rollback_errors))


class WriterTests(unittest.TestCase):
    def test_a_writer_that_never_joined_is_rolled_back(self) -> None:
        cluster = Cluster()
        cluster.faults.add("writer_crash")
        outcome = Harness(cluster).run()
        self.assertEqual("ROLLED_BACK", outcome.status, outcome.failure)
        self.assertEqual([("patch", "writer", SINKS_NEW), ("patch", "writer", SINKS_OLD)], mutations(cluster))
        self.assertEqual(SINKS_OLD, cluster.images["writer"])
        self.assertEqual(FLINK_OLD, cluster.images["jobmanager"])  # Flink never touched

    def test_a_writer_that_joined_and_committed_requires_recovery(self) -> None:
        cluster = Cluster()
        cluster.faults.add("writer_crash_after_join")
        outcome = Harness(cluster).run()
        self.assertEqual("RECOVERY_REQUIRED", outcome.status)
        self.assertIn("joined", outcome.side_effects)
        self.assertEqual([("patch", "writer", SINKS_NEW)], mutations(cluster))

    def test_a_concurrent_writer_change_is_never_overwritten(self) -> None:
        cluster = Cluster()
        original = cluster.probe_kafka

        def changed_meanwhile(payload):  # type: ignore[no-untyped-def]
            cluster.images["writer"] = f"{REGISTRY}/streaming-sinks@sha256:{'6' * 64}"
            return original(payload)

        cluster.probe_kafka = changed_meanwhile  # type: ignore[method-assign]
        outcome = Harness(cluster).run(flink=FLINK_OLD)
        self.assertEqual(("BLOCKED", "WRITER_NOT_PATCHED"), (outcome.status, outcome.code))
        self.assertEqual([], mutations(cluster))

    def test_a_writer_group_that_is_not_single_blocks(self) -> None:
        cluster = Cluster()
        cluster.members[WRITER_GROUP].append({"client_id": "rogue", "host": "/10.0.0.8", "partitions": []})
        outcome = Harness(cluster).run()
        self.assertEqual(("BLOCKED", "WRITER_GROUP_NOT_SINGLE"), (outcome.status, outcome.code))
        self.assertEqual([], mutations(cluster))


class TransactionTests(unittest.TestCase):
    """The executor inside production_release.run: journal, verdict states and the recovery plan."""

    def transaction(self, cluster: Cluster, approved: bool = True, checkpoint=None) -> dict:  # type: ignore[no-untyped-def]
        plan = {"stage": "production", "git_sha": "0" * 40, "release_branch": "release/streaming", "units": [unit()]}
        saved = os.environ.get("PROMOTION_APPROVED")
        os.environ["PROMOTION_APPROVED"] = "yes" if approved else "no"
        original = streaming_release.PROBE
        try:
            with tempfile.TemporaryDirectory() as tmp:
                report = production_release.run(plan, "ewallet-cicd-streaming-release", {}, execute=True, kube=None,
                                                streaming_runtime=cluster, checkpoint=checkpoint,
                                                journal_path=Path(tmp) / "journal.json")
                report["journal"] = json.loads((Path(tmp) / "journal.json").read_text())
        finally:
            streaming_release.PROBE = original
            if saved is None:
                os.environ.pop("PROMOTION_APPROVED", None)
            else:
                os.environ["PROMOTION_APPROVED"] = saved
        return report

    def test_verdicts(self) -> None:
        def rolling(cluster: Cluster) -> None:
            cluster.strategy = "RollingUpdate"

        cases = (
            (set(), None, "RELEASE_COMPLETE", True),
            (set(), rolling, "FAILED_NOTHING_CHANGED", False),
            # The writer was released first, so a Flink savepoint failure restores it: rolled back.
            ({("stop_fails", "features")}, None, "FAILED_ROLLED_BACK", True),
            ({"writer_crash"}, None, "FAILED_ROLLED_BACK", True),
            ({("submit_fails", FLINK_NEW)}, None, "FAILED_ROLLED_BACK", True),
            ({"output_on_new"}, None, "RECOVERY_REQUIRED", True),
            ({"writer_crash_after_join"}, None, "RECOVERY_REQUIRED", True),
            ({("submit_fails", FLINK_NEW), ("submit_fails", FLINK_OLD)}, None, "ROLLBACK_FAILED", True),
        )
        for faults, setup, verdict, changed in cases:
            with self.subTest(verdict=verdict, faults=faults):
                cluster = Cluster()
                cluster.faults |= faults
                if setup:
                    setup(cluster)
                report = self.transaction(cluster)
                self.assertEqual(verdict, report["verdict"], report["failure"])
                self.assertEqual(changed, report["production_changed"])
                self.assertEqual(verdict, report["journal"]["state"])

    def test_success_is_verified_by_the_executor_readback(self) -> None:
        report = self.transaction(Cluster())
        self.assertEqual("PASS", report["verification"]["status"])
        self.assertEqual("streaming_release readback", report["verification"]["source"])
        self.assertEqual("NOT_APPLICABLE", report["registry"]["status"])

    def test_recovery_plan_lists_the_savepoints_patches_and_output_boundary(self) -> None:
        cluster = Cluster()
        cluster.faults.add("output_on_new")
        report = self.transaction(cluster)
        self.assertTrue(report["recovery"]["recovery_required"])
        action = next(a for a in report["recovery"]["actions"] if a["action"] == "streaming-recovery")
        self.assertEqual({"features", "cdc-landing"}, {s["job"] for s in action["savepoints"]})
        self.assertTrue(action["output_boundary"])

    def test_without_the_approval_nothing_changes(self) -> None:
        cluster = Cluster()
        report = self.transaction(cluster, approved=False)
        self.assertEqual("CHECKED_NOT_EXECUTED", report["verdict"])
        self.assertEqual([], mutations(cluster))

    def test_lost_ownership_is_recovery_required(self) -> None:
        def lose(*_args) -> None:  # type: ignore[no-untyped-def]
            if any(entry[0] == "patch" for entry in cluster.log):
                raise OwnershipUncertain("lease lost", "LOCK_LOST")

        cluster = Cluster()
        report = self.transaction(cluster, checkpoint=lose)
        self.assertEqual("RECOVERY_REQUIRED", report["verdict"])
        self.assertTrue(report["lock_lost"])

    def test_a_streaming_unit_runs_alone_and_needs_its_runtime(self) -> None:
        plan = {"stage": "production", "git_sha": "0" * 40, "units": [unit()]}
        with self.assertRaisesRegex(production_release.ProductionReleaseError, "only unit"):
            production_release.run(plan, "ctx", {}, execute=True, kube=None, streaming_runtime=None)


class FirstAdoptionTests(unittest.TestCase):
    """The first release from the actual P1 runtime (P2-B.1): attested baseline, legacy job name."""

    def test_the_attested_p1_baseline_is_released_by_the_normal_path(self) -> None:
        cluster = p1_cluster()
        harness = Harness(cluster)
        outcome = harness.run()
        self.assertEqual("RELEASED", outcome.status, outcome.failure)
        readback = next(fields for event, fields in harness.events if event == "streaming-readback")
        self.assertEqual(BASELINE["id"], readback["baseline"])
        self.assertTrue(readback["jobs"]["features"]["identified_as"].startswith("legacy"))
        self.assertEqual("stable", readback["jobs"]["cdc-landing"]["identified_as"])
        # The P1 image has no state_contract module: only its own source files are read.
        self.assertEqual(set(state_contract.FILES), set(cluster.files_requested))
        self.assertEqual({"ewallet-feature-state", "ewallet-cdc-landing"},
                         {j["name"] for j in cluster.jobs if j["state"] == "RUNNING"})
        self.assertEqual(P1_FLINK, outcome.previous_images["flink"])

    def test_after_adoption_the_legacy_name_is_no_longer_accepted(self) -> None:
        cluster = Cluster()  # executor-released images
        cluster.jobs[0]["name"] = LEGACY_NAME
        outcome = Harness(cluster).run()
        self.assertEqual(("BLOCKED", "BLOCKED_STATE_COMPATIBILITY_UNVERIFIED"), (outcome.status, outcome.code))
        self.assertEqual([], mutations(cluster))

    def test_altered_provenance_is_unverified(self) -> None:
        def other_writer(cluster: Cluster) -> None:
            cluster.images["writer"] = SINKS_OLD

        def other_content(cluster: Cluster) -> None:  # baseline digests, but the files are not the attested build
            cluster.files[state_contract.TOPICS] = cluster.files[state_contract.TOPICS].replace(
                '"ewallet-cdc-landing-v1"', '"ewallet-cdc-landing-v0"')

        def other_flink(cluster: Cluster) -> None:
            cluster.version = "1.19.2"

        for change in (other_writer, other_content, other_flink):
            with self.subTest(change.__name__):
                cluster = p1_cluster()
                change(cluster)
                outcome = Harness(cluster).run()
                self.assertEqual(("BLOCKED", "BLOCKED_STATE_COMPATIBILITY_UNVERIFIED"), (outcome.status, outcome.code),
                                 outcome.failure)
                self.assertEqual([], mutations(cluster))

    def test_a_new_job_without_the_stable_name_fails_before_the_landing_job_is_submitted(self) -> None:
        cluster = p1_cluster()
        cluster.faults.add(("ignore_pipeline_name", FLINK_NEW))
        outcome = Harness(cluster).run(sinks=P1_SINKS)
        self.assertEqual("ROLLED_BACK", outcome.status, (outcome.failure, outcome.rollback_errors))
        self.assertIn("named", outcome.failure)
        self.assertNotIn(("submit", "cdc-landing", FLINK_NEW), mutations(cluster))
        # Rolled back to the attested P1 image from the release savepoints.
        self.assertEqual(P1_FLINK, cluster.images["jobmanager"])
        self.assertEqual({"features", "cdc-landing"}, {j["key"] for j in cluster.jobs if j["state"] == "RUNNING"})

    def test_the_baseline_entry_is_reproduced_from_its_build_evidence(self) -> None:
        import base64
        import hashlib
        import io
        import tarfile

        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / "source.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                for path in [*state_contract.FILES, streaming_release.FLINK_DOCKERFILE]:
                    data = (ROOT / path).read_bytes()
                    info = tarfile.TarInfo(path)
                    info.size = len(data)
                    tar.addfile(info, io.BytesIO(data))
            digest = hashlib.sha256(archive.read_bytes()).digest()
            record = {"id": "b1", "status": "SUCCESS",
                      "sourceProvenance": {"fileHashes": {"gs://x#1": {"fileHash": [
                          {"type": "SHA256", "value": base64.urlsafe_b64encode(digest).decode()}]}}},
                      "results": {"images": [{"name": f"{REGISTRY}/flink-block-a:t", "digest": "sha256:" + "1" * 64},
                                             {"name": f"{REGISTRY}/streaming-sinks:t", "digest": "sha256:" + "3" * 64}]}}
            entry = streaming_release.attest_baseline(archive, record, baseline_id="b1")
            self.assertEqual({"flink-block-a": FLINK_OLD, "streaming-sinks": SINKS_OLD}, entry["images"])
            self.assertEqual((CONTRACT["state_fingerprint"], BASELINE["flink_version"]),
                             (entry["state_fingerprint"], entry["flink_version"]))
            refusals = {"not the build's source": dict(record, sourceProvenance={"fileHashes": {"x": {"fileHash": [
                            {"type": "SHA256", "value": base64.urlsafe_b64encode(b"0" * 32).decode()}]}}}),
                        "not SUCCESS": dict(record, status="FAILURE"),
                        "both streaming images": dict(record, results={"images": record["results"]["images"][:1]})}
            for message, bad in refusals.items():
                with self.subTest(message), self.assertRaisesRegex(streaming_release.StreamingReleaseError, message):
                    streaming_release.attest_baseline(archive, bad, baseline_id="b1")


    def test_r2_restores_only_its_own_new_boundary_never_the_pre_r1_savepoints(self) -> None:
        cluster = p1_cluster()
        r1 = Harness(cluster).run(sinks=P1_SINKS)  # R1: P1 -> new image
        self.assertEqual("RELEASED", r1.status, r1.failure)
        cluster.end["ewallet.transactions.raw.v1"]["0"] += 50  # events processed after R1
        before = len(cluster.log)
        r2 = Harness(cluster).run(flink=FLINK_OLD, sinks=P1_SINKS)  # R2: a separately approved release back
        self.assertEqual("RELEASED", r2.status, r2.failure)
        self.assertFalse(set(r2.savepoints.values()) & set(r1.savepoints.values()))
        for entry in cluster.log[before:]:
            if entry[0] == "submit":
                self.assertIn(r2.savepoints[entry[1]], entry[3])  # the boundary R2 itself just took
                self.assertFalse(set(r1.savepoints.values()) & set(entry[3]))


def receipt(cluster: Cluster) -> dict:
    return json.loads((cluster.annotations or {})[streaming_release.RECEIPT])


def after_r1() -> Cluster:
    """P1 runtime, then R1 (a normal release to the new images), then events processed by the new images."""

    cluster = p1_cluster()
    r1 = Harness(cluster).run()
    assert r1.status == "RELEASED", r1.failure
    cluster.end["ewallet.transactions.raw.v1"]["0"] += 50
    return cluster


class AttestedRollbackTests(unittest.TestCase):
    """P2-B.2: R2, an explicit rollback release to the attested P1 pair; R3, the return to the reviewed P2 digests."""

    def r2(self, cluster: Cluster, approved: bool = True, checkpoint=None, contract=None,  # type: ignore[no-untyped-def]
           baseline: str = BASELINE["id"], **images: str) -> streaming_release.Outcome:
        harness = Harness(cluster, approved=approved, checkpoint=checkpoint, rollback_baseline=baseline)
        if contract is not None:
            harness.release.contract = contract
        self.events = harness.events
        return harness.run(**({"flink": P1_FLINK, "sinks": P1_SINKS} | images))

    def test_r1_records_the_attested_p1_pair_as_its_previous_deployment(self) -> None:
        cluster = after_r1()
        self.assertEqual({"images": {"flink": FLINK_NEW, "writer": SINKS_NEW},
                          "previous": {"flink": P1_FLINK, "writer": P1_SINKS},
                          "previous_baseline": BASELINE["id"], "release_sha": "a" * 40}, receipt(cluster))

    def test_r2_rolls_back_to_the_exact_p1_pair_from_its_own_fresh_savepoints(self) -> None:
        cluster = after_r1()
        cluster.faults.add(("ignore_pipeline_name", P1_FLINK))  # the P1 image may keep the legacy job name
        before = len(cluster.log)
        outcome = self.r2(cluster)
        self.assertEqual("RELEASED", outcome.status, (outcome.failure, outcome.rollback_errors))
        self.assertEqual({"jobmanager": P1_FLINK, "taskmanager": P1_FLINK, "writer": P1_SINKS}, cluster.images)
        readback = next(fields for event, fields in self.events if event == "streaming-readback")
        self.assertEqual(("ATTESTED_BASELINE_ROLLBACK", BASELINE["id"]), (readback["intent"], readback["rollback_baseline"]))
        log = cluster.log[before:]
        # Fresh boundary: stop (savepoint) of the running new jobs first, then the patch, then restore from exactly it.
        self.assertEqual(("stop", "features", FLINK_NEW), next(e for e in log if e[0] == "stop")[:3])
        submits = [e for e in log if e[0] == "submit"]
        self.assertEqual(2, len(submits))
        for entry in submits:
            self.assertIn(outcome.savepoints[entry[1]], entry[3])
            self.assertFalse({"savepoint-4ce065", "savepoint-993918"} & {a.rsplit("/", 1)[-1] for a in entry[3]})
        self.assertEqual("continuous (committed >= pre-release on every source partition)",
                         outcome.verification["flink"]["offsets"])
        self.assertEqual(1, outcome.verification["writer"]["members"])
        self.assertEqual({"images": {"flink": P1_FLINK, "writer": P1_SINKS},
                          "previous": {"flink": FLINK_NEW, "writer": SINKS_NEW}, "previous_baseline": None,
                          "release_sha": "a" * 40}, receipt(cluster))

    def test_r3_returns_to_the_reviewed_p2_digests_by_the_normal_path(self) -> None:
        cluster = after_r1()
        self.assertEqual("RELEASED", self.r2(cluster).status)
        outcome = Harness(cluster).run()  # R3: a separate, normal release of the same reviewed digests
        self.assertEqual("RELEASED", outcome.status, outcome.failure)
        self.assertEqual({"jobmanager": FLINK_NEW, "taskmanager": FLINK_NEW, "writer": SINKS_NEW}, cluster.images)
        self.assertEqual(BASELINE["id"], receipt(cluster)["previous_baseline"])

    def test_invalid_rollbacks_fail_closed_before_any_mutation(self) -> None:
        def tamper(field: str, value: object):  # type: ignore[no-untyped-def]
            def change(cluster: Cluster) -> None:
                data = receipt(cluster)
                data[field] = value
                cluster.annotations[streaming_release.RECEIPT] = json.dumps(data)  # type: ignore[index]
            return change

        def no_receipt(cluster: Cluster) -> None:
            cluster.annotations = None

        def changed_since(cluster: Cluster) -> None:  # the running images are not the release the receipt records
            cluster.images.update(jobmanager=FLINK_OLD, taskmanager=FLINK_OLD)

        altered = P1_FLINK[:-1] + ("0" if P1_FLINK[-1] != "0" else "1")
        incompatible = copy.deepcopy(CONTRACT)
        incompatible["baselines"][0]["state_fingerprint"] = "0" * 64
        cases = (
            ("no receipt", no_receipt, {}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("not the previous deployment", tamper("previous", {"flink": FLINK_OLD, "writer": SINKS_OLD}), {}, None,
             streaming_release.ROLLBACK_UNVERIFIED),
            ("previous not attested", tamper("previous_baseline", None), {}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("runtime changed since", changed_since, {}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("unknown baseline", None, {"baseline": "p0-unknown"}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("altered digest", None, {"flink": altered}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("incomplete pair", None, {"sinks": SINKS_NEW}, None, streaming_release.ROLLBACK_UNVERIFIED),
            ("incompatible state", None, {}, incompatible, "BLOCKED_STATE_INCOMPATIBLE"),
        )
        for label, change, images, contract, code in cases:
            with self.subTest(label):
                cluster = after_r1()
                if change:
                    change(cluster)
                before = len(mutations(cluster))
                outcome = self.r2(cluster, contract=contract, **images)
                self.assertEqual(("BLOCKED", code), (outcome.status, outcome.code), outcome.failure)
                self.assertEqual(before, len(mutations(cluster)))

    def test_a_normal_release_may_not_target_the_attested_pair(self) -> None:
        cluster = after_r1()
        before = len(mutations(cluster))
        outcome = Harness(cluster).run(flink=P1_FLINK, sinks=P1_SINKS)
        self.assertEqual(("BLOCKED", streaming_release.ROLLBACK_UNVERIFIED), (outcome.status, outcome.code))
        self.assertEqual(before, len(mutations(cluster)))

    def test_unproven_boundaries_and_writer_change_nothing(self) -> None:
        def kafka_down(cluster: Cluster) -> None:
            original = cluster.exec_jm

            def exec_jm(argv, stdin, timeout):  # type: ignore[no-untyped-def]
                if len(argv) > 2 and argv[2] == "kafka":
                    return 1, json.dumps({"error": "KafkaException: transport failure"}), ""
                return original(argv, stdin, timeout)
            cluster.exec_jm = exec_jm  # type: ignore[method-assign]

        def two_writers(cluster: Cluster) -> None:
            cluster.members[WRITER_GROUP].append({"client_id": "writer", "host": "/10.0.0.8", "partitions": []})

        for change, code in ((kafka_down, "WRITER_GROUP_UNREADABLE"), (two_writers, "WRITER_GROUP_NOT_SINGLE")):
            with self.subTest(change.__name__):
                cluster = after_r1()
                change(cluster)
                before = len(mutations(cluster))
                outcome = self.r2(cluster)
                self.assertEqual(("BLOCKED", code), (outcome.status, outcome.code), outcome.failure)
                self.assertEqual(before, len(mutations(cluster)))

    def test_without_the_approval_r2_only_checks(self) -> None:
        cluster = after_r1()
        before = len(mutations(cluster))
        self.assertEqual("CHECKED_NOT_EXECUTED", self.r2(cluster, approved=False).status)
        self.assertEqual(before, len(mutations(cluster)))

    def test_r2_failures_keep_the_transaction_semantics(self) -> None:
        cases = (({("submit_fails", P1_FLINK)}, "ROLLED_BACK", FLINK_NEW),       # C: back to the running P2 release
                 ({("output_on", P1_FLINK)}, "RECOVERY_REQUIRED", P1_FLINK),      # D: P1 wrote output, no mutation
                 ({("submit_fails", P1_FLINK), ("submit_fails", FLINK_NEW)}, "ROLLBACK_FAILED", FLINK_NEW))
        for faults, status, image in cases:
            with self.subTest(status):
                cluster = after_r1()
                cluster.faults |= faults
                outcome = self.r2(cluster)
                self.assertEqual(status, outcome.status, (outcome.failure, outcome.rollback_errors))
                self.assertEqual(image, cluster.images["jobmanager"])
                self.assertEqual(FLINK_NEW, receipt(cluster)["images"]["flink"])  # the receipt stays R1's

    def test_an_unrecorded_release_cannot_be_rolled_back(self) -> None:
        cluster = p1_cluster()
        cluster.faults.add("receipt_rejected")
        r1 = Harness(cluster).run()
        self.assertEqual("RELEASED", r1.status)
        self.assertTrue(str(r1.verification["receipt"]).startswith("NOT_WRITTEN"))
        cluster.faults.discard("receipt_rejected")
        self.assertEqual(streaming_release.ROLLBACK_UNVERIFIED, self.r2(cluster).code)

    def test_r2_in_the_transaction_journal_and_lost_ownership(self) -> None:
        def lose(count: int) -> None:
            if count > 3:
                raise OwnershipUncertain("lease lost", "LOCK_LOST")

        for checkpoint, verdict in ((None, "RELEASE_COMPLETE"), (lose, "RECOVERY_REQUIRED")):
            with self.subTest(verdict):
                cluster = after_r1()
                plan = {"stage": "production", "git_sha": "b" * 40, "release_branch": "release/streaming",
                        "intent": "ATTESTED_BASELINE_ROLLBACK", "rollback_baseline": BASELINE["id"],
                        "units": [unit(P1_FLINK, P1_SINKS)]}
                def check(calls: dict = {"n": 0}, lost=checkpoint) -> None:  # noqa: B006 (one counter per run)
                    calls["n"] += 1
                    if lost:
                        lost(calls["n"])

                saved = os.environ.get("PROMOTION_APPROVED")
                os.environ["PROMOTION_APPROVED"] = "yes"
                try:
                    with tempfile.TemporaryDirectory() as tmp:
                        report = production_release.run(plan, "ewallet-cicd-streaming-release", {}, execute=True,
                                                        kube=None, streaming_runtime=cluster, checkpoint=check,
                                                        journal_path=Path(tmp) / "journal.json")
                        journal = json.loads((Path(tmp) / "journal.json").read_text())
                finally:
                    if saved is None:
                        os.environ.pop("PROMOTION_APPROVED", None)
                    else:
                        os.environ["PROMOTION_APPROVED"] = saved
                self.assertEqual(verdict, report["verdict"], report["failure"])
                self.assertEqual(("ATTESTED_BASELINE_ROLLBACK", BASELINE["id"]),
                                 (journal["intent"], journal["rollback_baseline"]))


class JobIdentificationTests(unittest.TestCase):
    @staticmethod
    def release() -> streaming_release.Release:
        release = streaming_release.Release.__new__(streaming_release.Release)
        release.contract, release.jobs = CONTRACT, {job["key"]: job for job in CONTRACT["flink"]["jobs"]}
        return release

    def blocked(self, cluster: Cluster, code: str) -> None:
        outcome = Harness(cluster).run()
        self.assertEqual(("BLOCKED", code), (outcome.status, outcome.code), outcome.failure)
        self.assertEqual([], mutations(cluster))

    def test_operator_names_are_exact_never_substrings(self) -> None:
        job = Cluster().jobs[0]
        names = streaming_release._operator_names(job)
        self.assertTrue({"transaction-dedup", "managed-31-feature-state", "Sink: Writer"} <= names)
        self.assertNotIn("managed-31-feature", names)
        renamed = {**job, "operators": [d.replace("managed-31-feature-state", "managed-31-feature-state-v2")
                                        for d in job["operators"]],
                   "vertices": [{**v, "name": v["name"].replace("managed-31-feature-state", "managed-31-feature-state-v2")}
                                for v in job["vertices"]]}
        self.assertNotIn("managed-31-feature-state", streaming_release._operator_names(renamed))

    def test_pyflink_fused_vertex_names_from_gke(self) -> None:
        # Vertex names of the feature job as Flink REST reported them on GKE (P2-C R0, job 4508462e): PyFlink
        # fuses Python operators into one vertex joined by ", " and forks a chain as "A -> (B, C)".
        gke = {"vertices": [
            {"name": "transaction-dedup, Filter, _stream_key_by_map_operator"},
            {"name": "managed-31-feature-state -> (Filter, Map -> *anonymous_datastream_source$5*[13] -> Calc[14] -> "
                     "feature_online_sink[15]: Writer -> feature_online_sink[15]: Committer, Filter)"},
            {"name": "Source: redpanda-raw-and-retry -> Extract-Timestamp -> canonical-parse-and-validate -> "
                     "(Filter, bootstrap-completion-gate -> Calc(select=[f0 AS payload]))"}]}
        names = streaming_release._operator_names(gke)
        self.assertTrue({"transaction-dedup", "managed-31-feature-state", "Filter", "bootstrap-completion-gate",
                         "feature_online_sink[15]: Committer", "Calc(select=[f0 AS payload])"} <= names, names)
        job = {"name": "ewallet-feature-state", "id": "j", **gke}
        self.assertEqual(("features", "stable"), self.release().classify(job, None))
        for vertex in ("transaction-dedup-v2, Filter, _stream_key_by_map_operator",  # renamed
                       "transaction-dedu, Filter", "x-transaction-dedup, Filter"):    # substrings never match
            changed = {"vertices": [{"name": vertex}, gke["vertices"][1]]}
            self.assertNotIn("transaction-dedup", streaming_release._operator_names(changed))
            with self.assertRaisesRegex(streaming_release.Blocked, "JOB_IDENTITY_MISMATCH"):
                self.release().classify({"name": "ewallet-feature-state", "id": "j", **changed}, None)

    def test_unsafe_identities_are_refused_before_any_mutation(self) -> None:
        missing = Cluster()
        missing.jobs = missing.jobs[:1]
        self.blocked(missing, "JOB_NOT_FOUND")
        impostor = Cluster()  # the stable name without the contract operators
        impostor.jobs.append({**impostor.job("cdc-landing", "gs://x"), "name": "ewallet-feature-state"})
        self.blocked(impostor, "JOB_IDENTITY_MISMATCH")
        renamed = p1_cluster()  # the feature operators under a name the contract does not accept
        renamed.jobs[0]["name"] = "insert-into_default_catalog.default_database.something_else"
        self.blocked(renamed, "JOB_IDENTITY_MISMATCH")
        two_legacy = p1_cluster()
        two_legacy.jobs.append(two_legacy.job("features", "gs://x", image=P1_FLINK, name=LEGACY_NAME))
        self.blocked(two_legacy, "AMBIGUOUS_JOBS")


class ContractTests(unittest.TestCase):
    def test_the_contract_refuses_unsafe_variants(self) -> None:
        raw = json.loads((ROOT / streaming_release.CONTRACT).read_text(encoding="utf-8"))

        def variant(change) -> dict:  # type: ignore[no-untyped-def]
            data = copy.deepcopy(raw)
            change(data)
            return data

        cases = {
            "allowNonRestoredState": lambda d: d["flink"]["jobs"][0]["submit"].append("--allowNonRestoredState"),
            "drain": lambda d: d["flink"]["jobs"][1]["submit"].append("--drain"),
            "bootstrap": lambda d: d["flink"]["jobs"][0]["submit"].append("FIRST_DEPLOY_BOOTSTRAP"),
            "no savepoint": lambda d: d["flink"]["jobs"][1]["submit"].remove("{savepoint}"),
            "order": lambda d: d["flink"]["jobs"].reverse(),
            "deployment": lambda d: d["flink"]["jobmanager"].update(kind="Deployment"),
            "namespace": lambda d: d.update(namespace="ewallet-agents"),
        }
        for name, change in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "c.json"
                path.write_text(json.dumps(variant(change)))
                with self.assertRaises(streaming_release.StreamingReleaseError):
                    streaming_release.load_contract(path)

    def test_contract_names_match_the_streaming_sources(self) -> None:
        topics = (ROOT / state_contract.TOPICS).read_text(encoding="utf-8")
        names = set(re.findall(r'"(ewallet[.-][a-z0-9.-]+)"', topics))
        used = set(CONTRACT["kafka"]["output_topics"]) | {CONTRACT["writer"]["group"], CONTRACT["writer"]["topic"]}
        for job in CONTRACT["flink"]["jobs"]:
            used |= {job["group"], *job["source_topics"]}
        self.assertLessEqual(used, names)
        landing = (ROOT / state_contract.LANDING).read_text(encoding="utf-8")
        self.assertIn(CONTRACT["flink"]["jobs"][1]["name"], landing)
        job = (ROOT / state_contract.JOB).read_text(encoding="utf-8")
        for operator in CONTRACT["flink"]["jobs"][0]["operators"]:
            self.assertIn(f'.name("{operator}")', job)
        self.assertEqual([], CONTRACT["flink"]["jobs"][1]["operators"])  # the landing job sets its own name
        self.assertIn(f'"pipeline.name", "{CONTRACT["flink"]["jobs"][1]["name"]}"', landing)
        self.assertIn(f"pipeline.name={CONTRACT['flink']['jobs'][0]['name']}", CONTRACT["flink"]["jobs"][0]["submit"])
        self.assertEqual(CONTRACT["state_fingerprint"], state_contract.fingerprint(sources())["all"])

    def test_the_statefulset_proposal_keeps_the_deployment_pod_template(self) -> None:
        runtime = template("streaming-runtime.yaml.tmpl")
        proposal = template("streaming-jobmanager-statefulset.proposed.yaml")
        deployment = next(d for d in runtime if d["kind"] == "Deployment"
                          and d["metadata"]["name"] == NAMES["jobmanager"])
        statefulset = next(d for d in proposal if d["kind"] == "StatefulSet")
        self.assertEqual(deployment["spec"]["template"], statefulset["spec"]["template"])
        self.assertEqual(deployment["spec"]["selector"], statefulset["spec"]["selector"])
        self.assertEqual((NAMES["jobmanager"], 1, "Parallel"),
                         (statefulset["metadata"]["name"], statefulset["spec"]["replicas"],
                          statefulset["spec"]["podManagementPolicy"]))
        self.assertEqual(f"{NAMES['jobmanager']}-0", POD)

    def test_the_statefulset_is_controlled_like_the_deployment_it_replaces(self) -> None:
        runtime = template("streaming-runtime.yaml.tmpl")
        proposal = template("streaming-jobmanager-statefulset.proposed.yaml")
        statefulset = next(d for d in proposal if d["kind"] == "StatefulSet")
        labels = statefulset["spec"]["template"]["metadata"]["labels"]
        # Parallel, not OrderedReady: a never-Ready -0 must be replaced when the executor reverts the image
        # (P2-B.1, measured on Kubernetes 1.37); one replica, so never two JobManagers.
        self.assertEqual(("Parallel", 1, {"type": "RollingUpdate"}),
                         (statefulset["spec"]["podManagementPolicy"], statefulset["spec"]["replicas"],
                          statefulset["spec"]["updateStrategy"]))
        headless = next(d for d in proposal if d["kind"] == "Service")
        self.assertEqual((headless["metadata"]["name"], None),
                         (statefulset["spec"]["serviceName"], headless["spec"]["clusterIP"] and None))
        selectors = [d["spec"]["selector"] for d in runtime if d["kind"] == "Service"
                     and d["metadata"]["name"] == NAMES["jobmanager"]] + [headless["spec"]["selector"]]
        selectors += [d["spec"]["podSelector"]["matchLabels"] for d in runtime if d["kind"] == "NetworkPolicy"
                      and d["metadata"]["name"] == "streaming-flink-jobmanager-ingress"]
        self.assertEqual(3, len(selectors))
        for selector in selectors:  # the Service, the headless Service and the REST lockdown follow the Pod
            self.assertLessEqual(selector.items(), labels.items())
        flink = next(d for d in runtime if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "streaming-flink")
        properties = flink["data"]["FLINK_PROPERTIES"]
        self.assertIn("high-availability.type: kubernetes", properties)
        self.assertIn("kubernetes.cluster-id: ewallet-streaming", properties)
        # No owner reference: deleting the old Deployment (migration step 4) must not delete the HA ConfigMaps.
        self.assertNotIn("owner.reference", properties)
        role = next(d for d in yaml.safe_load_all((ROOT / "infra/kubernetes/jenkins/rbac/streaming-release.proposed.yaml")
                                                  .read_text(encoding="utf-8")) if d and d["kind"] == "Role"
                    and d["metadata"]["name"] == "streaming-release")
        named = {tuple(r["resources"]): r["resourceNames"] for r in role["rules"]}
        self.assertEqual([statefulset["metadata"]["name"]], named[("statefulsets",)])
        self.assertEqual([POD], named[("pods/exec",)])
        self.assertNotIn(NAMES["jobmanager"], named[("deployments",)])  # never the old Deployment

    def test_the_writer_manifest_uses_recreate(self) -> None:
        (writer,) = [d for d in template("feature-writer.yaml.tmpl") if d.get("kind") == "Deployment"]
        self.assertEqual({"type": "Recreate"}, writer["spec"]["strategy"])
        self.assertEqual(1, writer["spec"]["replicas"])


class RbacProposalTests(unittest.TestCase):
    PROPOSAL = ROOT / "infra/kubernetes/jenkins/rbac/streaming-release.proposed.yaml"
    MATRIX = json.loads((ROOT / "jenkins/cd/streaming-release-rbac-matrix.json").read_text(encoding="utf-8"))

    def documents(self) -> list[dict]:
        return [d for d in yaml.safe_load_all(self.PROPOSAL.read_text(encoding="utf-8")) if d]

    def test_every_grant_is_named_and_namespaced(self) -> None:
        for document in self.documents():
            self.assertNotIn(document["kind"], {"ClusterRole", "ClusterRoleBinding"})
            self.assertEqual("proposed-not-applied", document["metadata"]["annotations"]["ewallet.io/status"])
            for rule in document.get("rules", []):
                text = json.dumps(rule)
                self.assertNotIn("*", text)
                self.assertFalse({"secrets", "configmaps", "jobs", "pods/attach", "pods/portforward", "services",
                                  "rolebindings", "roles"} & set(rule["resources"]), rule)
                if rule["resources"] != ["leases"]:
                    self.assertTrue(rule.get("resourceNames"), rule)
                self.assertFalse({"delete", "deletecollection", "update", "escalate", "bind", "impersonate"}
                                 & set(rule["verbs"]) and rule["resources"] != ["leases"], rule)
        namespaces = {d["metadata"]["namespace"] for d in self.documents()}
        self.assertEqual({"ewallet-ci", "ml-platform", "ewallet-cicd"}, namespaces)

    def rules(self) -> list[tuple[str, str, str, tuple[str, ...]]]:
        """(namespace, verb, resource[/subresource], resourceNames) of the release identity's Roles."""

        rules = []
        for document in self.documents():
            if document["kind"] != "Role" or document["metadata"]["name"] == "jenkins-mints-streaming-release-token":
                continue
            for rule in document["rules"]:
                for resource in rule["resources"]:
                    for verb in rule["verbs"]:
                        rules.append((document["metadata"]["namespace"], verb, resource,
                                      tuple(rule.get("resourceNames") or ())))
        return rules

    def rows(self, after: bool, subject: str | None = None) -> list[tuple[str, str, str, str]]:
        subject = subject or self.MATRIX["subject"]
        return [(row["namespace"], row["verb"], row["resource"].split(".")[0]
                 + (f"/{row['subresource']}" if row.get("subresource") else ""), row["name"])
                for row in self.MATRIX["rows"] if row["after"] == after and row.get("subject", self.MATRIX["subject"])
                == subject]

    def test_the_roles_grant_exactly_the_matrix_allowed_rows(self) -> None:
        def grants(row: tuple[str, str, str, str]) -> bool:
            return any((n, v, r) == row[:3] and (not names or row[3] in names) for n, v, r, names in self.rules())

        allowed, denied = self.rows(True), self.rows(False)
        self.assertEqual([], [row for row in allowed if not grants(row)])
        self.assertEqual([], [row for row in denied if grants(row)])
        # Conversely every rule (and every named object in it) is a reviewed allowed row.
        for namespace, verb, resource, names in self.rules():
            for name in names or ("",):
                with self.subTest((namespace, verb, resource, name)):
                    self.assertTrue(any(row[:3] == (namespace, verb, resource) and (not names or row[3] == name)
                                        for row in allowed))

    def test_the_executor_denial_probes_are_denied_rows(self) -> None:
        denied = {(verb, resource, name) for namespace, verb, resource, name in self.rows(False)
                  if namespace == "ml-platform"}
        for verb, resource, subresource, name in streaming_release.DENIED_PROBES:
            self.assertIn((verb, resource + (f"/{subresource}" if subresource else ""), name), denied)

    def test_jenkins_mints_only_the_release_token(self) -> None:
        jenkins = "system:serviceaccount:ewallet-ci:jenkins"
        self.assertEqual([("ewallet-ci", "create", "serviceaccounts/token", "ewallet-cicd-streaming-release")],
                         self.rows(True, jenkins))
        self.assertIn(("ewallet-ci", "create", "serviceaccounts/token", "ewallet-cicd-agent-release"),
                      self.rows(False, jenkins))
        (mint,) = [d for d in self.documents() if d["metadata"]["name"] == "jenkins-mints-streaming-release-token"
                   and d["kind"] == "Role"]
        self.assertEqual([{"apiGroups": [""], "resources": ["serviceaccounts/token"],
                           "resourceNames": ["ewallet-cicd-streaming-release"], "verbs": ["create"]}], mint["rules"])


class KubeRuntimeTests(unittest.TestCase):
    def test_exec_targets_only_the_contract_pod_through_the_explicit_context(self) -> None:
        seen = []

        def run(command, **kwargs):  # type: ignore[no-untyped-def]
            seen.append((command, kwargs))
            import subprocess

            return subprocess.CompletedProcess(command, 0, "{}", "")

        runtime = streaming_release.KubeRuntime(object(), "ewallet-cicd-streaming-release", CONTRACT, run=run)
        runtime.exec_jm(["python", "-", "overview", "{}"], "probe", 30)
        command, kwargs = seen[0]
        self.assertEqual(["kubectl", "--context", "ewallet-cicd-streaming-release", "-n", "ml-platform", "exec", "-i",
                          POD, "-c", "jobmanager", "--", "python", "-", "overview", "{}"], command)
        self.assertEqual(("probe", 30, False), (kwargs["input"], kwargs["timeout"], kwargs["check"]))
        for context in ("", "in-cluster"):
            with self.assertRaises(streaming_release.StreamingReleaseError):
                streaming_release.KubeRuntime(object(), context, CONTRACT)

    def test_access_reviews_name_the_subresource(self) -> None:
        class Client:
            body: dict = {}

            def request(self, method, path, body=None):  # type: ignore[no-untyped-def]
                Client.body = body
                return {"status": {"allowed": False}}

        runtime = streaming_release.KubeRuntime(Client(), "ctx", CONTRACT)
        self.assertFalse(runtime.allowed("create", "pods", "exec", POD))
        self.assertEqual({"namespace": "ml-platform", "verb": "create", "group": "", "resource": "pods",
                          "subresource": "exec", "name": POD}, Client.body["spec"]["resourceAttributes"])


if __name__ == "__main__":
    unittest.main()
