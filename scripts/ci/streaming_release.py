"""Stateful production release of the official P1 streaming workloads (kind ``streaming-stateful``).

One executor inside the production transaction (``scripts/ci/production_release.py``: locks, journal,
identity checkpoints, verdict). It releases two images of one release SHA, each only when its digest
differs from the running one:

* ``streaming-sinks`` -> ``deployment/feature-writer`` (the single dual-sink writer), first;
* ``flink-block-a``   -> ``statefulset/streaming-flink-jobmanager`` and
  ``deployment/streaming-flink-taskmanager`` (one Flink session cluster, two jobs: feature state
  and CDC landing), second.

Release classes. Only C1 runs:

* C1 image-only: the running JobManager image and the release checkout have the same state-contract
  fingerprint (``data_platform/streaming/flink/state_contract.py``) and the same Flink version;
* C2 state change (uid, descriptor, stored layout, topology, groups, writer idempotency ids):
  ``BLOCKED_STATE_INCOMPATIBLE`` before any mutation; a separate owner campaign;
* C3 bootstrap or cutover: never; this executor only submits ``NORMAL_STREAMING`` from savepoints it
  has just taken, never starts from empty state, never resets offsets, never uses
  ``--allowNonRestoredState``;
* C4 runtime configuration (ConfigMap, resources, replicas, strategy): not a release; the executor
  patches only the container image (JSON patch with uid and image ``test`` operations).

Runtime provenance, one rule for every release. The state facts of the running image are always
computed here from its own source files, read from the JobManager (the image needs no copy of
``state_contract``). A runtime this executor did not deploy is accepted only as an attested baseline
(contract ``baselines``: the P1 build, tied by ``attest-baseline`` from its Cloud Build record and
source archive to both image digests and a fingerprint); its files must reproduce that fingerprint.
Otherwise ``BLOCKED_STATE_COMPATIBILITY_UNVERIFIED`` before any mutation.

Job identity: a job is the contract job whose name it carries (the stable ``pipeline.name`` this executor
submits, or the attested legacy name while the baseline images run) and whose plan contains every
operator the contract names, compared as exact names. Unknown, ambiguous, missing or mismatched jobs
are ``BLOCKED``. A restored job must carry the stable name before the next job is submitted.

Release intent (P2-B.2). A normal forward release targets images built from the release SHA; an attested
baseline image as its target is ``BLOCKED_ROLLBACK_TARGET_UNVERIFIED``. An explicit attested baseline
rollback (plan ``rollback_baseline``, ``release_policy`` ATTESTED_BASELINE_ROLLBACK, separately approved)
targets exactly that baseline's image pair from this contract, and only when it is the verified previous
deployment: the release receipt (annotation ``ewallet.io/streaming-release`` on the JobManager
StatefulSet, written by this executor only after a verified release, with the running and the previous
image pairs and the baseline the previous runtime was attested as) must name the running images as its
release and the target pair, attested as that baseline, as its previous deployment. The target's
attested fingerprint and Flink version must equal the release contract and the running Flink. After
that the rollback is an ordinary transaction: fresh savepoints of this run, never an earlier one.

No running jobs, ambiguous jobs, a JobManager image other than the TaskManager's, a writer that is not
exactly one ``Recreate`` replica with the canonical bindings, or an identity that can exec into any
other Pod: ``BLOCKED`` before any mutation. The initial wake/resume of retained P1 state is an owner
step, never this executor.

Flink sequence: stop the feature job, then the landing job, with a savepoint (REST ``stop``,
``drain=false``: draining would move the watermark to +inf and fire every window timer); record the
output-topic boundary; patch both images while no job runs; wait for the rollout and the TaskManager
slots; submit the feature job then the landing job from exactly those savepoints; verify RUNNING, the
restored path, a completed checkpoint after the restore, committed source offsets at or beyond the
pre-release ones, and the running JobManager image digest. A command's exit code is never proof.

Rollback. Flink state and the Delta/Redis writes are not one transaction:

    A  failure before any mutation                                   FAILED_NOTHING_CHANGED
    B  feature job stopped, landing stop failed (images unchanged)   restore feature job -> ROLLED_BACK
    C  new image failed before any external output: the five output
       topics are at the boundary, no landing checkpoint completed
       after restore; the new jobs are stopped (savepoint) or
       cancelled and measured again                                  previous images + release
                                                                     savepoints -> ROLLED_BACK
       C also covers a new image whose rollout never became ready
       before any submit (cannot pull/start, never Ready): it ran no
       job, so nothing is read through its JobManager               previous images + release
                                                                     savepoints -> ROLLED_BACK
    D  the new image produced output (or it cannot be measured)      RECOVERY_REQUIRED, no mutation
    E  lock or identity unproven (OwnershipUncertain)                propagates: RECOVERY_REQUIRED

The writer follows the same rule: a writer that committed offsets past the pre-release ones, or ever
joined the consumer group, has written Delta and Redis, so its failure is RECOVERY_REQUIRED; otherwise
its previous image is restored. A writer released and verified before a Flink failure that rolls back
is restored too (no local state; same idempotency contract by C1). Any failed rollback step is
ROLLBACK_FAILED with every error listed. ROLLED_BACK means verified recovery, never an accepted patch:
the previous images rolled out (StatefulSet ready/updated counts, Pod -0 Ready on the previous digest),
the jobs RUNNING from the release savepoints and a checkpoint completed after the restore. A JobManager
Pod the controller does not replace (OrderedReady, stuck Terminating) is ROLLBACK_FAILED; its recovery
is an owner procedure (recovery plan ``streaming-recovery.jobmanager``), never a wider Jenkins grant.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import subprocess
import time
from typing import Any, Callable, Mapping, Protocol, Sequence

from data_platform.streaming.flink import state_contract

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = "jenkins/cd/streaming-production.contract.json"
PROBE = Path(__file__).with_name("streaming_probe.py")
FLINK_DOCKERFILE = "infra/docker/flink-benchmark/Dockerfile"
DIGEST = re.compile(r"^[a-z0-9.-]+(?::[0-9]+)?/[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}$")
JOB_ID = re.compile(r"JobID ([0-9a-f]{32})")
TERMINAL = frozenset({"FINISHED", "CANCELED", "FAILED"})
RECEIPT = "ewallet.io/streaming-release"
ROLLBACK_UNVERIFIED = "BLOCKED_ROLLBACK_TARGET_UNVERIFIED"


CHAIN = re.compile(r"\s*->\s*|<br\s*/?>|\n|,\s+")
TREE_PREFIX = re.compile(r"^[\s+:|`-]*(?:\[[0-9]+\]:)?\s*")


def _unwrap(name: str) -> str:
    """Drop the parentheses Flink puts around a forked chain ("A -> (B, C)"): one leading "(" and
    unbalanced trailing ")"; balanced ones (e.g. "Calc(select=[f0])") are part of the name."""

    name = name[1:] if name.startswith("(") else name
    while name.endswith(")") and name.count(")") > name.count("("):
        name = name[:-1]
    return name.strip()


def _operator_names(job: Mapping[str, Any]) -> set[str]:
    """Exact operator names of a job: Flink chains operators into one vertex ("A -> B"), PyFlink fuses
    Python operators into one vertex named "A, B, C" (GKE P2-C R0: "transaction-dedup, Filter,
    _stream_key_by_map_operator"), and plan descriptions print as a tree ("[3]:A<br/>+- [4]:B"); all are
    split into names, never substring-matched."""

    texts = [str(d) for d in job.get("operators") or []] + [str(v.get("name") or "") for v in job.get("vertices") or []]
    return {_unwrap(TREE_PREFIX.sub("", part).strip()) for text in texts for part in CHAIN.split(text)} - {""}
# Exec on any of these must be denied, or the identity is broader than the reviewed proposal.
DENIED_PROBES = (("create", "pods", "exec", "cdc-postgres-0"), ("list", "pods", "", ""),
                 ("get", "secrets", "", ""), ("create", "jobs", "", ""), ("create", "pods", "", ""),
                 ("delete", "pods", "", "streaming-flink-jobmanager-0"))


# The checks a streaming unit may declare (release-units.json prerequisites/verify). The executor
# enforces every one itself: the prerequisites in ``readback`` before any mutation, the verifications
# after the release (``_verify_writer`` / ``_verify_flink``). runtime_verify has no streaming checks.
CHECKS = {
    "flink-jobs-running": "readback: exactly one RUNNING feature job and one RUNNING landing job",
    "writer-single-replica": "readback: feature-writer is one Recreate replica with the canonical bindings",
    "flink-jobs-restored": "both jobs RUNNING, restored from exactly the savepoints this release took",
    "checkpoint-after-restore": "a completed checkpoint after the restore, for each job",
    "source-offsets-continuous": "committed source offsets at or beyond the pre-release ones",
    "jobmanager-digest": "the running JobManager Pod imageID is the release digest",
    "writer-single-member": "exactly one writer member owns the group, on the new Pod",
    "writer-backlog-drained": "writer offsets did not regress and its backlog drained",
}


class StreamingReleaseError(RuntimeError):
    """The contract is invalid; nothing ran."""


class Blocked(Exception):
    """Refused before any mutation."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code


class StepFailed(Exception):
    """A step after a mutation failed (rollback decision follows)."""


class Unknown(Exception):
    """The runtime state could not be read or understood."""


class Runtime(Protocol):
    namespace: str

    def get(self, kind: str, name: str) -> dict[str, Any]: ...
    def patch(self, kind: str, name: str, operations: list[dict[str, Any]]) -> dict[str, Any]: ...
    def allowed(self, verb: str, resource: str, subresource: str, name: str) -> bool: ...
    def exec_jm(self, argv: Sequence[str], stdin: str | None, timeout: int) -> tuple[int, str, str]: ...
    def sleep(self, seconds: float) -> None: ...
    def now(self) -> float: ...


def load_contract(path: Path) -> dict[str, Any]:
    try:
        contract = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise StreamingReleaseError(f"cannot read {path}: {error}") from error
    try:
        flink, writer = contract["flink"], contract["writer"]
        keys = [job["key"] for job in flink["jobs"]]
        assert contract["schema"] == 1 and contract["namespace"] == "ml-platform"
        assert keys == ["features", "cdc-landing"], "the feature job restores first, then the landing job"
        assert flink["jobmanager"]["kind"] == "StatefulSet" and flink["taskmanager"]["kind"] == "Deployment"
        assert writer["kind"] == "Deployment" and contract["kafka"]["output_topics"]
        assert re.fullmatch(r"[0-9a-f]{64}", contract["state_fingerprint"])
        for job in flink["jobs"]:
            assert "{savepoint}" in job["submit"] and "--allowNonRestoredState" not in job["submit"]
            assert not {"FIRST_DEPLOY_BOOTSTRAP", "--drain", "-n"} & set(job["submit"])
            assert job["name"] and isinstance(job["operators"], list)
        for baseline in contract.get("baselines", []):
            assert set(baseline["images"]) == {flink["image"], writer["image"]}
            assert all(DIGEST.fullmatch(ref) for ref in baseline["images"].values())
            assert re.fullmatch(r"[0-9a-f]{64}", baseline["state_fingerprint"])
            assert re.fullmatch(r"[0-9a-f]{64}", baseline["source_sha256"]) and baseline["build"]
            assert set(baseline.get("legacy_job_names", {})) <= set(keys)
    except (KeyError, TypeError, AssertionError) as error:
        raise StreamingReleaseError(f"invalid streaming contract {path}: {error}") from error
    return contract


@dataclass
class Outcome:
    status: str = "NOT_STARTED"
    code: str | None = None
    failure: str | None = None
    changed: bool = False
    previous_images: dict[str, str] = field(default_factory=dict)
    target_images: dict[str, str] = field(default_factory=dict)
    released: list[str] = field(default_factory=list)
    savepoints: dict[str, str] = field(default_factory=dict)
    jobs: dict[str, str] = field(default_factory=dict)
    side_effects: str | None = None
    rollback_errors: list[str] = field(default_factory=list)
    verification: dict[str, Any] = field(default_factory=dict)
    recovery: list[str] = field(default_factory=list)


class Flink:
    """The Flink cluster and Kafka, read and driven through the JobManager Pod."""

    def __init__(self, runtime: Runtime, contract: Mapping[str, Any], probe: str | None = None) -> None:
        self.runtime, self.contract = runtime, contract
        self.probe = probe if probe is not None else PROBE.read_text(encoding="utf-8")

    def _call(self, command: str, payload: Mapping[str, Any] | None = None, timeout: int = 120) -> dict[str, Any]:
        argv = [self.contract["flink"]["python"], "-", command, json.dumps(payload or {})]
        try:
            code, stdout, stderr = self.runtime.exec_jm(argv, self.probe, timeout)
        except (OSError, subprocess.SubprocessError) as error:
            raise Unknown(f"probe {command}: {type(error).__name__}") from error
        try:
            result = json.loads(stdout.strip().splitlines()[-1]) if stdout.strip() else {}
        except ValueError:
            result = {}
        if code != 0 or not isinstance(result, dict) or "error" in result or not result:
            detail = [str(result["error"])] if isinstance(result, dict) and result.get("error") else []
            raise Unknown(f"probe {command} failed (exit {code}): " + "; ".join(detail + [stderr.strip()[-300:]]))
        return result

    def overview(self) -> dict[str, Any]:
        return self._call("overview")

    def stop(self, job: str, directory: str) -> dict[str, Any]:
        timeout = int(self.contract["timeouts"]["stop"])
        return self._call("stop", {"job": job, "directory": directory, "timeout": timeout}, timeout + 60)

    def cancel(self, job: str) -> dict[str, Any]:
        return self._call("cancel", {"job": job, "timeout": 120}, 180)

    def kafka(self, topics: Sequence[str], groups: Sequence[str]) -> dict[str, Any]:
        return self._call("kafka", {"bootstrap": self.contract["kafka"]["bootstrap"],
                                    "topics": sorted(set(topics)), "groups": sorted(set(groups))})

    def files(self, paths: Sequence[str]) -> dict[str, str | None]:
        return self._call("files", {"root": self.contract["flink"]["source_root"], "paths": list(paths)})

    def submit(self, job: Mapping[str, Any], savepoint: str, overview: Mapping[str, Any]) -> str:
        values = {"savepoint": savepoint, "bootstrap": self.contract["kafka"]["bootstrap"],
                  "checkpoints_dir": overview["checkpoints_dir"]}
        args = [item.format(**values) for item in job["submit"]]
        flink = self.contract["flink"]
        # The PyFlink client runs inside the JobManager container: cap its JVM (P1: an uncapped client
        # next to a running job OOM-killed the 1280 Mi JobManager).
        argv = ["env", f"JVM_ARGS={flink['client_jvm_args']}", flink["flink"], "run", "-d", *args]
        try:
            code, stdout, stderr = self.runtime.exec_jm(argv, None, int(self.contract["timeouts"]["restore"]))
        except (OSError, subprocess.SubprocessError) as error:
            raise StepFailed(f"submit {job['key']}: {type(error).__name__}") from error
        match = JOB_ID.search(stdout + "\n" + stderr)
        if code != 0 or not match:
            raise StepFailed(f"submit {job['key']} failed (exit {code}): {(stderr or stdout).strip()[-400:]}")
        return match.group(1)


def _container(item: Mapping[str, Any], name: str) -> tuple[int, dict[str, Any]]:
    containers = (((item.get("spec") or {}).get("template") or {}).get("spec") or {}).get("containers") or []
    matches = [(index, c) for index, c in enumerate(containers) if c.get("name") == name]
    if len(matches) != 1:
        raise Unknown(f"{item.get('kind')} {item.get('metadata', {}).get('name')} has no single container {name}")
    return matches[0]


def image_patch(item: Mapping[str, Any], container: str, current: str, target: str) -> list[dict[str, Any]]:
    """Image-only JSON patch; the ``test`` operations fail it on any concurrent change."""

    index, _ = _container(item, container)
    path = f"/spec/template/spec/containers/{index}"
    return [{"op": "test", "path": "/metadata/uid", "value": item["metadata"]["uid"]},
            {"op": "test", "path": f"{path}/name", "value": container},
            {"op": "test", "path": f"{path}/image", "value": current},
            {"op": "replace", "path": f"{path}/image", "value": target}]


def _normal(path: str | None) -> str:
    return (path or "").rstrip("/").removesuffix("/_metadata").rstrip("/")


def _offsets(snapshot: Mapping[str, Any], group: str, topics: Sequence[str]) -> dict[str, int]:
    committed = (snapshot.get("committed") or {}).get(group) or {}
    return {f"{t}:{p}": int(o) for t in topics for p, o in (committed.get(t) or {}).items()}


def _ends(snapshot: Mapping[str, Any], topics: Sequence[str]) -> dict[str, int]:
    return {f"{t}:{p}": int(o) for t in topics for p, o in ((snapshot.get("end") or {}).get(t) or {}).items()}


class Release:
    def __init__(self, unit: Mapping[str, Any], *, runtime: Runtime, contract: Mapping[str, Any],
                 release_root: Path, approved: bool, emit: Callable[..., None],
                 checkpoint: Callable[[], None], probe: str | None = None, rollback_baseline: str = "",
                 release_sha: str = "") -> None:
        self.unit, self.runtime, self.contract = unit, runtime, contract
        self.rollback_id, self.release_sha = rollback_baseline, release_sha
        self.target_baseline: dict[str, Any] | None = None
        self.submitted_on: set[str] = set()  # images a job submit was attempted on (even if its output was lost)
        self.release_root, self.approved = release_root, approved
        self.emit, self.checkpoint = emit, checkpoint
        self.flink = Flink(runtime, contract, probe)
        self.out = Outcome()
        self.timeouts = contract["timeouts"]
        self.jobs = {job["key"]: job for job in contract["flink"]["jobs"]}
        self.baseline: dict[str, Any] | None = None

    # ----------------------------------------------------------------- readback (no mutation)
    def _workloads(self) -> dict[str, dict[str, Any]]:
        flink, writer = self.contract["flink"], self.contract["writer"]
        try:
            items = {"jobmanager": self.runtime.get(flink["jobmanager"]["kind"], flink["jobmanager"]["name"]),
                     "taskmanager": self.runtime.get(flink["taskmanager"]["kind"], flink["taskmanager"]["name"]),
                     "writer": self.runtime.get(writer["kind"], writer["name"])}
        except Exception as error:  # 404, 403 or transport: nothing to release against
            raise Blocked("WORKLOAD_UNREADABLE", f"{type(error).__name__}: {str(error)[:300]}") from error
        return items

    def baseline_for(self, images: Mapping[str, str]) -> dict[str, Any] | None:
        """The attested baseline (contract ``baselines``) whose images run now: the first adoption of a
        runtime that no release of this executor deployed (P1). None for an executor-released runtime."""

        flink_name, writer_name = self.contract["flink"]["image"], self.contract["writer"]["image"]
        for baseline in self.contract.get("baselines", []):
            if baseline["images"][flink_name] == images["jobmanager"]:
                if baseline["images"][writer_name] != images["writer"]:
                    raise Blocked("BLOCKED_STATE_COMPATIBILITY_UNVERIFIED",
                                  f"Flink runs baseline {baseline['id']} but feature-writer runs {images['writer']}, "
                                  "not the image of the same attested build")
                return baseline
        return None

    def classify(self, job: Mapping[str, Any], baseline: Mapping[str, Any] | None) -> tuple[str | None, str]:
        """(key, how) of one job: its name must be the contract's stable name, or the attested legacy name
        while the attested baseline images run, and it must run every operator the contract names."""

        names = _operator_names(job)
        for key, spec in self.jobs.items():
            legacy = (baseline or {}).get("legacy_job_names", {}).get(key)
            if job.get("name") not in {spec["name"], legacy}:
                continue
            missing = set(spec["operators"]) - names
            if missing:
                raise Blocked("JOB_IDENTITY_MISMATCH", f"job {job.get('id')} is named like the {key} job but does "
                                                       f"not run {sorted(missing)}")
            return key, ("stable" if job.get("name") == spec["name"] else f"legacy ({baseline['id']})")  # type: ignore[index]
        for key, spec in self.jobs.items():
            if spec["operators"] and set(spec["operators"]) <= names:
                if baseline is None:  # e.g. a P1 job on images that are not the attested build
                    raise Blocked("BLOCKED_STATE_COMPATIBILITY_UNVERIFIED",
                                  f"job {job.get('id')} runs the {key} operators under {job.get('name')!r}: a runtime "
                                  "this executor did not deploy, on images that are no attested baseline")
                raise Blocked("JOB_IDENTITY_MISMATCH", f"job {job.get('id')} runs the {key} operators under the name "
                                                       f"{job.get('name')!r}, which the contract does not accept here")
        return None, "unknown"

    def _identified_jobs(self, overview: Mapping[str, Any], baseline: Mapping[str, Any] | None) -> dict[str, dict[str, Any]]:
        active = [job for job in overview.get("jobs") or [] if job.get("state") not in TERMINAL]
        if not active:
            raise Blocked("NO_ACTIVE_JOBS", "no Flink job is running: the wake/resume of the retained P1 state is an "
                                            "owner step (runbook), never a release")
        found: dict[str, list[dict[str, Any]]] = {key: [] for key in self.jobs}
        for job in active:
            key, how = self.classify(job, baseline)
            if key is None:
                raise Blocked("UNKNOWN_JOB", f"job {job.get('id')} ({job.get('name')!r}) is not a contract job")
            if job.get("state") != "RUNNING":
                raise Blocked("RUNTIME_NOT_READY", f"the {key} job is {job.get('state')}")
            found[key].append({**job, "identified_as": how})
        for key, matches in found.items():
            if len(matches) > 1:
                raise Blocked("AMBIGUOUS_JOBS", f"{key}: {len(matches)} jobs match {[j['id'] for j in matches]}")
            if not matches:
                raise Blocked("JOB_NOT_FOUND", f"no running {key} job")
        return {key: matches[0] for key, matches in found.items()}

    def _check_identity(self) -> None:
        jm = self.contract["flink"]["jobmanager"]
        if not self.runtime.allowed("create", "pods", "exec", jm["pod"]):
            raise Blocked("IDENTITY_INSUFFICIENT", f"exec on {jm['pod']} is not allowed")
        broader = [f"{verb} {resource}{'/' + sub if sub else ''} {name}".strip()
                   for verb, resource, sub, name in DENIED_PROBES if self.runtime.allowed(verb, resource, sub, name)]
        if broader:
            raise Blocked("BROADER_IDENTITY", f"the release identity is broader than the reviewed proposal: {broader}")

    def _check_state(self, overview: Mapping[str, Any], baseline: Mapping[str, Any] | None = None) -> dict[str, str]:
        """One comparison for every release: the state facts of the running image's own source files (read
        from the JobManager; the image needs no copy of state_contract) against the release checkout.
        A runtime that no release deployed (P1) must also be the attested baseline: its files must give the
        fingerprint recorded from the verified build source, so the image is tied to that build."""

        release_sources = {}
        for path in state_contract.FILES:
            file = self.release_root / path
            release_sources[path] = file.read_text(encoding="utf-8") if file.is_file() else None
        try:
            release = state_contract.fingerprint(release_sources)  # type: ignore[arg-type]
        except state_contract.StateContractError as error:
            raise Blocked("STATE_CONTRACT_UNREADABLE", f"release checkout: {error}") from error
        if release["all"] != self.contract["state_fingerprint"]:
            raise Blocked("STATE_CONTRACT_STALE", "the release checkout's state fingerprint differs from the reviewed "
                                                  "contract (jenkins/cd/streaming-production.contract.json)")
        try:
            deployed = state_contract.fingerprint(self.flink.files(state_contract.FILES))  # type: ignore[arg-type]
        except state_contract.StateContractError as error:
            raise Blocked("BLOCKED_STATE_COMPATIBILITY_UNVERIFIED", f"running image: {error}") from error
        if baseline is not None and (deployed["all"] != baseline["state_fingerprint"]
                                     or overview.get("flink_version") != baseline["flink_version"]):
            raise Blocked("BLOCKED_STATE_COMPATIBILITY_UNVERIFIED",
                          f"the running image is not the attested build {baseline['build']} of baseline {baseline['id']}: "
                          f"fingerprint {deployed['all'][:12]} / Flink {overview.get('flink_version')}, attested "
                          f"{baseline['state_fingerprint'][:12]} / {baseline['flink_version']}")
        differences = state_contract.differences(deployed, release)
        dockerfile = self.release_root / FLINK_DOCKERFILE
        version = state_contract.flink_version_of_dockerfile(dockerfile.read_text(encoding="utf-8")
                                                             if dockerfile.is_file() else "")
        if version != overview.get("flink_version"):
            differences.append(f"flink_version {overview.get('flink_version')} -> {version}")
        if differences:
            raise Blocked("BLOCKED_STATE_INCOMPATIBLE", f"class C2, an owner state campaign: {differences}")
        return release

    def readback(self) -> dict[str, Any]:
        flink_c, writer_c = self.contract["flink"], self.contract["writer"]
        items = self._workloads()
        images = {name: _container(item, (flink_c[name] if name != "writer" else writer_c)["container"])[1]["image"]
                  for name, item in items.items()}
        if images["jobmanager"] != images["taskmanager"]:
            raise Blocked("INCONSISTENT_RUNTIME", f"JobManager {images['jobmanager']} and TaskManager "
                                                  f"{images['taskmanager']} run different images")
        writer = items["writer"]
        spec = writer.get("spec") or {}
        if spec.get("replicas") != 1 or (spec.get("strategy") or {}).get("type") != "Recreate":
            raise Blocked("WRITER_TOPOLOGY", "feature-writer must be exactly 1 replica with strategy Recreate (a "
                                             "RollingUpdate does not wait for the old Pod to terminate)")
        env = {e.get("name"): e.get("value") for e in _container(writer, writer_c["container"])[1].get("env") or []}
        wrong = {k: env.get(k) for k, v in writer_c["required_env"].items() if env.get(k) != v}
        if wrong:
            raise Blocked("WRITER_BINDING", f"feature-writer is not bound to the canonical store: {wrong}")
        for name, item in items.items():
            if not self._ready(item, images[name], name):
                raise Blocked("RUNTIME_NOT_READY", f"{name} is not fully rolled out and ready")
        baseline = self.baseline_for(images)
        overview = self.flink.overview()
        jobs = self._identified_jobs(overview, baseline)
        return {"items": items, "images": images, "overview": overview, "jobs": jobs, "baseline": baseline}

    def _rollback_target(self, state: Mapping[str, Any], previous: Mapping[str, str],
                         target: Mapping[str, str]) -> dict[str, Any] | None:
        """The attested baseline an explicit rollback targets, after proving it is the verified previous
        deployment and state-compatible; None for a normal release, which may not target a baseline."""

        flink_name, writer_name = self.contract["flink"]["image"], self.contract["writer"]["image"]
        pair = {b["id"]: {"flink": b["images"][flink_name], "writer": b["images"][writer_name]}
                for b in self.contract.get("baselines", [])}
        if not self.rollback_id:
            if any(dict(target) == images for images in pair.values()):
                raise Blocked(ROLLBACK_UNVERIFIED, "attested baseline images are the target only of an explicit, "
                                                   "separately approved rollback release")
            return None
        baseline = next((b for b in self.contract.get("baselines", []) if b["id"] == self.rollback_id), None)
        if baseline is None or pair[baseline["id"]] != dict(target):
            raise Blocked(ROLLBACK_UNVERIFIED, f"the plan images {dict(target)} are not the image pair of attested "
                                               f"baseline {self.rollback_id!r}")
        jobmanager = state["items"]["jobmanager"]
        try:
            receipt = json.loads(((jobmanager.get("metadata") or {}).get("annotations") or {})[RECEIPT])
            recorded = (receipt["images"], receipt["previous"], receipt["previous_baseline"])
        except (KeyError, TypeError, ValueError) as error:
            raise Blocked(ROLLBACK_UNVERIFIED, f"no readable release receipt ({RECEIPT}) on the JobManager: the "
                                               f"previous deployment is unknown ({type(error).__name__})") from error
        if recorded != (dict(previous), dict(target), baseline["id"]):
            raise Blocked(ROLLBACK_UNVERIFIED, f"baseline {baseline['id']} is not the verified previous deployment of "
                                               f"the running release: receipt {receipt}, running {dict(previous)}")
        if (baseline["state_fingerprint"] != self.contract["state_fingerprint"]
                or baseline["flink_version"] != state["overview"].get("flink_version")):
            raise Blocked("BLOCKED_STATE_INCOMPATIBLE",
                          f"baseline {baseline['id']} ({baseline['state_fingerprint'][:12]}, Flink "
                          f"{baseline['flink_version']}) cannot restore the running state "
                          f"({self.contract['state_fingerprint'][:12]}, Flink {state['overview'].get('flink_version')})")
        return baseline

    def _write_receipt(self, previous: Mapping[str, str], target: Mapping[str, str]) -> None:
        """Record the verified release on the JobManager StatefulSet: what a later rollback may return to."""

        spec = self.contract["flink"]["jobmanager"]
        receipt = json.dumps({"images": dict(target), "previous": dict(previous),
                              "previous_baseline": (self.baseline or {}).get("id"), "release_sha": self.release_sha},
                             sort_keys=True)
        try:
            item = self.runtime.get(spec["kind"], spec["name"])
            annotations = (item.get("metadata") or {}).get("annotations")
            operation = ({"op": "add", "path": "/metadata/annotations/" + RECEIPT.replace("/", "~1"), "value": receipt}
                         if annotations is not None else
                         {"op": "add", "path": "/metadata/annotations", "value": {RECEIPT: receipt}})
            self.runtime.patch(spec["kind"], spec["name"], [
                {"op": "test", "path": "/metadata/uid", "value": item["metadata"]["uid"]}, operation])
            self.out.verification["receipt"] = json.loads(receipt)
            self.emit("streaming-receipt", receipt=json.loads(receipt))
        except Exception as error:  # the release is verified; only a later rollback to it is refused
            self.out.verification["receipt"] = f"NOT_WRITTEN ({type(error).__name__}: {str(error)[:200]}): a " \
                                               "rollback from this release is refused until it is recorded"
            self.emit("streaming-receipt", receipt=None, error=str(error)[:300])

    # ----------------------------------------------------------------- rollout helpers
    def _ready(self, item: Mapping[str, Any], image: str, name: str) -> bool:
        spec, status = item.get("spec") or {}, item.get("status") or {}
        wanted = spec.get("replicas", 1)
        index_image = image
        try:
            index_image = _container(item, self._container_name(name))[1]["image"]
        except Unknown:
            return False
        common = (index_image == image and status.get("observedGeneration", 0) >= item["metadata"].get("generation", 0)
                  and status.get("readyReplicas", 0) == wanted and status.get("updatedReplicas", 0) == wanted)
        if item.get("kind") == "StatefulSet":
            if not (common and status.get("currentRevision") == status.get("updateRevision")):
                return False
            pod = self.runtime.get("Pod", self.contract["flink"]["jobmanager"]["pod"])
            return self._pod_runs(pod, image)
        return (common and status.get("availableReplicas", 0) == wanted and status.get("replicas", 0) == wanted
                and not status.get("unavailableReplicas"))

    def _container_name(self, name: str) -> str:
        return self.contract["writer"]["container"] if name == "writer" else self.contract["flink"][name]["container"]

    def _pod_runs(self, pod: Mapping[str, Any], image: str) -> bool:
        """The JobManager Pod: not terminating, Ready, and its container runs exactly the digest."""

        container = self.contract["flink"]["jobmanager"]["container"]
        status = pod.get("status") or {}
        ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in status.get("conditions") or [])
        statuses = [c for c in status.get("containerStatuses") or [] if c.get("name") == container]
        digest = image.rsplit("@", 1)[-1]
        return (not (pod.get("metadata") or {}).get("deletionTimestamp") and ready and len(statuses) == 1
                and statuses[0].get("ready") is True and str(statuses[0].get("imageID", "")).endswith(digest))

    def _wait(self, condition: Callable[[], bool], seconds: float, what: str) -> None:
        deadline = self.runtime.now() + seconds
        while True:
            try:
                if condition():
                    return
            except Unknown:
                pass  # transient while Pods restart; the deadline decides
            if self.runtime.now() >= deadline:
                raise StepFailed(f"timeout after {int(seconds)} s: {what}")
            self.runtime.sleep(float(self.timeouts["poll"]))

    def _patch(self, name: str, current: str, target: str) -> None:
        spec = self.contract["writer"] if name == "writer" else self.contract["flink"][name]
        item = self.runtime.get(spec["kind"], spec["name"])
        live = _container(item, spec["container"])[1]["image"]
        if live == target:
            return  # already there (a rollback of a patch that never applied)
        if live != current:
            raise StepFailed(f"{name} runs {live}, expected {current}: concurrent change, not overwritten")
        self.checkpoint()
        self.emit("streaming-patch-attempted", workload=f"{spec['kind']}/{spec['name']}",
                  uid=item["metadata"]["uid"], previous_image=current, target_image=target)
        self.out.changed = True
        try:
            self.runtime.patch(spec["kind"], spec["name"], image_patch(item, spec["container"], current, target))
        except Exception as error:
            raise StepFailed(f"patch {name}: {type(error).__name__}: {str(error)[:300]}") from error

    def _rolled_out(self, name: str, image: str) -> bool:
        spec = self.contract["writer"] if name == "writer" else self.contract["flink"][name]
        return self._ready(self.runtime.get(spec["kind"], spec["name"]), image, name)

    # ----------------------------------------------------------------- writer
    def _writer_snapshot(self) -> dict[str, Any]:
        w = self.contract["writer"]
        return self.flink.kafka([w["topic"]], [w["group"]])

    def _members(self, snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
        return list((snapshot.get("members") or {}).get(self.contract["writer"]["group"]) or [])

    def release_writer(self, current: str, target: str) -> None:
        """Raises Blocked (nothing changed) or StepFailed after the patch; sets out.side_effects."""

        w = self.contract["writer"]
        try:
            w0 = self._writer_snapshot()
        except Unknown as error:
            raise Blocked("WRITER_GROUP_UNREADABLE", str(error)) from error
        members0 = self._members(w0)
        if len(members0) != 1:
            raise Blocked("WRITER_GROUP_NOT_SINGLE", f"{len(members0)} members in {w['group']}")
        host0 = members0[0].get("host")
        committed0, end0 = _offsets(w0, w["group"], [w["topic"]]), _ends(w0, [w["topic"]])
        self.emit("streaming-writer-boundary", committed=committed0, end=end0, member_host=host0)
        new_member_seen = False

        def observe() -> dict[str, Any]:
            nonlocal new_member_seen
            snapshot = self._writer_snapshot()
            if any(m.get("host") != host0 for m in self._members(snapshot)):
                new_member_seen = True
            return snapshot

        self._patch("writer", current, target)
        try:
            self._wait(lambda: self._rolled_out("writer", target) and observe() is not None,
                       self.timeouts["rollout"], "feature-writer rollout")
            settle_until = self.runtime.now() + float(self.timeouts["writer_settle"])
            while self.runtime.now() < settle_until:
                if not self._rolled_out("writer", target):
                    raise StepFailed("feature-writer lost readiness during the settle window (crash loop)")
                observe()
                self.runtime.sleep(float(self.timeouts["poll"]))

            def drained() -> bool:
                snapshot = observe()
                members = self._members(snapshot)
                committed = _offsets(snapshot, w["group"], [w["topic"]])
                if len(members) != 1 or members[0].get("host") == host0:
                    return False
                if any(committed.get(k, -1) < v for k, v in committed0.items()):
                    raise StepFailed(f"writer committed offsets moved backwards: {committed} < {committed0}")
                return all(committed.get(k, 0) >= v for k, v in end0.items() if v > committed0.get(k, 0))

            self._wait(drained, self.timeouts["writer_drain"], "the new writer owns the group and drained the "
                                                               "pre-release backlog")
            self.out.verification["writer"] = {"image": target, "members": 1, "committed_from": committed0}
        except (StepFailed, Unknown):
            try:
                after = self._writer_snapshot()
                advanced = {k: v for k, v in _offsets(after, w["group"], [w["topic"]]).items()
                            if v > committed0.get(k, -1)}
            except Unknown as error:
                self.out.side_effects = f"writer state unreadable after the failure: {error}"
                raise
            if advanced or new_member_seen:
                self.out.side_effects = (f"the new writer joined {w['group']}" + (f" and committed {advanced}"
                                                                                   if advanced else ""))
            raise

    def restore_writer(self, current: str, previous: str) -> None:
        self._patch("writer", current, previous)
        self._wait(lambda: self._rolled_out("writer", previous), self.timeouts["rollout"],
                   "feature-writer rollback rollout")
        self._wait(lambda: len(self._members(self._writer_snapshot())) == 1, self.timeouts["writer_drain"],
                   "one writer in the consumer group after the rollback")

    # ----------------------------------------------------------------- flink
    def _flink_snapshot(self) -> dict[str, Any]:
        topics = list(self.contract["kafka"]["output_topics"])
        groups = []
        for job in self.jobs.values():
            topics += job["source_topics"]
            groups.append(job["group"])
        return self.flink.kafka(topics, groups)

    def _savepoint_dir(self, overview: Mapping[str, Any], key: str) -> str:
        root = overview.get("savepoints_dir")
        if not root or not str(root).startswith("gs://"):
            raise Unknown(f"state.savepoints.dir is {root!r}")
        return f"{str(root).rstrip('/')}/{self.jobs[key]['savepoint_subdir']}"

    def _job(self, job_id: str) -> dict[str, Any] | None:
        return next((job for job in self.flink.overview().get("jobs") or [] if job["id"] == job_id), None)

    def _restored(self, key: str, job_id: str, savepoint: str, names: set[str]) -> None:
        def check() -> bool:
            job = self._job(job_id)
            if job is None:
                return False
            if job.get("name") not in names:  # before the next job is submitted, not after its output
                raise StepFailed(f"{key} job {job_id} is named {job.get('name')!r}, not {sorted(names)}")
            if job["state"] in TERMINAL or job["state"] in {"FAILING", "RESTARTING"}:
                raise StepFailed(f"{key} job {job_id} is {job['state']} after submit (restore failed)")
            restored = (job.get("checkpoints") or {}).get("restored") or {}
            if restored.get("path") and _normal(restored["path"]) != _normal(savepoint):
                raise StepFailed(f"{key} restored {restored['path']}, not the release savepoint {savepoint}")
            return (job["state"] == "RUNNING" and _normal(restored.get("path")) == _normal(savepoint)
                    and all(v.get("status") == "RUNNING" for v in job.get("vertices") or []))

        self._wait(check, self.timeouts["restore"], f"{key} RUNNING from {savepoint}")

    def _submit(self, key: str, savepoint: str, image: str, legacy: Mapping[str, Any] | None = None) -> str:
        self.checkpoint()
        self.emit("streaming-submit-attempted", job=key, savepoint=savepoint, image=image)
        self.submitted_on.add(image)
        overview = self.flink.overview()
        job_id = self.flink.submit(self.jobs[key], savepoint, overview)
        self.out.jobs[key] = job_id
        self.emit("streaming-submitted", job=key, job_id=job_id, savepoint=savepoint, image=image)
        names = {self.jobs[key]["name"]} | ({legacy["legacy_job_names"][key]}
                                             if legacy and key in legacy.get("legacy_job_names", {}) else set())
        self._restored(key, job_id, savepoint, names)
        return job_id

    def _cluster_idle_ready(self, image: str) -> bool:
        if not (self._rolled_out("jobmanager", image) and self._rolled_out("taskmanager", image)):
            return False
        overview = self.flink.overview()
        return (int(overview.get("slots_available") or 0) >= int(self.contract["flink"]["min_slots"])
                and not [j for j in overview.get("jobs") or [] if j.get("state") not in TERMINAL])

    def _effects(self, boundary: Mapping[str, Any], new_jobs: Mapping[str, str]) -> str | None:
        """External output of the new image since the boundary; raises Unknown when unmeasurable."""

        topics = list(self.contract["kafka"]["output_topics"])
        now = self.flink.kafka(topics, [])
        moved = {k: (boundary_end, now_end) for k, boundary_end in _ends(boundary, topics).items()
                 if (now_end := _ends(now, topics).get(k)) != boundary_end}
        found = []
        if moved:
            found.append(f"output topics advanced {moved}")
        landing = new_jobs.get("cdc-landing")
        if landing:
            job = self._job(landing)
            if job is None:
                raise Unknown(f"landing job {landing} is not visible")
            if int((job.get("checkpoints") or {}).get("completed") or 0) > 0:
                found.append("the landing job completed a checkpoint (Bronze Delta commit)")
        return "; ".join(found) or None

    def release_flink(self, state: Mapping[str, Any], current: str, target: str) -> None:
        overview = state["overview"]
        jobs = {key: job["id"] for key, job in state["jobs"].items()}
        try:
            b0 = self._flink_snapshot()
            directories = {key: self._savepoint_dir(overview, key) for key in self.jobs}
        except Unknown as error:
            raise Blocked("FLINK_BOUNDARY_UNREADABLE", str(error)) from error
        self.emit("streaming-flink-boundary", committed={j["group"]: _offsets(b0, j["group"], j["source_topics"])
                                                          for j in self.jobs.values()})
        # Phase 1: stop with a savepoint, feature job first.
        for key in self.jobs:
            self.checkpoint()
            self.emit("streaming-stop-attempted", job=key, job_id=jobs[key], directory=directories[key])
            try:
                result = self.flink.stop(jobs[key], directories[key])
            except Unknown as error:
                result = {"status": f"UNKNOWN ({error})"}
            if result.get("status") == "COMPLETED":
                self.out.changed = True
                self.out.savepoints[key] = result["location"]
                self.emit("streaming-savepoint", job=key, job_id=jobs[key], path=result["location"], image=current)
                continue
            job = self._job(jobs[key])
            if job is not None and job["state"] == "RUNNING":
                if not self.out.savepoints:
                    raise Blocked("SAVEPOINT_FAILED", f"{key}: {result}; the job still runs, nothing changed")
                # B: the feature job is stopped, the landing job still runs; images are unchanged.
                self.out.failure = f"{key} stop with savepoint failed: {result}"
                self._resume_previous(current, None, list(self.out.savepoints))
                self.out.status = "ROLLED_BACK"
                return
            self.out.side_effects = f"{key} is not running and no savepoint location was returned ({result})"
            raise Unknown(self.out.side_effects)
        try:
            b1 = self.flink.kafka(self.contract["kafka"]["output_topics"], [])
        except Unknown as error:
            self.out.side_effects = f"output boundary unreadable after the stop: {error}"
            raise
        self.emit("streaming-output-boundary", end=_ends(b1, self.contract["kafka"]["output_topics"]))
        new_jobs: dict[str, str] = {}
        try:
            # Phase 2: images, while no job runs.
            self._patch("jobmanager", current, target)
            self._patch("taskmanager", current, target)
            self._wait(lambda: self._cluster_idle_ready(target), self.timeouts["rollout"],
                       "Flink rollout and free TaskManager slots")
            # Phase 3: restore from exactly the release savepoints.
            for key in self.jobs:
                # A rollback target that is the attested baseline may keep its legacy job name.
                new_jobs[key] = self._submit(key, self.out.savepoints[key], target, legacy=self.target_baseline)
            # Phase 4: verification.
            self.out.verification["flink"] = self._verify_flink(b0, b1, new_jobs, target)
        except StepFailed as error:
            self.out.failure = str(error)
            self._flink_failure(b1, new_jobs, current, target)

    def _checkpointed(self, job_ids: Sequence[str]) -> bool:
        """Every job RUNNING with a completed checkpoint newer than the one it restored."""

        for job in [self._job(job_id) for job_id in job_ids]:
            if job is None or job["state"] != "RUNNING":
                raise StepFailed(f"job {job and job['id']} left RUNNING during verification")
            points = job.get("checkpoints") or {}
            if not (int(points.get("completed") or 0) >= 1 and int((points.get("latest_completed") or {})
                    .get("id") or 0) > int((points.get("restored") or {}).get("id") or 0)):
                return False
        return True

    def _verify_flink(self, b0: Mapping[str, Any], b1: Mapping[str, Any], new_jobs: Mapping[str, str],
                      target: str) -> dict[str, Any]:
        self._wait(lambda: self._checkpointed(list(new_jobs.values())), self.timeouts["checkpoint"],
                   "a completed checkpoint after the restore")
        names = {key: (self._job(job_id) or {}).get("name") for key, job_id in new_jobs.items()}
        now = self._flink_snapshot()
        regressions = {}
        for job in self.jobs.values():
            before, after = _offsets(b0, job["group"], job["source_topics"]), _offsets(now, job["group"],
                                                                                      job["source_topics"])
            regressions.update({k: (v, after.get(k)) for k, v in before.items() if after.get(k, -1) < v})
        if regressions:
            raise StepFailed(f"committed source offsets regressed or vanished: {regressions}")
        pod = self.runtime.get("Pod", self.contract["flink"]["jobmanager"]["pod"])
        if not self._pod_runs(pod, target):
            raise StepFailed("the JobManager Pod does not run the release digest")
        raw = "ewallet.transactions.raw.v1"
        activity = sum(_ends(now, [raw]).values()) - sum(_ends(b0, [raw]).values())
        return {"jobs": dict(new_jobs), "names": names, "restored": dict(self.out.savepoints),
                "offsets": "continuous (committed >= pre-release on every source partition)",
                "new_input_records": activity, "image": target,
                "online_output_advanced": _ends(now, ["ewallet.features.online.v1"]) != _ends(
                    b1, ["ewallet.features.online.v1"])}

    def _flink_failure(self, boundary: Mapping[str, Any], new_jobs: dict[str, str], current: str,
                       target: str) -> None:
        if target not in self.submitted_on:
            # The new image's rollout never became ready and no job was ever submitted on it: both jobs are
            # stopped with completed savepoints (an empty HA job store), so the new image ran no job and wrote
            # nothing. Its JobManager may not even start, so nothing is read through it: straight to case C.
            self._resume_previous(current, target, list(self.jobs))
            self.out.status = "ROLLED_BACK" if not self.out.rollback_errors else "ROLLBACK_FAILED"
            return
        try:
            # The cluster was idle before the restore, so every non-terminal job now is one this release
            # submitted, including one whose submit output was lost.
            for job in self.flink.overview().get("jobs") or []:
                if job.get("state") not in TERMINAL and job["id"] not in new_jobs.values():
                    try:
                        key = self.classify(job, None)[0] or f"untracked-{job['id']}"
                    except Blocked:
                        key = f"untracked-{job['id']}"
                    new_jobs[key] = job["id"]
            effects = self._effects(boundary, new_jobs)
            if effects:
                self.out.side_effects = effects
                return self._recovery("D: the new image produced external output")
            for key, job_id in new_jobs.items():
                job = self._job(job_id)
                if job is None or job["state"] in TERMINAL:
                    continue
                self.checkpoint()
                if job["state"] == "RUNNING" and key in self.jobs:
                    self.emit("streaming-stop-attempted", job=key, job_id=job_id, directory="(new image)")
                    result = self.flink.stop(job_id, self._savepoint_dir(self.flink.overview(), key))
                    if result.get("status") != "COMPLETED":
                        raise Unknown(f"cannot stop the new {key} job: {result}")
                    self.emit("streaming-savepoint", job=key, job_id=job_id, path=result["location"], image=target)
                else:
                    self.emit("streaming-cancel-attempted", job=key, job_id=job_id)
                    if self.flink.cancel(job_id).get("status") not in TERMINAL:
                        raise Unknown(f"cannot cancel the new {key} job")
            effects = self._effects(boundary, new_jobs)  # again, after the flush of the stop
            if effects:
                self.out.side_effects = effects
                return self._recovery("D: the new image produced external output")
        except Unknown as error:
            self.out.side_effects = self.out.side_effects or f"unmeasurable: {error}"
            return self._recovery("D: external output of the new image cannot be measured")
        self._resume_previous(current, target, list(self.jobs))
        self.out.status = "ROLLED_BACK" if not self.out.rollback_errors else "ROLLBACK_FAILED"

    def _resume_previous(self, previous: str, patched_to: str | None, keys: Sequence[str]) -> None:
        """C: previous images, then the release savepoints. B (``patched_to`` None): images never changed,
        only the stopped job is submitted again. Any error is a rollback error."""

        try:
            if patched_to is not None:
                self._patch("taskmanager", patched_to, previous)
                self._patch("jobmanager", patched_to, previous)
                self._wait(lambda: self._cluster_idle_ready(previous), self.timeouts["rollout"],
                           "Flink rollback rollout")
            resumed = [self._submit(key, self.out.savepoints[key], previous, legacy=self.baseline)
                       # The previous image may be the attested baseline, whose job may keep its legacy name.
                       for key in keys]
            # Recovered means verified: RUNNING from the release savepoint and a checkpoint completed after it.
            self._wait(lambda: self._checkpointed(resumed), self.timeouts["checkpoint"],
                       "a completed checkpoint after the rollback restore")
        except (StepFailed, Unknown) as error:
            self.out.rollback_errors.append(f"flink rollback: {error}")

    def _recovery(self, reason: str) -> None:
        self.out.status = "RECOVERY_REQUIRED"
        self.out.code = "RECOVERY_REQUIRED"
        self.out.recovery = [
            reason + f" ({self.out.side_effects}); no further automatic mutation",
            f"release savepoints (state before the new image): {self.out.savepoints}",
            "never restore an older savepoint over output the new image already wrote; never use "
            "--allowNonRestoredState, a Kafka offset reset or a bootstrap to make the release look successful",
            "decide with the owner: continue forward with the new image from its latest savepoint/checkpoint, or "
            "roll back after reconciling Delta/Redis rows written since the output boundary (DP3 owns corrections)",
        ]

    # ----------------------------------------------------------------- entry point
    def run(self) -> Outcome:
        out = self.out
        try:
            images = self.unit["images"]
            target = {"flink": images[self.contract["flink"]["image"]], "writer": images[self.contract["writer"]["image"]]}
        except (KeyError, TypeError) as error:
            return self._blocked(Blocked("PLAN_IMAGES", f"the unit lacks {error}"))
        if not all(DIGEST.fullmatch(str(ref)) for ref in target.values()):
            return self._blocked(Blocked("PLAN_IMAGES", f"not immutable digests: {target}"))
        out.target_images = target
        try:
            state = self.readback()
            self._check_identity()
            fingerprint = self._check_state(state["overview"], state["baseline"])
            self.baseline = state["baseline"]
        except Blocked as error:
            return self._blocked(error)
        except Unknown as error:
            return self._blocked(Blocked("RUNTIME_UNVERIFIED", str(error)))
        previous = {"flink": state["images"]["jobmanager"], "writer": state["images"]["writer"]}
        out.previous_images = previous
        changes = [name for name in ("writer", "flink") if previous[name] != target[name]]
        if changes:
            try:
                self.target_baseline = self._rollback_target(state, previous, target)
            except Blocked as error:
                return self._blocked(error)
        self.emit("streaming-readback", previous_images=previous, target_images=target, changes=changes,
                  intent="ATTESTED_BASELINE_ROLLBACK" if self.rollback_id else "NORMAL_FORWARD_RELEASE",
                  rollback_baseline=self.rollback_id or None,
                  jobs={k: {"id": j["id"], "identified_as": j["identified_as"]} for k, j in state["jobs"].items()},
                  baseline=(state["baseline"] or {}).get("id"), state_fingerprint=fingerprint["all"])
        if not changes:
            out.status, out.verification = "NOT_CHANGED", {"readback": "running digests equal the release"}
            return out
        if not self.approved:
            out.status = "CHECKED_NOT_EXECUTED"
            return out
        if "writer" in changes:
            try:
                self.release_writer(previous["writer"], target["writer"])
                out.released.append("writer")
            except Blocked as error:
                return self._blocked(error)
            except (StepFailed, Unknown) as error:
                if not out.changed:
                    return self._blocked(Blocked("WRITER_NOT_PATCHED", str(error)))
                out.failure = str(error)
                if out.side_effects:
                    self._recovery("D: the new writer wrote Delta and Redis")
                    return self._finish()
                try:
                    self.restore_writer(target["writer"], previous["writer"])
                except (StepFailed, Unknown) as rollback:
                    out.rollback_errors.append(f"writer rollback: {rollback}")
                out.status = "ROLLED_BACK" if not out.rollback_errors else "ROLLBACK_FAILED"
                return self._finish()
        if "flink" in changes:
            try:
                self.release_flink(state, previous["flink"], target["flink"])
            except Blocked as error:
                if out.released:  # the verified writer is restored: the release is all or nothing
                    out.failure = str(error)
                    self._undo_writer(previous, target)
                    return self._finish()
                return self._blocked(error)
            except Unknown as error:
                out.failure = out.failure or str(error)
                self._recovery("E: Flink job state unknown after a stop")
                return self._finish()
            if out.status == "ROLLED_BACK" and out.released:
                self._undo_writer(previous, target)
            if out.status != "NOT_STARTED":
                return self._finish()
            out.released.append("flink")
        out.status = "RELEASED"
        self._write_receipt(previous, target)
        return self._finish()

    def _undo_writer(self, previous: Mapping[str, str], target: Mapping[str, str]) -> None:
        try:
            self.restore_writer(target["writer"], previous["writer"])
            self.out.released.remove("writer")
        except (StepFailed, Unknown) as error:
            self.out.rollback_errors.append(f"writer rollback: {error}")
        self.out.status = "ROLLED_BACK" if not self.out.rollback_errors else "ROLLBACK_FAILED"

    def _blocked(self, error: Blocked) -> Outcome:
        self.out.status, self.out.code, self.out.failure = "BLOCKED", error.code, str(error)
        return self._finish()

    def _finish(self) -> Outcome:
        if self.out.status == "ROLLED_BACK" and self.out.rollback_errors:
            self.out.status = "ROLLBACK_FAILED"
        self.emit("streaming-result", status=self.out.status, code=self.out.code, failure=self.out.failure,
                  side_effects=self.out.side_effects, savepoints=dict(self.out.savepoints),
                  rollback_errors=list(self.out.rollback_errors))
        return self.out


# ----------------------------------------------------------------------------- Kubernetes runtime
class KubeRuntime:
    """The production runtime: the CD API client (through ``kubectl proxy`` of the release context) for
    reads, image patches and access reviews, ``kubectl exec`` into the JobManager Pod for Flink/Kafka."""

    def __init__(self, client: Any, context: str, contract: Mapping[str, Any],
                 run: Callable[..., subprocess.CompletedProcess] = subprocess.run) -> None:
        if not context or context == "in-cluster":
            raise StreamingReleaseError("an explicit release context is required")
        self.client, self.context, self.run = client, context, run
        self.namespace = contract["namespace"]
        self.pod, self.container = contract["flink"]["jobmanager"]["pod"], contract["flink"]["jobmanager"]["container"]

    def get(self, kind: str, name: str) -> dict[str, Any]:
        from scripts.ci import k8s_api

        return k8s_api.get(self.client, kind, self.namespace, name)

    def patch(self, kind: str, name: str, operations: list[dict[str, Any]]) -> dict[str, Any]:
        from scripts.ci import k8s_api

        return k8s_api.json_patch(self.client, kind, self.namespace, name, operations)

    def allowed(self, verb: str, resource: str, subresource: str, name: str) -> bool:
        group = "batch" if resource == "jobs" else ""
        attributes = {"namespace": self.namespace, "verb": verb, "group": group, "resource": resource}
        if subresource:
            attributes["subresource"] = subresource
        if name:
            attributes["name"] = name
        review = self.client.request("POST", "apis/authorization.k8s.io/v1/selfsubjectaccessreviews", {
            "apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview",
            "spec": {"resourceAttributes": attributes}})
        return bool((review.get("status") or {}).get("allowed"))

    def exec_jm(self, argv: Sequence[str], stdin: str | None, timeout: int) -> tuple[int, str, str]:
        command = ["kubectl", "--context", self.context, "-n", self.namespace, "exec", *(["-i"] if stdin else []),
                   self.pod, "-c", self.container, "--", *argv]
        result = self.run(command, input=stdin, capture_output=True, text=True, timeout=timeout, check=False)
        return result.returncode, result.stdout, result.stderr

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def now(self) -> float:
        return time.monotonic()


# ----------------------------------------------------------------------------- baseline attestation
def attest_baseline(archive: Path, build_record: Mapping[str, Any], *, baseline_id: str,
                    legacy_job_names: Mapping[str, str] | None = None) -> dict[str, Any]:
    """The contract ``baselines`` entry of a runtime built outside this pipeline, from its evidence only.

    The source archive's SHA-256 must be the Cloud Build ``sourceProvenance`` SHA-256 of a successful
    build; the image digests are that build's results; the fingerprint and Flink version are computed
    from the archive's own files. Nothing is taken from a parameter except names.
    """

    import base64
    import hashlib
    import tarfile

    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    if build_record.get("status") != "SUCCESS":
        raise StreamingReleaseError(f"build {build_record.get('id')} is {build_record.get('status')}, not SUCCESS")
    hashes = [h for item in ((build_record.get("sourceProvenance") or {}).get("fileHashes") or {}).values()
              for h in item.get("fileHash") or [] if h.get("type") == "SHA256"]
    built_from = {base64.urlsafe_b64decode(h["value"] + "=" * (-len(h["value"]) % 4)).hex() for h in hashes}
    if built_from != {digest}:
        raise StreamingReleaseError(f"archive SHA-256 {digest} is not the build's source {sorted(built_from)}")
    images = {}
    for image in (build_record.get("results") or {}).get("images") or []:
        name = image["name"].rsplit("/", 1)[-1].split(":", 1)[0]
        if name in {"flink-block-a", "streaming-sinks"}:
            images[name] = f"{image['name'].rsplit(':', 1)[0]}@{image['digest']}"
    if set(images) != {"flink-block-a", "streaming-sinks"}:
        raise StreamingReleaseError(f"build {build_record.get('id')} did not build both streaming images: {sorted(images)}")
    wanted = {*state_contract.FILES, FLINK_DOCKERFILE}
    texts: dict[str, str | None] = {path: None for path in wanted}
    with tarfile.open(archive, "r:gz") as tar:  # read in memory, never extracted
        for member in tar.getmembers():
            path = member.name.removeprefix("./")
            if path in wanted and member.isfile():
                handle = tar.extractfile(member)
                texts[path] = handle.read().decode("utf-8") if handle else None
    try:
        facts = state_contract.fingerprint({path: texts[path] for path in state_contract.FILES})  # type: ignore[misc]
    except state_contract.StateContractError as error:
        raise StreamingReleaseError(f"archive: {error}") from error
    version = state_contract.flink_version_of_dockerfile(texts[FLINK_DOCKERFILE] or "")
    if not version:
        raise StreamingReleaseError("archive: no FROM flink:<version> in the Flink Dockerfile")
    return {"id": baseline_id, "build": build_record["id"], "source_sha256": digest, "images": images,
            "state_fingerprint": facts["all"], "flink_version": version,
            "legacy_job_names": dict(legacy_job_names or {})}


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    attest = sub.add_parser("attest-baseline", help="read-only: the contract baselines entry of an external build")
    attest.add_argument("--source-archive", type=Path, required=True)
    attest.add_argument("--build-record", type=Path, required=True, help="gcloud builds describe --format=json")
    attest.add_argument("--id", required=True)
    attest.add_argument("--legacy-job-name", action="append", default=[], metavar="KEY=NAME",
                        help="the running job name recorded in the runtime evidence")
    attest.add_argument("--contract", type=Path, default=ROOT / CONTRACT, help="compare with its entry of the same id")
    args = parser.parse_args(argv)
    try:
        entry = attest_baseline(args.source_archive, json.loads(args.build_record.read_text(encoding="utf-8")),
                                baseline_id=args.id,
                                legacy_job_names=dict(item.split("=", 1) for item in args.legacy_job_name))
    except (OSError, ValueError, KeyError, StreamingReleaseError) as error:
        print(f"attest-baseline: refused: {error}")
        return 2
    print(json.dumps(entry, indent=2, sort_keys=True))
    recorded = next((b for b in load_contract(args.contract).get("baselines", []) if b["id"] == args.id), None)
    if recorded is None:
        print(f"BASELINE_NOT_IN_CONTRACT {args.id}")
        return 1
    same = {key: recorded.get(key) == value for key, value in entry.items()}
    print(f"BASELINE_{'MATCHES' if all(same.values()) else 'DIFFERS'}_CONTRACT {args.id} {same}")
    return 0 if all(same.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
