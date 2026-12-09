"""FS-01 canonical source: request contract, Delta commit rules and DAG stage flow.

Pure logic with a fake cluster; no Feast, Redis or cloud. The operator itself is
covered end to end on local stores by ``test_canonical_materialization`` (Feast
0.68 environment). Neither is GKE evidence.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from ai_platform.features.feast.materialization_plan import (
    ExistingJob,
    MaterializationRequest,
    ViewState,
    WindowError,
    WindowState,
    decide_canonical_window,
    parse_state,
    state_record,
    unsafe_commit_reasons,
)
from ai_platform.features.feast.redis_isolation import owner_record
from ai_platform.features.feast.schema import FEATURE_SPECS
from ops.mlops.feast_incremental import (
    ARTIFACTS,
    STAGES,
    KubectlFeastCluster,
    StageError,
    context_from_environment,
    run_stage,
)
from data_platform.metadata.datahub.lineage.feast_materialization import (
    build_plan,
    publish_with_readback,
    result_document,
)
from tests.unit.test_feast_datahub_lineage import MemoryAdapter
from tests.unit.test_feast_incremental_plan import parity

UTC = timezone.utc
T18, T20, T22 = (datetime(2026, 5, 31, h, tzinfo=UTC) for h in (18, 20, 22))
CUTOVER = datetime(2026, 6, 1, tzinfo=UTC)
BATCH_MAX = datetime(2026, 5, 31, 23, 59, 58, tzinfo=UTC)
VERSIONS = {"user_behavior": 4, "account_behavior": 4, "device_behavior": 4, "merchant_behavior": 4}


def request(**overrides) -> MaterializationRequest:
    values = dict(
        bucket="ewallet-data-ai-platform-hg26-rehearsal-5gb-data", dataset_version="rehearsal-5gb-v1",
        feature_run_id="canonical-delta", feast_snapshot_id="canonical-delta", online_registry_id="fs01-gke",
        online_store_id="canonical-verify", execution_policy="verification",
        redis_secret="feast-online-redis-verify", estimated_redis_bytes=10_000, target_end=T20,
        streaming_cutover=CUTOVER, source_kind="canonical", initial_start=T18)
    values.update(overrides)
    return MaterializationRequest(**values)


def add(minimum: datetime, data_change: bool = True) -> dict:
    stats = json.dumps({"numRecords": 1, "minValues": {"event_timestamp": minimum.isoformat()}})
    return {"add": {"path": "part.parquet", "dataChange": data_change, "stats": stats}}


class CanonicalRequestTest(unittest.TestCase):
    def test_canonical_needs_a_cutover_and_a_verification_store(self):
        with self.assertRaisesRegex(WindowError, "streaming_cutover"):
            request(streaming_cutover=None)
        with self.assertRaisesRegex(WindowError, "verification"):
            request(online_store_id="canonical-online", execution_policy="production",
                    redis_secret="feast-online-redis")

    def test_initial_window_is_canonical_only_and_bounded(self):
        with self.assertRaisesRegex(WindowError, "canonical"):
            request(source_kind="snapshot", feature_run_id="ab-1-optimized-feat-r1")
        with self.assertRaisesRegex(WindowError, "max_window"):
            request(initial_start=T20 - timedelta(hours=7))
        with self.assertRaisesRegex(WindowError, "before target_end"):
            request(initial_start=T20)

    def test_source_root_and_identity_are_canonical(self):
        value = request()
        self.assertEqual("gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/features",
                         value.snapshot_root)
        self.assertTrue(value.registry_uri.startswith("redis-state://"))
        self.assertNotEqual(value.window_id, request(initial_start=None).window_id)

    def test_round_trip_detects_a_changed_identity(self):
        value = request()
        self.assertEqual(value, MaterializationRequest.from_dict(value.as_dict()))
        tampered = {**value.as_dict(), "target_end": T22.isoformat()}
        with self.assertRaisesRegex(WindowError, "identity changed"):
            MaterializationRequest.from_dict(tampered)


class DeltaCommitRulesTest(unittest.TestCase):
    def test_streaming_appends_after_the_boundary_are_safe(self):
        commit = [{"commitInfo": {}}, {"txn": {"appId": "g/t/0", "version": 9}}, add(CUTOVER)]
        self.assertEqual([], unsafe_commit_reasons(commit, T20, strictly_after=True))

    def test_rows_at_or_before_the_boundary_are_unsafe(self):
        self.assertTrue(unsafe_commit_reasons([add(T18)], T20, strictly_after=False))
        self.assertTrue(unsafe_commit_reasons([add(T20)], T20, strictly_after=True))
        self.assertEqual([], unsafe_commit_reasons([add(T20)], T20, strictly_after=False))

    def test_rewrites_schema_changes_and_missing_stats_are_unsafe(self):
        for action in ({"remove": {"path": "old.parquet", "dataChange": True}}, {"metaData": {}},
                       {"cdc": {"path": "c.parquet"}}, {"add": {"path": "x.parquet", "dataChange": True}}):
            with self.subTest(action=next(iter(action))):
                self.assertTrue(unsafe_commit_reasons([action], T20, strictly_after=True))

    def test_compaction_without_data_change_is_safe(self):
        commit = [{"remove": {"path": "old.parquet", "dataChange": False}}, add(T18, data_change=False)]
        self.assertEqual([], unsafe_commit_reasons(commit, T20, strictly_after=True))


def views(end=None, corrections=()):
    root = request().snapshot_root
    return [ViewState(name, end, f"{root}/{spec['table']}", BATCH_MAX, tuple(corrections))
            for name, spec in FEATURE_SPECS.items()]


class CanonicalWindowTest(unittest.TestCase):
    def test_initial_load_into_an_empty_store(self):
        decision = decide_canonical_window(request(), views())
        self.assertEqual((WindowState.NEW_WINDOW, T18), (decision.state, decision.start))

    def test_replayed_initial_load_is_completed(self):
        self.assertEqual(WindowState.COMPLETED, decide_canonical_window(request(), views(T20)).state)

    def test_initial_load_refuses_a_store_with_other_progress(self):
        with self.assertRaisesRegex(WindowError, "already records progress"):
            decide_canonical_window(request(target_end=T22, initial_start=T20), views(T20))

    def test_incremental_needs_recorded_progress(self):
        with self.assertRaisesRegex(WindowError, "explicit initial load"):
            decide_canonical_window(request(initial_start=None), views())
        decision = decide_canonical_window(request(initial_start=None, target_end=T22), views(T20))
        self.assertEqual((WindowState.NEW_WINDOW, T20), (decision.state, decision.start))

    def test_pending_corrections_stop_the_window(self):
        with self.assertRaisesRegex(WindowError, "HISTORICAL_CORRECTIONS_PENDING"):
            decide_canonical_window(request(initial_start=None, target_end=T22),
                                    views(T20, ["v5: removes part.parquet"]))


class StateRecordTest(unittest.TestCase):
    def test_round_trip_and_foreign_records(self):
        progress = {name: {"materialized_end": T20.isoformat(), "delta_version": 4} for name in FEATURE_SPECS}
        record = state_record(request(), "run-1", progress)
        self.assertEqual(record, parse_state(json.dumps(record), request()))
        with self.assertRaisesRegex(WindowError, "another campaign"):
            parse_state(json.dumps(record), request(online_registry_id="fs01-other"))
        with self.assertRaisesRegex(WindowError, "unknown schema"):
            parse_state(json.dumps({**record, "schema_version": "x"}), request())


ENVIRONMENT = {
    "C1_DATA_BUCKET": "ewallet-data-ai-platform-hg26-rehearsal-5gb-data",
    "C1_DATASET_VERSION": "rehearsal-5gb-v1",
    "C1_FEATURE_RUN_ID": "canonical-delta",
    "C1_FEAST_SNAPSHOT_ID": "canonical-delta",
    "C1_ONLINE_REGISTRY_ID": "fs01-gke",
    "C1_ONLINE_STORE_ID": "canonical-verify",
    "C1_EXECUTION_POLICY": "verification",
    "C1_ESTIMATED_REDIS_BYTES": "10000",
    "C1_TARGET_END": T20.isoformat(),
    "C1_STREAMING_CUTOVER": CUTOVER.isoformat(),
    "C1_SOURCE_KIND": "canonical",
    "C1_INITIAL_START": T18.isoformat(),
    "C1_MAX_WINDOW_HOURS": "6",
    "C1_RUN_ID": "manual__2026-12-08T00:00:00+00:00",
    "FEAST_ONLINE_IMAGE": "registry/f9-feast-prep@sha256:" + "a" * 64,
    "FEAST_ONLINE_GIT_SHA": "a" * 40,
    "FEAST_REDIS_SECRET": "feast-online-redis-verify",
}


class CanonicalCluster:
    """Fake canonical operator: inspect, state, materialize and parity Jobs."""

    def __init__(self, context, corrections=(), schema_problems=()):
        self.context, self.end, self.calls, self.jobs = context, None, [], []
        self.corrections, self.schema_problems = list(corrections), list(schema_problems)
        self.finished = {}  # like Kubernetes: an existing Job name returns that Job's evidence
        self.attested = dict(VERSIONS)  # what the materialize Job reports it loaded

    def _store(self):
        request = self.context.request
        material = "redis.feature-store.svc.cluster.local:6379/1:run-1"
        fingerprint = "sha256:" + hashlib.sha256(material.encode()).hexdigest()
        owner = owner_record(request.online_registry_id, request.dataset_version, request.registry_uri,
                             request.online_store_id, fingerprint, request.feature_run_id,
                             request.feast_snapshot_id)
        return {"logical_id": request.online_store_id, "secret_name": request.redis_secret,
                "host": "redis.feature-store.svc.cluster.local", "port": 6379, "db": 1,
                "server_run_id": "run-1", "target_fingerprint": fingerprint, "used_memory_bytes": 100_000,
                "maxmemory_bytes": 1_000_000, "maxmemory_policy": "noeviction", "ownership": owner,
                "isolation_status": "OWNED"}

    def list_window_jobs(self, window_id):
        return self.jobs

    def run_operator(self, name, window_id, arguments):
        if name not in self.finished:
            self.finished[name] = self._run(arguments)
        return self.finished[name]

    def _run(self, arguments):
        self.calls.append(arguments[0])
        root = self.context.request.snapshot_root
        if arguments[0] == "inspect":
            return {"status": "PASS", "historical_features": 31, "delta_versions": VERSIONS, "views": [
                {"view": n, "features": len(s["features"]), "rows": 10, "schema_problems": self.schema_problems,
                 "batch_max_event_timestamp": BATCH_MAX.isoformat()} for n, s in FEATURE_SPECS.items()]}
        if arguments[0] == "state":
            return {"online_store": self._store(), "views": [
                {"view": n, "source_path": f"{root}/{s['table']}",
                 "materialized_end": self.end.isoformat() if self.end else None,
                 "source_max_event_timestamp": BATCH_MAX.isoformat(),
                 "corrections_since_progress": self.corrections} for n, s in FEATURE_SPECS.items()]}
        if arguments[0] == "materialize":
            self.end = T20
            evidence = {"mode": "initial", "views": []}
            if self.attested is not None:
                evidence["attested_versions"] = self.attested
            return evidence
        return parity(T18, T20)

    def render_operator(self, name, window_id, arguments):
        return f"kind: Job\nname: {name}\nargs: {arguments}\n"


class InMemoryLineagePublisher:
    """The real lineage plan and semantic readback, against an in-memory DataHub."""

    def __init__(self):
        self.adapter, self.plans = MemoryAdapter(), []

    def publish(self, context, provenance):
        plan = build_plan(json.loads(json.dumps(provenance)))
        self.plans.append(plan)
        published = publish_with_readback(plan, self.adapter) if context.execute else None
        return result_document(plan, published)


class CanonicalWorkflowTest(unittest.TestCase):
    def setUp(self):
        from unittest import mock

        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        # Airflow sets the DAG id for every task (feast_task_environment); provenance needs it.
        environment = mock.patch.dict("os.environ", {"C1_AIRFLOW_DAG_ID": "feast_incremental_materialization"})
        environment.start()
        self.addCleanup(environment.stop)

    def context(self, execute=True, **overrides):
        values = {**ENVIRONMENT, "C1_EVIDENCE_ROOT": self.temporary.name, **overrides}
        base = context_from_environment(values)
        if execute:
            values.update(C1_MODE="execute", C1_APPROVAL=base.expected_approval)
        return context_from_environment(values)

    def run_all(self, context, cluster, stages=STAGES, publisher=None):
        self.publisher = publisher or InMemoryLineagePublisher()
        return [run_stage(stage, context, cluster, None, self.publisher) for stage in stages]

    def test_execute_runs_the_eight_stages_against_canonical_delta(self):
        context = self.context()
        cluster = CanonicalCluster(context)
        results = self.run_all(context, cluster)
        self.assertEqual(["PASS"] * 8, [r["status"] for r in results])
        self.assertEqual(["inspect", "state", "materialize", "state", "parity"], cluster.calls)
        provenance = results[-2]
        self.assertEqual(("canonical", VERSIONS), (provenance["source_kind"], provenance["attested_delta_versions"]))
        self.assertEqual("NEW_WINDOW", provenance["outcome"])
        lineage, plan = results[-1], self.publisher.plans[-1]
        self.assertEqual(("PASS", 0), (lineage["verification_status"], lineage["semantic_readback"]["mismatches"]))
        # 7 lineage aspects + datasetProperties and schemaMetadata for the 4 Delta inputs
        self.assertEqual(15, lineage["semantic_readback"]["verified"])
        self.assertEqual(plan["jobs"][0]["inputs"], sorted(item["urn"] for item in plan["source_datasets"]))
        self.assertEqual(4, len(plan["dataset_lineage"]))
        self.assertTrue(all("/lakehouse-v2/features/feat_" in urn for urn in plan["jobs"][0]["inputs"]))
        self.assertEqual(context.run_id, plan["jobs"][0]["job_custom_properties"]["dag_run_id"])

    def test_jobs_receive_the_request_and_the_attested_versions(self):
        context = self.context()
        self.run_all(context, CanonicalCluster(context), ("config", "source"))
        import base64

        env = KubectlFeastCluster(context)._environment(context.request.window_id)
        self.assertEqual("canonical", env["FEAST_SOURCE_KIND"])
        self.assertEqual(VERSIONS, json.loads(base64.b64decode(env["ATTESTED_VERSIONS_B64"])))
        sent = json.loads(base64.b64decode(env["MATERIALIZATION_REQUEST_B64"]))
        self.assertEqual(context.request.window_id, sent["window_id"])

    def test_dry_run_renders_and_starts_no_job(self):
        context = self.context(execute=False)
        cluster = CanonicalCluster(context)
        results = self.run_all(context, cluster)
        self.assertEqual([], cluster.calls)
        self.assertEqual("DRY_RUN", results[1]["status"])
        self.assertIn("inspect", results[1]["inspect_job_manifest"])

    def test_schema_problems_stop_at_the_source_stage(self):
        context = self.context()
        cluster = CanonicalCluster(context, schema_problems=["user_tx_count_5m is missing"])
        with self.assertRaisesRegex(StageError, "schema problems"):
            self.run_all(context, cluster, ("config", "source"))
        self.assertFalse((context.run_dir / ARTIFACTS["source"]).exists())

    def test_pending_corrections_stop_before_any_write(self):
        context = self.context(C1_INITIAL_START="", C1_TARGET_END=T22.isoformat())
        cluster = CanonicalCluster(context, corrections=["v5: removes part.parquet"])
        cluster.end = T20
        with self.assertRaisesRegex(WindowError, "HISTORICAL_CORRECTIONS_PENDING"):
            self.run_all(context, cluster, ("config", "source", "window"))
        self.assertNotIn("materialize", cluster.calls)

    def test_a_replayed_initial_run_is_a_no_op(self):
        context = self.context()
        cluster = CanonicalCluster(context)
        cluster.end = T20
        results = self.run_all(context, cluster)
        self.assertEqual("COMPLETED", results[2]["decision"]["state"])
        self.assertEqual("SKIPPED", results[3]["status"])
        self.assertNotIn("materialize", cluster.calls)
        self.assertEqual("SKIPPED", results[-1]["verification_status"])
        self.assertIn("no new materialization lineage", results[-1]["reason"])
        self.assertEqual([], self.publisher.plans)

    def test_datahub_without_gms_reports_disabled_not_pass(self):
        from unittest import mock

        from ops.mlops.feast_incremental import UvDataHubPublisher

        context = self.context()
        with mock.patch.dict("os.environ", {"DATAHUB_GMS_URL": ""}):
            results = self.run_all(context, CanonicalCluster(context), publisher=UvDataHubPublisher())
        self.assertEqual(("DISABLED", "DISABLED"), (results[-1]["status"], results[-1]["verification_status"]))

    def test_dry_run_renders_the_canonical_lineage_plan(self):
        context = self.context(execute=False)
        results = self.run_all(context, CanonicalCluster(context))
        self.assertEqual("DRY_RUN", results[-1]["verification_status"])
        self.assertTrue(all("/lakehouse-v2/features/feat_" in urn for urn in self.publisher.plans[-1]["jobs"][0]["inputs"]))

    def test_a_second_dag_run_reads_live_state_not_the_first_runs_jobs(self):
        # GKE FS-01 finding: read-only Job names were window-scoped, so a replay of the
        # same request re-read the first run's pre-load state and decided NEW_WINDOW.
        first = self.context()
        cluster = CanonicalCluster(first)
        self.run_all(first, cluster)
        replay = self.context(C1_RUN_ID="manual__fs01-replay")
        cluster.context, cluster.calls = replay, []
        results = self.run_all(replay, cluster)
        self.assertEqual("COMPLETED", results[2]["decision"]["state"])
        self.assertEqual("SKIPPED", results[3]["status"])
        self.assertEqual(["inspect", "state", "state", "parity"], cluster.calls)


class AttestedMaterializeJobTest(unittest.TestCase):
    """An ATTACH/REUSE Job from an earlier DagRun must have loaded this run's versions."""

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        values = {**ENVIRONMENT, "C1_EVIDENCE_ROOT": self.temporary.name}
        values.update(C1_MODE="execute", C1_APPROVAL=context_from_environment(values).expected_approval)
        self.context = context_from_environment(values)

    def materialize(self, action_job, attested):
        cluster = CanonicalCluster(self.context)
        cluster.jobs = [action_job]
        cluster.attested = attested
        for stage in ("config", "source", "window"):
            run_stage(stage, self.context, cluster, None)
        return run_stage("materialize", self.context, cluster, None)

    def running(self):
        return ExistingJob(name="feast-inc-earlier-run-a1", active=1, succeeded=0, failed=0)

    def assert_refused(self, attested, message):
        with self.assertRaisesRegex(StageError, message):
            self.materialize(self.running(), attested)
        self.assertFalse((self.context.run_dir / ARTIFACTS["materialize"]).exists())

    def test_attach_with_this_runs_versions_passes(self):
        result = self.materialize(self.running(), dict(VERSIONS))
        self.assertEqual(("PASS", "ATTACH"), (result["status"], result["job_action"]))

    def test_attach_with_other_versions_is_refused(self):
        self.assert_refused({**VERSIONS, "user_behavior": 5}, "not the versions this run attested")

    def test_attach_without_attested_versions_is_refused(self):
        self.assert_refused(None, "missing or malformed")

    def test_malformed_attested_versions_are_refused(self):
        for attested in ([4, 4, 4, 4], {**VERSIONS, "user_behavior": "4"},
                         {**VERSIONS, "user_behavior": True}, {"user_behavior": 4},
                         {**VERSIONS, "extra_view": 4}):
            with self.subTest(attested=attested):
                self.assert_refused(attested, "malformed|not the versions")

    def test_reuse_of_a_succeeded_job_is_checked_too(self):
        done = ExistingJob(name="feast-inc-earlier-run-a1", active=0, succeeded=1, failed=0)
        with self.assertRaisesRegex(StageError, "not the versions this run attested"):
            self.materialize(done, {**VERSIONS, "merchant_behavior": 3})


if __name__ == "__main__":
    unittest.main()
