"""Current-run Feast materialization lineage and semantic readback."""

from __future__ import annotations

import copy
import unittest

from ai_platform.features.feast.schema import FEATURE_SPECS

from data_platform.metadata.datahub.lineage.feast_materialization import (
    aspect_records,
    build_plan,
    publish_with_readback,
)


def provenance() -> dict[str, object]:
    return {
        "schema_version": "feast-incremental-provenance-v1",
        "status": "PASS",
        "outcome": "NEW_WINDOW",
        "window_id": "abc123def456",
        "provenance_digest": "sha256:provenance",
        "git_sha": "a" * 40,
        "window_decision": {
            "state": "NEW_WINDOW",
            "start": "2026-11-10T23:00:00+00:00",
            "end": "2026-11-11T00:00:00+00:00",
            "pending_views": list(FEATURE_SPECS),
            "reason": "new window",
        },
        "request": {
            "bucket": "ewallet-data-ai-platform-hg26-rehearsal-5gb-data",
            "dataset_version": "rehearsal-5gb-v1",
            "feature_run_id": "rehearsal-feat-r1",
            "feast_snapshot_id": "snapshot-r1",
            "online_registry_id": "online-r1",
            "online_store_id": "rehearsal-online",
            "snapshot_root": (
                "gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/features/"
                "offline/snapshots/rehearsal-5gb-v1/rehearsal-feat-r1/snapshot-r1"
            ),
            "registry_uri": (
                "gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/features/"
                "registries/rehearsal-5gb-v1/online/online-r1/registry.db"
            ),
            "target_end": "2026-11-11T00:00:00+00:00",
        },
        "airflow": {
            "dag_id": "feast_incremental_materialization",
            "run_id": "manual__2026-11-11T00:00:00+00:00",
        },
    }


class MemoryAdapter:
    def __init__(self, corrupt: bool = False) -> None:
        self.values = {}
        self.corrupt = corrupt

    def put(self, urn, aspect, payload) -> None:
        self.values[(urn, aspect)] = payload

    def get(self, urn, aspect):
        value = self.values.get((urn, aspect))
        return {**value, "name": "wrong"} if self.corrupt and aspect == "dataFlowInfo" else value


class FeastLineageTest(unittest.TestCase):
    def test_current_run_builds_four_exact_dataset_edges_and_one_job(self) -> None:
        plan = build_plan(provenance())
        self.assertEqual(4, len(plan["dataset_lineage"]))
        self.assertEqual(1, len(plan["jobs"]))
        self.assertEqual(4, len(plan["jobs"][0]["inputs"]))
        self.assertEqual(4, len(plan["jobs"][0]["outputs"]))
        for edge in plan["dataset_lineage"]:
            self.assertEqual(1, len(edge["upstreams"]))
            self.assertIn("rehearsal-5gb-v1", edge["downstream"])
            self.assertNotIn("abc123def456", edge["downstream"])

    def test_dataset_and_job_urns_are_stable_across_windows(self) -> None:
        first = build_plan(provenance())
        second_provenance = copy.deepcopy(provenance())
        second_provenance["window_id"] = "fff123def456"
        second_provenance["airflow"]["run_id"] = "manual__later"
        second = build_plan(second_provenance)
        self.assertEqual(first["datasets"], second["datasets"])
        self.assertEqual(first["jobs"][0]["job_urn"], second["jobs"][0]["job_urn"])

    def test_partial_lineage_names_only_the_materialized_views(self) -> None:
        value = provenance()
        value["outcome"] = "PARTIAL"
        value["window_decision"]["state"] = "PARTIAL"
        value["window_decision"]["pending_views"] = ["device_behavior"]
        plan = build_plan(value)
        self.assertEqual(1, len(plan["dataset_lineage"]))
        self.assertEqual(1, len(plan["jobs"][0]["inputs"]))
        self.assertEqual(1, len(plan["jobs"][0]["outputs"]))
        self.assertIn("device_behavior", plan["dataset_lineage"][0]["downstream"])

    def test_job_metadata_uses_actual_dagrun_and_provenance(self) -> None:
        records = aspect_records(build_plan(provenance()))
        flow = next(payload for _, aspect, payload in records if aspect == "dataFlowInfo")
        job = next(payload for _, aspect, payload in records if aspect == "dataJobInfo")
        self.assertEqual("manual__2026-11-11T00:00:00+00:00", flow["customProperties"]["dag_run_id"])
        self.assertEqual("sha256:provenance", job["customProperties"]["provenance_digest"])
        self.assertEqual("a" * 40, job["customProperties"]["git_sha"])
        self.assertEqual("NEW_WINDOW", job["customProperties"]["materialization_outcome"])

    def test_historical_hardcoded_campaign_identifiers_are_absent(self) -> None:
        rendered = repr(build_plan(provenance()))
        self.assertNotIn("ab-202610", rendered)
        self.assertNotIn("bbae48ca", rendered)

    def test_every_published_aspect_requires_equal_readback(self) -> None:
        plan = build_plan(provenance())
        result = publish_with_readback(plan, MemoryAdapter())
        self.assertEqual(len(aspect_records(plan)), result["published"])
        self.assertTrue(all(item["readback"] == "MATCH" for item in result["verified"]))
        with self.assertRaisesRegex(RuntimeError, "readback mismatch"):
            publish_with_readback(plan, MemoryAdapter(corrupt=True))

    def test_mismatched_or_incomplete_provenance_fails_closed(self) -> None:
        for mutate in (
            lambda value: value.update(status="FAIL"),
            lambda value: value.update(outcome="UNKNOWN"),
            lambda value: value["request"].update(dataset_version="canonical-100gb-v1"),
            lambda value: value["airflow"].pop("run_id"),
        ):
            value = copy.deepcopy(provenance())
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                build_plan(value)


if __name__ == "__main__":
    unittest.main()


CANONICAL_ROOT = "gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2/features"
VERSIONS = {view: 8 for view in FEATURE_SPECS}


def canonical_provenance() -> dict[str, object]:
    """FS-01 provenance: the canonical Delta tables read in place."""

    value = copy.deepcopy(provenance())
    value.update(source_kind="canonical", attested_delta_versions=dict(VERSIONS))
    value["request"].update(
        source_kind="canonical",
        feature_run_id="canonical-delta",
        feast_snapshot_id="canonical-delta",
        snapshot_root=CANONICAL_ROOT,
        registry_uri="redis-state://rehearsal-online/online-r1",
    )
    return value


def gcs(uri: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:gcs,{uri},PROD)"


class CanonicalFeastLineageTest(unittest.TestCase):
    def test_inputs_are_the_four_canonical_delta_tables(self) -> None:
        plan = build_plan(canonical_provenance())
        tables = {view: gcs(f"{CANONICAL_ROOT}/{spec['table']}") for view, spec in FEATURE_SPECS.items()}
        self.assertEqual(sorted(tables.values()), plan["jobs"][0]["inputs"])
        self.assertNotIn("offline/snapshots", repr(plan))
        self.assertEqual(4, len(plan["dataset_lineage"]))
        for edge in plan["dataset_lineage"]:
            view = edge["downstream"].split("/")[-1].split(",")[0]
            self.assertEqual([tables[view]], edge["upstreams"])
            self.assertIn(f"feast://rehearsal-online/rehearsal-5gb-v1/online-r1/{view}", edge["downstream"])

    def test_job_metadata_carries_the_dagrun_and_attested_versions(self) -> None:
        records = aspect_records(build_plan(canonical_provenance()))
        job = next(payload for _, aspect, payload in records if aspect == "dataJobInfo")["customProperties"]
        self.assertEqual("manual__2026-11-11T00:00:00+00:00", job["dag_run_id"])
        self.assertEqual("canonical", job["source_kind"])
        self.assertEqual(CANONICAL_ROOT, job["source_root"])
        self.assertEqual(
            "account_behavior=8,device_behavior=8,merchant_behavior=8,user_behavior=8",
            job["attested_delta_versions"],
        )

    def test_canonical_publish_requires_equal_readback(self) -> None:
        plan = build_plan(canonical_provenance())
        result = publish_with_readback(plan, MemoryAdapter())
        self.assertEqual(len(aspect_records(plan)), result["published"])
        with self.assertRaisesRegex(RuntimeError, "readback mismatch"):
            publish_with_readback(plan, MemoryAdapter(corrupt=True))

    def test_dry_run_renders_before_versions_are_attested(self) -> None:
        value = canonical_provenance()
        value.update(outcome="DRY_RUN", window_decision=None, attested_delta_versions=None)
        job = build_plan(value)["jobs"][0]["job_custom_properties"]
        self.assertEqual("", job["attested_delta_versions"])

    def test_missing_or_malformed_canonical_identity_fails_closed(self) -> None:
        for mutate in (
            lambda value: value.pop("attested_delta_versions"),
            lambda value: value["attested_delta_versions"].pop("user_behavior"),
            lambda value: value["attested_delta_versions"].update(user_behavior="8"),
            lambda value: value["attested_delta_versions"].update(user_behavior=True),
            lambda value: value["request"].update(snapshot_root=provenance()["request"]["snapshot_root"]),
            lambda value: value.pop("source_kind"),
            lambda value: value["request"].update(source_kind="snapshot"),
        ):
            value = canonical_provenance()
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                build_plan(value)

    def test_snapshot_plans_are_unchanged(self) -> None:
        job = build_plan(provenance())["jobs"][0]["job_custom_properties"]
        self.assertFalse({"source_kind", "source_root", "attested_delta_versions"} & set(job))
        self.assertIn("/features/offline/snapshots/", repr(build_plan(provenance())["jobs"][0]["inputs"]))


try:  # the DataHub SDK exists only in the publisher's uv project
    import datahub  # noqa: F401

    HAVE_DATAHUB_SDK = True
except ImportError:
    HAVE_DATAHUB_SDK = False

LINEAGE_ASPECTS = {"dataFlowInfo", "dataJobInfo", "dataJobInputOutput", "upstreamLineage"}
DATASET_ASPECTS = {"datasetProperties", "schemaMetadata"}


def without_sources(plan: dict[str, object]) -> list[tuple[str, str, dict[str, object]]]:
    return aspect_records({**plan, "source_datasets": []})


class CanonicalSourceDatasetTest(unittest.TestCase):
    """FS-01 Scope A: the four canonical Delta inputs are registered as datasets."""

    def plan(self, **versions: int) -> dict[str, object]:
        value = canonical_provenance()
        value["attested_delta_versions"].update(versions)
        return build_plan(value)

    def test_exactly_the_four_job_inputs_are_registered_once(self) -> None:
        plan = self.plan()
        urns = [item["urn"] for item in plan["source_datasets"]]
        self.assertEqual(plan["jobs"][0]["inputs"], sorted(urns))
        self.assertEqual(4, len(set(urns)))
        self.assertEqual({gcs(f"{CANONICAL_ROOT}/{spec['table']}") for spec in FEATURE_SPECS.values()}, set(urns))
        records = [(urn, aspect) for urn, aspect, _ in aspect_records(plan) if aspect in DATASET_ASPECTS]
        self.assertEqual(sorted((urn, aspect) for urn in urns for aspect in DATASET_ASPECTS), sorted(records))

    def test_properties_carry_the_location_view_and_attested_version(self) -> None:
        plan = self.plan(user_behavior=9)
        props = {urn: payload for urn, aspect, payload in aspect_records(plan) if aspect == "datasetProperties"}
        user = props[gcs(f"{CANONICAL_ROOT}/feat_user_behavior")]
        self.assertEqual("feat_user_behavior", user["name"])
        self.assertEqual(f"{CANONICAL_ROOT}/feat_user_behavior", user["qualifiedName"])
        self.assertEqual({
            "source_kind": "canonical", "format": "delta", "gcs_uri": f"{CANONICAL_ROOT}/feat_user_behavior",
            "dataset_version": "rehearsal-5gb-v1", "feast_view": "user_behavior", "entity_key": "user_id",
            "attested_delta_version": "9", "attested_by_dag_run_id": "manual__2026-11-11T00:00:00+00:00",
            "schema_contract": "ops/mlops/canonical_materialization.py:check_schema",
        }, user["customProperties"])
        account = props[gcs(f"{CANONICAL_ROOT}/feat_account_behavior")]["customProperties"]
        self.assertEqual(("account_behavior", "8"), (account["feast_view"], account["attested_delta_version"]))

    def test_schema_is_the_verified_column_contract(self) -> None:
        schemas = {urn: payload for urn, aspect, payload in aspect_records(self.plan(device_behavior=7))
                   if aspect == "schemaMetadata"}
        for view, spec in FEATURE_SPECS.items():
            schema = schemas[gcs(f"{CANONICAL_ROOT}/{spec['table']}")]
            types = {field["fieldPath"]: field["nativeDataType"] for field in schema["fields"]}
            expected = {spec["entity_key"]: "string", "event_timestamp": "timestamp[UTC]",
                        "created": "timestamp[UTC]"}
            expected.update({feature: "integer" if feature in spec["integer_features"] else "float"
                             for feature in spec["features"]})
            with self.subTest(view=view):
                self.assertEqual(expected, types)
                self.assertEqual(len(expected), len(schema["fields"]))
                self.assertEqual("urn:li:dataPlatform:gcs", schema["platform"])
                self.assertEqual(7 if view == "device_behavior" else 8, schema["version"])
                self.assertFalse(any(field["isPartitioningKey"] for field in schema["fields"]))

    def test_lineage_aspects_are_unchanged(self) -> None:
        plan = self.plan()
        lineage = [record for record in aspect_records(plan) if record[1] in LINEAGE_ASPECTS]
        self.assertEqual(without_sources(plan), lineage)
        self.assertEqual(7, len(lineage))
        self.assertEqual(DATASET_ASPECTS, {aspect for _, aspect, _ in aspect_records(plan)[:8]})

    def test_publish_reads_back_every_aspect(self) -> None:
        plan = self.plan()
        adapter = MemoryAdapter()
        result = publish_with_readback(plan, adapter)
        self.assertEqual(15, result["published"])
        self.assertEqual(15, len(adapter.values))

    def test_only_materialized_runs_register_sources(self) -> None:
        dry = canonical_provenance()
        dry.update(outcome="DRY_RUN", window_decision=None, attested_delta_versions=None)
        self.assertEqual([], build_plan(dry)["source_datasets"])
        for state in ("COMPLETED", "NO_NEW_DATA"):
            value = canonical_provenance()
            value.update(outcome=state)
            value["window_decision"].update(state=state, pending_views=[])
            with self.subTest(state=state):
                self.assertEqual([], build_plan(value)["source_datasets"])
        partial = canonical_provenance()
        partial.update(outcome="PARTIAL")
        partial["window_decision"].update(state="PARTIAL", pending_views=["merchant_behavior"])
        self.assertEqual([gcs(f"{CANONICAL_ROOT}/feat_merchant_behavior")],
                         [item["urn"] for item in build_plan(partial)["source_datasets"]])

    def test_snapshot_mode_registers_nothing(self) -> None:
        plan = build_plan(provenance())
        self.assertEqual([], plan["source_datasets"])
        self.assertEqual(LINEAGE_ASPECTS, {aspect for _, aspect, _ in aspect_records(plan)})
        self.assertEqual(7, len(aspect_records(plan)))

    @unittest.skipUnless(HAVE_DATAHUB_SDK, "DataHub SDK not installed in this environment")
    def test_sdk_adapter_round_trip_matches_every_payload(self) -> None:
        """The live adapter's put/get, through the real SDK classes, returns each payload."""

        from data_platform.metadata.datahub.lineage.verified_cloud_publisher import DataHubAdapter

        stored: dict[tuple[str, type], object] = {}

        class Emitter:
            def emit_mcp(self, mcp) -> None:
                value = mcp.aspect
                stored[(mcp.entityUrn, type(value))] = type(value).from_obj(value.to_obj())

        class Graph:
            def get_aspect(self, entity_urn, aspect_type):
                return stored.get((entity_urn, aspect_type))

        adapter = DataHubAdapter.__new__(DataHubAdapter)
        adapter.emitter, adapter.graph = Emitter(), Graph()
        for plan in (self.plan(), build_plan(provenance())):
            result = publish_with_readback(plan, adapter)
            self.assertEqual(len(aspect_records(plan)), result["published"])
