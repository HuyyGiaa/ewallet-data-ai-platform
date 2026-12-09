"""DataHub lineage and data-quality assertions for the RAG-V2 ingestion DAG.

Records are pure (urn, aspect, payload) tuples built from the stage artifacts,
so they are tested without DataHub. Publication puts each aspect and reads it
back; a missing aspect or a mismatch fails the task. ``RagDataHubAdapter``
extends the existing ``verified_cloud_publisher.DataHubAdapter`` with the two
assertion aspects; the DataHub SDK is imported only by the adapter.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any, Mapping, Protocol, Sequence

from data_platform.metadata.datahub.lineage.verified_cloud_publisher import flow_urn, job_urn

DAG_ID = "rag_fraud_policy_ingestion"
ENV = "PROD"
ASSERTION_TYPE = "E-Wallet RAG Data Contract"
INDEX_FIELDS = (
    ("chunk_id", "string"), ("document_id", "string"), ("chunk_text", "string"), ("source_uri", "string"),
    ("source_checksum", "string"), ("corpus_revision", "string"), ("embedding_model_revision", "string"),
    ("feature_index_revision", "string"), ("embedding", "vector(384)"),
    ("event_timestamp", "timestamp"), ("publication_timestamp", "timestamp"),
)
# DAG task -> (reads corpus, writes index revision, reads index revision)
TASK_IO = {
    "discover_documents": (True, False, False),
    "parse_and_chunk": (True, False, False),
    "generate_embeddings": (True, False, False),
    "build_candidate_index": (False, True, False),
    "validate_candidate_index": (False, False, True),
    "activate_revision": (False, False, True),
    # Publishes metadata only; it reads and writes no dataset.
    "publish_datahub_lineage": (False, False, False),
}


class Adapter(Protocol):
    def put(self, urn: str, aspect: str, payload: dict[str, Any]) -> None: ...
    def get(self, urn: str, aspect: str) -> dict[str, Any] | None: ...


def dataset_urn(platform: str, name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},{ENV})"


def corpus_urn(corpus_location: str, corpus_revision: str) -> str:
    platform = "gcs" if corpus_location.startswith("gs://") else "file"
    return dataset_urn(platform, f"fraud-policy/{corpus_revision}")


def index_urn(feature_view: str) -> str:
    """The pgvector table of one index revision (Feast project ``ewallet_rag_v2``)."""
    return dataset_urn("postgres", f"rag.public.ewallet_rag_v2_{feature_view}")


def assertion_urn(assertion_id: str, feature_index_revision: str) -> str:
    digest = hashlib.sha256(f"{DAG_ID}:{feature_index_revision}:{assertion_id}".encode()).hexdigest()[:32]
    return f"urn:li:assertion:{digest}"


@dataclass(frozen=True)
class QualityCheck:
    assertion_id: str
    description: str
    passed: bool
    observed: Mapping[str, Any]


def quality_checks(*, documents: Mapping[str, Any], validation: Mapping[str, Any]) -> tuple[QualityCheck, ...]:
    """Source integrity plus the four candidate checks, exactly as the validate task measured them."""
    checks = [QualityCheck("source_checksums_match_manifest",
                           "Every source document's SHA-256 equals the versioned manifest",
                           documents["checksum_mismatches"] == 0 and documents["document_count"] > 0,
                           {"document_count": documents["document_count"],
                            "checksum_mismatches": documents["checksum_mismatches"]})]
    descriptions = {
        "completeness": "Every registered chunk is served by the candidate; every document has chunks",
        "embedding_validity": "Every embedding has the manifest dimension, finite values and non-zero norm",
        "retrieval_quality": "Evaluation queries retrieve chunks of the expected policy documents (recall@k)",
        "citation_integrity": "Every hit cites a trusted chunk with matching checksum and revisions",
    }
    for check in validation["checks"]:
        checks.append(QualityCheck(f"candidate_{check['check']}", descriptions[check["check"]],
                                   bool(check["passed"]), dict(check["observed"])))
    return tuple(checks)


def lineage_records(*, documents: Mapping[str, Any], embeddings: Mapping[str, Any], candidate: Mapping[str, Any],
                    validation: Mapping[str, Any], activation: Mapping[str, Any] | None,
                    run_id: str) -> list[tuple[str, str, dict[str, Any]]]:
    revision = candidate["revision_id"]
    git_sha = documents["runtime"]["git_sha"]
    source = corpus_urn(documents["source_location"], documents["corpus_revision"])
    target = index_urn(candidate["feature_view"])
    records: list[tuple[str, str, dict[str, Any]]] = [
        (source, "datasetProperties", {
            "name": f"fraud-policy corpus {documents['corpus_revision']}",
            "qualifiedName": documents["source_location"],
            "description": "Versioned fraud-policy documents ingested by the rag_fraud_policy_ingestion DAG",
            "customProperties": {"corpus_revision": documents["corpus_revision"],
                                 "document_count": str(documents["document_count"]),
                                 "manifest_sha256": documents["manifest_sha256"]},
        }),
        (target, "datasetProperties", {
            "name": f"fraud_policy_chunks {revision}",
            "qualifiedName": candidate["offline_source"],
            "description": "Fraud-policy chunks and embeddings published through Feast to PostgreSQL/pgvector",
            "customProperties": {
                "corpus_revision": documents["corpus_revision"], "index_revision": revision,
                "feature_view": candidate["feature_view"], "revision_status": validation["status"],
                "served_by_mcp": "true" if activation else "false",
                "embedding_model_id": embeddings["model_id"], "embedding_model_revision": embeddings["model_revision"],
                "embedding_dimensions": str(embeddings["dimensions"]), "row_count": str(candidate["row_count"]),
                "publication_identity": candidate["publication_identity"],
                "airflow_run_id": run_id, "source_git_sha": git_sha,
            },
        }),
        (target, "schemaMetadata", {
            "schemaName": "fraud_policy_chunks", "platform": "urn:li:dataPlatform:postgres", "version": 0,
            "hash": hashlib.sha256(json.dumps(INDEX_FIELDS).encode()).hexdigest(),
            "rawSchema": json.dumps(INDEX_FIELDS),
            "fields": [{"fieldPath": name, "nativeDataType": kind, "nullable": False, "isPartitioningKey": False}
                       for name, kind in INDEX_FIELDS],
        }),
        (target, "upstreamLineage", {"upstreams": [{"dataset": source, "type": "TRANSFORMED"}]}),
        (flow_urn(DAG_ID), "dataFlowInfo", {
            "name": DAG_ID, "env": ENV,
            "customProperties": {"orchestrator": "airflow", "airflow_run_id": run_id, "source_git_sha": git_sha},
        }),
    ]
    for task_id, (reads_corpus, writes_index, reads_index) in TASK_IO.items():
        records.append((job_urn(DAG_ID, task_id), "dataJobInfo", {
            "name": task_id, "type": "BATCH", "flowUrn": flow_urn(DAG_ID),
            "customProperties": {"airflow_run_id": run_id, "source_git_sha": git_sha},
        }))
        records.append((job_urn(DAG_ID, task_id), "dataJobInputOutput", {
            "inputDatasets": sorted([source] * reads_corpus + [target] * reads_index),
            "outputDatasets": [target] * writes_index,
        }))
    return records


def assertion_records(checks: Sequence[QualityCheck], *, dataset: str, revision_id: str,
                      run_id: str, timestamp_millis: int) -> list[tuple[str, str, dict[str, Any]]]:
    records: list[tuple[str, str, dict[str, Any]]] = []
    for check in checks:
        urn = assertion_urn(check.assertion_id, revision_id)
        records.append((urn, "assertionInfo", {
            "description": check.description, "entity": dataset, "type": ASSERTION_TYPE,
            "logic": check.assertion_id,
        }))
        records.append((urn, "assertionRunEvent", {
            "timestampMillis": timestamp_millis, "runId": run_id, "asserteeUrn": dataset,
            "result": "SUCCESS" if check.passed else "FAILURE",
            "observed": json.dumps(dict(check.observed), sort_keys=True, default=str),
        }))
    return records


# Timeseries aspects are indexed asynchronously (Kafka → search index), so the
# latest value may lag the write; versioned aspects are read back immediately.
TIMESERIES_ASPECTS = frozenset({"assertionRunEvent"})


def publish_with_readback(records: Sequence[tuple[str, str, dict[str, Any]]], adapter: Adapter, *,
                          timeseries_attempts: int = 30, delay_seconds: float = 1.0) -> list[dict[str, str]]:
    verified = []
    for urn, aspect, payload in records:
        adapter.put(urn, aspect, payload)
        attempts = timeseries_attempts if aspect in TIMESERIES_ASPECTS else 1
        for attempt in range(1, attempts + 1):
            observed = adapter.get(urn, aspect)
            if observed == payload:
                break
            if attempt < attempts:
                time.sleep(delay_seconds)
        else:
            raise RuntimeError(f"DataHub readback mismatch urn={urn} aspect={aspect}")
        verified.append({"urn": urn, "aspect": aspect, "readback": "MATCH", "attempts": str(attempt)})
    return verified


# What the DataHub UI shows comes from the search and graph indices, which the
# MAE consumer fills asynchronously from the aspects written above. A GMS
# readback proves the write; these queries prove the UI can find and draw it.
_SEARCH = """query rag($type: EntityType!, $query: String!) {
  search(input: {type: $type, query: $query, start: 0, count: 50}) { searchResults { entity { urn } } }
}"""
_UPSTREAM = """query rag($urn: String!) {
  searchAcrossLineage(input: {urn: $urn, direction: UPSTREAM, query: "*", start: 0, count: 100}) {
    searchResults { entity { urn } }
  }
}"""


def visibility_checks(*, dataset: str, corpus_dataset: str) -> list[tuple[str, str, dict[str, str], str]]:
    """(check id, GraphQL query, variables, URN that must appear in the result)."""
    flow = flow_urn(DAG_ID)
    build_job = job_urn(DAG_ID, "build_candidate_index")
    return [
        ("index_dataset_searchable", _SEARCH, {"type": "DATASET", "query": "fraud_policy_chunks"}, dataset),
        ("corpus_dataset_searchable", _SEARCH, {"type": "DATASET", "query": "fraud-policy"}, corpus_dataset),
        ("dataflow_searchable", _SEARCH, {"type": "DATA_FLOW", "query": DAG_ID}, flow),
        ("lineage_corpus_upstream_of_index", _UPSTREAM, {"urn": dataset}, corpus_dataset),
        ("lineage_build_job_upstream_of_index", _UPSTREAM, {"urn": dataset}, build_job),
    ]


def verify_index_visibility(run_query, *, dataset: str, corpus_dataset: str, attempts: int = 30,
                            delay_seconds: float = 3.0) -> dict[str, Any]:
    """Poll the search/lineage index until every expected URN is found, or give up.

    ``run_query(query, variables)`` returns the GraphQL ``data`` object.
    """
    pending = {check: (query, variables, expected)
               for check, query, variables, expected in visibility_checks(
                   dataset=dataset, corpus_dataset=corpus_dataset)}
    found: dict[str, int] = {}
    for attempt in range(1, attempts + 1):
        for check, (query, variables, expected) in list(pending.items()):
            data = run_query(query, variables) or {}
            results = next(iter(data.values()), None) or {}
            urns = {item["entity"]["urn"] for item in results.get("searchResults", [])}
            if expected in urns:
                found[check] = attempt
                del pending[check]
        if not pending or attempt == attempts:
            break
        time.sleep(delay_seconds)
    return {"status": "VISIBLE" if not pending else "NOT_VISIBLE",
            "checks": {check: ("FOUND" if check in found else "MISSING") for check, *_ in
                       visibility_checks(dataset=dataset, corpus_dataset=corpus_dataset)},
            "attempts": attempt}


class RagDataHubAdapter:
    """The existing lineage adapter plus custom assertion aspects."""

    def __init__(self, url: str, token: str | None = None) -> None:
        from data_platform.metadata.datahub.lineage.verified_cloud_publisher import DataHubAdapter

        self._lineage = DataHubAdapter(url, token)

    def put(self, urn: str, aspect: str, payload: dict[str, Any]) -> None:
        if aspect not in ("assertionInfo", "assertionRunEvent"):
            self._lineage.put(urn, aspect, payload)
            return
        from datahub.emitter.mcp import MetadataChangeProposalWrapper
        from datahub.metadata.schema_classes import (
            AssertionInfoClass, AssertionResultClass, AssertionRunEventClass, AssertionRunStatusClass,
            AssertionTypeClass, CustomAssertionInfoClass,
        )

        if aspect == "assertionInfo":
            value: Any = AssertionInfoClass(
                type=AssertionTypeClass.CUSTOM, description=payload["description"],
                customAssertion=CustomAssertionInfoClass(
                    type=payload["type"], entity=payload["entity"], logic=payload["logic"]),
            )
        else:
            value = AssertionRunEventClass(
                timestampMillis=payload["timestampMillis"], runId=payload["runId"], assertionUrn=urn,
                asserteeUrn=payload["asserteeUrn"], status=AssertionRunStatusClass.COMPLETE,
                result=AssertionResultClass(type=payload["result"], nativeResults={"observed": payload["observed"]}),
            )
        self._lineage.emitter.emit_mcp(MetadataChangeProposalWrapper(entityUrn=urn, aspect=value))

    def graphql(self, query: str, variables: dict[str, Any]) -> dict[str, Any]:
        return self._lineage.graph.execute_graphql(query, variables=variables)

    def get(self, urn: str, aspect: str) -> dict[str, Any] | None:
        if aspect not in ("assertionInfo", "assertionRunEvent"):
            return self._lineage.get(urn, aspect)
        from datahub.metadata.schema_classes import AssertionInfoClass, AssertionRunEventClass

        graph = self._lineage.graph
        if aspect == "assertionInfo":
            info = graph.get_aspect(entity_urn=urn, aspect_type=AssertionInfoClass)
            if info is None or info.customAssertion is None:
                return None
            return {"description": info.description, "entity": info.customAssertion.entity,
                    "type": info.customAssertion.type, "logic": info.customAssertion.logic}
        event = graph.get_latest_timeseries_value(entity_urn=urn, aspect_type=AssertionRunEventClass,
                                                  filter_criteria_map={})
        if event is None or event.result is None:
            return None
        return {"timestampMillis": event.timestampMillis, "runId": event.runId, "asserteeUrn": event.asserteeUrn,
                "result": str(event.result.type), "observed": (event.result.nativeResults or {}).get("observed")}
