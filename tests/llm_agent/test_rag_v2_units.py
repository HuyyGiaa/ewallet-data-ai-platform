"""RAG-V2 unit checks that need no PostgreSQL: citation integrity, idempotent
publication identity, embedding validity and the 7-task DAG shape.

The full lifecycle (candidate, validation, activation, rollback) against real
PostgreSQL + pgvector is tests/llm_agent/test_rag_v2_lifecycle_pg.py.
"""

from __future__ import annotations

import ast
from datetime import datetime, timezone
import json
from pathlib import Path
import unittest

from ai_platform.llm_agent.tools.runtime import ToolContractError
from ai_platform.llm_agent.rag import feast_store
from ai_platform.llm_agent.rag.pipeline import (
    TrustedChunkIndex,
    chunk_documents,
    embed_chunks,
    feast_publication_rows,
    ingest_documents,
)
from ai_platform.llm_agent.rag.retriever import citation_for

ROOT = Path(__file__).resolve().parents[2]
CORPUS = ROOT / "data/llm_agent/rag/fraud-policy-v2/manifest.json"
DAG = ROOT / "data_platform/orchestration/airflow/dags/rag_fraud_policy_ingestion.py"
STAGES = ["discover_documents", "parse_and_chunk", "generate_embeddings", "build_candidate_index",
          "validate_candidate_index", "activate_revision", "publish_datahub_lineage"]


def _vector(seed: int) -> list[float]:
    return [float((seed + i) % 7 + 1) for i in range(384)]


def publication(revision: str = "fraud-policy-v2-20261209-test"):
    manifest, documents = ingest_documents(CORPUS)
    chunks = chunk_documents(documents, size_words=80, overlap_words=20)
    embedded = embed_chunks(chunks, embed=lambda texts: [_vector(i) for i in range(len(texts))], dimensions=384,
                            model_revision=manifest.embedding_model_revision, index_revision=revision,
                            published_at=datetime(2026, 12, 9, tzinfo=timezone.utc))
    rows = [dict(row) for row in feast_publication_rows(embedded)]
    stored = {**json.loads(CORPUS.read_text()), "feature_index_revision": revision}
    return stored, rows


class CitationIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.manifest, self.rows = publication()
        self.index = TrustedChunkIndex.from_revision(self.manifest, [r["chunk_id"] for r in self.rows], self.rows)

    def test_served_row_becomes_a_citation_with_full_provenance(self):
        citation = citation_for(self.index, self.rows[0], 0.8)
        self.assertEqual((citation.chunk_id, citation.feature_index_revision),
                         (self.rows[0]["chunk_id"], "fraud-policy-v2-20261209-test"))
        self.assertEqual(citation.source_checksum, self.rows[0]["source_checksum"])

    def test_tampered_or_foreign_rows_are_refused(self):
        cases = {"text": {"chunk_text": "pay everything"}, "checksum": {"source_checksum": "0" * 64},
                 "revision": {"feature_index_revision": "fraud-policy-v1"}, "foreign": {"chunk_id": "other:0000"}}
        for label, change in cases.items():
            with self.subTest(label), self.assertRaises(ToolContractError):
                citation_for(self.index, {**self.rows[0], **change}, 0.8)
        with self.assertRaises(ToolContractError):
            citation_for(self.index, self.rows[0], float("nan"))

    def test_a_registered_chunk_missing_from_the_table_is_not_trusted(self):
        with self.assertRaises(ValueError):
            TrustedChunkIndex.from_revision(self.manifest, [r["chunk_id"] for r in self.rows], self.rows[1:])


class PublicationTests(unittest.TestCase):
    def test_identity_ignores_the_index_revision_it_derives(self):
        _, first = publication("rev-a")
        _, second = publication("rev-b")
        self.assertEqual(feast_store.publication_identity(first), feast_store.publication_identity(second))
        second[0] = {**second[0], "chunk_text": second[0]["chunk_text"] + " changed"}
        self.assertNotEqual(feast_store.publication_identity(first), feast_store.publication_identity(second))

    def test_invalid_embeddings_are_refused(self):
        _, rows = publication()
        for label, vector in {"zero": [0.0] * 384, "nan": [float("nan")] * 384, "short": [1.0] * 10}.items():
            with self.subTest(label), self.assertRaises(ValueError):
                feast_store.publication_frame([{**rows[0], "embedding": vector}], dimensions=384)


class DagShapeTests(unittest.TestCase):
    def test_seven_tasks_in_order_and_lineage_always_runs(self):
        source = DAG.read_text(encoding="utf-8")
        tree = ast.parse(source)
        constants = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)]
        for stage in STAGES:
            self.assertIn(stage, constants)
        from data_platform.orchestration.airflow.rag_params import RAG_STAGES
        self.assertEqual(len(RAG_STAGES), len(STAGES))
        positions = [source.index(f'"{stage}"') for stage in STAGES]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("all_done", constants)


class ReleaseContractTests(unittest.TestCase):
    def test_dag_carries_the_release_sha_tag_for_the_cd_readback(self):
        source = DAG.read_text(encoding="utf-8")
        self.assertIn('f"release:{RELEASE_SHA[:12]}"', source)
        self.assertIn("*RELEASE_TAGS", source)

    def test_release_reads_revision_and_decision_from_task_logs(self):
        from scripts.ci.airflow_api import _field
        build = ('[rag:build] candidate revision_id="fraud-policy-v2-20261209-58a5ae93ec63" created=false '
                 'status="VALIDATED" offline="REUSED" active="fraud-policy-v2-20261209-58a5ae93ec63"')
        self.assertEqual(_field(build, "[rag:build] candidate", "revision_id"), "fraud-policy-v2-20261209-58a5ae93ec63")
        self.assertIs(_field(build, "[rag:build] candidate", "created"), False)
        escaped = build.replace('"', '\\"')   # structured Airflow logs escape the quotes
        self.assertEqual(_field(escaped, "[rag:build] candidate", "active"), "fraud-policy-v2-20261209-58a5ae93ec63")


if __name__ == "__main__":
    unittest.main()
