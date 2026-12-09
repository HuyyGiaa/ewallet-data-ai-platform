"""RAG-V2 lifecycle against a real PostgreSQL + pgvector (not mocked).

Runs every DAG stage of ``ops.llm_agent.rag_ingest`` for the four acceptance
scenarios, then queries the active revision through the MCP retriever:

  A  v1 -> build -> validate -> activate -> retrieve
  B  v2 (updated + new document) -> validate -> activate -> retrieve the new content
  C  invalid v3 -> validation FAIL -> v2 stays active
  D  rollback -> v1 active -> old content again
  +  rebuilding an unchanged corpus is a no-op (same revision, no duplicate rows)

Needs ``EWALLET_RAG_TEST_PG_DSN`` (a role that may CREATE DATABASE; the test
uses and drops its own database) and the embedding model in ``HF_HOME``.
Run in the locked runtime: ``uv run --locked --project infra/docker/rag-ingestion pytest <this file>``.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest import mock

DSN = os.environ.get("EWALLET_RAG_TEST_PG_DSN", "")
ROOT = Path(__file__).resolve().parents[2]
CORPUS = "data/llm_agent/rag/fraud-policy-{}"
SIM_SWAP = "How long must a large transfer be held after a SIM swap?"


@unittest.skipUnless(DSN, "EWALLET_RAG_TEST_PG_DSN is not set")
class RagV2LifecycleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg

        cls.database = f"rag_test_{uuid.uuid4().hex[:8]}"
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(f"CREATE DATABASE {cls.database}")
        cls.dsn = DSN.rsplit("/", 1)[0] + "/" + cls.database
        cls.tmp = tempfile.TemporaryDirectory()
        cls.env = mock.patch.dict(os.environ, {
            "EWALLET_RAG_PG_DSN": cls.dsn, "EWALLET_RAG_EVIDENCE_ROOT": f"{cls.tmp.name}/runs",
            "EWALLET_RAG_PUBLICATION_BASE": f"{cls.tmp.name}/publications", "EWALLET_RAG_ENV_FILE": ""})
        cls.env.start()

    @classmethod
    def tearDownClass(cls) -> None:
        import psycopg

        cls.env.stop()
        cls.tmp.cleanup()
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {cls.database} WITH (FORCE)")

    def run_dag(self, label: str, corpus: str) -> dict[str, int]:
        from ops.llm_agent import rag_ingest

        codes = {}
        for stage in ("discover", "chunk", "embed", "build", "validate", "activate", "datahub"):
            if stage == "activate" and codes["validate"] != 0:
                continue   # upstream_failed in Airflow
            argv = [stage, "--run-label", label, "--source-location", CORPUS.format(corpus)]
            codes[stage] = rag_ingest.main(argv + (["--datahub-mode", "plan_only"] if stage == "datahub" else []))
        return codes

    def state(self) -> dict:
        from ai_platform.llm_agent.rag import revisions

        with revisions.connect(self.dsn) as conn:
            return revisions.history(conn, "ewallet-fraud-policy")

    def search(self, query: str):
        from ai_platform.llm_agent.rag import feast_store, revisions
        from ai_platform.llm_agent.rag.retriever import ActiveRevisionRetriever, query_embedder
        from ai_platform.llm_agent.rag.retriever import RAG_EMBEDDING_MODEL

        retriever = ActiveRevisionRetriever(
            corpus_id="ewallet-fraud-policy", connect=lambda: revisions.connect(self.dsn),
            store=feast_store.feature_store(feast_store.PgTarget(self.dsn)),
            embedder=query_embedder(RAG_EMBEDDING_MODEL, cache_dir=None))
        index, hits = asyncio.run(retriever.search(query, top_k=2, min_score=0.0))
        return index, hits

    def test_lifecycle(self) -> None:
        # A: initial publication
        self.assertEqual(set(self.run_dag("a", "v1").values()), {0})
        v1 = self.state()["active"]
        self.assertTrue(v1.startswith("fraud-policy-v1-"))

        # idempotency: the same corpus maps to the same revision, nothing duplicated
        self.assertEqual(set(self.run_dag("a-again", "v1").values()), {0})
        state = self.state()
        self.assertEqual((state["active"], len(state["revisions"])), (v1, 1))

        # B: document update
        self.assertEqual(set(self.run_dag("b", "v2").values()), {0})
        v2 = self.state()["active"]
        self.assertTrue(v2.startswith("fraud-policy-v2-"))
        index, hits = self.search(SIM_SWAP)
        self.assertEqual(index.manifest.feature_index_revision, v2)
        self.assertIn("SIM swap", " ".join(index.chunks[hits[0].chunk_id].text.split()))
        self.assertEqual({hit.feature_index_revision for hit in hits}, {v2})

        # C: invalid candidate is rejected; the active revision is untouched
        codes = self.run_dag("c", "v3-invalid")
        self.assertEqual((codes["validate"], codes["datahub"]), (1, 1))
        self.assertNotIn("activate", codes)
        state = self.state()
        self.assertEqual(state["active"], v2)
        self.assertEqual([r["status"] for r in state["revisions"] if r["revision_id"].startswith("fraud-policy-v3")],
                         ["REJECTED"])

        # D: rollback to v1, without rebuilding anything
        from ops.llm_agent import rag_ingest

        self.assertEqual(rag_ingest.main(["rollback", "--to", v1]), 0)
        self.assertEqual(self.state()["active"], v1)
        index, hits = self.search(SIM_SWAP)
        self.assertEqual(index.manifest.feature_index_revision, v1)
        self.assertNotIn("SIM swap", " ".join(index.chunks[hit.chunk_id].text for hit in hits))
        self.assertEqual([entry["action"] for entry in self.state()["activation_log"]],
                         ["ACTIVATE", "ACTIVATE", "ROLLBACK"])


if __name__ == "__main__":
    unittest.main()
