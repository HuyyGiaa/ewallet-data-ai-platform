"""RAG-V2 runtime smoke: the active index revision answers through the MCP retriever path.

    python -m ops.llm_agent.rag_smoke [--expect-revision ID] [--query TEXT ...]

Reads ``EWALLET_RAG_PG_DSN`` (normally the read-only ``rag_mcp`` role) and builds the
same ``ActiveRevisionRetriever`` feature-rag-mcp builds. Checks, all fail-closed:

* an active revision exists for the corpus and is VALIDATED (``active_validated``);
* it is the expected revision when ``--expect-revision`` is given (``expected_revision``);
* every query returns at least one citation, and every citation passed the
  provenance check against the active revision (``retrieval``).

Prints one ``RAG_SMOKE_SUMMARY {json}`` line (no credential) and exits 0 only on PASS.
The CD verification Job (scripts/ci/rag_release.sh verify) runs it from the
rag-ingestion image; the operator can run it locally through a port-forward.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from typing import Any, Sequence

DEFAULT_QUERIES = ("account takeover after SIM swap", "payment anomaly velocity")


def run(dsn: str, corpus_id: str, queries: Sequence[str], expect: str | None, cache_dir: str | None) -> dict[str, Any]:
    from ai_platform.llm_agent.rag import feast_store, revisions
    from ai_platform.llm_agent.rag.retriever import RAG_EMBEDDING_MODEL, ActiveRevisionRetriever, query_embedder

    target = feast_store.PgTarget(dsn)
    with revisions.connect(dsn) as conn:
        active = revisions.active(conn, corpus_id)
    checks: dict[str, bool] = {"active_validated": bool(active and active.status == "VALIDATED")}
    summary: dict[str, Any] = {"corpus_id": corpus_id, "store": target.describe(),
                               "active_revision": active.revision_id if active else None}
    if expect:
        checks["expected_revision"] = bool(active and active.revision_id == expect)
    answers = []
    if active:
        retriever = ActiveRevisionRetriever(corpus_id=corpus_id, connect=lambda: revisions.connect(dsn),
                                            store=feast_store.feature_store(target),
                                            embedder=query_embedder(RAG_EMBEDDING_MODEL, cache_dir=cache_dir))
        for query in queries:
            _, citations = asyncio.run(retriever.search(query, top_k=3, min_score=0.0))
            answers.append({"query": query, "citations": [
                {"chunk_id": c.chunk_id, "document_id": c.document_id, "score": round(c.score, 4),
                 "feature_index_revision": c.feature_index_revision} for c in citations]})
    checks["retrieval"] = bool(answers) and all(
        a["citations"] and all(c["feature_index_revision"] == summary["active_revision"] for c in a["citations"])
        for a in answers)
    return {**summary, "checks": checks, "answers": answers,
            "verdict": "PASS" if all(checks.values()) else "FAIL"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--corpus-id", default=os.environ.get("EWALLET_RAG_CORPUS_ID", "ewallet-fraud-policy"))
    parser.add_argument("--expect-revision")
    parser.add_argument("--query", action="append")
    args = parser.parse_args(argv)
    dsn = os.environ.get("EWALLET_RAG_PG_DSN", "").strip()
    if not dsn:
        print("RAG_SMOKE_SUMMARY " + json.dumps({"verdict": "FAIL", "error": "EWALLET_RAG_PG_DSN is not set"}))
        return 1
    try:
        result = run(dsn, args.corpus_id, args.query or DEFAULT_QUERIES, args.expect_revision,
                     os.environ.get("EWALLET_RAG_MODEL_CACHE"))
    except Exception as exc:  # report the class only: messages may carry connection details
        result = {"verdict": "FAIL", "error": type(exc).__name__}
    print("RAG_SMOKE_SUMMARY " + json.dumps(result, sort_keys=True))
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
