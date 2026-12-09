"""The four checks a candidate revision must pass before it may be activated.

All of them read the candidate as published in PostgreSQL/pgvector (its own
Feast online table), not the local JSON artifacts:

1. completeness       every registered chunk is served; every manifest document has chunks
2. embedding_validity every served embedding has the manifest dimension, finite values, non-zero norm
3. retrieval_quality  each evaluation query retrieves a chunk of an expected document (recall@k)
4. citation_integrity every chunk and every hit is a trusted chunk of this revision (checksums, revisions)
"""

from __future__ import annotations

import math
from typing import Any, Callable, Mapping, Sequence

from ai_platform.llm_agent.rag import feast_store
from ai_platform.llm_agent.rag.pipeline import TrustedChunkIndex, to_agent_citations
from ai_platform.llm_agent.rag.retriever import citation_for


def _check(name: str, passed: bool, **observed: Any) -> dict[str, Any]:
    return {"check": name, "passed": bool(passed), "observed": observed}


def validate_candidate(store: Any, conn: Any, revision: Any, evaluation: Mapping[str, Any], *,
                       embed: Callable[[Sequence[str]], Sequence[Sequence[float]]],
                       min_recall: float = 1.0) -> dict[str, Any]:
    manifest = revision.manifest
    dimensions = int(manifest["embedding_dimensions"])
    rows = feast_store.fetch_chunks(store, revision.feature_view, list(revision.chunk_ids))
    served = [row for row in rows if row.get("chunk_text") is not None and row.get("embedding") is not None]
    documents = {str(item["document_id"]) for item in manifest["documents"]}
    chunked = {str(row["document_id"]) for row in served}
    checks = [_check("completeness", len(served) == len(revision.chunk_ids) > 0 and documents == chunked,
                     registered_chunks=len(revision.chunk_ids), served_chunks=len(served),
                     documents=len(documents), documents_with_chunks=len(chunked & documents))]

    invalid = 0
    for row in served:
        vector = [float(value) for value in row["embedding"]]
        if len(vector) != dimensions or not all(map(math.isfinite, vector)) or not any(vector):
            invalid += 1
    checks.append(_check("embedding_validity", invalid == 0 and len(served) > 0,
                         dimensions=dimensions, vectors=len(served), invalid_vectors=invalid))

    try:
        index = TrustedChunkIndex.from_revision(manifest, revision.chunk_ids, rows)
        index_error = None
    except ValueError as exc:
        index, index_error = None, str(exc)

    queries = list(evaluation["queries"])
    top_k = int(evaluation["top_k"])
    results, citation_errors = [], 0
    for query, vector in zip(queries, embed([str(q["text"]) for q in queries]), strict=True):
        hits = feast_store.search(store, conn, revision.feature_view, revision.chunk_ids, vector, top_k=top_k)
        expected = {str(value) for value in query["expected_document_ids"]}
        error = index_error
        if index is not None:
            try:
                to_agent_citations([citation_for(index, hit, hit["score"]) for hit in hits], index=index)
            except Exception as exc:   # ToolContractError or ValueError: an untrusted hit
                error = str(exc)
        citation_errors += error is not None
        results.append({
            "query_id": query["query_id"], "expected_document_ids": sorted(expected),
            "hit_expected": any(hit["document_id"] in expected for hit in hits), "citation_error": error,
            "hits": [{"rank": rank, "chunk_id": hit["chunk_id"], "document_id": hit["document_id"],
                      "score": round(hit["score"], 6)} for rank, hit in enumerate(hits, 1)],
        })
    recall = sum(result["hit_expected"] for result in results) / len(results) if results else 0.0
    checks.append(_check("retrieval_quality", bool(results) and recall >= min_recall,
                         queries=len(results), recall_at_k=recall, min_recall=min_recall, top_k=top_k,
                         empty_results=sum(not result["hits"] for result in results)))
    checks.append(_check("citation_integrity", index is not None and citation_errors == 0,
                         trusted_index=index_error or "OK", citation_errors=citation_errors))
    return {"revision_id": revision.revision_id, "feature_view": revision.feature_view,
            "passed": all(check["passed"] for check in checks), "checks": checks, "results": results}
