"""Query-time retrieval for the MCP tools: pgvector search over the ACTIVE index revision.

Per request the retriever reads the active revision row once, then searches
only that revision's feature view (``feast_store.search``). The trusted chunk
set of a revision is read back from its online table the first time the
revision is seen and cached by revision id; every hit must belong to it, so
a citation can be neither invented nor relabelled, and a request never mixes
two revisions. Activation or rollback is picked up on the next request.
"""

from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence

from ai_platform.llm_agent.rag import feast_store, revisions
from ai_platform.llm_agent.rag.contracts import Citation
from ai_platform.llm_agent.rag.pipeline import TrustedChunkIndex
from ai_platform.llm_agent.tools.runtime import ToolContractError, ToolUnavailableError

QUOTE_WORDS = 40


@dataclass(frozen=True)
class ActiveIndex:
    revision: revisions.Revision
    index: TrustedChunkIndex


def citation_for(index: TrustedChunkIndex, row: Mapping[str, Any], score: float) -> Citation:
    """A served row as a citation, after checking it is exactly a trusted chunk of the revision."""
    chunk = index.chunks.get(str(row.get("chunk_id")))
    manifest = index.manifest
    if chunk is None:
        raise ToolContractError("rag_index_contract_error", "Vector search returned a chunk outside the revision")
    expected = {"document_id": chunk.document_id, "chunk_text": chunk.text, "source_uri": chunk.source_uri,
                "source_checksum": chunk.source_checksum, "corpus_revision": manifest.corpus_revision,
                "embedding_model_revision": manifest.embedding_model_revision,
                "feature_index_revision": manifest.feature_index_revision}
    if any(row.get(name) != value for name, value in expected.items()):
        raise ToolContractError("rag_index_provenance_mismatch", "Served chunk differs from its index revision")
    if not math.isfinite(score) or not -1.0 <= score <= 1.0:
        raise ToolContractError("rag_index_contract_error", "Vector search returned an invalid score")
    return Citation(document_id=chunk.document_id, chunk_id=chunk.chunk_id, source_uri=chunk.source_uri,
                    source_checksum=chunk.source_checksum, corpus_revision=manifest.corpus_revision,
                    embedding_model_revision=manifest.embedding_model_revision,
                    feature_index_revision=manifest.feature_index_revision,
                    quote=" ".join(chunk.text.split()[:QUOTE_WORDS]), score=score)


RAG_EMBEDDING_MODEL = {
    # The model every corpus revision is embedded with (manifest pin); the retriever
    # refuses an active revision embedded with anything else.
    "embedding_model_id": "sentence-transformers/all-MiniLM-L6-v2",
    "embedding_model_revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
    "embedding_dimensions": 384,
}


class ActiveRevisionRetriever:
    backend_id = "feast-postgres-pgvector"

    def __init__(self, *, corpus_id: str, connect: Callable[[], Any], store: Any, embedder: Any,
                 timeout_seconds: float = 15.0) -> None:
        self._corpus_id = corpus_id
        self._connect = connect
        self._store = store
        self._embedder = embedder
        self._timeout = timeout_seconds
        self._cache: dict[str, TrustedChunkIndex] = {}

    def _load(self) -> ActiveIndex:
        with self._connect() as conn:
            revision = revisions.active(conn, self._corpus_id)
        if revision is None:
            raise ToolUnavailableError("rag_no_active_revision", "No RAG index revision is active")
        index = self._cache.get(revision.revision_id)
        if index is None:
            rows = feast_store.fetch_chunks(self._store, revision.feature_view, list(revision.chunk_ids))
            try:
                index = TrustedChunkIndex.from_revision(revision.manifest, revision.chunk_ids, rows)
            except ValueError as exc:
                raise ToolContractError("rag_index_contract_error", "Active index revision is inconsistent") from exc
            self._cache = {revision.revision_id: index}   # one revision at a time
        return ActiveIndex(revision, index)

    def _search(self, revision: revisions.Revision, vector: Sequence[float], top_k: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return feast_store.search(self._store, conn, revision.feature_view, revision.chunk_ids, vector,
                                      top_k=top_k)

    async def _call(self, function: Callable[..., Any], *args: Any) -> Any:
        try:
            return await asyncio.wait_for(asyncio.to_thread(function, *args), self._timeout)
        except (ToolContractError, ToolUnavailableError):
            raise
        except asyncio.TimeoutError as exc:
            raise ToolUnavailableError("rag_index_timeout", "The RAG index timed out") from exc
        except Exception as exc:
            raise ToolUnavailableError("rag_index_unavailable", "The RAG index is unavailable") from exc

    async def active(self) -> ActiveIndex:
        return await self._call(self._load)

    async def ready(self) -> None:
        await self.active()

    async def search(self, query: str, *, top_k: int, min_score: float) -> tuple[TrustedChunkIndex, tuple[Citation, ...]]:
        current = await self.active()
        manifest = current.index.manifest
        if self._embedder.model_revision != manifest.embedding_model_revision:
            raise ToolContractError("embedding_contract_error", "Active revision uses another embedding model")
        vector = tuple(float(value) for value in await self._embedder.embed(query))
        if len(vector) != manifest.embedding_dimensions or not all(map(math.isfinite, vector)):
            raise ToolContractError("embedding_contract_error", "Query embedding has the wrong shape")
        hits = await self._call(self._search, current.revision, vector, top_k)
        cited = tuple(citation_for(current.index, hit, hit["score"]) for hit in hits if hit["score"] >= min_score)
        return current.index, cited[:top_k]

    async def lookup(self, chunk_id: str) -> tuple[TrustedChunkIndex, Mapping[str, Any] | None]:
        current = await self.active()
        if chunk_id not in current.index.chunks:
            return current.index, None
        rows = await self._call(feast_store.fetch_chunks, self._store, current.revision.feature_view, [chunk_id])
        return current.index, rows[0]


def query_embedder(manifest_like: Any, *, cache_dir: str | None) -> Any:
    """The pinned local ONNX model of the corpus (same model as the documents)."""
    from pathlib import Path

    from ai_platform.llm_agent.rag.embedding import LocalQueryEmbedder, OnnxSentenceEmbedder

    return LocalQueryEmbedder(OnnxSentenceEmbedder(
        manifest_like["embedding_model_id"], manifest_like["embedding_model_revision"],
        int(manifest_like["embedding_dimensions"]), cache_dir=Path(cache_dir) if cache_dir else None))
