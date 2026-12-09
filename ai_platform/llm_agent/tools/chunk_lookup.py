"""chunk_lookup: one published fraud-policy chunk of the ACTIVE index revision, by chunk_id.

Rubric edai-2 row 16 (Web API reading chunks from the Online Feature Store by
ID). The id must belong to the active revision's trusted chunk set; the row
is read from that revision's Feast online table by key and must match the
chunk and the revision (``retriever.citation_for``), so the tool can neither
invent nor relabel a chunk. Like every tool it is callable only by subjects
granted ``chunk_lookup`` (default deny).
"""

from __future__ import annotations

from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, StringConstraints

from ai_platform.llm_agent.contracts import RequestContext
from ai_platform.llm_agent.rag.pipeline import to_agent_citation
from ai_platform.llm_agent.rag.retriever import citation_for
from ai_platform.llm_agent.tools.runtime import ToolOutcome, ToolRejectedError

CHUNK_ID_PATTERN = r"^[a-z0-9][a-z0-9-]{0,127}:[0-9]{4}$"


class ChunkLookupInput(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    chunk_id: Annotated[str, StringConstraints(strip_whitespace=True, pattern=CHUNK_ID_PATTERN)]


class ChunkLookupTool:
    name = "chunk_lookup"
    description = (
        "Return one published fraud-policy chunk of the active index revision by chunk_id, with its "
        "document, source checksum and corpus/embedding/index revisions."
    )
    input_model = ChunkLookupInput

    def __init__(self, retriever: Any) -> None:
        self._retriever = retriever

    async def run(self, arguments: ChunkLookupInput, context: RequestContext) -> ToolOutcome:
        index, row = await self._retriever.lookup(arguments.chunk_id)
        if row is None:
            raise ToolRejectedError("unknown_chunk", "No chunk of the active revision has this chunk_id")
        # An exact key match, not a similarity score.
        citation = to_agent_citation(citation_for(index, row, 1.0), index=index)
        chunk = index.chunks[arguments.chunk_id]
        return ToolOutcome(
            result={
                "chunk_id": chunk.chunk_id, "document_id": chunk.document_id, "ordinal": chunk.ordinal,
                "chunk_text": chunk.text, "source_uri": chunk.source_uri,
                "embedding_dimensions": len(row["embedding"] or ()),
                "retrieval_backend": "feast-postgres+key-lookup",
            },
            citations=(citation,),
            version_overrides={
                "corpus_revision": index.manifest.corpus_revision,
                "feature_revision": index.manifest.feature_index_revision,
            },
        )

    async def ready(self) -> None:
        await self._retriever.ready()
