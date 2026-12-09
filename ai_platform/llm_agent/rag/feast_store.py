"""Feast publication and vector retrieval of fraud-policy chunks on PostgreSQL + pgvector.

One Feast project (``ewallet_rag_v2``) keeps its SQL registry and its online
store in the same PostgreSQL database as the revision tables (``revisions``).
Every index revision is its own feature view, ``fraud_policy_chunks_<hash>``,
so Feast writes it to its own online table: a candidate is published and
validated without touching the active revision, and the MCP server queries
only the view of the active revision.

Offline source: one immutable parquet per revision (local path or ``gs://``),
the versioned artifact the view materializes from.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Sequence
from urllib.parse import quote, urlsplit

PROJECT = "ewallet_rag_v2"
ROW_KEYS = ("chunk_id", "document_id", "chunk_text", "source_uri", "source_checksum", "corpus_revision",
            "embedding_model_revision", "feature_index_revision")
FEATURES = ("document_id", "chunk_text", "source_uri", "source_checksum", "corpus_revision",
            "embedding_model_revision", "feature_index_revision")


@dataclass(frozen=True)
class PgTarget:
    """``postgresql://user:password@host:port/database``; never printed with its password."""

    dsn: str
    # In-cluster and port-forwarded traffic is plain TCP; managed Postgres would use require.
    sslmode: str = "disable"

    def parts(self) -> dict[str, Any]:
        url = urlsplit(self.dsn)
        if url.scheme not in ("postgresql", "postgres") or not url.hostname or not url.path.strip("/"):
            raise ValueError("EWALLET_RAG_PG_DSN must be postgresql://user:password@host:port/database")
        return {"host": url.hostname, "port": url.port or 5432, "database": url.path.strip("/"),
                "user": url.username or "", "password": url.password or ""}

    def describe(self) -> dict[str, Any]:
        parts = self.parts()
        return {"backend": "postgresql+pgvector", "host": parts["host"], "port": parts["port"],
                "database": parts["database"], "feast_project": PROJECT}


def repo_config(target: PgTarget) -> Any:
    from feast.repo_config import RepoConfig

    parts = target.parts()
    registry_url = (f"postgresql+psycopg://{quote(parts['user'])}:{quote(parts['password'])}"
                    f"@{parts['host']}:{parts['port']}/{parts['database']}")
    return RepoConfig(
        project=PROJECT, provider="local",
        registry={"registry_type": "sql", "path": registry_url, "cache_ttl_seconds": 30},
        offline_store={"type": "file"},
        online_store={"type": "postgres", **parts, "sslmode": target.sslmode, "vector_enabled": True,
                      "similarity": "cosine"},
        entity_key_serialization_version=3,
    )


def feature_store(target: PgTarget) -> Any:
    from feast import FeatureStore

    return FeatureStore(config=repo_config(target))


def feature_objects(view_name: str, source_path: str) -> tuple[Any, Any]:
    from feast import Entity, FeatureView, Field, FileSource, ValueType
    from feast.types import Array, Float32, String

    entity = Entity(name="rag_chunk", join_keys=["chunk_id"], value_type=ValueType.STRING,
                    description="Immutable fraud-policy chunk")
    source = FileSource(name=f"{view_name}_source", path=source_path, timestamp_field="event_timestamp",
                        created_timestamp_column="publication_timestamp")
    view = FeatureView(
        name=view_name, entities=[entity], ttl=timedelta(days=3650), online=True, source=source,
        schema=[*(Field(name=name, dtype=String) for name in FEATURES),
                Field(name="embedding", dtype=Array(Float32), vector_index=True, vector_search_metric="cosine")],
        tags={"domain": "fraud-policy-rag", "index_revision": view_name},
    )
    return entity, view


def publication_identity(rows: Sequence[Mapping[str, Any]]) -> str:
    """SHA-256 over chunk identity, text, provenance and model revision (not the floats).

    ``feature_index_revision`` is left out: it is derived from this identity.
    """
    keys = [key for key in ROW_KEYS if key != "feature_index_revision"]
    canonical = sorted(([str(row[key]) for key in keys] for row in rows), key=lambda item: item[0])
    return hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode()).hexdigest()


def publication_frame(rows: Sequence[Mapping[str, Any]], *, dimensions: int) -> Any:
    import numpy as np
    import pandas as pd

    if not rows:
        raise ValueError("nothing to publish")
    ids = [str(row["chunk_id"]) for row in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate chunk_id in publication rows")
    frame = pd.DataFrame([{key: str(row[key]) for key in ROW_KEYS} for row in rows])
    vectors = [np.asarray(row["embedding"], dtype=np.float32) for row in rows]
    if any(v.shape != (dimensions,) or not np.isfinite(v).all() or not v.any() for v in vectors):
        raise ValueError(f"every embedding must be a finite non-zero {dimensions}-d vector")
    frame["embedding"] = vectors
    frame["event_timestamp"] = pd.to_datetime([row["event_timestamp"] for row in rows], utc=True)
    frame["publication_timestamp"] = pd.to_datetime([row["publication_timestamp"] for row in rows], utc=True)
    return frame.sort_values("chunk_id", ignore_index=True)


def write_offline_source(frame: Any, path: str) -> str:
    """Write the immutable revision parquet once: ``WRITTEN``, or ``REUSED`` for identical rows."""
    import fsspec
    import pandas as pd

    filesystem, location = fsspec.core.url_to_fs(path)
    if filesystem.exists(location):
        existing = pd.read_parquet(path).sort_values("chunk_id", ignore_index=True)
        if publication_identity(existing.to_dict("records")) != publication_identity(frame.to_dict("records")):
            raise ValueError(f"{path} already holds a different publication")
        return "REUSED"
    filesystem.makedirs(location.rsplit("/", 1)[0], exist_ok=True)
    frame.to_parquet(path, index=False)
    return "WRITTEN"


def publish(store: Any, frame: Any, *, view_name: str, source_path: str) -> dict[str, Any]:
    """Register the revision view (other views untouched) and materialize it to pgvector."""
    entity, view = feature_objects(view_name, source_path)
    store.apply([entity, view])
    end = datetime.now(timezone.utc)
    if max(frame["event_timestamp"]).to_pydatetime() >= end:
        raise ValueError("a chunk event_timestamp is in the future; Feast would not materialize it")
    start = min(frame["event_timestamp"]).to_pydatetime() - timedelta(seconds=1)
    store.materialize(start_date=start, end_date=end, feature_views=[view_name])
    return {"feature_view": view_name, "materialize_start": start.isoformat(), "materialize_end": end.isoformat()}


def fetch_chunks(store: Any, view_name: str, chunk_ids: Sequence[str]) -> list[dict[str, Any]]:
    """Rows of ``chunk_ids`` from the revision's online table, in order (key lookup)."""
    response = store.get_online_features(
        features=[f"{view_name}:{name}" for name in (*FEATURES, "embedding")],
        entity_rows=[{"chunk_id": chunk_id} for chunk_id in chunk_ids],
    ).to_dict()
    return [{name: response[name][i] for name in ("chunk_id", *FEATURES, "embedding")}
            for i in range(len(chunk_ids))]


def _entity_keys(chunk_ids: Sequence[str]) -> dict[bytes, str]:
    """Feast's serialized online-table key of each chunk id."""
    from feast.infra.key_encoding_utils import serialize_entity_key
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey
    from feast.protos.feast.types.Value_pb2 import Value

    return {serialize_entity_key(EntityKey(join_keys=["chunk_id"], entity_values=[Value(string_val=chunk_id)]),
                                 entity_key_serialization_version=3): chunk_id for chunk_id in chunk_ids}


def search(store: Any, conn: Any, view_name: str, chunk_ids: Sequence[str], query_vector: Sequence[float], *,
           top_k: int) -> list[dict[str, Any]]:
    """Top-k cosine search over one revision's Feast online table; ``score`` = 1 - cosine distance.

    Feast 0.67 ``retrieve_online_documents_v2`` on postgres returns the entity
    keys and distances out of line with the feature values, so ranking is one
    pgvector query on the table Feast materialized, and the ranked rows are
    then read through Feast by key (``fetch_chunks``). Only keys of the
    revision's registered chunks are accepted.
    """
    from psycopg import sql

    keys = _entity_keys(chunk_ids)
    vector = "[" + ",".join(repr(float(value)) for value in query_vector) + "]"
    ranked = conn.execute(sql.SQL(
        "SELECT entity_key, vector_value <=> %s::vector AS distance FROM {} "
        "WHERE feature_name = 'embedding' AND vector_value IS NOT NULL ORDER BY distance, entity_key LIMIT %s"
    ).format(sql.Identifier(f"{PROJECT}_{view_name}")), (vector, top_k)).fetchall()
    if any(bytes(key) not in keys for key, _ in ranked):
        raise ValueError(f"{view_name} holds a row that is not a registered chunk of the revision")
    ids = [keys[bytes(key)] for key, _ in ranked]
    rows = fetch_chunks(store, view_name, ids) if ids else []
    return [{**row, "score": 1.0 - float(distance)} for row, (_, distance) in zip(rows, ranked)]
