"""Candidate / active revision lifecycle of the RAG index, in PostgreSQL.

Each published corpus gets its own index revision and its own Feast feature
view (``feast_store``), so candidate rows never mix with active rows. Which
revision the MCP server reads is one row in ``rag_active_revision``; activation
and rollback change that row inside a single transaction, without rebuilding
embeddings or restarting anything.

    CANDIDATE --validate PASS--> VALIDATED --activate--> (pointer)
              --validate FAIL--> REJECTED   (never activatable)

The tables live in the same database as the Feast online store.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping

SCHEMA = """
CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE IF NOT EXISTS rag_index_revision (
    revision_id          text PRIMARY KEY,
    corpus_id            text NOT NULL,
    corpus_revision      text NOT NULL,
    feature_view         text NOT NULL UNIQUE,
    publication_identity text NOT NULL,
    manifest             jsonb NOT NULL,
    chunk_ids            jsonb NOT NULL,
    status               text NOT NULL CHECK (status IN ('CANDIDATE', 'VALIDATED', 'REJECTED')),
    validation           jsonb,
    created_at           timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS rag_active_revision (
    corpus_id            text PRIMARY KEY,
    revision_id          text NOT NULL REFERENCES rag_index_revision (revision_id),
    previous_revision_id text REFERENCES rag_index_revision (revision_id),
    activated_at         timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS rag_activation_log (
    id            bigserial PRIMARY KEY,
    corpus_id     text NOT NULL,
    action        text NOT NULL CHECK (action IN ('ACTIVATE', 'ROLLBACK')),
    from_revision text,
    to_revision   text NOT NULL,
    at            timestamptz NOT NULL DEFAULT now()
);
"""

_COLUMNS = ("revision_id", "corpus_id", "corpus_revision", "feature_view", "publication_identity",
            "manifest", "chunk_ids", "status", "validation", "created_at")


class RevisionError(RuntimeError):
    """A lifecycle transition that is not allowed."""


@dataclass(frozen=True)
class Revision:
    revision_id: str
    corpus_id: str
    corpus_revision: str
    feature_view: str
    publication_identity: str
    manifest: Mapping[str, Any]
    chunk_ids: tuple[str, ...]
    status: str
    validation: Mapping[str, Any] | None = None
    created_at: Any = None

    def summary(self) -> dict[str, Any]:
        return {"revision_id": self.revision_id, "corpus_revision": self.corpus_revision,
                "feature_view": self.feature_view, "status": self.status, "chunk_count": len(self.chunk_ids)}


def revision_names(corpus_revision: str, publication_identity: str) -> tuple[str, str]:
    """Deterministic ``(revision_id, feature_view)``: the same corpus always maps to the same revision."""
    short = publication_identity[:12]
    return f"{corpus_revision}-{short}", f"fraud_policy_chunks_{short}"


def connect(dsn: str) -> Any:
    import psycopg

    return psycopg.connect(dsn, connect_timeout=10)


def ensure_schema(conn: Any) -> None:
    with conn.transaction():
        conn.execute(SCHEMA)


def _row(values: tuple[Any, ...] | None) -> Revision | None:
    if values is None:
        return None
    row = dict(zip(_COLUMNS, values))
    row["chunk_ids"] = tuple(row["chunk_ids"])
    return Revision(**row)


def get(conn: Any, revision_id: str) -> Revision | None:
    return _row(conn.execute(f"SELECT {', '.join(_COLUMNS)} FROM rag_index_revision WHERE revision_id = %s",
                             (revision_id,)).fetchone())


def register_candidate(conn: Any, *, revision_id: str, corpus_id: str, corpus_revision: str, feature_view: str,
                       publication_identity: str, manifest: Mapping[str, Any], chunk_ids: list[str]) -> tuple[Revision, bool]:
    """Insert a CANDIDATE; an identical revision that already exists is returned unchanged (idempotent)."""
    with conn.transaction():
        existing = get(conn, revision_id)
        if existing is not None:
            if existing.publication_identity != publication_identity:
                raise RevisionError(f"{revision_id} already exists with a different publication")
            return existing, False
        conn.execute(
            "INSERT INTO rag_index_revision (revision_id, corpus_id, corpus_revision, feature_view,"
            " publication_identity, manifest, chunk_ids, status) VALUES (%s, %s, %s, %s, %s, %s, %s, 'CANDIDATE')",
            (revision_id, corpus_id, corpus_revision, feature_view, publication_identity,
             json.dumps(manifest), json.dumps(sorted(chunk_ids))))
    return get(conn, revision_id), True  # type: ignore[return-value]


def record_validation(conn: Any, revision_id: str, *, passed: bool, report: Mapping[str, Any]) -> Revision:
    """CANDIDATE -> VALIDATED or REJECTED. A decided revision keeps its first verdict."""
    with conn.transaction():
        current = get(conn, revision_id)
        if current is None:
            raise RevisionError(f"unknown revision {revision_id}")
        if current.status == "CANDIDATE":
            conn.execute("UPDATE rag_index_revision SET status = %s, validation = %s WHERE revision_id = %s",
                         ("VALIDATED" if passed else "REJECTED", json.dumps(report, default=str), revision_id))
        elif (current.status == "VALIDATED") != passed:
            raise RevisionError(f"{revision_id} is already {current.status}")
    return get(conn, revision_id)  # type: ignore[return-value]


def active(conn: Any, corpus_id: str) -> Revision | None:
    return _row(conn.execute(
        f"SELECT {', '.join('r.' + c for c in _COLUMNS)} FROM rag_active_revision a"
        " JOIN rag_index_revision r ON r.revision_id = a.revision_id WHERE a.corpus_id = %s",
        (corpus_id,)).fetchone())


def _switch(conn: Any, corpus_id: str, target_id: str, action: str) -> dict[str, Any]:
    with conn.transaction():
        # Row lock: two concurrent activations serialize here.
        current = conn.execute("SELECT revision_id FROM rag_active_revision WHERE corpus_id = %s FOR UPDATE",
                               (corpus_id,)).fetchone()
        current_id = current[0] if current else None
        target = get(conn, target_id)
        if target is None or target.corpus_id != corpus_id:
            raise RevisionError(f"{target_id} is not a revision of {corpus_id}")
        if target.status != "VALIDATED":
            raise RevisionError(f"{target_id} is {target.status}; only VALIDATED revisions can be served")
        if current_id == target_id:
            return {"action": action, "status": "ALREADY_ACTIVE", "active": target_id}
        conn.execute(
            "INSERT INTO rag_active_revision (corpus_id, revision_id, previous_revision_id, activated_at)"
            " VALUES (%s, %s, %s, now()) ON CONFLICT (corpus_id) DO UPDATE SET revision_id = EXCLUDED.revision_id,"
            " previous_revision_id = EXCLUDED.previous_revision_id, activated_at = now()",
            (corpus_id, target_id, current_id))
        conn.execute("INSERT INTO rag_activation_log (corpus_id, action, from_revision, to_revision)"
                     " VALUES (%s, %s, %s, %s)", (corpus_id, action, current_id, target_id))
    return {"action": action, "status": "SWITCHED", "from": current_id, "active": target_id}


def activate(conn: Any, corpus_id: str, revision_id: str) -> dict[str, Any]:
    return _switch(conn, corpus_id, revision_id, "ACTIVATE")


def rollback(conn: Any, corpus_id: str, revision_id: str | None = None) -> dict[str, Any]:
    """Serve ``revision_id``, or the previously active revision, again. Nothing is rebuilt."""
    if revision_id is None:
        row = conn.execute("SELECT previous_revision_id FROM rag_active_revision WHERE corpus_id = %s",
                           (corpus_id,)).fetchone()
        if row is None or row[0] is None:
            raise RevisionError(f"{corpus_id} has no previous revision to roll back to")
        revision_id = row[0]
    return _switch(conn, corpus_id, revision_id, "ROLLBACK")


def history(conn: Any, corpus_id: str) -> dict[str, Any]:
    revisions = conn.execute(
        f"SELECT {', '.join(_COLUMNS)} FROM rag_index_revision WHERE corpus_id = %s ORDER BY created_at",
        (corpus_id,)).fetchall()
    log = conn.execute("SELECT action, from_revision, to_revision, at FROM rag_activation_log"
                       " WHERE corpus_id = %s ORDER BY id", (corpus_id,)).fetchall()
    current = active(conn, corpus_id)
    return {"corpus_id": corpus_id, "active": current.revision_id if current else None,
            "revisions": [_row(item).summary() for item in revisions],  # type: ignore[union-attr]
            "activation_log": [{"action": a, "from": f, "to": t, "at": str(at)} for a, f, t, at in log]}
