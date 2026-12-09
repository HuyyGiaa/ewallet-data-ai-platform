"""Stage runner for the ``rag_fraud_policy_ingestion`` Airflow DAG (RAG-V2).

Each DAG task runs one subcommand in the uv-locked RAG runtime
(``infra/docker/rag-ingestion``) and exchanges JSON artifacts through one run
directory ``<evidence root>/rag_<run_id>/`` (``$EWALLET_RAG_EVIDENCE_ROOT``,
default ``~/ewallet-evidence/rag-v2/runs``, never inside the repository):

  discover → documents.json   stage the versioned corpus (repo path or gs://), verify checksums
  chunk    → chunks.json      deterministic chunk ids
  embed    → embeddings.json  pinned ONNX sentence embeddings (384-d)
  build    → candidate.json   revision parquet + Feast apply/materialize to pgvector, CANDIDATE row
  validate → validation.json  4 checks on the candidate in PostgreSQL; FAIL rejects it
  activate → activation.json  switch the active revision in one transaction
  datahub  → datahub.json     lineage + quality assertions (also for a rejected candidate)

Operator commands (no run directory): ``status`` and ``rollback [--to REVISION]``.
Artifacts are written atomically and only once. Credentials come from the
environment (``EWALLET_RAG_PG_DSN``, DataHub token) and are never logged.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path
from typing import Any, Mapping

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
RUN_PREFIX = "rag_"
DEFAULT_EVIDENCE_ROOT = Path.home() / "ewallet-evidence/rag-v2/runs"
EVIDENCE_ROOT_VAR = "EWALLET_RAG_EVIDENCE_ROOT"
LOCKFILE = REPOSITORY_ROOT / "infra/docker/rag-ingestion/uv.lock"
RUNTIME_PACKAGES = (
    "feast", "psycopg", "gcsfs", "onnxruntime", "tokenizers", "huggingface-hub",
    "acryl-datahub", "pandas", "pyarrow",
)
DEFAULT_PUBLICATION_BASE = str(Path.home() / ".cache/ewallet-rag-v2/publications")


ENV_FILE_VAR = "EWALLET_RAG_ENV_FILE"
DEFAULT_ENV_FILE = Path.home() / ".config/ewallet-rag/runtime.env"
ENV_FILE_KEYS = frozenset({
    "EWALLET_RAG_PG_DSN", "EWALLET_RAG_PUBLICATION_BASE", "EWALLET_RAG_MODEL_CACHE", "EWALLET_RAG_EMBED_THREADS",
    "DATAHUB_GMS_URL", "DATAHUB_GMS_TOKEN", "HF_HOME", "GOOGLE_APPLICATION_CREDENTIALS",
})


def load_env_file(environment: dict[str, str] = os.environ) -> list[str]:  # type: ignore[assignment]
    """Fill unset allowlisted keys from ``$EWALLET_RAG_ENV_FILE`` (KEY=VALUE lines).

    Lets an operator configure PostgreSQL/DataHub for the DAG without
    restarting the shared Airflow scheduler. The file must exist and be
    private (no group/other permissions); values are never logged.
    """
    location = environment.get(ENV_FILE_VAR, "").strip()
    if not location:
        return []
    path = Path(location).expanduser()
    if not path.exists() and path == DEFAULT_ENV_FILE:
        return []
    if not path.is_file():
        raise FileNotFoundError(f"{ENV_FILE_VAR} points to a missing file: {path}")
    if path.stat().st_mode & 0o077:
        raise PermissionError(f"{path} must not be readable by group or others (chmod 600)")
    loaded = []
    for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        key = key.strip()
        if not separator or key not in ENV_FILE_KEYS:
            raise ValueError(f"{path}:{number}: only KEY=VALUE lines for {sorted(ENV_FILE_KEYS)} are allowed")
        if value.strip() and not environment.get(key):
            environment[key] = value.strip()
            loaded.append(key)
    return sorted(loaded)


def log(stage: str, message: str, **fields: Any) -> None:
    """One greppable line per event in the Airflow task log."""
    extra = " ".join(f"{key}={json.dumps(value, default=str)}" for key, value in fields.items())
    print(f"[rag:{stage}] {message} {extra}".rstrip(), flush=True)


def derive_run_id(*, run_label: str = "", airflow_run_id: str = "") -> str:
    """The explicit label, else the Airflow run id reduced to ``[a-z0-9-]``."""
    if run_label:
        return run_label
    cleaned = "".join(c if c.isascii() and c.isalnum() else "-" for c in airflow_run_id.lower())
    cleaned = "-".join(part for part in cleaned.split("-") if part)[:80].strip("-")
    if len(cleaned) < 3:
        raise ValueError("a run label or an Airflow run id is required")
    return cleaned


def evidence_root(environment: Mapping[str, str] = os.environ) -> Path:
    """``$EWALLET_RAG_EVIDENCE_ROOT``, else ``~/ewallet-evidence/rag-v2/runs`` (outside the checkout)."""
    configured = environment.get(EVIDENCE_ROOT_VAR, "").strip()
    return Path(configured).expanduser() if configured else DEFAULT_EVIDENCE_ROOT


def run_dir(run_id: str, *, root: Path | None = None) -> Path:
    """``<root or evidence root>/rag_<run_id>``."""
    if not run_id or len(run_id) > 80 or not all(c.isalnum() or c in "_-" for c in run_id) or run_id[0] in "_-":
        raise ValueError(f"invalid run id: {run_id!r}")
    return (root or evidence_root()) / f"{RUN_PREFIX}{run_id}"


def write_once(path: Path, payload: Mapping[str, Any]) -> None:
    if path.exists():
        raise FileExistsError(f"{path.name} already exists for this run; use a new run id")
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".partial")
    partial.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    os.link(partial, path)  # fails if another attempt won the race
    partial.unlink()


def read(directory: Path, name: str) -> dict[str, Any]:
    path = directory / name
    if not path.is_file():
        raise FileNotFoundError(f"upstream artifact {name} is missing in {directory}")
    return json.loads(path.read_text(encoding="utf-8"))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _git_sha() -> str:
    # A CD image bakes its immutable source SHA and ships neither git nor .git.
    release = os.environ.get("EWALLET_RELEASE_SHA", "")
    if len(release) == 40 and all(c in "0123456789abcdef" for c in release):
        return release
    try:
        result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPOSITORY_ROOT, capture_output=True,
                                text=True, check=False)
    except FileNotFoundError:
        return "unavailable"
    return result.stdout.strip() if result.returncode == 0 else "unavailable"


def runtime_identity() -> dict[str, Any]:
    versions = {}
    for name in RUNTIME_PACKAGES:
        try:
            versions[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            versions[name] = None
    return {"python": platform.python_version(), "executable": sys.executable, "packages": versions,
            "uv_lock_sha256": _sha256(LOCKFILE) if LOCKFILE.is_file() else None, "git_sha": _git_sha()}


def stage_corpus(source_location: str, destination: Path) -> Path:
    """Copy manifest, evaluation set and listed documents to the run directory; return the staged manifest."""
    import fsspec

    # Only a repository corpus path or a gs:// prefix reaches fsspec: no URL chaining ("::") and no other
    # protocol, so fsspec's ReferenceFileSystem (CVE-2026-104851) can never be selected from this input.
    if "::" in source_location or ("://" in source_location and not source_location.startswith("gs://")):
        raise ValueError("source_location must be a repository corpus path or a gs:// prefix")
    destination.mkdir(parents=True, exist_ok=True)
    base = source_location.rstrip("/")
    if not base.startswith("gs://"):
        base = str((REPOSITORY_ROOT / base).resolve())
    with fsspec.open(f"{base}/manifest.json", "rb") as stream:
        manifest_bytes = stream.read()
    (destination / "manifest.json").write_bytes(manifest_bytes)
    # The corpus ships its retrieval evaluation set; validation needs it.
    with fsspec.open(f"{base}/evaluation.json", "rb") as stream:
        (destination / "evaluation.json").write_bytes(stream.read())
    for entry in json.loads(manifest_bytes)["documents"]:
        relative = Path(str(entry["path"]))
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError(f"unsafe document path: {relative}")
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with fsspec.open(f"{base}/{relative.as_posix()}", "rb") as stream:
            target.write_bytes(stream.read())
    return destination / "manifest.json"


def discover(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    from ai_platform.llm_agent.rag.pipeline import ingest_documents

    staged = stage_corpus(args.source_location, directory / "source")
    manifest, documents = ingest_documents(staged)  # raises on missing file or checksum mismatch
    log("discover", "verified corpus", corpus_revision=manifest.corpus_revision, documents=len(documents))
    return {
        "stage": "discover", "source_location": args.source_location,
        "manifest_sha256": _sha256(staged), "corpus_id": manifest.corpus_id,
        "corpus_revision": manifest.corpus_revision, "document_count": len(documents), "checksum_mismatches": 0,
        "documents": [{"document_id": doc.document_id, "source_uri": doc.source_uri, "sha256": doc.source_checksum,
                       "event_timestamp": doc.event_timestamp.isoformat(), "bytes": len(doc.text.encode()),
                       "words": len(doc.text.split())} for doc in documents],
        "runtime": runtime_identity(),
    }


def _chunks(directory: Path) -> tuple[Any, tuple[Any, ...]]:
    from ai_platform.llm_agent.rag.pipeline import chunk_documents, ingest_documents

    manifest, documents = ingest_documents(directory / "source/manifest.json")
    return manifest, chunk_documents(documents, size_words=manifest.chunk_size_words,
                                     overlap_words=manifest.chunk_overlap_words)


def chunk(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    read(directory, "documents.json")
    manifest, chunks = _chunks(directory)
    _, again = _chunks(directory)
    deterministic = [(c.chunk_id, c.text) for c in chunks] == [(c.chunk_id, c.text) for c in again]
    if not chunks or not deterministic:
        raise ValueError("chunking produced no chunks or is not deterministic")
    for document_id in sorted({c.document_id for c in chunks}):
        log("chunk", "document chunked", document_id=document_id,
            chunks=sum(c.document_id == document_id for c in chunks))
    return {
        "stage": "chunk", "corpus_revision": manifest.corpus_revision, "deterministic": deterministic,
        "release_sha": _git_sha(),
        "chunk_size_words": manifest.chunk_size_words, "chunk_overlap_words": manifest.chunk_overlap_words,
        "chunk_count": len(chunks),
        "chunks": [{"chunk_id": c.chunk_id, "document_id": c.document_id, "ordinal": c.ordinal,
                    "source_uri": c.source_uri, "source_checksum": c.source_checksum,
                    "corpus_revision": c.corpus_revision, "event_timestamp": c.event_timestamp.isoformat(),
                    "words": len(c.text.split()), "text": c.text} for c in chunks],
    }


def _embedder(manifest: Any) -> Any:
    from ai_platform.llm_agent.rag.embedding import OnnxSentenceEmbedder

    cache = os.environ.get("EWALLET_RAG_MODEL_CACHE")
    return OnnxSentenceEmbedder(manifest.embedding_model_id, manifest.embedding_model_revision,
                                manifest.embedding_dimensions, cache_dir=Path(cache) if cache else None,
                                threads=int(os.environ.get("EWALLET_RAG_EMBED_THREADS", "2")))


def embed(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    chunked = read(directory, "chunks.json")
    manifest, chunks = _chunks(directory)
    if [c.chunk_id for c in chunks] != [row["chunk_id"] for row in chunked["chunks"]]:
        raise ValueError("chunks.json differs from the staged corpus")
    embedder = _embedder(manifest)
    started = time.monotonic()
    vectors = embedder([c.text for c in chunks])
    norms = [math.sqrt(sum(v * v for v in vector)) for vector in vectors]
    invalid = sum(len(vector) != manifest.embedding_dimensions or not all(map(math.isfinite, vector))
                  or abs(norm - 1.0) > 1e-3 for vector, norm in zip(vectors, norms))
    if invalid:
        raise ValueError(f"{invalid} embeddings are invalid")
    log("embed", "embedded chunks", model=manifest.embedding_model_id, revision=manifest.embedding_model_revision,
        dimensions=manifest.embedding_dimensions, vectors=len(vectors), seconds=round(time.monotonic() - started, 3))
    return {
        "stage": "embed", "model_id": manifest.embedding_model_id, "model_revision": manifest.embedding_model_revision,
        "release_sha": _git_sha(),
        "model_file_sha256": embedder.model_sha256, "dimensions": manifest.embedding_dimensions,
        "normalization": "l2", "vector_count": len(vectors), "invalid_vectors": invalid,
        "min_norm": min(norms), "max_norm": max(norms),
        "vectors": {c.chunk_id: vector for c, vector in zip(chunks, vectors)},
    }




def _embedded_rows(directory: Path) -> tuple[Any, list[dict[str, Any]]]:
    from ai_platform.llm_agent.rag.pipeline import embed_chunks, feast_publication_rows

    artifact = read(directory, "embeddings.json")
    manifest, chunks = _chunks(directory)
    vectors = artifact["vectors"]
    if set(vectors) != {c.chunk_id for c in chunks}:
        raise ValueError("embeddings.json does not cover the canonical chunk set")
    embedded = embed_chunks(chunks, embed=lambda _: [vectors[c.chunk_id] for c in chunks],
                            dimensions=manifest.embedding_dimensions,
                            model_revision=manifest.embedding_model_revision,
                            index_revision=manifest.feature_index_revision,
                            published_at=datetime.fromisoformat(artifact["completed_at"]))
    return manifest, [dict(row) for row in feast_publication_rows(embedded)]


def _pg() -> tuple[Any, Any]:
    from ai_platform.llm_agent.rag import feast_store

    dsn = os.environ.get("EWALLET_RAG_PG_DSN", "").strip()
    if not dsn:
        raise ValueError("EWALLET_RAG_PG_DSN is not configured")
    return feast_store.PgTarget(dsn), dsn


def _publication_base() -> str:
    base = os.environ.get("EWALLET_RAG_PUBLICATION_BASE", DEFAULT_PUBLICATION_BASE).rstrip("/")
    return base if base.startswith("gs://") else str(Path(base).expanduser().resolve())


def build(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    """Publish the corpus as a new CANDIDATE revision; an unchanged corpus maps to its existing revision."""
    from ai_platform.llm_agent.rag import feast_store, revisions

    documents = read(directory, "documents.json")
    manifest, rows = _embedded_rows(directory)
    identity = feast_store.publication_identity(rows)
    revision_id, view = revisions.revision_names(manifest.corpus_revision, identity)
    for row in rows:   # citations name the index revision they were served from
        row["feature_index_revision"] = revision_id
    stored_manifest = {**json.loads((directory / "source/manifest.json").read_text(encoding="utf-8")),
                       "feature_index_revision": revision_id}
    target, dsn = _pg()
    with revisions.connect(dsn) as conn:
        revisions.ensure_schema(conn)
        existing = revisions.get(conn, revision_id)
    source_path = f"{_publication_base()}/{revision_id}/chunks.parquet"
    store = feast_store.feature_store(target)
    frame = feast_store.publication_frame(rows, dimensions=manifest.embedding_dimensions)
    offline = feast_store.write_offline_source(frame, source_path)
    if existing is None:
        window = feast_store.publish(store, frame, view_name=view, source_path=source_path)
    else:
        window = {"feature_view": view, "status": "NOT_REPUBLISHED_REVISION_EXISTS"}
    with revisions.connect(dsn) as conn:
        revision, created = revisions.register_candidate(
            conn, revision_id=revision_id, corpus_id=manifest.corpus_id, corpus_revision=manifest.corpus_revision,
            feature_view=view, publication_identity=identity, manifest=stored_manifest,
            chunk_ids=[row["chunk_id"] for row in rows])
        current = revisions.active(conn, manifest.corpus_id)
    log("build", "candidate", revision_id=revision_id, created=created, status=revision.status,
        offline=offline, active=current.revision_id if current else None)
    return {"stage": "build", "revision_id": revision_id, "feature_view": view, "created": created,
            "status": revision.status, "corpus_id": manifest.corpus_id, "corpus_revision": manifest.corpus_revision,
            "row_count": len(rows), "publication_identity": identity, "offline_source": source_path,
            "offline_status": offline, "materialization": window, "store": target.describe(),
            "active_before": current.revision_id if current else None,
            "manifest_sha256": documents["manifest_sha256"], "release_sha": _git_sha()}


class StageFailed(Exception):
    """The stage ran and decided FAIL: its artifact is still written, then the task fails."""

    def __init__(self, message: str, payload: dict[str, Any]) -> None:
        super().__init__(message)
        self.payload = payload


def validate(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    from ai_platform.llm_agent.rag import feast_store, revisions
    from ai_platform.llm_agent.rag.validation import validate_candidate

    candidate = read(directory, "candidate.json")
    manifest, _ = _chunks(directory)
    target, dsn = _pg()
    evaluation = json.loads((directory / "source/evaluation.json").read_text(encoding="utf-8"))
    with revisions.connect(dsn) as conn:
        revision = revisions.get(conn, candidate["revision_id"])
        if revision is None:
            raise ValueError(f"candidate {candidate['revision_id']} is not registered")
        report = validate_candidate(feast_store.feature_store(target), conn, revision, evaluation,
                                    embed=_embedder(manifest), min_recall=args.min_recall)
        decided = revisions.record_validation(conn, revision.revision_id, passed=report["passed"], report=report)
        current = revisions.active(conn, revision.corpus_id)
    for check in report["checks"]:
        log("validate", check["check"], passed=check["passed"], **check["observed"])
    payload = {"stage": "validate", **report, "status": decided.status,
               "active_revision": current.revision_id if current else None}
    if not report["passed"]:
        raise StageFailed(f"candidate {revision.revision_id} REJECTED; active revision stays "
                          f"{payload['active_revision']}", payload)
    return payload


def activate(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    from ai_platform.llm_agent.rag import revisions

    candidate = read(directory, "candidate.json")
    validation = read(directory, "validation.json")
    if validation["status"] != "VALIDATED":
        raise ValueError("only a VALIDATED candidate is activated")
    _, dsn = _pg()
    with revisions.connect(dsn) as conn:
        result = revisions.activate(conn, candidate["corpus_id"], candidate["revision_id"])
        state = revisions.history(conn, candidate["corpus_id"])
    log("activate", result["status"], **{k: v for k, v in result.items() if k != "status"})
    return {"stage": "activate", **result, "revision_id": candidate["revision_id"], "state": state}


def datahub(args: argparse.Namespace, directory: Path) -> dict[str, Any]:
    """Lineage and quality assertions for this run; a rejected candidate is published as FAILURE."""
    from ai_platform.llm_agent.rag import governance

    documents, candidate = read(directory, "documents.json"), read(directory, "candidate.json")
    embeddings = read(directory, "embeddings.json")
    validation_path = directory / "validation.json"
    if not validation_path.is_file():
        raise ValueError("validation did not record a verdict; nothing to publish")
    validation = read(directory, "validation.json")
    activation = read(directory, "activation.json") if (directory / "activation.json").is_file() else None
    checks = governance.quality_checks(documents=documents, validation=validation)
    records = governance.lineage_records(documents=documents, embeddings=embeddings, candidate=candidate,
                                         validation=validation, activation=activation, run_id=args.run_id)
    dataset = governance.index_urn(candidate["feature_view"])
    records += governance.assertion_records(checks, dataset=dataset, revision_id=candidate["revision_id"],
                                            run_id=args.run_id, timestamp_millis=int(time.time() * 1000))
    summary = {"stage": "datahub", "dataset": dataset, "record_count": len(records),
               "revision_status": validation["status"], "activated": activation is not None,
               "quality_checks": [{"assertion_id": c.assertion_id, "passed": c.passed} for c in checks]}
    if args.datahub_mode == "plan_only":
        log("datahub", "PLAN_ONLY: nothing published to DataHub", records=len(records))
        result = {**summary, "status": "PLAN_ONLY_NOT_PUBLISHED"}
    else:
        url = os.environ.get("DATAHUB_GMS_URL", "").strip()
        if not url:
            raise ValueError("DATAHUB_GMS_URL is not configured; set it or trigger with datahub_mode=plan_only")
        adapter = governance.RagDataHubAdapter(url, os.environ.get("DATAHUB_GMS_TOKEN") or None)
        verified = governance.publish_with_readback(records, adapter)
        visibility = governance.verify_index_visibility(adapter.graphql, dataset=dataset,
                                                        corpus_dataset=governance.corpus_urn(
                                                            documents["source_location"], documents["corpus_revision"]))
        log("datahub", "published with readback", aspects=len(verified), visibility=visibility["status"])
        result = {**summary, "status": "PUBLISHED_AND_READ_BACK", "verified_aspects": len(verified),
                  "index_visibility": visibility}
        if visibility["status"] != "VISIBLE":
            raise StageFailed(f"DataHub search/lineage index does not show the run: {visibility['checks']}", result)
    if validation["status"] != "VALIDATED":
        # The rejected candidate's assertions are recorded; the run still ends as failed.
        raise StageFailed(f"candidate {candidate['revision_id']} was rejected", result)
    return result


STAGES = {"discover": ("documents.json", discover), "chunk": ("chunks.json", chunk),
          "embed": ("embeddings.json", embed), "build": ("candidate.json", build),
          "validate": ("validation.json", validate), "activate": ("activation.json", activate),
          "datahub": ("datahub.json", datahub)}


def operate(command: str, corpus_id: str, to: str | None) -> dict[str, Any]:
    from ai_platform.llm_agent.rag import revisions

    _, dsn = _pg()
    with revisions.connect(dsn) as conn:
        revisions.ensure_schema(conn)
        result = revisions.rollback(conn, corpus_id, to) if command == "rollback" else {}
        return {**result, "state": revisions.history(conn, corpus_id)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("stage", choices=sorted([*STAGES, "status", "rollback"]))
    parser.add_argument("--run-label", default="")
    parser.add_argument("--airflow-run-id", default="")
    parser.add_argument("--source-location", default="data/llm_agent/rag/fraud-policy-v1")
    parser.add_argument("--datahub-mode", choices=("publish", "plan_only"), default="publish")
    parser.add_argument("--min-recall", type=float, default=1.0)
    parser.add_argument("--corpus-id", default="ewallet-fraud-policy")
    parser.add_argument("--to", default=None, help="rollback target revision (default: the previous one)")
    args = parser.parse_args(argv)
    load_env_file()
    if args.stage in ("status", "rollback"):
        print(json.dumps(operate(args.stage, args.corpus_id, args.to), indent=2, default=str))
        return 0
    args.run_id = derive_run_id(run_label=args.run_label, airflow_run_id=args.airflow_run_id)
    directory = run_dir(args.run_id)
    output, function = STAGES[args.stage]
    if (directory / output).exists():
        raise FileExistsError(f"{output} already exists for run {args.run_id}; use a new run id")
    log(args.stage, "start", run_dir=str(directory))
    status = 0
    try:
        payload = function(args, directory)
    except StageFailed as failure:
        payload, status = failure.payload, 1
        log(args.stage, "FAILED", reason=str(failure))
    write_once(directory / output, {**payload, "run_id": args.run_id,
                                    "completed_at": datetime.now(timezone.utc).isoformat()})
    log(args.stage, "done" if status == 0 else "failed", artifact=output)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
