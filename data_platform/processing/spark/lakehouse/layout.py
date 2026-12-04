"""Stable lakehouse layout and run identity (no Spark dependency).

One Delta table per logical dataset under a single configurable root::

    <root>/bronze/<table>      raw, append-only (+ <table>_cdc landing tables)
    <root>/silver/<table>      cleaned, one row per business key
    <root>/gold/<table>        dimensions, facts, OBT, snapshots, SCD2
    <root>/features/<table>    DP3 historical feature tables
    <root>/_control/progress   one row per successful stage run

Routine runs always write the same paths; a run never creates a new namespace.
The root is explicit so local tests, a staging migration and the final layout
cannot overwrite each other, and it refuses the legacy campaign layout.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from data_platform.config import RuntimeConfig

Zone = Literal["bronze", "silver", "gold", "features"]
ZONES: tuple[str, ...] = ("bronze", "silver", "gold", "features")
MODES: tuple[str, ...] = ("full", "incremental")
STAGES: tuple[str, ...] = ("dp1", "dp2", "dp3")
CDC_SUFFIX = "_cdc"
INGESTED_AT = "_ingested_at"
_RUN_ID = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")
_LEGACY_RUN_SEGMENT = "/lakehouse/runs"


class LayoutError(ValueError):
    """The requested root or identity is not a safe stable-layout target."""


def _normalise_root(root: str) -> str:
    root = (root or "").strip().rstrip("/")
    if not root:
        raise LayoutError("lakehouse root is required")
    if not root.startswith(("gs://", "file:///", "s3a://")):
        raise LayoutError("lakehouse root must be a gs://, s3a:// or absolute file:// URI")
    return root


@dataclass(frozen=True)
class LakehouseLayout:
    """Deterministic table paths below one stable root."""

    root: str
    allow_legacy_root: bool = False

    def __post_init__(self) -> None:
        root = _normalise_root(self.root)
        if _LEGACY_RUN_SEGMENT in root + "/":
            raise LayoutError("the stable layout must not live under the run-scoped lakehouse/runs/ prefix")
        # gs://<bucket>/lakehouse is the legacy default prefix and may hold older
        # outputs; using it requires an explicit, owner-approved switch.
        if re.fullmatch(r"gs://[^/]+/lakehouse", root) and not self.allow_legacy_root:
            raise LayoutError("gs://<bucket>/lakehouse is the legacy prefix; use a separate root "
                              "(for example gs://<bucket>/lakehouse-v2) or pass allow_legacy_root")
        object.__setattr__(self, "root", root)

    def zone_root(self, zone: str) -> str:
        if zone not in ZONES:
            raise LayoutError(f"unknown zone {zone!r}")
        return f"{self.root}/{zone}"

    def table_uri(self, zone: str, table: str) -> str:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", table or ""):
            raise LayoutError(f"invalid table name {table!r}")
        return f"{self.zone_root(zone)}/{table}"

    def landing_uri(self, table: str) -> str:
        """Append-only landing table that feeds Bronze incrementally (``bronze/<table>_cdc``)."""
        return self.table_uri("bronze", f"{table}{CDC_SUFFIX}")

    @property
    def progress_uri(self) -> str:
        return f"{self.root}/_control/progress"

    def runtime_config(self, base: "RuntimeConfig", zone_for_gold: str = "gold") -> "RuntimeConfig":
        """Bind an existing RuntimeConfig to this layout (``gold_root`` can point at ``features``)."""
        storage = replace(
            base.storage,
            bronze_root=self.zone_root("bronze"),
            silver_root=self.zone_root("silver"),
            gold_root=self.zone_root(zone_for_gold),
        )
        return replace(base, storage=storage)


@dataclass(frozen=True)
class RunContext:
    """Identity recorded in every Delta commit and progress row of one stage run."""

    stage: str
    mode: str
    run_id: str
    dataset_version: str
    git_sha: str = "unknown"
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    airflow_run_id: str | None = None

    def __post_init__(self) -> None:
        if self.stage not in STAGES:
            raise LayoutError(f"stage must be one of {STAGES}")
        if self.mode not in MODES:
            raise LayoutError(f"mode must be one of {MODES}")
        if not _RUN_ID.fullmatch(self.run_id or ""):
            raise LayoutError("run_id must be 3-63 lowercase letters, digits or hyphens")
        if not self.dataset_version:
            raise LayoutError("dataset_version is required")
        if self.started_at.tzinfo is None or self.started_at.utcoffset().total_seconds() != 0:
            raise LayoutError("started_at must be a UTC timestamp")

    def commit_metadata(self, **extra: object) -> str:
        """Compact JSON stored as Delta ``userMetadata`` (visible in DESCRIBE HISTORY)."""
        payload = {
            "pipeline": "ewallet-lakehouse",
            "stage": self.stage,
            "mode": self.mode,
            "run_id": self.run_id,
            "dataset_version": self.dataset_version,
            "git_sha": self.git_sha,
            "materialized_at": self.started_at.isoformat(),
            **({"airflow_run_id": self.airflow_run_id} if self.airflow_run_id else {}),
            **extra,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)


RUNTIME_ARGUMENTS = (("project_id", "GCP_PROJECT_ID"), ("region", "GCP_REGION"),
                     ("data_bucket", "EWALLET_DATA_BUCKET"), ("datahub_gms_url", "DATAHUB_GMS_URL"))


def add_runtime_arguments(parser) -> None:
    """Values the GCP runtime profile interpolates; the submitter passes them (as the DP pipelines do)."""
    for dest, _ in RUNTIME_ARGUMENTS:
        parser.add_argument("--" + dest.replace("_", "-"))


def runtime_environ(args) -> dict[str, str]:
    """Process environment plus the values passed on the command line.

    A Dataproc driver has none of the variables ``configs/environments/gcp/platform.yaml``
    needs, so the submitter passes them as arguments. Nothing is invented here: a value
    that is neither passed nor set keeps the profile's own default (the local profile's
    DataHub endpoint), or the profile load fails naming the missing variable.
    """
    environ = dict(os.environ)
    for dest, name in RUNTIME_ARGUMENTS:
        value = getattr(args, dest, None)
        if value:
            environ[name] = value
    return environ
