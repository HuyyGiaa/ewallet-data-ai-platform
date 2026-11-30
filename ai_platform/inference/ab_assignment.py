"""Deterministic traffic assignment shared by the model and agent experiments.

An assignment depends only on the experiment, its salt and the unit key, so it is
stable across pods, restarts and replays. A new salt gives a new, independent
split. This module has no third-party dependencies and holds no routing logic. It also holds the durable
sticky-assignment store (AB-3, reused by the Coordinator's LLM A/B in AB-4), which takes an already
constructed async Redis client and never imports ``redis`` itself.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Protocol

from ai_platform.inference.errors import ConfigurationError, InferenceError

BUCKETS = 10_000


class AssignmentError(ValueError):
    """A traffic split is invalid."""


@dataclass(frozen=True)
class WeightedArm:
    """One arm and its share of traffic in whole percent."""

    name: str
    weight: int


@dataclass(frozen=True)
class TrafficSplit:
    """A validated split; the first arm is the control."""

    experiment_id: str
    salt: str
    arms: tuple[WeightedArm, ...]

    def __post_init__(self) -> None:
        if not self.experiment_id or not self.salt:
            raise AssignmentError("experiment_id and salt are required")
        if len(self.arms) < 2:
            raise AssignmentError("a split needs at least two arms")
        names = [arm.name for arm in self.arms]
        if len(set(names)) != len(names) or not all(names):
            raise AssignmentError("arm names must be unique and non-empty")
        if any(arm.weight < 0 for arm in self.arms):
            raise AssignmentError("arm weights must not be negative")
        if sum(arm.weight for arm in self.arms) != 100:
            raise AssignmentError("arm weights must total 100")

    @property
    def control(self) -> WeightedArm:
        """Return the arm that serves when a candidate cannot."""
        return self.arms[0]

    def bucket(self, unit_key: str) -> int:
        """Map a unit key to a stable bucket in ``[0, BUCKETS)``."""
        digest = hashlib.sha256(
            f"{self.experiment_id}\0{self.salt}\0{unit_key}".encode("utf-8")
        ).digest()
        return int.from_bytes(digest[:8], "big") % BUCKETS

    def assign(self, unit_key: str) -> WeightedArm:
        """Return the arm for a unit key."""
        if not unit_key:
            raise AssignmentError("unit key must not be empty")
        bucket = self.bucket(unit_key)
        ceiling = 0
        for arm in self.arms:
            ceiling += arm.weight * (BUCKETS // 100)
            if bucket < ceiling:
                return arm
        raise AssignmentError("weights do not cover every bucket")


STORE_ERROR = "assignment_store_error"


class AssignmentStoreError(InferenceError):
    code = STORE_ERROR
    status_code = 503
    public_message = "Experiment assignment store is unavailable"


class AssignmentStore(Protocol):
    """Durable first assignments and the candidate exposure count of one experiment."""

    async def first_assignment(
        self, experiment_id: str, unit_key: str, arm: str, revision: str
    ) -> tuple[str, str, bool]:
        """Store ``(arm, revision)`` unless the unit has one; return the stored pair and whether it is new."""
        ...

    async def count_candidate_request(self, experiment_id: str) -> int:
        """Count one request sent to the candidate; return the new cumulative count."""
        ...

    async def initialize_exposure(self, experiment_id: str) -> None:
        """New experiment only: create the exposure epoch and the counter at 0 (never resets existing keys)."""
        ...

    async def candidate_requests(self, experiment_id: str) -> int | None:
        """Return the cumulative candidate request count; None when its history is not intact (unknown)."""
        ...


FEAST_ONLINE = "feast-online"


def redis_kwargs_from_feast(connection_string: str) -> dict:
    """``redis.Redis`` arguments from Feast's ``host:port[,password=..][,ssl=..][,db=N]`` setting.

    Used by ``EWALLET_AB_ASSIGNMENT_REDIS_URL=feast-online``: the assignment keys then live in the Feast online
    database under the ``ewallet:ab:`` prefix, with the credential the Fraud API already has. Unknown options
    are refused rather than guessed; the result is never logged.
    """
    host_port, *options = [part.strip() for part in connection_string.removeprefix("redis://").split(",")]
    host, sep, port = host_port.rpartition(":")
    if not sep or not host or not port.isdigit():
        raise ConfigurationError("the Feast Redis connection string needs host:port")
    kwargs: dict = {"host": host, "port": int(port), "db": 0}
    for option in options:
        name, sep, value = option.partition("=")
        if not sep:
            raise ConfigurationError("a Feast Redis option must be name=value")
        if name == "password":
            kwargs["password"] = value
        elif name == "username":
            kwargs["username"] = value
        elif name == "db" and value.isdigit():
            kwargs["db"] = int(value)
        elif name == "ssl":
            kwargs["ssl"] = value.lower() in ("true", "1", "yes")
        else:
            raise ConfigurationError("unsupported Feast Redis option for the assignment store")
    return kwargs


class RedisAssignmentStore:
    """``AssignmentStore`` on Redis: one key per unit (hashed user id), one counter per experiment.

    Keys live under ``ewallet:ab:<experiment key>:`` and have **no TTL**: an expiring assignment would silently
    re-assign a sticky user mid-experiment, and the records are the audit trail after a rollback. Removing a
    finished experiment's prefix is an explicit operator step. ``SET NX`` makes the first assignment atomic
    across concurrent requests and replicas.

    Exposure history: the counter and an ``exposure_epoch`` marker are created together, once, when a *new*
    experiment starts (the PREPARED config, ``initialize_exposure``: the candidate is at 0 % there and cannot
    have served). Every later stage only requires them. A readback reports a count only while both exist; if
    either is missing the history was lost and the count is unknown (None) — even when ``INCR`` has since
    re-created a counter. A restart therefore never turns lost history into "0 requests".
    """

    def __init__(self, client) -> None:
        self._redis = client

    @staticmethod
    def unit_key(experiment_id: str, unit: str) -> str:
        """The Redis key of one unit's sticky assignment (public: read-only inspection tools share it)."""
        digest = hashlib.sha256(unit.encode("utf-8")).hexdigest()[:32]
        return f"ewallet:ab:{experiment_id}:unit:{digest}"

    @staticmethod
    def _counter(experiment_id: str) -> str:
        return f"ewallet:ab:{experiment_id}:candidate_requests"

    @staticmethod
    def _epoch(experiment_id: str) -> str:
        return f"ewallet:ab:{experiment_id}:exposure_epoch"

    async def first_assignment(self, experiment_id, unit_key, arm, revision):
        key = self.unit_key(experiment_id, unit_key)
        try:
            created = await self._redis.set(key, json.dumps([arm, revision]), nx=True)
            stored = json.loads(await self._redis.get(key))
        except Exception as exc:  # redis errors, decode errors: never guess an assignment
            raise AssignmentStoreError() from exc
        return str(stored[0]), str(stored[1]), bool(created)

    async def count_candidate_request(self, experiment_id):
        try:
            return int(await self._redis.incr(self._counter(experiment_id)))
        except Exception as exc:
            raise AssignmentStoreError() from exc

    async def initialize_exposure(self, experiment_id):
        try:
            await self._redis.set(self._counter(experiment_id), 0, nx=True)
            await self._redis.set(self._epoch(experiment_id), "1", nx=True)
        except Exception as exc:
            raise AssignmentStoreError() from exc

    async def candidate_requests(self, experiment_id):
        try:
            epoch = await self._redis.get(self._epoch(experiment_id))
            raw = await self._redis.get(self._counter(experiment_id))
        except Exception as exc:
            raise AssignmentStoreError() from exc
        if epoch is None or raw is None:
            return None   # history not intact (lost, or never initialised): unknown, never "0 requests"
        return int(raw)
