"""Route fraud predictions between two KServe model versions.

KServe Standard mode has no canary split, so the Fraud API chooses the backend. The
unit is ``user_id``: one user stays on one model, so replayed or repeated
transactions cannot flip between versions.

Attribution comes from the backend, not the plan. ``KServeV2Client`` rejects a
response whose ``model_version`` differs from the one expected for that arm, so
``served_arm`` and ``model_version`` record what actually answered. A failing
candidate falls back to the control and is counted. A failing control raises:
candidate output is never used to cover for it.

Sticky assignment (AB-3). With ``"sticky": true`` the first arm a user gets is stored
(``AssignmentStore``, Redis ``SET NX``) with the config ``revision`` it was made under,
so later weight changes only move *new* users. A request is cohort ``new`` when its
user was first assigned under the running revision, ``sticky`` otherwise. Two rules
keep it safe: a candidate at 0 % never serves (a rollback is absolute; the user is
served and attributed as control), and a candidate request is counted durably in the
store *before* the candidate is called, so the exposure count survives restarts and
never undercounts. A store failure serves the control with cohort ``unknown``, which
the AB-2 evaluator refuses (HOLD), so an outage can never pass a gate.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import time
from typing import Protocol
from urllib.parse import urlsplit

from ai_platform.inference.ab_assignment import AssignmentError, TrafficSplit, WeightedArm
from ai_platform.inference.assembler import ModelInputVector
from ai_platform.inference.errors import ConfigurationError, InferenceError
from ai_platform.inference.schemas import ExperimentAttribution, ModelPrediction

ROUTING_UNIT = "user_id"
VERSION_MISMATCH = "model_version_mismatch"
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
    def _unit(experiment_id: str, unit_key: str) -> str:
        digest = hashlib.sha256(unit_key.encode("utf-8")).hexdigest()[:32]
        return f"ewallet:ab:{experiment_id}:unit:{digest}"

    @staticmethod
    def _counter(experiment_id: str) -> str:
        return f"ewallet:ab:{experiment_id}:candidate_requests"

    @staticmethod
    def _epoch(experiment_id: str) -> str:
        return f"ewallet:ab:{experiment_id}:exposure_epoch"

    async def first_assignment(self, experiment_id, unit_key, arm, revision):
        key = self._unit(experiment_id, unit_key)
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


class ArmPredictor(Protocol):
    """The part of ``KServeV2Client`` an arm needs."""

    async def predict(
        self, vector: ModelInputVector, *, correlation_id: str
    ) -> ModelPrediction:
        """Return one prediction from this arm's model."""
        ...

    async def ready(self) -> bool:
        """Raise unless this arm can serve."""
        ...


class ABTelemetry(Protocol):
    """Record per-arm outcomes; label values come from the experiment config."""

    def record(
        self,
        attribution: ExperimentAttribution,
        *,
        latency_seconds: float,
        prediction: ModelPrediction | None,
    ) -> None:
        """Record one finished request; ``prediction`` is None when it failed."""
        ...

    def record_candidate_failure(self, arm: str, code: str) -> None:
        """Record a candidate failure that the control then covered."""
        ...

    def record_availability(self, arm: str, available: bool) -> None:
        """Record one readiness result for an arm."""
        ...

    def record_new_unit(self, experiment_id: str, arm: str) -> None:
        """Record one unit assigned for the first time."""
        ...

    def record_version_mismatch(self, experiment_id: str, arm: str) -> None:
        """Record one response whose model version differed from the arm's."""
        ...

    def initialize(self, experiment_id: str, versions: Mapping[str, str], control: str) -> None:
        """Create every series at zero, so a restart never hides a first increment."""
        ...


class NoopABTelemetry:
    """Discard experiment telemetry."""

    def record(self, attribution, *, latency_seconds, prediction) -> None:
        """Ignore one prediction."""

    def record_candidate_failure(self, arm, code) -> None:
        """Ignore one candidate failure."""

    def record_availability(self, arm, available) -> None:
        """Ignore one readiness result."""

    def record_new_unit(self, experiment_id, arm) -> None:
        """Ignore one first assignment."""

    def record_version_mismatch(self, experiment_id, arm) -> None:
        """Ignore one version mismatch."""

    def initialize(self, experiment_id, versions, control) -> None:
        """Nothing to create."""


@dataclass(frozen=True)
class ArmConfig:
    """One deployed model version behind one KServe endpoint."""

    name: str
    weight: int
    base_url: str
    model_version: str
    timeout_seconds: float


@dataclass(frozen=True)
class ABExperimentConfig:
    """A validated model experiment; the first arm is the control."""

    experiment_id: str
    salt: str
    model_name: str
    arms: tuple[ArmConfig, ...]
    revision: str = ""
    sticky: bool = False
    initialize_exposure: bool = False   # only the first (PREPARED) config of a new experiment

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> "ABExperimentConfig":
        """Validate a decoded configuration document."""
        if raw.get("unit") != ROUTING_UNIT:
            raise ConfigurationError("experiment unit must be user_id")
        try:
            arms = tuple(
                ArmConfig(
                    name=str(arm["name"]),
                    weight=int(arm["weight"]),
                    base_url=str(arm["base_url"]).rstrip("/"),
                    model_version=str(arm["model_version"]),
                    timeout_seconds=float(arm.get("timeout_seconds", 2.0)),
                )
                for arm in raw["arms"]
            )
            sticky = raw.get("sticky", False)
            revision = str(raw.get("revision", ""))
            initialize = raw.get("initialize_exposure", False)
            if not isinstance(sticky, bool) or (sticky and not revision):
                raise ValueError("sticky needs a boolean flag and a revision")
            if not isinstance(initialize, bool) or (initialize and (not sticky or arms[1].weight != 0)):
                raise ValueError("initialize_exposure only for a sticky config whose candidate is at 0 %")
            config = cls(str(raw["experiment_id"]), str(raw["salt"]), str(raw["model_name"]), arms,
                         revision, sticky, initialize)
            config.split()
        except (KeyError, TypeError, ValueError, AssignmentError) as exc:
            raise ConfigurationError("experiment configuration is invalid") from exc
        versions = [arm.model_version for arm in arms]
        if len(set(versions)) != len(versions):
            raise ConfigurationError("arms must serve different model versions")
        for arm in arms:
            if urlsplit(arm.base_url).scheme not in {"http", "https"} or arm.timeout_seconds <= 0:
                raise ConfigurationError("arm endpoint or timeout is invalid")
        return config

    @classmethod
    def from_file(cls, path: Path) -> "ABExperimentConfig":
        """Load the mounted configuration; a broken file stops the service."""
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ConfigurationError("experiment configuration is unreadable") from exc
        if not isinstance(raw, dict):
            raise ConfigurationError("experiment configuration must be an object")
        return cls.from_mapping(raw)

    def split(self) -> TrafficSplit:
        """Return the traffic split of this experiment."""
        return TrafficSplit(
            self.experiment_id,
            self.salt,
            tuple(WeightedArm(arm.name, arm.weight) for arm in self.arms),
        )


@dataclass(frozen=True)
class RoutedPrediction:
    """A prediction and the record of how it was produced."""

    prediction: ModelPrediction
    attribution: ExperimentAttribution


class ABRouter:
    """Choose an arm per user, call it, and attribute what really answered."""

    def __init__(
        self,
        split: TrafficSplit,
        predictors: Mapping[str, ArmPredictor],
        *,
        telemetry: ABTelemetry | None = None,
        store: AssignmentStore | None = None,
        revision: str = "",
        initialize_exposure: bool = False,
    ) -> None:
        if set(predictors) != {arm.name for arm in split.arms}:
            raise ConfigurationError("every arm needs exactly one predictor")
        if store is not None and not revision:
            raise ConfigurationError("a sticky router needs a config revision")
        self._split = split
        self._predictors = dict(predictors)
        self._telemetry = telemetry or NoopABTelemetry()
        self._store = store
        self._revision = revision
        self._initialize_exposure = initialize_exposure
        self._weights = {arm.name: arm.weight for arm in split.arms}

    def _attribution(
        self, assigned: str, served: str, prediction: ModelPrediction | None, *, fallback: bool,
        cohort: str = "unknown",
    ) -> ExperimentAttribution:
        return ExperimentAttribution(
            experiment_id=self._split.experiment_id,
            assigned_arm=assigned,
            served_arm=served,
            model_version=prediction.model_version if prediction else "none",
            fallback=fallback,
            cohort=cohort,
        )

    async def _assign(self, routing_key: str) -> tuple[str, str]:
        """Return the arm and cohort for a unit; without a store, the deterministic split."""
        planned = self._split.assign(routing_key).name
        if self._store is None:
            return planned, "unknown"
        control = self._split.control.name
        try:
            arm, revision, created = await self._store.first_assignment(
                self._split.experiment_id, routing_key, planned, self._revision
            )
        except AssignmentStoreError:
            self._telemetry.record_candidate_failure(control, STORE_ERROR)
            return control, "unknown"
        if created:
            self._telemetry.record_new_unit(self._split.experiment_id, arm)
        if self._weights.get(arm, 0) == 0 and arm != control:
            arm = control  # a 0 % candidate never serves: a rollback is absolute
        return arm, "new" if revision == self._revision else "sticky"

    async def _timed(
        self, arm: str, vector: ModelInputVector, correlation_id: str
    ) -> tuple[ModelPrediction, float]:
        started = time.perf_counter()
        prediction = await self._predictors[arm].predict(vector, correlation_id=correlation_id)
        return prediction, time.perf_counter() - started

    async def predict(
        self, vector: ModelInputVector, *, correlation_id: str, routing_key: str
    ) -> RoutedPrediction:
        """Serve one prediction from the arm assigned to ``routing_key``."""
        assigned, cohort = await self._assign(routing_key)
        control = self._split.control.name
        served, fallback = assigned, False
        started = time.perf_counter()
        try:
            if assigned != control and self._store is not None:
                await self._store.count_candidate_request(self._split.experiment_id)
            prediction, latency = await self._timed(served, vector, correlation_id)
        except InferenceError as error:
            if error.code == VERSION_MISMATCH:
                self._telemetry.record_version_mismatch(self._split.experiment_id, assigned)
            if assigned == control:
                self._telemetry.record(
                    self._attribution(assigned, control, None, fallback=False, cohort=cohort),
                    latency_seconds=time.perf_counter() - started,
                    prediction=None,
                )
                raise
            self._telemetry.record_candidate_failure(assigned, error.code)
            served, fallback = control, True
            try:
                prediction, latency = await self._timed(control, vector, correlation_id)
            except InferenceError as control_error:
                if control_error.code == VERSION_MISMATCH:
                    self._telemetry.record_version_mismatch(self._split.experiment_id, control)
                self._telemetry.record(
                    self._attribution(assigned, control, None, fallback=True, cohort=cohort),
                    latency_seconds=time.perf_counter() - started,
                    prediction=None,
                )
                raise
        attribution = self._attribution(assigned, served, prediction, fallback=fallback, cohort=cohort)
        self._telemetry.record(attribution, latency_seconds=latency, prediction=prediction)
        return RoutedPrediction(prediction, attribution)

    async def ready(self) -> bool:
        """Require the control; report candidates without failing readiness."""
        control = self._split.control.name
        await self._predictors[control].ready()
        self._telemetry.record_availability(control, True)
        if self._store is not None and self._initialize_exposure:
            try:
                await self._store.initialize_exposure(self._split.experiment_id)
            except AssignmentStoreError:
                self._telemetry.record_candidate_failure(control, STORE_ERROR)
        for name, predictor in self._predictors.items():
            if name == control:
                continue
            try:
                await predictor.ready()
                self._telemetry.record_availability(name, True)
            except InferenceError:
                self._telemetry.record_availability(name, False)
        return True
