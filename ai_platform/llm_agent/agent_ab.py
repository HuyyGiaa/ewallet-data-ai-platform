"""Conversation-sticky A/B experiments at the point where the Coordinator calls its model.

The Coordinator's tool-selection call is the only LLM decision on the BYO path, so an experiment is applied there:
each conversation (``context_id``) is assigned once through the shared sticky store of
``ai_platform.inference.ab_assignment`` (Redis ``SET NX`` of ``[variant, revision]`` under
``ewallet:ab:<experiment>:``), so a weight change only moves *new* conversations and a 0 % candidate never serves
(rollback is absolute). The system prompt, tool schemas, grounding and authorization are shared code.

* ``"kind": "agent"`` (AB-5): a model-*request* configuration A/B on ONE champion model. The Global ModelConfig
  is the only model authority: a variant names no model, base URL or credential; both arms request the
  ModelConfig model through the same authenticated agentgateway route and must be answered by the same served
  model (``served_model``/``backend``: the champion behind that route). The arms differ in exactly one request
  sampling parameter (``temperature`` or ``max_tokens``); each carries an immutable, content-addressed
  ``config_version`` (``sampling_version``). Attribution comes from the sampling the request really carried,
  never from the plan.
* ``"kind": "llm"`` (AB-4): an LLM *inference* A/B between two deployment configurations behind the same gateway.
  The gateway has no per-conversation routing, so the Coordinator requests the arm's gateway alias; the baseline
  alias must be the Global ModelConfig model and both arms share the sampling policy. Attribution comes from what
  answered — the backend's ``model`` field and the gateway's ``x-ewallet-backend`` route label.

In both kinds a candidate request answered as the control is a fallback, never a candidate success, and an answer
that matches no arm is ``unknown`` (the AB-2 evaluator HOLDs on it).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json
import re
from typing import Protocol

from ai_platform.inference.ab_assignment import (
    AssignmentError,
    AssignmentStore,
    AssignmentStoreError,
    TrafficSplit,
    WeightedArm,
)

BASELINE = "baseline"
CANDIDATE = "candidate"
VARIANTS = (BASELINE, CANDIDATE)
# AB-2 arm names (the controller's contract): the baseline variant is the control arm.
ARM_OF = {BASELINE: "control", CANDIDATE: "candidate"}
KINDS = ("agent", "llm")
SAMPLING = ("temperature", "max_tokens")   # the request parameters an agent experiment may vary
_VERSION = re.compile(r"^sc-[0-9a-f]{12}$")


class AgentExperimentError(ValueError):
    """An agent experiment configuration is invalid."""


def sampling_version(sampling: Mapping[str, float]) -> str:
    """The immutable, content-addressed version of one request sampling configuration (``sc-<sha256[:12]>``)."""
    canonical = json.dumps({key: float(sampling[key]) for key in SAMPLING}, sort_keys=True, separators=(",", ":"))
    return "sc-" + hashlib.sha256(canonical.encode()).hexdigest()[:12]


@dataclass(frozen=True)
class AgentVariant:
    """One model configuration of the Coordinator."""

    name: str
    weight: int
    model: str                # llm: the arm's gateway alias; agent: empty (the Global ModelConfig model)
    temperature: float
    max_tokens: int
    served_model: str = ""    # the ``model`` the backend must answer with
    backend: str = ""         # the agentgateway route label (``x-ewallet-backend``)
    config_version: str = ""  # agent: ``sampling_version`` of this arm's request sampling

    @property
    def sampling(self) -> dict[str, float]:
        return {"temperature": self.temperature, "max_tokens": self.max_tokens}


@dataclass(frozen=True)
class AgentExperiment:
    """A validated two-variant experiment; the baseline comes first."""

    experiment_id: str
    salt: str
    variants: tuple[AgentVariant, ...]
    kind: str = "agent"
    revision: str = ""
    sticky: bool = False
    initialize_exposure: bool = False

    @classmethod
    def from_json(cls, raw: str) -> "AgentExperiment":
        """Parse and validate the ``EWALLET_AGENT_AB_CONFIG`` document."""
        try:
            data = json.loads(raw)
            variants = tuple(
                AgentVariant(
                    name=str(item["name"]),
                    weight=int(item["weight"]),
                    model=str(item.get("model", "")),
                    temperature=float(item["temperature"]),
                    max_tokens=int(item["max_tokens"]),
                    served_model=str(item.get("served_model", "")),
                    backend=str(item.get("backend", "")),
                    config_version=str(item.get("config_version", "")),
                )
                for item in data["variants"]
            )
            kind, sticky = data.get("kind", "agent"), data.get("sticky", False)
            initialize = data.get("initialize_exposure", False)
            if kind not in KINDS or not isinstance(sticky, bool) or not isinstance(initialize, bool):
                raise ValueError("kind, sticky or initialize_exposure is invalid")
            experiment = cls(str(data["experiment_id"]), str(data["salt"]), variants, kind,
                             str(data.get("revision", "")), sticky, initialize)
            experiment.split()
        except (KeyError, TypeError, ValueError, AssignmentError) as exc:
            raise AgentExperimentError("agent experiment configuration is invalid") from exc
        if tuple(variant.name for variant in variants) != VARIANTS:
            raise AgentExperimentError("variants must be baseline then candidate")
        for variant in variants:
            if not 0 <= variant.temperature <= 2 or not 1 <= variant.max_tokens <= 2048:
                raise AgentExperimentError("variant sampling settings are out of range")
        if not experiment.sticky or not experiment.revision:
            raise AgentExperimentError("an experiment is sticky per conversation and names its runtime revision")
        if experiment.initialize_exposure and variants[1].weight != 0:
            raise AgentExperimentError("initialize_exposure only for a config whose candidate is at 0 %")
        (_check_llm if kind == "llm" else _check_agent)(variants)
        return experiment

    def split(self) -> TrafficSplit:
        """Return the traffic split of this experiment."""
        return TrafficSplit(
            self.experiment_id,
            self.salt,
            tuple(WeightedArm(variant.name, variant.weight) for variant in self.variants),
        )


def _check_llm(variants: tuple[AgentVariant, ...]) -> None:
    first, second = variants
    if first.sampling != second.sampling or first.model == second.model or not all(v.model for v in variants):
        raise AgentExperimentError("LLM arms share the sampling policy and differ in gateway alias")
    if not all(v.served_model and v.backend for v in variants) or \
            len({(v.served_model, v.backend) for v in variants}) != 2:
        raise AgentExperimentError("each LLM arm needs its own served_model and gateway backend identity")


def _check_agent(variants: tuple[AgentVariant, ...]) -> None:
    first, second = variants
    if any(v.model for v in variants):
        raise AgentExperimentError("an agent experiment names no model: the Global ModelConfig is the only authority")
    if not (first.served_model and first.backend) or \
            (first.served_model, first.backend) != (second.served_model, second.backend):
        raise AgentExperimentError("both agent arms are answered by the same champion served_model and backend")
    if sum(first.sampling[key] != second.sampling[key] for key in SAMPLING) != 1:
        raise AgentExperimentError("agent arms differ in exactly one request sampling parameter")
    for variant in variants:
        if not _VERSION.fullmatch(variant.config_version) or variant.config_version != sampling_version(variant.sampling):
            raise AgentExperimentError(f"{variant.name}: config_version is not the version of its sampling")


class AssignablePlanner(Protocol):
    """The planner surface the Coordinator needs."""

    def available(self) -> bool:
        """Report whether the planner holds a usable credential."""
        ...


@dataclass(frozen=True)
class Assignment:
    """One conversation's arm for this request."""

    planner: AssignablePlanner
    variant: str
    cohort: str            # new | sticky | unknown (store unavailable: the AB-2 evaluator HOLDs)
    created: bool = False  # this request created the assignment (an independent new unit)

    @property
    def arm(self) -> str:
        return ARM_OF[self.variant]


@dataclass(frozen=True)
class Attribution:
    """What really answered a request, independent of the plan."""

    assigned_arm: str
    served_arm: str        # control | candidate | unknown
    fallback: bool
    version_mismatch: bool


class ExperimentPlanner:
    """Hold one configured planner per variant and pick one per conversation, sticky through the store."""

    def __init__(
        self, experiment: AgentExperiment, planners: Mapping[str, AssignablePlanner], *,
        store: AssignmentStore | None,
    ) -> None:
        if set(planners) != set(VARIANTS):
            raise AgentExperimentError("every variant needs exactly one planner")
        if store is None:
            raise AgentExperimentError("an experiment needs the sticky assignment store")
        self._experiment = experiment
        self._split = experiment.split()
        self._planners = dict(planners)
        self._store = store
        self._weights = {variant.name: variant.weight for variant in experiment.variants}

    @property
    def experiment(self) -> AgentExperiment:
        return self._experiment

    def baseline(self) -> AssignablePlanner:
        return self._planners[BASELINE]

    def planner(self, variant: str) -> AssignablePlanner:
        return self._planners[variant]

    async def assign(self, context_id: str) -> Assignment:
        """The conversation's sticky arm; no context or an unreachable store serves the baseline (``unknown``)."""
        if not context_id:
            return Assignment(self._planners[BASELINE], BASELINE, "unknown")
        planned = self._split.assign(context_id).name
        try:
            variant, revision, created = await self._store.first_assignment(
                self._experiment.experiment_id, context_id, planned, self._experiment.revision)
        except AssignmentStoreError:
            return Assignment(self._planners[BASELINE], BASELINE, "unknown")
        if variant not in self._planners or (variant != BASELINE and self._weights.get(variant, 0) == 0):
            variant = BASELINE   # a 0 % candidate never serves: a rollback is absolute
        cohort = "new" if revision == self._experiment.revision else "sticky"
        return Assignment(self._planners[variant], variant, cohort, created)

    async def count_candidate_attempt(self) -> None:
        """Count a candidate request durably *before* it is sent (raises AssignmentStoreError)."""
        await self._store.count_candidate_request(self._experiment.experiment_id)

    async def initialize(self) -> None:
        """A new experiment's first runtime creates its exposure history (never resets it)."""
        if self._experiment.initialize_exposure:
            await self._store.initialize_exposure(self._experiment.experiment_id)

    def attribute(self, assigned: str, served_model: str, backend: str,
                  sampling: Mapping[str, float] | None = None) -> Attribution:
        """The arm that really answered.

        llm: from the backend's model name and the gateway route label. agent: from the sampling the request
        really carried; an answer from another model or route than the champion's is a version mismatch (the
        AB-2 evaluator FAILs) and a sampling of no arm is ``unknown`` (HOLD)."""
        assigned_arm = ARM_OF[assigned]
        if self._experiment.kind == "agent":
            sent = {key: float(value) for key, value in (sampling or {}).items()}
            match = [v for v in self._experiment.variants
                     if set(sent) == set(SAMPLING) and all(float(v.sampling[k]) == sent[k] for k in SAMPLING)]
            if len(match) != 1 or not served_model or not backend:
                return Attribution(assigned_arm, "unknown", False, False)
            champion = self._experiment.variants[0]
            mismatch = (served_model, backend) != (champion.served_model, champion.backend)
            fallback = assigned == CANDIDATE and match[0].name == BASELINE
            return Attribution(assigned_arm, ARM_OF[match[0].name], fallback, mismatch)
        by_route = {v.backend: v for v in self._experiment.variants}
        route = by_route.get(backend)
        if route is None or not served_model:
            return Attribution(assigned_arm, "unknown", False, False)
        served_arm = ARM_OF[route.name]
        mismatch = served_model != route.served_model   # the right route, another model behind it
        fallback = assigned == CANDIDATE and route.name == BASELINE
        return Attribution(assigned_arm, served_arm, fallback, mismatch)

    def available(self) -> bool:
        """Report whether the planners can authenticate; they share one key."""
        return all(planner.available() for planner in self._planners.values())
