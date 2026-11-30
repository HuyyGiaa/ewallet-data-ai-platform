"""Agent configuration A/B at the point where a business agent calls its model.

The Coordinator's tool-selection call is the only LLM decision on the BYO path, so a
variant is applied there: each conversation is assigned once by ``context_id`` and
keeps one model configuration. Variants may differ only in model alias, temperature
and token budget; the system prompt, tool schema, grounding and authorization are
shared code, which keeps the comparison about the model configuration.

AB-4 (``"kind": "llm"``): an LLM *inference* A/B between two deployment configurations behind the same
authenticated agentgateway. The gateway has no per-conversation routing (its weighted virtual models pick
per request), so the selection is caller-side and deterministic: the Coordinator assigns the conversation
and requests the arm's gateway alias. The baseline alias must be the Global ModelConfig model, the base URL
and credential stay the ModelConfig's, and both arms share the sampling policy (temperature, max tokens).
Assignments are sticky through the shared store of ``ai_platform.inference.ab_assignment`` (Redis ``SET NX``
of ``[variant, revision]`` under ``ewallet:ab:<experiment>:``), so a weight change only moves *new*
conversations; a 0 % candidate never serves (rollback is absolute). Attribution comes from what answered —
the backend's ``model`` field and the gateway's ``x-ewallet-backend`` route label — never from the plan: a
candidate request answered by the control is a fallback, never a candidate success, and an answer that
matches no arm is ``unknown`` (the AB-2 evaluator HOLDs on it).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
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


class AgentExperimentError(ValueError):
    """An agent experiment configuration is invalid."""


@dataclass(frozen=True)
class AgentVariant:
    """One model configuration of the Coordinator."""

    name: str
    weight: int
    model: str
    temperature: float
    max_tokens: int
    served_model: str = ""   # AB-4: the ``model`` the backend must answer with
    backend: str = ""        # AB-4: the agentgateway route label (``x-ewallet-backend``)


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
                    model=str(item["model"]),
                    temperature=float(item["temperature"]),
                    max_tokens=int(item["max_tokens"]),
                    served_model=str(item.get("served_model", "")),
                    backend=str(item.get("backend", "")),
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
        first, second = variants
        if (first.model, first.temperature, first.max_tokens) == (
            second.model, second.temperature, second.max_tokens,
        ):
            raise AgentExperimentError("variants must differ in model configuration")
        for variant in variants:
            if not 0 <= variant.temperature <= 2 or not 1 <= variant.max_tokens <= 2048:
                raise AgentExperimentError("variant sampling settings are out of range")
        if experiment.sticky and not experiment.revision:
            raise AgentExperimentError("a sticky experiment needs a revision")
        if experiment.initialize_exposure and (not experiment.sticky or second.weight != 0):
            raise AgentExperimentError("initialize_exposure only for a sticky config whose candidate is at 0 %")
        if experiment.kind == "llm":
            if not experiment.sticky:
                raise AgentExperimentError("an LLM A/B is sticky per conversation")
            if (first.temperature, first.max_tokens) != (second.temperature, second.max_tokens) \
                    or first.model == second.model:
                raise AgentExperimentError("LLM arms share the sampling policy and differ in gateway alias")
            if not all(v.served_model and v.backend for v in variants) or \
                    len({(v.served_model, v.backend) for v in variants}) != 2:
                raise AgentExperimentError("each LLM arm needs its own served_model and gateway backend identity")
        return experiment

    def split(self) -> TrafficSplit:
        """Return the traffic split of this experiment."""
        return TrafficSplit(
            self.experiment_id,
            self.salt,
            tuple(WeightedArm(variant.name, variant.weight) for variant in self.variants),
        )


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
    """Hold one configured planner per variant and pick one per conversation."""

    def __init__(
        self, experiment: AgentExperiment, planners: Mapping[str, AssignablePlanner], *,
        store: AssignmentStore | None = None,
    ) -> None:
        if set(planners) != set(VARIANTS):
            raise AgentExperimentError("every variant needs exactly one planner")
        if experiment.sticky and store is None:
            raise AgentExperimentError("a sticky experiment needs the assignment store")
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

    async def assign(self, context_id: str) -> Assignment:
        """The conversation's sticky arm; without a store, the deterministic split (legacy agent A/B)."""
        if self._store is None:
            return Assignment(self.for_context(context_id), self._split.assign(context_id).name
                              if context_id else BASELINE, "unknown")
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
        if self._store is not None:
            await self._store.count_candidate_request(self._experiment.experiment_id)

    async def initialize(self) -> None:
        """A new experiment's first runtime creates its exposure history (never resets it)."""
        if self._store is not None and self._experiment.initialize_exposure:
            await self._store.initialize_exposure(self._experiment.experiment_id)

    def attribute(self, assigned: str, served_model: str, backend: str) -> Attribution:
        """The arm that really answered, from the backend's model name and the gateway route label."""
        assigned_arm = ARM_OF[assigned]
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

    def for_context(self, context_id: str) -> AssignablePlanner:
        """Return the planner of a conversation; no context means the baseline."""
        if not context_id:
            return self._planners[BASELINE]
        return self._planners[self._split.assign(context_id).name]
