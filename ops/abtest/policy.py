"""Typed experiment policy for ML, LLM and Agent A/B experiments.

A policy is parsed strictly from an owner-approved document (``ExperimentDefinition.from_mapping``):
every numeric threshold, sample floor, window, deadline and budget must be given explicitly. There are
no numeric defaults, unknown keys are rejected, and a bool is never accepted as a number.

Arm identities are immutable and hashed; a different candidate is a new *revision* of the experiment
(``revise``), never an edit of a registered one. The ``policy_sha256`` covers everything, so a decision
can always name the exact policy it applied, and ``require_policy_approval`` refuses a policy whose
approval names another hash or the policy's own author.

Kind-specific rules:

* **ML** (``user_id``): same MLflow model and dataset, a different version or image.
* **LLM** (``context_id``): declared a ``deployment_configuration`` comparison (the approved pair is
  Qwen3-0.6B on CPU against Qwen3-8B on one L4 GPU, so model and hardware differ together); a GPU arm
  needs a ``gpu_hours`` budget.
* **Agent** (``context_id``): the same model, ModelConfig, prompt version/sha and tool contract; the two
  arms differ in exactly one sampling parameter.

Category coverage: OFFLINE_EVAL needs labelled ``offline_quality`` rules; traffic stages need
``attribution``, ``fallback``, ``operational`` and ``resource_cost`` rules and may never use
``offline_quality`` (synthetic or operational traffic is no evidence of quality); LLM and Agent also
need ``safety`` rules offline and in every traffic stage. ``evidence`` is carried by every stage's
``min_duration_s``, ``freshness_max_s`` and ``min_independent_samples``.

Rule scope (traffic stages): an absolute rule (``max``/``min``) judges the candidate unless its optional
``scope`` says otherwise — ``active_arms`` judges every arm serving traffic in the window (operational safety:
errors, rate limiting, latency), ``all_arms`` judges both arms always (rollback readiness, e.g. backend
availability). A relative rule compares the candidate with the control and stays ``candidate``; it needs an
``active_arms``/``all_arms`` rule on the same metric, so the control is a valid reference and the candidate has an
absolute gate of its own. Offline rules and derived metrics are candidate-scoped. An omitted ``scope`` means
``candidate`` and is left out of ``policy_sha256``, so policies written before scopes keep their hash.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from enum import Enum
import math
import re
from types import MappingProxyType
from typing import Any, Mapping

from ops.abtest.state import (AUTOMATABLE, CANDIDATE, CONTROL, ActionKind, ApprovalMode, Decision, State,
                              TRAFFIC_STAGES, _freeze, canonical_sha256)


class PolicyError(ValueError):
    """The policy or an arm identity is incomplete or invalid."""


class Kind(str, Enum):
    ML = "ml"
    LLM = "llm"
    AGENT = "agent"


class Unit(str, Enum):
    USER_ID = "user_id"
    CONTEXT_ID = "context_id"


class Category(str, Enum):
    OFFLINE_QUALITY = "offline_quality"
    SAFETY = "safety"
    ATTRIBUTION = "attribution"
    FALLBACK = "fallback"
    OPERATIONAL = "operational"
    RESOURCE_COST = "resource_cost"
    EVIDENCE = "evidence"


class Scope(str, Enum):
    CANDIDATE = "candidate"        # the candidate only: its quality, identity or its own resources
    ACTIVE_ARMS = "active_arms"    # every arm serving traffic in the window: operational safety
    ALL_ARMS = "all_arms"          # both arms always: rollback readiness (the control must stay servable)


class Comparator(str, Enum):
    MAX = "max"                                     # each scoped arm's value ≤ bound
    MIN = "min"                                     # each scoped arm's value ≥ bound
    RATIO_TO_CONTROL_MAX = "ratio_to_control_max"   # candidate / control ≤ bound
    DELTA_TO_CONTROL_MAX = "delta_to_control_max"   # candidate − control ≤ bound
    DELTA_TO_CONTROL_MIN = "delta_to_control_min"   # candidate − control ≥ bound (non-inferiority)


UNIT_FOR_KIND = {Kind.ML: Unit.USER_ID, Kind.LLM: Unit.CONTEXT_ID, Kind.AGENT: Unit.CONTEXT_ID}
GATED_STAGES = (State.OFFLINE_EVAL, State.PREPARED, *TRAFFIC_STAGES)
IDENTITY_FIELDS = {
    Kind.ML: ("mlflow_model", "mlflow_version", "run_id", "image_digest", "dataset_ref"),
    Kind.LLM: ("model_repo", "model_revision", "served_name", "image_digest", "accelerator"),
    Kind.AGENT: ("model", "modelconfig", "prompt_key", "prompt_sha256", "tool_contract_sha256", "sampling"),
}
ACCELERATORS = frozenset({"cpu", "nvidia-l4"})
REQUIRED_BUDGET = {Kind.ML: frozenset(), Kind.LLM: frozenset(), Kind.AGENT: frozenset({"llm_tokens"})}
_DIGEST = re.compile(r"^(?:[^\s@]+@)?sha256:[0-9a-f]{64}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_GIT_SHA = re.compile(r"^[0-9a-f]{40}$")
_ID = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")


def _number(value: Any, name: str, *, positive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise PolicyError(f"{name} must be an explicit finite number")
    if positive and value <= 0:
        raise PolicyError(f"{name} must be positive")
    return float(value)


def _keys(raw: Any, name: str, required: set[str], optional: frozenset[str] = frozenset()) -> Mapping[str, Any]:
    if not isinstance(raw, Mapping):
        raise PolicyError(f"{name} must be an object")
    missing, unknown = required - set(raw), set(raw) - required - optional
    if missing:
        raise PolicyError(f"{name} is missing {sorted(missing)} (no defaults are applied)")
    if unknown:
        raise PolicyError(f"{name} has unknown fields {sorted(unknown)}")
    return raw


@dataclass(frozen=True)
class Rule:
    category: Category
    metric: str
    comparator: Comparator
    bound: float
    on_violation: Decision
    scope: Scope = Scope.CANDIDATE

    @property
    def relative(self) -> bool:
        return self.comparator not in (Comparator.MAX, Comparator.MIN)

    @classmethod
    def from_mapping(cls, raw: Any, where: str) -> "Rule":
        raw = _keys(raw, where, {"category", "metric", "comparator", "bound", "on_violation"}, frozenset({"scope"}))
        try:
            category, comparator = Category(raw["category"]), Comparator(raw["comparator"])
            violation, scope = Decision(raw["on_violation"]), Scope(raw.get("scope", Scope.CANDIDATE.value))
        except ValueError as error:
            raise PolicyError(f"{where}: {error}") from error
        if violation is Decision.PASS:
            raise PolicyError(f"{where}: on_violation must be FAIL or HOLD")
        if not isinstance(raw["metric"], str) or not raw["metric"]:
            raise PolicyError(f"{where}: metric must be named")
        rule = cls(category, raw["metric"], comparator, _number(raw["bound"], f"{where}.bound"), violation, scope)
        if scope is not Scope.CANDIDATE and (rule.relative or rule.metric.startswith("derived:")):
            raise PolicyError(f"{where}: a relative or derived rule compares the candidate; scope must be candidate")
        return rule


@dataclass(frozen=True)
class StagePolicy:
    stage: State
    min_duration_s: float
    deadline_s: float
    freshness_max_s: float
    min_independent_samples: int
    rules: tuple[Rule, ...]

    @classmethod
    def from_mapping(cls, stage: State, raw: Any) -> "StagePolicy":
        where = f"stages.{stage.value}"
        raw = _keys(raw, where, {"min_duration_s", "deadline_s", "freshness_max_s", "min_independent_samples",
                                 "rules"})
        floor = raw["min_independent_samples"]
        if isinstance(floor, bool) or not isinstance(floor, int) or floor < 1:
            raise PolicyError(f"{where}.min_independent_samples must be an explicit integer ≥ 1")
        if not isinstance(raw["rules"], list) or not raw["rules"]:
            raise PolicyError(f"{where}.rules must list at least one rule")
        policy = cls(stage, _number(raw["min_duration_s"], f"{where}.min_duration_s", positive=True),
                     _number(raw["deadline_s"], f"{where}.deadline_s", positive=True),
                     _number(raw["freshness_max_s"], f"{where}.freshness_max_s", positive=True), floor,
                     tuple(Rule.from_mapping(item, f"{where}.rules[{i}]") for i, item in enumerate(raw["rules"])))
        if policy.deadline_s <= policy.min_duration_s:
            raise PolicyError(f"{where}.deadline_s must exceed min_duration_s")
        return policy

    def categories(self) -> frozenset[Category]:
        return frozenset(rule.category for rule in self.rules)


@dataclass(frozen=True)
class Budget:
    max_total_duration_s: float
    limits: Mapping[str, float]

    @classmethod
    def from_mapping(cls, raw: Any) -> "Budget":
        raw = _keys(raw, "budget", {"max_total_duration_s", "limits"})
        if not isinstance(raw["limits"], Mapping):
            raise PolicyError("budget.limits must be an object")
        limits = {str(k): _number(v, f"budget.limits.{k}", positive=True) for k, v in raw["limits"].items()}
        return cls(_number(raw["max_total_duration_s"], "budget.max_total_duration_s", positive=True),
                   _freeze(limits))


@dataclass(frozen=True)
class ArmIdentity:
    arm: str
    fields: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.arm not in (CONTROL, CANDIDATE):
            raise PolicyError(f"arm must be {CONTROL} or {CANDIDATE}")
        object.__setattr__(self, "fields", _freeze(self.fields))

    @property
    def sha256(self) -> str:
        return canonical_sha256({"arm": self.arm, **self.fields})


def _check_identity(kind: Kind, identity: ArmIdentity) -> None:
    where = f"arms.{identity.arm}"
    _keys(identity.fields, where, set(IDENTITY_FIELDS[kind]))
    for name in IDENTITY_FIELDS[kind]:
        value = identity.fields[name]
        if name == "sampling":
            if not isinstance(value, Mapping) or not value:
                raise PolicyError(f"{where}.sampling must name the sampling parameters")
            for key, number in value.items():
                _number(number, f"{where}.sampling.{key}")
        elif not isinstance(value, str) or not value.strip():
            raise PolicyError(f"{where}.{name} must be a non-empty string")
    if "image_digest" in identity.fields and not _DIGEST.fullmatch(identity.fields["image_digest"]):
        raise PolicyError(f"{where}.image_digest must be pinned by sha256 digest")
    for name in ("prompt_sha256", "tool_contract_sha256"):
        if name in identity.fields and not _SHA256.fullmatch(identity.fields[name]):
            raise PolicyError(f"{where}.{name} must be a sha256")
    if kind is Kind.LLM and identity.fields["accelerator"] not in ACCELERATORS:
        raise PolicyError(f"{where}.accelerator must be one of {sorted(ACCELERATORS)}")


def _check_pair(kind: Kind, control: ArmIdentity, candidate: ArmIdentity, comparison: str) -> None:
    if control.sha256 == candidate.sha256 or dict(control.fields) == dict(candidate.fields):
        raise PolicyError("control and candidate identities must differ")
    if kind is Kind.ML:
        for name in ("mlflow_model", "dataset_ref"):
            if control.fields[name] != candidate.fields[name]:
                raise PolicyError(f"ML arms must share {name}")
    if kind is Kind.AGENT:
        for name in IDENTITY_FIELDS[Kind.AGENT]:
            if name != "sampling" and control.fields[name] != candidate.fields[name]:
                raise PolicyError(f"Agent arms must share {name}: only one sampling parameter may differ")
        left, right = control.fields["sampling"], candidate.fields["sampling"]
        if set(left) != set(right):
            raise PolicyError("Agent arms must set the same sampling parameters")
        changed = [key for key in left if left[key] != right[key]]
        if len(changed) != 1:
            raise PolicyError(f"Agent arms must differ in exactly one sampling parameter, not {len(changed)}")
    if kind is Kind.LLM and comparison != "deployment_configuration":
        raise PolicyError("an LLM experiment is a deployment_configuration comparison (model and hardware together)")
    if kind is not Kind.LLM and comparison != "single_change":
        raise PolicyError("ML and Agent experiments declare comparison single_change")


@dataclass(frozen=True)
class PolicyApproval:
    policy_sha256: str
    approved_by: str
    approved_at: str
    reference: str
    mode: ApprovalMode


@dataclass(frozen=True)
class ExperimentDefinition:
    experiment_id: str
    revision: int
    parent_sha256: str | None
    kind: Kind
    unit: Unit
    cohort_salt: str
    source_git_sha: str
    comparison: str
    created_by: str
    control: ArmIdentity
    candidate: ArmIdentity
    stages: Mapping[State, StagePolicy]
    budget: Budget
    approval_deadline_s: float
    envelope: frozenset[ActionKind] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        if not _ID.fullmatch(self.experiment_id) or self.revision < 1:
            raise PolicyError("experiment_id must be a lowercase slug and revision ≥ 1")
        if not _GIT_SHA.fullmatch(self.source_git_sha):
            raise PolicyError("source_git_sha must be a full 40-character Git SHA")
        if not self.cohort_salt or not self.created_by:
            raise PolicyError("cohort_salt and created_by are required")
        if self.unit is not UNIT_FOR_KIND[self.kind]:
            raise PolicyError(f"{self.kind.value} experiments assign by {UNIT_FOR_KIND[self.kind].value}")
        if (self.revision == 1) != (self.parent_sha256 is None):
            raise PolicyError("revision 1 has no parent; later revisions name the parent's policy_sha256")
        if not self.envelope <= AUTOMATABLE:
            raise PolicyError("the automatic envelope may hold only SET_WEIGHTS and ROLLBACK")
        _number(self.approval_deadline_s, "approval_deadline_s", positive=True)
        for identity in (self.control, self.candidate):
            _check_identity(self.kind, identity)
        if (self.control.arm, self.candidate.arm) != (CONTROL, CANDIDATE):
            raise PolicyError("arms must be control then candidate")
        _check_pair(self.kind, self.control, self.candidate, self.comparison)
        self._check_stages()
        self._check_budget()
        object.__setattr__(self, "stages", _freeze_stages(self.stages))

    def _check_stages(self) -> None:
        missing = [stage.value for stage in GATED_STAGES if stage not in self.stages]
        if missing or set(self.stages) - set(GATED_STAGES):
            raise PolicyError(f"stages must be exactly {[s.value for s in GATED_STAGES]}; missing {missing}")
        safety = self.kind in (Kind.LLM, Kind.AGENT)
        offline = self.stages[State.OFFLINE_EVAL].categories()
        if Category.OFFLINE_QUALITY not in offline or (safety and Category.SAFETY not in offline):
            raise PolicyError("OFFLINE_EVAL needs offline_quality rules" + (" and safety rules" if safety else ""))
        if Category.ATTRIBUTION not in self.stages[State.PREPARED].categories():
            raise PolicyError("PREPARED needs attribution rules")
        needed = {Category.ATTRIBUTION, Category.FALLBACK, Category.OPERATIONAL, Category.RESOURCE_COST}
        if safety:
            needed.add(Category.SAFETY)
        for stage in (State.PREPARED, *TRAFFIC_STAGES):
            categories = self.stages[stage].categories()
            if Category.OFFLINE_QUALITY in categories:
                raise PolicyError(f"{stage.value}: offline_quality is judged only on labelled offline artifacts")
            if stage in TRAFFIC_STAGES and not needed <= categories:
                raise PolicyError(f"{stage.value} is missing {sorted(c.value for c in needed - categories)} rules")
            rules = self.stages[stage].rules
            per_arm = {r.metric for r in rules if r.scope is not Scope.CANDIDATE}
            for rule in rules:
                if rule.relative and rule.metric not in per_arm:
                    raise PolicyError(f"{stage.value}: relative rule on {rule.metric} needs an active_arms or "
                                      "all_arms rule on the same metric (a valid control reference)")
        if any(r.scope is not Scope.CANDIDATE for r in self.stages[State.OFFLINE_EVAL].rules):
            raise PolicyError("OFFLINE_EVAL rules compare labelled artifacts; their scope is candidate")

    def _check_budget(self) -> None:
        required = set(REQUIRED_BUDGET[self.kind])
        if self.kind is Kind.LLM and "nvidia-l4" in (self.control.fields["accelerator"],
                                                     self.candidate.fields["accelerator"]):
            required.add("gpu_hours")
        missing = required - set(self.budget.limits)
        if missing:
            raise PolicyError(f"budget.limits is missing {sorted(missing)}")

    @property
    def key(self) -> str:
        return f"{self.experiment_id}.r{self.revision}"

    @property
    def policy_sha256(self) -> str:
        return canonical_sha256({
            "experiment_id": self.experiment_id, "revision": self.revision, "parent": self.parent_sha256,
            "kind": self.kind, "unit": self.unit, "cohort_salt": self.cohort_salt,
            "source_git_sha": self.source_git_sha, "comparison": self.comparison, "created_by": self.created_by,
            "arms": {CONTROL: self.control.fields, CANDIDATE: self.candidate.fields},
            "stages": {stage.value: _stage_plain(policy) for stage, policy in self.stages.items()},
            "budget": {"max_total_duration_s": self.budget.max_total_duration_s, "limits": self.budget.limits},
            "approval_deadline_s": self.approval_deadline_s, "envelope": sorted(k.value for k in self.envelope),
        })

    def revise(self, *, candidate: Mapping[str, Any], created_by: str, source_git_sha: str) -> "ExperimentDefinition":
        """A new revision with another candidate; the registered revision is never changed."""

        return replace(self, revision=self.revision + 1, parent_sha256=self.policy_sha256,
                       candidate=ArmIdentity(CANDIDATE, candidate), created_by=created_by,
                       source_git_sha=source_git_sha)

    @classmethod
    def from_mapping(cls, raw: Any) -> "ExperimentDefinition":
        raw = _keys(raw, "experiment", {"experiment_id", "revision", "kind", "unit", "cohort_salt", "source_git_sha",
                                        "comparison", "created_by", "arms", "stages", "budget",
                                        "approval_deadline_s", "envelope"}, frozenset({"parent_sha256"}))
        arms = _keys(raw["arms"], "arms", {CONTROL, CANDIDATE})
        stages = _keys(raw["stages"], "stages", {stage.value for stage in GATED_STAGES})
        try:
            kind, unit = Kind(raw["kind"]), Unit(raw["unit"])
            envelope = frozenset(ActionKind(item) for item in raw["envelope"])
        except (ValueError, TypeError) as error:
            raise PolicyError(str(error)) from error
        revision = raw["revision"]
        if isinstance(revision, bool) or not isinstance(revision, int):
            raise PolicyError("revision must be an integer")
        return cls(str(raw["experiment_id"]), revision, raw.get("parent_sha256"), kind, unit,
                   str(raw["cohort_salt"]), str(raw["source_git_sha"]), str(raw["comparison"]),
                   str(raw["created_by"]), ArmIdentity(CONTROL, arms[CONTROL]), ArmIdentity(CANDIDATE, arms[CANDIDATE]),
                   {State(name): StagePolicy.from_mapping(State(name), body) for name, body in stages.items()},
                   Budget.from_mapping(raw["budget"]), _number(raw["approval_deadline_s"], "approval_deadline_s"),
                   envelope)


def _stage_plain(policy: StagePolicy) -> dict[str, Any]:
    return {"min_duration_s": policy.min_duration_s, "deadline_s": policy.deadline_s,
            "freshness_max_s": policy.freshness_max_s, "min_independent_samples": policy.min_independent_samples,
            "rules": [{"category": r.category, "metric": r.metric, "comparator": r.comparator, "bound": r.bound,
                       "on_violation": r.on_violation,
                       **({} if r.scope is Scope.CANDIDATE else {"scope": r.scope})} for r in policy.rules]}


def _freeze_stages(stages: Mapping[State, StagePolicy]) -> Mapping[State, StagePolicy]:
    return MappingProxyType(dict(stages))


def require_policy_approval(definition: ExperimentDefinition, approval: PolicyApproval | None) -> None:
    """The policy may run only under an approval of exactly this hash by someone other than its author."""

    if approval is None:
        raise PolicyError("the policy has no approval")
    if approval.policy_sha256 != definition.policy_sha256:
        raise PolicyError("the approval names another policy hash")
    if not approval.approved_by or approval.approved_by == definition.created_by:
        raise PolicyError("the policy must be approved by someone other than its author")
    if not approval.reference or not approval.approved_at:
        raise PolicyError("the approval needs a reference and a time")
