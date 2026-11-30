"""Gate evaluator: PASS, HOLD or FAIL for one stage window, with structured reasons and evidence refs.

The evaluator reads only the approved ``ExperimentDefinition`` and the evidence; thresholds cannot be
passed in or relaxed, and every result names the ``policy_sha256`` it applied.

Units, not requests. Traffic split and sample floors count **independent assignment units first assigned
in this window** (``new_units``: users for ML, conversations for LLM/Agent). Requests from units assigned
in an earlier stage (``cohort="sticky"``) are never a split violation; they still count for operational,
resource and fallback figures of the arm that served them. In VERIFY_100 every *new* unit must go to the
candidate, while old sticky conversations may keep being served by the control.

Attribution and fallback. A request served by another arm than the one assigned is a FAIL unless it is a
recorded fallback to the control. Fallback is reported separately (``derived:fallback_rate``) and is
never a candidate success. A 0 % arm is checked for leaks only: a chi-square term with an expected count
of zero is undefined, so ``ab_stats.split_check`` runs only when both arms have a positive weight.

Semantics. Missing, non-finite or stale evidence (older than ``freshness_max_s`` or older than the
window's ``verified_at``) → HOLD. Too few independent units or labelled rows → HOLD. A FAIL rule, an
attribution violation or a spent budget → FAIL. A HOLD at or past the window deadline is flagged
``deadline_expired`` with reason EVIDENCE_TIMEOUT; ``state.apply_decision`` turns it into a rollback.
``offline_quality`` is judged only on labelled offline artifacts bound to these arm identities, never on
window telemetry.

Both arms must be healthy (rule ``scope``, see ``policy``). An ``active_arms`` rule judges every arm serving
traffic in the window (a positive weight, or requests served — sticky control conversations at VERIFY_100
count); an ``all_arms`` rule judges both arms always (rollback readiness). A serving arm whose value is
missing or stale → HOLD. A candidate violation → the rule's ``on_violation``; a **control** violation →
HOLD ``CONTROL_UNHEALTHY`` (the comparison is invalid but the candidate is not at fault; a HOLD past the
deadline still ends in a rollback). A relative rule needs a valid control reference — the control served
requests in the window, passed every per-arm rule, and has a finite (for a ratio, positive) value; otherwise
HOLD ``CONTROL_REFERENCE_INVALID``, so a degraded control never makes the candidate pass. FAIL outranks HOLD:
a candidate hard FAIL is never suppressed by an unhealthy control; the result then carries both reasons.

Missing evidence and wrong evidence are different. An artifact that is absent, unhashed, not yet
integrity-checked, without identity metadata, unlabelled or too small is HOLD (``MISSING_*``,
``INTEGRITY_UNVERIFIED``, ``INSUFFICIENT_SAMPLES``). An artifact whose recomputed digest differs from its
recorded sha256, or whose recorded arm or dataset identity differs from the approved one, is FAIL
(``ARTIFACT_INTEGRITY_MISMATCH``, ``ARM_IDENTITY_MISMATCH``, ``DATASET_MISMATCH``): it is evidence about
something else, and in OFFLINE_EVAL that rejects the experiment before any traffic.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Literal, Mapping

from ops.abtest.policy import Category, Comparator, ExperimentDefinition, Rule, Scope, StagePolicy
from ops.abtest.state import (CANDIDATE, CONTROL, STAGE_WEIGHTS, TRAFFIC_STAGES, Decision, State, TerminalReason,
                              TransitionError)
from ops.experiments.ab_stats import split_check

ARMS = (CONTROL, CANDIDATE)
DERIVED_FALLBACK_RATE = "derived:fallback_rate"
_SHA256_LEN = 64


@dataclass(frozen=True)
class Sample:
    value: float
    observed_at: float
    ref: str


@dataclass(frozen=True)
class ServedCount:
    cohort: Literal["new", "sticky"]
    assigned_arm: str
    served_arm: str
    fallback: bool
    requests: int


@dataclass(frozen=True)
class TrafficEvidence:
    experiment_started_at: float
    counts_observed_at: float
    counts_ref: str
    new_units: Mapping[str, int]
    served: tuple[ServedCount, ...]
    version_mismatches: int
    metrics: Mapping[str, Mapping[str, Sample]] = field(default_factory=dict)
    usage: Mapping[str, Sample] = field(default_factory=dict)


@dataclass(frozen=True)
class OfflineArtifact:
    """An offline evaluation report. ``sha256`` is the digest recorded when it was registered;
    ``verified_sha256`` is the digest the reader recomputed over the bytes it fetched (None: not checked)."""

    name: str
    uri: str
    sha256: str
    verified_sha256: str | None
    labelled: bool
    rows: int
    arm_identity_sha256: Mapping[str, str]
    dataset_ref: str | None
    metrics: Mapping[str, Mapping[str, float]]


@dataclass(frozen=True)
class Reason:
    category: str
    code: str
    decision: Decision
    detail: str
    refs: tuple[str, ...] = ()


@dataclass(frozen=True)
class GateResult:
    stage: State
    decision: Decision
    reasons: tuple[Reason, ...]
    deadline_expired: bool
    rollback_reason: TerminalReason | None
    policy_sha256: str


def _finite(value: float | None) -> bool:
    return value is not None and not isinstance(value, bool) and math.isfinite(value)


def _compare(rule: Rule, candidate: float, control: float | None) -> tuple[bool, float]:
    """Whether the rule holds, and the value it compared."""

    if rule.comparator is Comparator.MAX:
        return candidate <= rule.bound, candidate
    if rule.comparator is Comparator.MIN:
        return candidate >= rule.bound, candidate
    assert control is not None
    if rule.comparator is Comparator.RATIO_TO_CONTROL_MAX:
        if control <= 0:
            return False, math.inf
        return candidate / control <= rule.bound, candidate / control
    delta = candidate - control
    if rule.comparator is Comparator.DELTA_TO_CONTROL_MAX:
        return delta <= rule.bound, delta
    return delta >= rule.bound, delta


def _needs_control(rule: Rule) -> bool:
    return rule.comparator not in (Comparator.MAX, Comparator.MIN)


class _Collector:
    def __init__(self) -> None:
        self.reasons: list[Reason] = []

    def add(self, category: str, code: str, decision: Decision, detail: str, *refs: str) -> None:
        self.reasons.append(Reason(category, code, decision, detail, tuple(ref for ref in refs if ref)))

    def rule(self, rule: Rule, values: Mapping[str, float | None], refs: tuple[str, ...]) -> None:
        candidate, control = values.get(CANDIDATE), values.get(CONTROL)
        if not _finite(candidate) or (_needs_control(rule) and not _finite(control)):
            self.add(rule.category.value, "MISSING_OR_NON_FINITE", Decision.HOLD, f"{rule.metric} has no usable value",
                     *refs)
            return
        held, compared = _compare(rule, float(candidate), None if control is None else float(control))
        if held:
            self.add(rule.category.value, "RULE_PASS", Decision.PASS,
                     f"{rule.metric} {rule.comparator.value} {rule.bound}: {compared:.6g}", *refs)
        else:
            self.add(rule.category.value, "RULE_VIOLATED", rule.on_violation,
                     f"{rule.metric} {rule.comparator.value} {rule.bound}: {compared:.6g}", *refs)

    def arm_rule(self, rule: Rule, arm: str, value: float | None, refs: tuple[str, ...]) -> bool:
        """One absolute rule on one arm; True when the arm satisfied it."""
        if not _finite(value):
            self.add(rule.category.value, "MISSING_OR_NON_FINITE", Decision.HOLD,
                     f"{rule.metric}[{arm}] has no usable value", *refs)
            return False
        held, compared = _compare(rule, float(value), None)
        detail = f"{rule.metric}[{arm}] {rule.comparator.value} {rule.bound}: {compared:.6g}"
        if held:
            self.add(rule.category.value, "RULE_PASS", Decision.PASS, detail, *refs)
        elif arm == CONTROL:
            self.add(rule.category.value, "CONTROL_UNHEALTHY", Decision.HOLD, detail, *refs)
        else:
            self.add(rule.category.value, "RULE_VIOLATED", rule.on_violation, detail, *refs)
        return held

    def result(self, stage: State, deadline_expired: bool, policy_sha256: str) -> GateResult:
        decisions = {reason.decision for reason in self.reasons}
        if Decision.FAIL in decisions:
            budget_only = all(r.code == "BUDGET_EXCEEDED" for r in self.reasons if r.decision is Decision.FAIL)
            return GateResult(stage, Decision.FAIL, tuple(self.reasons), deadline_expired,
                              TerminalReason.BUDGET_EXHAUSTED if budget_only else TerminalReason.HARD_FAIL,
                              policy_sha256)
        # A pending promotion is bounded by the approval deadline whatever the gate says.
        pending_expired = stage is State.PROMOTION_PENDING_APPROVAL and deadline_expired
        if Decision.HOLD in decisions:
            reason = (TerminalReason.APPROVAL_TIMEOUT if pending_expired
                      else TerminalReason.EVIDENCE_TIMEOUT if deadline_expired else None)
            return GateResult(stage, Decision.HOLD, tuple(self.reasons), deadline_expired, reason, policy_sha256)
        return GateResult(stage, Decision.PASS, tuple(self.reasons), deadline_expired,
                          TerminalReason.APPROVAL_TIMEOUT if pending_expired else None, policy_sha256)


def evaluate_offline(definition: ExperimentDefinition, artifacts: Mapping[str, OfflineArtifact], *,
                     verified_at: float, now: float) -> GateResult:
    """OFFLINE_EVAL: every rule reads ``<artifact>.<metric>`` from a hashed artifact bound to both arms."""

    policy = definition.stages[State.OFFLINE_EVAL]
    out = _Collector()
    _timing(out, policy, verified_at, now)
    arms = {CONTROL: definition.control.sha256, CANDIDATE: definition.candidate.sha256}
    # The approved dataset, where the arm identity carries one (ML; both arms share it by policy).
    dataset = definition.control.fields.get("dataset_ref")
    for rule in policy.rules:
        name, _, metric = rule.metric.partition(".")
        artifact = artifacts.get(name)
        if artifact is None or not metric:
            out.add(rule.category.value, "MISSING_ARTIFACT", Decision.HOLD, f"no artifact for {rule.metric}")
            continue
        ref = f"{artifact.uri}@sha256:{artifact.sha256}"
        if len(artifact.sha256) != _SHA256_LEN or not artifact.uri:
            out.add(rule.category.value, "UNHASHED_ARTIFACT", Decision.HOLD, f"{name} has no uri and sha256", ref)
            continue
        if artifact.verified_sha256 is None:
            out.add(rule.category.value, "INTEGRITY_UNVERIFIED", Decision.HOLD,
                    f"{name} bytes were not re-hashed by the reader", ref)
            continue
        if artifact.verified_sha256 != artifact.sha256:
            out.add(rule.category.value, "ARTIFACT_INTEGRITY_MISMATCH", Decision.FAIL,
                    f"{name} bytes hash to {artifact.verified_sha256[:12]}…, not the recorded sha256", ref)
            continue
        recorded = dict(artifact.arm_identity_sha256)
        if set(recorded) != set(arms) or not all(recorded.values()):
            out.add(rule.category.value, "MISSING_IDENTITY", Decision.HOLD,
                    f"{name} does not record both arm identities", ref)
            continue
        if recorded != arms:
            out.add(rule.category.value, "ARM_IDENTITY_MISMATCH", Decision.FAIL,
                    f"{name} was produced for other arm identities than the approved ones", ref)
            continue
        if dataset is not None:
            if not artifact.dataset_ref:
                out.add(rule.category.value, "MISSING_IDENTITY", Decision.HOLD, f"{name} does not record its dataset",
                        ref)
                continue
            if artifact.dataset_ref != dataset:
                out.add(rule.category.value, "DATASET_MISMATCH", Decision.FAIL,
                        f"{name} used dataset {artifact.dataset_ref}, the approved one is {dataset}", ref)
                continue
        if rule.category is Category.OFFLINE_QUALITY and not artifact.labelled:
            out.add(rule.category.value, "UNLABELLED_ARTIFACT", Decision.HOLD,
                    f"{name} has no labels; quality needs a labelled evaluation set", ref)
            continue
        if artifact.rows < policy.min_independent_samples:
            out.add(Category.EVIDENCE.value, "INSUFFICIENT_SAMPLES", Decision.HOLD,
                    f"{name} has {artifact.rows} rows, needs {policy.min_independent_samples}", ref)
            continue
        out.rule(rule, artifact.metrics.get(metric, {}), (ref,))
    return out.result(State.OFFLINE_EVAL, now >= verified_at + policy.deadline_s, definition.policy_sha256)


def _timing(out: _Collector, policy: StagePolicy, verified_at: float, now: float) -> None:
    if now < verified_at + policy.min_duration_s:
        out.add(Category.EVIDENCE.value, "WINDOW_TOO_SHORT", Decision.HOLD,
                f"{now - verified_at:.0f}s of the required {policy.min_duration_s:.0f}s")


def _stale(sample: Sample, *, verified_at: float, now: float, freshness_max_s: float) -> bool:
    return sample.observed_at < verified_at or now - sample.observed_at > freshness_max_s or sample.observed_at > now


def evaluate_traffic(definition: ExperimentDefinition, state: State, evidence: TrafficEvidence, *,
                     verified_at: float, now: float) -> GateResult:
    """PREPARED, CANARY_10, AB_50, VERIFY_100 and PROMOTION_PENDING_APPROVAL (monitored with VERIFY_100 rules)."""

    if state not in STAGE_WEIGHTS:
        raise TransitionError(f"{state.value} has no traffic window")
    policy_stage = State.VERIFY_100 if state is State.PROMOTION_PENDING_APPROVAL else state
    policy = definition.stages[policy_stage]
    weights = dict(zip(ARMS, STAGE_WEIGHTS[state]))
    out = _Collector()
    _timing(out, policy, verified_at, now)
    fresh = not _stale(Sample(0, evidence.counts_observed_at, ""), verified_at=verified_at, now=now,
                       freshness_max_s=policy.freshness_max_s)
    if not fresh:
        out.add(Category.EVIDENCE.value, "STALE_COUNTS", Decision.HOLD, "assignment counts are stale or pre-window",
                evidence.counts_ref)
    _attribution(out, evidence, weights)
    floor_met = True
    for arm in ARMS:
        if weights[arm] > 0 and evidence.new_units.get(arm, 0) < policy.min_independent_samples:
            floor_met = False
            out.add(Category.EVIDENCE.value, "INSUFFICIENT_SAMPLES", Decision.HOLD,
                    f"{arm} has {evidence.new_units.get(arm, 0)} new units, needs {policy.min_independent_samples}",
                    evidence.counts_ref)
    if floor_met and fresh and all(weights[arm] > 0 for arm in ARMS):
        check = split_check({arm: evidence.new_units.get(arm, 0) for arm in ARMS}, weights)
        out.add(Category.ATTRIBUTION.value, "SPLIT_OK" if check.within_tolerance else "SPLIT_OUT_OF_TOLERANCE",
                Decision.PASS if check.within_tolerance else Decision.FAIL,
                f"new units {check.observed_percent} for {weights} (chi2 {check.chi_square})", evidence.counts_ref)
    serving = {arm for arm in ARMS if any(c.served_arm == arm and c.requests > 0 for c in evidence.served)}
    active = serving | {arm for arm in ARMS if weights[arm] > 0}
    readings = {rule: _readings(out, rule, evidence, policy, verified_at=verified_at, now=now)
                for rule in policy.rules}
    control_healthy = True
    for rule in (r for r in policy.rules if r.scope is not Scope.CANDIDATE):   # per-arm safety first
        values, refs = readings[rule]
        for arm in (ARMS if rule.scope is Scope.ALL_ARMS else [a for a in ARMS if a in active]):
            healthy = out.arm_rule(rule, arm, values.get(arm), refs)
            control_healthy = control_healthy and (healthy or arm != CONTROL)
    for rule in (r for r in policy.rules if r.scope is Scope.CANDIDATE):
        values, refs = readings[rule]
        if rule.relative and not _valid_reference(rule, values.get(CONTROL), CONTROL in serving, control_healthy):
            out.add(rule.category.value, "CONTROL_REFERENCE_INVALID", Decision.HOLD,
                    f"{rule.metric}: the control is no valid reference (no served requests, unhealthy, missing "
                    "or non-positive value)", *refs)
            continue
        out.rule(rule, values, refs)
    _budget(out, definition, evidence, now=now, freshness_max_s=policy.freshness_max_s)
    deadline_s = definition.approval_deadline_s if state is State.PROMOTION_PENDING_APPROVAL else policy.deadline_s
    return out.result(state, now >= verified_at + deadline_s, definition.policy_sha256)


def _readings(out: _Collector, rule: Rule, evidence: TrafficEvidence, policy: StagePolicy, *, verified_at: float,
              now: float) -> tuple[dict[str, float | None], tuple[str, ...]]:
    """The rule's per-arm values; a stale sample is HOLD and reads as missing."""
    if rule.metric == DERIVED_FALLBACK_RATE:
        return {CANDIDATE: _fallback_rate(evidence), CONTROL: None}, (evidence.counts_ref,)
    values: dict[str, float | None] = {}
    refs: list[str] = []
    for arm, sample in evidence.metrics.get(rule.metric, {}).items():
        refs.append(sample.ref)
        if _stale(sample, verified_at=verified_at, now=now, freshness_max_s=policy.freshness_max_s):
            out.add(rule.category.value, "STALE_METRIC", Decision.HOLD, f"{rule.metric}[{arm}] is stale", sample.ref)
            values[arm] = None
        else:
            values[arm] = sample.value
    return values, tuple(refs)


def _valid_reference(rule: Rule, control: float | None, served: bool, healthy: bool) -> bool:
    if not (served and healthy and _finite(control)):
        return False
    return rule.comparator is not Comparator.RATIO_TO_CONTROL_MAX or float(control) > 0


def _attribution(out: _Collector, evidence: TrafficEvidence, weights: Mapping[str, int]) -> None:
    for arm in ARMS:
        if weights[arm] == 0 and evidence.new_units.get(arm, 0) > 0:
            out.add(Category.ATTRIBUTION.value, "ZERO_WEIGHT_LEAK", Decision.FAIL,
                    f"{evidence.new_units[arm]} new units were assigned to the 0 % arm {arm}", evidence.counts_ref)
    for count in evidence.served:
        if count.requests <= 0:
            continue
        if count.cohort == "new" and weights.get(count.assigned_arm, 0) == 0:
            out.add(Category.ATTRIBUTION.value, "ZERO_WEIGHT_LEAK", Decision.FAIL,
                    f"new requests assigned to the 0 % arm {count.assigned_arm}", evidence.counts_ref)
        if count.fallback and count.served_arm != CONTROL:
            out.add(Category.FALLBACK.value, "FALLBACK_NOT_TO_CONTROL", Decision.FAIL,
                    f"fallback served by {count.served_arm}", evidence.counts_ref)
        if not count.fallback and count.served_arm != count.assigned_arm:
            out.add(Category.ATTRIBUTION.value, "MISATTRIBUTED", Decision.FAIL,
                    f"{count.requests} requests assigned {count.assigned_arm} were served by {count.served_arm}",
                    evidence.counts_ref)
    if evidence.version_mismatches:
        out.add(Category.ATTRIBUTION.value, "VERSION_MISMATCH", Decision.FAIL,
                f"{evidence.version_mismatches} responses carried a version other than the arm identity",
                evidence.counts_ref)


def _fallback_rate(evidence: TrafficEvidence) -> float | None:
    """Fallback share of requests assigned to the candidate (new and sticky). None without any."""

    assigned = sum(c.requests for c in evidence.served if c.assigned_arm == CANDIDATE)
    fallback = sum(c.requests for c in evidence.served if c.assigned_arm == CANDIDATE and c.fallback)
    return None if assigned == 0 else fallback / assigned


def candidate_successes(evidence: TrafficEvidence) -> int:
    """Requests the candidate itself served; a fallback answered by the control is never one of them."""

    return sum(c.requests for c in evidence.served
               if c.assigned_arm == CANDIDATE and c.served_arm == CANDIDATE and not c.fallback)


def _budget(out: _Collector, definition: ExperimentDefinition, evidence: TrafficEvidence, *, now: float,
            freshness_max_s: float) -> None:
    elapsed = now - evidence.experiment_started_at
    if elapsed > definition.budget.max_total_duration_s:
        out.add(Category.RESOURCE_COST.value, "BUDGET_EXCEEDED", Decision.FAIL,
                f"experiment ran {elapsed:.0f}s of {definition.budget.max_total_duration_s:.0f}s")
    for name, limit in definition.budget.limits.items():
        sample = evidence.usage.get(name)
        if sample is None or not _finite(sample.value) or now - sample.observed_at > freshness_max_s:
            out.add(Category.RESOURCE_COST.value, "MISSING_USAGE", Decision.HOLD, f"no fresh usage for {name}",
                    sample.ref if sample else "")
        elif sample.value > limit:
            out.add(Category.RESOURCE_COST.value, "BUDGET_EXCEEDED", Decision.FAIL,
                    f"{name} used {sample.value:.6g} of {limit:.6g}", sample.ref)


def evaluate(definition: ExperimentDefinition, state: State, *, verified_at: float, now: float,
             traffic: TrafficEvidence | None = None,
             artifacts: Mapping[str, OfflineArtifact] | None = None) -> GateResult:
    if state is State.OFFLINE_EVAL:
        return evaluate_offline(definition, artifacts or {}, verified_at=verified_at, now=now)
    if traffic is None:
        raise TransitionError(f"{state.value} needs traffic evidence")
    if state is not State.PREPARED and state not in TRAFFIC_STAGES and state is not State.PROMOTION_PENDING_APPROVAL:
        raise TransitionError(f"{state.value} is not gated")
    return evaluate_traffic(definition, state, traffic, verified_at=verified_at, now=now)
