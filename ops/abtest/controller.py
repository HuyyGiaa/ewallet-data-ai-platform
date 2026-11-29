"""A/B controller (AB-2.3): one idempotent reconciliation tick, shared by the ML, LLM and Agent experiments.

A tick reads the experiment from PostgreSQL (ops/abtest/store.py), the evidence of its current stage through
an ``EvidenceReader``, evaluates it with the AB-2.1 evaluator and records the outcome through the AB-2.2 store:
a gate decision, and at most one release-action *proposal*. It never touches a runtime, never approves,
never claims or executes an action, and never promotes: PROMOTE and RESTORE wait for the owner, every other
proposal waits for an approval or an accepted envelope, and an executor (AB-2.4) does the work.

What a tick does, in order:

1. ``expire_claims``: a claim whose lease ran out without a report becomes UNKNOWN → RECONCILE_REQUIRED.
2. Blocking states stop the tick: REGISTERED (no policy approval), RECONCILE_REQUIRED, ROLLBACK_FAILED,
   RESTORE_FAILED; terminal states and PROMOTED_AND_VERIFIED are a no-op.
3. An open action: REPORTED → FINALIZE (the store judges the executor's readback; nothing is fabricated);
   CLAIMED → wait. PROPOSED/APPROVED stays valid and is evaluated around (a FAIL withdraws it).
4. ROLLBACK_PENDING without an open action → propose the ROLLBACK (target: the immutable baseline).
5. A gated state → read evidence → evaluate → ``store.decide`` with CAS on the version that was read and
   decision de-duplication → propose the next forward action if the decision allows it.

Evidence that is missing, stale, malformed, ambiguous or simply not instrumented yet is a HOLD with a reason;
the approved deadlines still apply to it, so a HOLD becomes an EVIDENCE_TIMEOUT (or APPROVAL_TIMEOUT) rollback
instead of waiting forever. No threshold or default exists here: every number comes from the approved policy.

Prometheus. ``PrometheusEvidenceReader`` uses ``ops.experiments.prom_readback.http_json``. Each value query is
paired with an ``observed`` query (normally ``timestamp(<same selector>)``) giving the time the underlying
sample was observed; the instant-query evaluation time is never used as an observation time. Every series
must carry the labels the contract needs, label sets must be unique, values finite, timestamps not in the
future; otherwise the reader raises ``EvidenceUnavailable`` and the tick HOLDs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import math
import time
from typing import Any, Callable, Mapping, Protocol, Sequence
from urllib.parse import urlencode

from ops.abtest import store
from ops.abtest.evaluate import (GateResult, OfflineArtifact, Reason, Sample, ServedCount, TrafficEvidence,
                                 evaluate_offline, evaluate_traffic)
from ops.abtest.policy import Category
from ops.abtest.state import (CANDIDATE, CONTROL, FORWARD, ActionKind, Decision, State, TerminalReason,
                              TransitionError)
from ops.experiments.prom_readback import http_json

ARMS = (CONTROL, CANDIDATE)
GATED = frozenset({State.OFFLINE_EVAL, State.PREPARED, State.CANARY_10, State.AB_50, State.VERIFY_100,
                   State.PROMOTION_PENDING_APPROVAL})


class EvidenceUnavailable(RuntimeError):
    """The evidence for this window cannot be used (missing, stale, malformed, ambiguous, not instrumented)."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code, self.detail = code, detail


class EvidenceReader(Protocol):
    def offline_artifacts(self, exp: store.Experiment) -> Mapping[str, OfflineArtifact]:
        """Hashed offline evaluation artifacts, with ``verified_sha256`` recomputed over their bytes."""
        ...

    def traffic(self, exp: store.Experiment, window: Mapping[str, Any], *, now: float) -> TrafficEvidence:
        """The evidence of the open, runtime-verified window."""
        ...


class RuntimePlanner(Protocol):
    """Read-only, runtime-specific planning (AB-3/4/5): it never mutates a runtime."""

    def target_runtime(self, exp: store.Experiment, target: State) -> Mapping[str, Any]:
        """The runtime a forward action must reach (what readback will be compared with)."""
        ...

    def current_revision(self, exp: store.Experiment) -> Mapping[str, Any]:
        """The runtime revision observed now (the precondition of the next mutation)."""
        ...


class TickStatus(str, Enum):
    BLOCKED = "BLOCKED"                        # a precondition is missing; nothing was proposed
    HOLD = "HOLD"                              # evidence not sufficient yet; nothing moves
    PROPOSED = "PROPOSED"                      # a forward action proposal exists (awaits approval)
    AWAITING_APPROVAL = "AWAITING_APPROVAL"    # PROMOTION_PENDING_APPROVAL: the owner decides
    ROLLBACK_PROPOSED = "ROLLBACK_PROPOSED"
    REJECTED = "REJECTED"                      # rejected before traffic (CLEANUP proposed when deployed)
    WAITING_ACTION = "WAITING_ACTION"          # an open action is approved, claimed or awaiting approval
    FINALIZED = "FINALIZED"                    # a reported action was finalized from its readback
    DEFERRED = "DEFERRED"                      # a FAIL was recorded; a claimed action must resolve first
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    STALE = "STALE"                            # the experiment moved during the tick; re-read next tick
    TERMINAL = "TERMINAL"


@dataclass(frozen=True)
class TickResult:
    experiment: str
    status: TickStatus
    state_before: State
    state_after: State
    decision: Decision | None = None
    decision_id: int | None = None
    duplicate_decision: bool = False
    action_id: str | None = None
    reasons: tuple[str, ...] = ()


def _codes(result: GateResult) -> tuple[str, ...]:
    return tuple(f"{r.decision.value}:{r.category}:{r.code}" for r in result.reasons if r.decision is not Decision.PASS)


def _unavailable(exp: store.Experiment, state: State, *, verified_at: float, deadline_at: float, now: float,
                 error: EvidenceUnavailable) -> GateResult:
    """A HOLD for evidence that cannot be used; the approved deadline still applies."""

    expired = now >= deadline_at
    reason = None
    if expired:
        reason = TerminalReason.APPROVAL_TIMEOUT if state is State.PROMOTION_PENDING_APPROVAL \
            else TerminalReason.EVIDENCE_TIMEOUT
    return GateResult(state, Decision.HOLD,
                      (Reason(Category.EVIDENCE.value, error.code, Decision.HOLD, error.detail),),
                      expired, reason, exp.definition.policy_sha256)


def tick(conn: Any, key: str, *, reader: EvidenceReader, controller_id: str, planner: RuntimePlanner | None = None,
         clock: Callable[[], float] = time.time) -> TickResult:
    """One reconciliation tick for one experiment. Safe to repeat and to run concurrently."""

    expired = store.expire_claims(conn, key)
    exp = store.load(conn, key)
    before = exp.state
    if expired:
        return TickResult(key, TickStatus.RECONCILE_REQUIRED, before, exp.state,
                          reasons=(f"claim lease of {expired[0]} expired without a report: outcome UNKNOWN",))
    if before is State.REGISTERED:
        return TickResult(key, TickStatus.BLOCKED, before, before, reasons=("the policy is not approved",))
    if before is State.RECONCILE_REQUIRED:
        return TickResult(key, TickStatus.RECONCILE_REQUIRED, before, before,
                          reasons=("an action outcome is UNKNOWN or unsafe: reconcile from a read-only readback",))
    if before in (State.ROLLBACK_FAILED, State.RESTORE_FAILED):
        return TickResult(key, TickStatus.BLOCKED, before, before, reasons=(f"{before.value}: manual recovery",))

    open_row = store.open_action(conn, key)
    if open_row is not None and open_row["status"] == "REPORTED":
        effect = store.finalize(conn, str(open_row["id"]), controller_id=controller_id)
        return TickResult(key, TickStatus.FINALIZED, before, effect.state, action_id=str(open_row["id"]),
                          reasons=(f"{open_row['kind']} finalized from its reported readback",))
    if open_row is not None and open_row["status"] in ("CLAIMED", "UNKNOWN"):
        return TickResult(key, TickStatus.WAITING_ACTION, before, before, action_id=str(open_row["id"]),
                          reasons=(f"{open_row['kind']} is {open_row['status']}: not overridden, not retried",))
    if before in (State.REJECTED, State.ROLLED_BACK, State.RESTORED_AFTER_ACCEPTANCE, State.PROMOTED_AND_VERIFIED):
        if open_row is not None:
            return TickResult(key, TickStatus.WAITING_ACTION, before, before, action_id=str(open_row["id"]),
                              reasons=(f"{open_row['kind']} is {open_row['status']}",))
        return TickResult(key, TickStatus.TERMINAL, before, before)
    if before is State.ROLLBACK_PENDING:
        if open_row is not None:
            return TickResult(key, TickStatus.WAITING_ACTION, before, before, action_id=str(open_row["id"]),
                              reasons=(f"{open_row['kind']} is {open_row['status']}",))
        if planner is None:
            return TickResult(key, TickStatus.BLOCKED, before, before,
                              reasons=("a rollback needs the current runtime revision (no runtime planner)",))
        action = store.propose(conn, key, ActionKind.ROLLBACK, target_runtime={"baseline": True},
                               expected_runtime_revision=planner.current_revision(exp), proposed_by=controller_id)
        return TickResult(key, TickStatus.ROLLBACK_PROPOSED, before, before, action_id=action,
                          reasons=("rollback to the baseline snapshot proposed",))
    if before not in GATED:   # pragma: no cover - every state is handled above
        return TickResult(key, TickStatus.BLOCKED, before, before, reasons=(f"{before.value} is not gated",))

    now = clock()
    result = _gate(conn, exp, reader, now=now)
    if isinstance(result, TickResult):
        return result
    try:
        decided = store.decide(conn, key, result, controller_id=controller_id,
                               current_runtime_revision=planner.current_revision(exp) if planner else None,
                               expected_version=exp.version, dedupe=True)
    except store.StaleVersion as error:
        return TickResult(key, TickStatus.STALE, before, before, result.decision, reasons=(str(error),))
    effect = decided.effect
    common = dict(decision=result.decision, decision_id=decided.decision_id, duplicate_decision=decided.duplicate)
    if decided.deferred:
        return TickResult(key, TickStatus.DEFERRED, before, before, action_id=str(open_row["id"]) if open_row else None,
                          reasons=("FAIL recorded; the claimed action must be finalized or reconciled first",
                                   *_codes(result)), **common)
    if effect.state is State.ROLLBACK_PENDING:
        status = TickStatus.ROLLBACK_PROPOSED if decided.action_id else TickStatus.BLOCKED
        why = (f"{effect.reason.value if effect.reason else 'FAIL'}: rollback to the baseline snapshot",
               *(() if decided.action_id else ("rollback not proposed: no current runtime revision",)), *_codes(result))
        return TickResult(key, status, before, effect.state, action_id=decided.action_id, reasons=why, **common)
    if effect.state is State.REJECTED:
        why = (f"rejected: {effect.reason.value if effect.reason else 'FAIL'}",
               *((f"cleanup blocked: exposure {decided.cleanup_blocked}",) if decided.cleanup_blocked else ()),
               *_codes(result))
        return TickResult(key, TickStatus.REJECTED, before, effect.state, action_id=decided.action_id, reasons=why,
                          **common)
    if effect.state is State.PROMOTION_PENDING_APPROVAL:
        return TickResult(key, TickStatus.AWAITING_APPROVAL, before, effect.state,
                          reasons=("promotion waits for an explicit owner approval",), **common)
    if result.decision is Decision.PASS and effect.propose in (ActionKind.PREPARE, ActionKind.SET_WEIGHTS):
        if open_row is not None:   # the same forward intent is already pending: never a second one
            return TickResult(key, TickStatus.WAITING_ACTION, before, before, action_id=str(open_row["id"]),
                              reasons=(f"{open_row['kind']} is {open_row['status']}",), **common)
        if planner is None:
            return TickResult(key, TickStatus.BLOCKED, before, before,
                              reasons=("PASS, but no runtime planner can describe the next target",), **common)
        target = FORWARD[before][1]
        try:
            action = store.propose(conn, key, effect.propose, target_runtime=planner.target_runtime(exp, target),
                                   expected_runtime_revision=planner.current_revision(exp), proposed_by=controller_id)
        except (TransitionError, store.StoreError) as error:
            return TickResult(key, TickStatus.BLOCKED, before, before, reasons=(f"proposal refused: {error}",), **common)
        return TickResult(key, TickStatus.PROPOSED, before, before, action_id=action,
                          reasons=(f"{effect.propose.value} to {target.value} proposed",), **common)
    if before is State.PROMOTION_PENDING_APPROVAL:
        return TickResult(key, TickStatus.AWAITING_APPROVAL, before, before,
                          reasons=("promotion waits for an explicit owner approval", *_codes(result)), **common)
    return TickResult(key, TickStatus.HOLD, before, before, reasons=_codes(result) or ("HOLD",), **common)


def _gate(conn: Any, exp: store.Experiment, reader: EvidenceReader, *, now: float) -> GateResult | TickResult:
    state = exp.state
    if state is State.OFFLINE_EVAL:
        started = exp.policy_approved_at
        if started is None:
            return TickResult(exp.key, TickStatus.BLOCKED, state, state, reasons=("policy approval time is missing",))
        try:
            artifacts = reader.offline_artifacts(exp)
        except EvidenceUnavailable as error:
            policy = exp.definition.stages[State.OFFLINE_EVAL]
            return _unavailable(exp, state, verified_at=started, deadline_at=started + policy.deadline_s, now=now,
                                error=error)
        return evaluate_offline(exp.definition, artifacts, verified_at=started, now=now)
    window = store.open_window(conn, exp.key)
    if window is None or window["stage"] != state.value:
        return TickResult(exp.key, TickStatus.BLOCKED, state, state,
                          reasons=("no open runtime-verified window for this stage",))
    verified_at = window["verified_at"].timestamp()
    try:
        evidence = reader.traffic(exp, window, now=now)
    except EvidenceUnavailable as error:
        return _unavailable(exp, state, verified_at=verified_at, deadline_at=window["deadline_at"].timestamp(), now=now,
                            error=error)
    return evaluate_traffic(exp.definition, state, evidence, verified_at=verified_at, now=now)


# --------------------------------------------------------------------------------------------- Prometheus

@dataclass(frozen=True)
class SeriesQuery:
    """A PromQL value query and its observation-time companion (``timestamp(...)`` of the same selector).

    ``$experiment`` and ``$range`` (seconds since the window's verified_at) are substituted before the query.
    """

    value: str
    observed: str


@dataclass(frozen=True)
class TrafficQueries:
    """The telemetry contract, per experiment kind (provided by AB-3/4/5 once instrumented).

    * ``new_units``: label ``arm``; independent units first assigned in the window (not requests);
    * ``served``: labels ``cohort`` (new|sticky), ``assigned_arm``, ``served_arm``, ``fallback`` (true|false);
    * both count queries must be bounded by the window through ``$range`` (e.g. ``increase(...[$range])``): a
      raw cumulative counter is refused, because a recent sample timestamp only proves the series was
      scraped, not that anything new happened in the window. A flat counter then reads 0 new units and the
      evaluator's sample floor HOLDs;
    * ``version_mismatches``: one series;
    * ``metrics``: label ``arm``; ``usage``: one series each (resource and cost).
    """

    new_units: SeriesQuery
    served: SeriesQuery
    version_mismatches: SeriesQuery
    metrics: Mapping[str, SeriesQuery] = field(default_factory=dict)
    usage: Mapping[str, SeriesQuery] = field(default_factory=dict)


Fetch = Callable[[str], Any]


def _promql(template: str, exp: store.Experiment, range_seconds: int) -> str:
    return template.replace("$experiment", exp.key.replace("\\", "\\\\").replace('"', '\\"')) \
        .replace("$range", f"{max(range_seconds, 1)}s")


def instant_vector(fetch: Fetch, base: str, query: str, *, at: float,
                   labels: Sequence[str]) -> dict[tuple[str, ...], float]:
    """One instant query → {label values: value}. Strict: success, vector, labels present, unique, finite."""

    try:
        body = fetch(f"{base}/api/v1/query?" + urlencode({"query": query, "time": at}))
    except (OSError, ValueError) as error:
        raise EvidenceUnavailable("QUERY_ERROR", f"{type(error).__name__}") from error
    if not isinstance(body, Mapping) or body.get("status") != "success" \
            or not isinstance(body.get("data"), Mapping) or body["data"].get("resultType") != "vector":
        raise EvidenceUnavailable("MALFORMED_RESPONSE", f"{query!r} did not return an instant vector")
    rows: dict[tuple[str, ...], float] = {}
    for item in body["data"].get("result") or []:
        metric, value = item.get("metric") or {}, item.get("value")
        key = tuple(str(metric.get(name, "")) for name in labels)
        if not all(key):
            raise EvidenceUnavailable("MISSING_LABELS", f"{query!r} returned a series without {list(labels)}")
        if key in rows:
            raise EvidenceUnavailable("AMBIGUOUS_SERIES", f"{query!r} returned two series for {dict(zip(labels, key))}")
        try:
            number = float(value[1])
        except (TypeError, ValueError, IndexError) as error:
            raise EvidenceUnavailable("MALFORMED_VALUE", f"{query!r} returned a non-numeric value") from error
        if not math.isfinite(number):
            raise EvidenceUnavailable("MALFORMED_VALUE", f"{query!r} returned a non-finite value")
        rows[key] = number
    return rows


@dataclass(frozen=True)
class PrometheusEvidenceReader:
    """Traffic evidence from Prometheus with explicit observation times. Offline artifacts are not read here."""

    base: str
    queries: TrafficQueries | None
    fetch: Fetch = http_json

    def offline_artifacts(self, exp: store.Experiment) -> Mapping[str, OfflineArtifact]:
        raise EvidenceUnavailable("NO_ARTIFACT_READER", "offline artifacts are read by a hashed artifact reader")

    def _series(self, spec: SeriesQuery, exp: store.Experiment, *, at: float, range_s: int,
                labels: Sequence[str]) -> dict[tuple[str, ...], tuple[float, float]]:
        values = instant_vector(self.fetch, self.base, _promql(spec.value, exp, range_s), at=at, labels=labels)
        observed = instant_vector(self.fetch, self.base, _promql(spec.observed, exp, range_s), at=at, labels=labels)
        if not values:
            raise EvidenceUnavailable("EMPTY", f"{spec.value!r} returned no series")
        if set(values) != set(observed):
            raise EvidenceUnavailable("MISSING_OBSERVATION_TIME", f"{spec.value!r} and its observation times differ")
        for key, stamp in observed.items():
            if stamp > at:
                raise EvidenceUnavailable("FUTURE_OBSERVATION", f"{spec.value!r} has an observation after the query")
        return {key: (values[key], observed[key]) for key in values}

    def traffic(self, exp: store.Experiment, window: Mapping[str, Any], *, now: float) -> TrafficEvidence:
        if self.queries is None:
            raise EvidenceUnavailable("TELEMETRY_NOT_INSTRUMENTED",
                                      f"no telemetry contract is configured for {exp.definition.kind.value}")
        q = self.queries
        for name, spec in (("new_units", q.new_units), ("served", q.served)):
            if "$range" not in spec.value:
                raise EvidenceUnavailable("UNBOUNDED_WINDOW", f"{name} must count only the window ($range)")
        range_s = int(now - window["verified_at"].timestamp())
        units = self._series(q.new_units, exp, at=now, range_s=range_s, labels=("arm",))
        served = self._series(q.served, exp, at=now, range_s=range_s,
                              labels=("cohort", "assigned_arm", "served_arm", "fallback"))
        mismatches = self._series(q.version_mismatches, exp, at=now, range_s=range_s, labels=())
        for (arm,) in units:
            if arm not in ARMS:
                raise EvidenceUnavailable("MALFORMED_LABELS", f"unknown arm {arm!r}")
        counts: list[ServedCount] = []
        for (cohort, assigned, served_arm, fallback), (value, _) in served.items():
            if cohort not in ("new", "sticky") or assigned not in ARMS or served_arm not in ARMS \
                    or fallback not in ("true", "false"):
                raise EvidenceUnavailable("MALFORMED_LABELS", "served series labels are outside the contract")
            counts.append(ServedCount(cohort, assigned, served_arm, fallback == "true", int(value)))  # type: ignore[arg-type]
        ref = f"prometheus:{self.base}@{now:.0f}"
        metrics: dict[str, dict[str, Sample]] = {}
        for name, spec in q.metrics.items():
            rows = self._series(spec, exp, at=now, range_s=range_s, labels=("arm",))
            metrics[name] = {arm: Sample(value, seen, f"{ref}#{name}") for (arm,), (value, seen) in rows.items()}
        usage = {}
        for name, spec in q.usage.items():
            [(value, seen)] = self._series(spec, exp, at=now, range_s=range_s, labels=()).values()
            usage[name] = Sample(value, seen, f"{ref}#{name}")
        observed = min(seen for _, seen in (*units.values(), *served.values(), *mismatches.values()))
        return TrafficEvidence(experiment_started_at=exp.policy_approved_at or window["verified_at"].timestamp(),
                               counts_observed_at=observed, counts_ref=f"{ref}#assignments",
                               new_units={arm: int(units.get((arm,), (0, 0))[0]) for arm in ARMS},
                               served=tuple(counts), version_mismatches=int(next(iter(mismatches.values()))[0]),
                               metrics=metrics, usage=usage)


__all__ = ["EvidenceReader", "EvidenceUnavailable", "PrometheusEvidenceReader", "RuntimePlanner", "SeriesQuery",
           "TickResult", "TickStatus", "TrafficQueries", "instant_vector", "tick"]
