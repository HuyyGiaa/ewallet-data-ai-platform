"""Bounded OpenTelemetry counters for the BYO agents (rubric edai-2 rows 50/51).

Exported through the shared otel-collector Prometheus exporter (namespace
``ewallet``):

``ewallet_agent_invocations_total{agent, mode, outcome}``
    Each terminal A2A task of a BYO agent.
``ewallet_llm_prompts_screened_total{agent, result}``
    Each prompt checked by the PII screen before an LLM call.
``ewallet_llm_prompt_pii_detections_total{agent, pii_type}``
    Detected PII items, by type; the values themselves are never exported.
``ewallet_agent_inflight_tasks{agent}``
    A2A tasks being executed. Agents mostly wait on the LLM and tools, so CPU hardly
    moves under load; this gauge is the signal KEDA scales on.
``ewallet_mcp_client_retries_total{agent}``
    Read-only MCP calls repeated after a transport failure.
``ewallet_agent_ab_requests_total{variant, outcome}``
    Coordinator LLM intakes per experiment variant; only an active experiment writes it.
``ewallet_agent_ab_llm_tokens_total{variant, kind}``
    Prompt and completion tokens per variant.
``ewallet_agent_ab_llm_latency_seconds{variant}``
    Time from the assigned planner call to a grounded request or a failure.
``ewallet_sandbox_delegations_inflight{specialist}``
    Coordinator delegations to a Sandbox Specialist (kagent SandboxAgent on the shared Substrate
    WorkerPool) from the first send until the delegation ends, however it ends. One per logical
    delegation: waiting for a worker and sending again do not count twice. Summed over Coordinator
    pods it is the Sandbox demand a WorkerPool autoscaler would size for (P2-D).
``ewallet_sandbox_admission_waits_total{specialist}``
    Sandbox delegations refused for capacity (kagent: the WorkerPool has no free worker), one per
    refusal, including the last one when the wait budget runs out. A2A Gateway rate limiting (429)
    and every other failure are not counted.

Every label value comes from a closed set, so cardinality is fixed (at most 2
agents x 2 modes x 4 outcomes, etc.). Without a configured MeterProvider the
OpenTelemetry API is a no-op.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator, Literal

from opentelemetry import metrics

from ai_platform.llm_agent.agent_ab import VARIANTS
from ai_platform.llm_agent.prompt_safety import PII_TYPES, ScreenResult

Agent = Literal["fraud-coordinator", "feature-rag-specialist"]
Mode = Literal["typed", "natural-language"]
Outcome = Literal["completed", "rejected", "failed", "cancelled"]

AGENTS = frozenset({"fraud-coordinator", "feature-rag-specialist", "drift-specialist"})
MODES = frozenset({"typed", "natural-language"})
OUTCOMES = frozenset({"completed", "rejected", "failed", "cancelled"})
SANDBOX_SPECIALISTS = frozenset({"feature-rag-specialist", "drift-specialist"})

_meter = metrics.get_meter("ewallet.agent")
_invocations = _meter.create_counter(
    "agent_invocations_total", unit="1", description="Terminal A2A tasks per BYO agent",
)
_screened = _meter.create_counter(
    "llm_prompts_screened_total", unit="1", description="Prompts screened for PII before an LLM call",
)
_pii = _meter.create_counter(
    "llm_prompt_pii_detections_total", unit="1", description="PII items masked before an LLM call",
)
_inflight = _meter.create_up_down_counter(
    "agent_inflight_tasks", unit="1", description="A2A tasks being executed per BYO agent",
)
_mcp_retries = _meter.create_counter(
    "mcp_client_retries_total", unit="1", description="Read-only MCP calls repeated after a transport failure",
)
_sandbox_inflight = _meter.create_up_down_counter(
    "sandbox_delegations_inflight", unit="1",
    description="Coordinator delegations to a Sandbox Specialist that have not ended",
)
_sandbox_waits = _meter.create_counter(
    "sandbox_admission_waits_total", unit="1",
    description="Sandbox delegations refused because the WorkerPool had no free worker",
)


_ab_requests = _meter.create_counter(
    "agent_ab_requests_total", unit="1", description="Coordinator LLM intakes per experiment variant",
)
_ab_tokens = _meter.create_counter(
    "agent_ab_llm_tokens_total", unit="1", description="LLM tokens per experiment variant",
)
_ab_latency = _meter.create_histogram(
    "agent_ab_llm_latency_seconds", unit="s", description="LLM intake latency per experiment variant",
)

AB_OUTCOMES = frozenset({"selected", "no_tool", "invalid_tool", "invalid_arguments", "llm_error"})
_AB_FAILURES = {
    "unsupported_request": "no_tool",
    "unauthorized_tool": "invalid_tool",
    "multiple_tool_calls": "invalid_tool",
    # workflow mode: the LLM left out a tool the request needs — a tool-selection failure, never a serving error
    "incomplete_tool_selection": "invalid_tool",
    "llm_invalid_response": "invalid_tool",
    "invalid_tool_arguments": "invalid_arguments",
    "ungrounded_argument": "invalid_arguments",
    "ambiguous_identifier": "invalid_arguments",
    "missing_or_ambiguous_field": "invalid_arguments",
}


def ab_outcome(failure_code: str | None) -> str:
    """Map an intake failure code onto the bounded outcome set."""
    if failure_code is None:
        return "selected"
    return _AB_FAILURES.get(failure_code, "llm_error")


def record_agent_ab(
    variant: str,
    outcome: str,
    *,
    latency_seconds: float,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
) -> None:
    """Count one intake of an experiment variant."""
    _check(variant, frozenset(VARIANTS), "variant")
    _check(outcome, AB_OUTCOMES, "outcome")
    _ab_requests.add(1, {"variant": variant, "outcome": outcome})
    _ab_latency.record(latency_seconds, {"variant": variant})
    _ab_tokens.add(prompt_tokens, {"variant": variant, "kind": "prompt"})
    _ab_tokens.add(completion_tokens, {"variant": variant, "kind": "completion"})


# ---- AB-4 LLM inference A/B (AB-2 TrafficQueries contract; arm labels are the controller's control/candidate)
LLM_AB_ARMS = ("control", "candidate")
LLM_AB_COHORTS = ("new", "sticky", "unknown")
# success: a grounded tool selection; no_tool: a correct refusal path; the rest are failures. Infrastructure
# failures (timeout, rate_limited, unavailable, invalid_response, store_error) are the error-rate numerator.
LLM_AB_OUTCOMES = frozenset({"success", "no_tool", "invalid_tool", "invalid_arguments", "timeout", "rate_limited",
                             "unavailable", "invalid_response", "store_error", "other_error"})
LLM_AB_LATENCY_BUCKETS_S = (0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0, 60.0, 90.0, 120.0, 180.0)
_llm_requests = _meter.create_counter(
    "llm_ab_requests_total", unit="1",
    description="Coordinator LLM intakes per experiment: cohort, assigned arm, served arm, fallback, outcome",
)
_llm_new_units = _meter.create_counter(
    "llm_ab_new_units_total", unit="1", description="Conversations assigned for the first time",
)
_llm_mismatches = _meter.create_counter(
    "llm_ab_version_mismatches_total", unit="1",
    description="Answers from the right gateway route carrying another served model",
)
_llm_tokens = _meter.create_counter(
    "llm_ab_tokens_total", unit="1", description="LLM tokens per served arm",
)
_llm_latency = _meter.create_histogram(
    "llm_ab_latency_seconds", unit="s", description="LLM intake latency per served arm",
    explicit_bucket_boundaries_advisory=LLM_AB_LATENCY_BUCKETS_S,
)


def llm_ab_outcome(failure_code: str | None, http_status: int | None = None, backend: str = "") -> str:
    """Map an intake result onto the bounded LLM A/B outcome set.

    ``rate_limited`` is the gateway's own 429 (its token/request budget: no backend route answered, so no route
    label) — a capacity limit the policy HOLDs on, never a model failure. A 429 that a backend route returned is a
    serving error (``unavailable``), like a 503. A gateway 504 is the route's backend timeout, which fires before
    the Coordinator's own deadline."""
    if failure_code is None:
        return "success"
    if failure_code == "llm_timeout" or (failure_code == "llm_unavailable" and http_status == 504):
        return "timeout"
    if failure_code == "llm_unavailable":
        return "rate_limited" if http_status == 429 and not backend else "unavailable"
    if failure_code in ("llm_invalid_response", "llm_response_too_large"):
        return "invalid_response"
    mapped = _AB_FAILURES.get(failure_code)
    return {"no_tool": "no_tool", "invalid_tool": "invalid_tool", "invalid_arguments": "invalid_arguments"}.get(
        mapped or "", "other_error")


def initialize_llm_ab(experiment: str) -> None:
    """Create every valid series of the experiment at 0 (a first increment is then never lost)."""
    for arm in LLM_AB_ARMS:
        _llm_new_units.add(0, {"experiment": experiment, "arm": arm})
        _llm_mismatches.add(0, {"experiment": experiment, "arm": arm})
        for kind in ("prompt", "completion"):
            _llm_tokens.add(0, {"experiment": experiment, "served_arm": arm, "kind": kind})
        for served in LLM_AB_ARMS:
            if served != arm and served != "control":
                continue   # only a fallback to the control serves another arm
            for cohort in ("new", "sticky"):
                for outcome in sorted(LLM_AB_OUTCOMES):
                    _llm_requests.add(0, {"experiment": experiment, "cohort": cohort, "assigned_arm": arm,
                                          "served_arm": served, "fallback": str(served != arm).lower(),
                                          "outcome": outcome})


def record_llm_ab_new_unit(experiment: str, arm: str) -> None:
    _check(arm, frozenset(LLM_AB_ARMS), "arm")
    _llm_new_units.add(1, {"experiment": experiment, "arm": arm})


def record_llm_ab(experiment: str, *, cohort: str, assigned_arm: str, served_arm: str, fallback: bool,
                  outcome: str, latency_seconds: float, prompt_tokens: int = 0, completion_tokens: int = 0,
                  version_mismatch: bool = False) -> None:
    """Count one intake. ``served_arm`` comes from what answered (or ``unknown``), never from the plan."""
    _check(cohort, frozenset(LLM_AB_COHORTS), "cohort")
    _check(assigned_arm, frozenset(LLM_AB_ARMS), "assigned_arm")
    _check(served_arm, frozenset((*LLM_AB_ARMS, "unknown")), "served_arm")
    _check(outcome, LLM_AB_OUTCOMES, "outcome")
    _llm_requests.add(1, {"experiment": experiment, "cohort": cohort, "assigned_arm": assigned_arm,
                          "served_arm": served_arm, "fallback": str(fallback).lower(), "outcome": outcome})
    if version_mismatch and served_arm in LLM_AB_ARMS:
        _llm_mismatches.add(1, {"experiment": experiment, "arm": served_arm})
    if served_arm in LLM_AB_ARMS:
        _llm_latency.record(latency_seconds, {"experiment": experiment, "served_arm": served_arm})
        _llm_tokens.add(prompt_tokens, {"experiment": experiment, "served_arm": served_arm, "kind": "prompt"})
        _llm_tokens.add(completion_tokens, {"experiment": experiment, "served_arm": served_arm, "kind": "completion"})


def _check(value: str, allowed: frozenset[str], name: str) -> None:
    if value not in allowed:
        raise ValueError(f"{name} {value!r} is not in the bounded label set")


def record_invocation(agent: str, mode: str, outcome: str) -> None:
    _check(agent, AGENTS, "agent")
    _check(mode, MODES, "mode")
    _check(outcome, OUTCOMES, "outcome")
    _invocations.add(1, {"agent": agent, "mode": mode, "outcome": outcome})


def initialize(agent: str) -> None:
    """Export every bounded series of this agent at 0 when the process starts.

    OTLP counters otherwise appear in Prometheus already holding their first
    increment, so increase()/rate() cannot see it. Starting from 0 lets
    restart-safe range queries count every event and handle the reset when a
    pod is replaced (N12 F2 preflight).
    """

    _check(agent, AGENTS, "agent")
    for mode in sorted(MODES):
        for outcome in sorted(OUTCOMES):
            _invocations.add(0, {"agent": agent, "mode": mode, "outcome": outcome})
    for result in ("clean", "pii_masked"):
        _screened.add(0, {"agent": agent, "result": result})
    for pii_type in PII_TYPES:
        _pii.add(0, {"agent": agent, "pii_type": pii_type})
    _inflight.add(0, {"agent": agent})
    _mcp_retries.add(0, {"agent": agent})
    if agent == "fraud-coordinator":
        for specialist in sorted(SANDBOX_SPECIALISTS):
            _sandbox_inflight.add(0, {"specialist": specialist})
            _sandbox_waits.add(0, {"specialist": specialist})


@contextmanager
def track_inflight(agent: str) -> Iterator[None]:
    """Count one A2A task as in flight for the duration of the block."""

    _check(agent, AGENTS, "agent")
    _inflight.add(1, {"agent": agent})
    try:
        yield
    finally:
        _inflight.add(-1, {"agent": agent})


@contextmanager
def track_sandbox_delegation(specialist: str) -> Iterator[None]:
    """Count one logical Sandbox delegation as in flight until the block exits, however it exits."""

    _check(specialist, SANDBOX_SPECIALISTS, "specialist")
    _sandbox_inflight.add(1, {"specialist": specialist})
    try:
        yield
    finally:
        _sandbox_inflight.add(-1, {"specialist": specialist})


def record_sandbox_admission_wait(specialist: str) -> None:
    """Count one capacity refusal of a Sandbox delegation."""

    _check(specialist, SANDBOX_SPECIALISTS, "specialist")
    _sandbox_waits.add(1, {"specialist": specialist})


def record_mcp_retry(agent: str) -> None:
    """Count one repeated MCP call."""

    _check(agent, AGENTS, "agent")
    _mcp_retries.add(1, {"agent": agent})


class InflightTrackingExecutor:
    """Wrap an A2A executor so every task shows up in the in-flight gauge."""

    def __init__(self, agent: str, delegate) -> None:
        _check(agent, AGENTS, "agent")
        self._agent = agent
        self._delegate = delegate

    async def execute(self, context, event_queue) -> None:
        """Run the wrapped task while counting it."""

        with track_inflight(self._agent):
            await self._delegate.execute(context, event_queue)

    async def cancel(self, context, event_queue) -> None:
        """Forward cancellation unchanged."""

        await self._delegate.cancel(context, event_queue)


def record_prompt_screen(agent: str, result: ScreenResult) -> None:
    _check(agent, AGENTS, "agent")
    _screened.add(1, {"agent": agent, "result": "pii_masked" if result.detected else "clean"})
    for pii_type in PII_TYPES:
        count = result.counts.get(pii_type, 0)
        if count:
            _pii.add(count, {"agent": agent, "pii_type": pii_type})
