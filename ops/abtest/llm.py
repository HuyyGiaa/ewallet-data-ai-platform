"""AB-4: the LLM inference (Coordinator → agentgateway → vLLM) adapters of the AB-2 controller.

* ``llm_queries`` — the AB-2.3 ``TrafficQueries`` contract on the Coordinator's ``llm_ab_*`` series, exported by
  OTLP to the otel-collector (Prometheus namespace ``ewallet``, scrape job ``otel-collector`` as on GKE). Counts
  are window-bounded sums over every Coordinator replica (``service_instance_id`` keeps replicas apart), with
  series born inside the window counted in full (``_window``). ``served_arm`` is what *answered* (backend ``model`` + gateway route label), never the plan; an
  answer that matches no arm is ``unknown`` and the reader refuses it (HOLD).
* Backend metrics come from the backends' own scrape (job ``llm-backends`` with a static ``arm`` label):
  ``backend_up`` (the PREPARED gate: the candidate serves no traffic yet), ``ttft_p95_s`` from vLLM's
  ``time_to_first_token_seconds`` and ``gpu_oom_events``. Their observation time is the target's last scrape
  attempt (``up``), so a backend that went down is a fresh ``backend_up`` 0 (FAIL), not a stale series (HOLD).
* ``runtime_document`` / ``LlmPlanner`` — the runtime FINALIZE compares: the Coordinator's experiment, revision,
  salt, per-arm alias / expected served identity / weight / sampling, and the pinned system prompt. Stage
  targets keep the baseline's prompt pin and the policy's served names, so a changed prompt, alias or model
  behind a route mid-experiment is drift, never VERIFIED.
* ``offline_artifact`` — the labelled paired evaluation (``ops.experiments.agent_ab_eval`` records) as an AB-2
  offline artifact bound to the identities that actually answered.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any, Callable, Mapping, Sequence

from ops.abtest import store
from ops.abtest.controller import EvidenceUnavailable, PrometheusEvidenceReader, SeriesQuery, TrafficQueries
from ops.abtest.evaluate import CANDIDATE, CONTROL, TrafficEvidence
from ops.abtest.ml import HashedArtifactReader
from ops.abtest.state import STAGE_WEIGHTS, State
from ops.experiments.ab_stats import percentile

INFRA_ERRORS = "timeout|unavailable|invalid_response|store_error|other_error"   # serving errors
RATE_LIMITED = "rate_limited"   # the gateway's own 429 (budget): its own metric, HOLD by policy, never hidden


def window_count(series: str) -> str:
    """The count of a cumulative series over the window. A series that existed at the window start counts its
    ``increase()``; one born inside the window (a new Coordinator instance: every stage change restarts it, and
    an OTel histogram cannot be zero-initialised) counts its whole value, since a new instance starts at 0 —
    ``increase()`` alone drops everything a series held at its first scrape. The whole value is taken ONLY for a
    series born inside the window: in a window shorter than two scrapes ``increase()`` is empty, and an older
    series must then count nothing (the sample floor HOLDs), never its lifetime total (AB-5: a 2 s window counted
    earlier sticky conversations as new and FAILed with ZERO_WEIGHT_LEAK)."""
    return f"((increase({series}[$range]) and ({series} offset $range)) or ({series} unless ({series} offset $range)))"


def _by(expr: str, label: str = "served_arm") -> str:
    return f'sum by (arm) (label_replace({expr}, "arm", "$1", "{label}", "(.*)"))'


def llm_queries(*, coordinator_job: str = "otel-collector", backend_job: str = "llm-backends") -> TrafficQueries:
    e = f'experiment="$experiment",job="{coordinator_job}"'
    requests = window_count(f"ewallet_llm_ab_requests_total{{{e}}}")
    errors = window_count(f'ewallet_llm_ab_requests_total{{{e},outcome=~"{INFRA_ERRORS}"}}')
    invalid = window_count(f'ewallet_llm_ab_requests_total{{{e},outcome=~"invalid_tool|invalid_arguments"}}')
    limited = window_count(f'ewallet_llm_ab_requests_total{{{e},outcome="{RATE_LIMITED}"}}')
    has_requests = f"({_by(requests)} > 0)"
    has_latency = f"({_by(window_count(f'ewallet_llm_ab_latency_seconds_count{{{e}}}'))} > 0)"
    ts_served = f'max by (arm) (label_replace(timestamp(ewallet_llm_ab_requests_total{{{e}}}), "arm", "$1", "served_arm", "(.*)"))'
    b = f'job="{backend_job}"'
    scraped = f"max by (arm) (timestamp(up{{{b}}}))"    # every scrape attempt, also of a target that is down
    oom = f"sum by (arm) (increase(ewallet_llm_backend_oom_total{{{b}}}[$range]))"
    has_ttft = f"(sum by (arm) (increase(vllm:time_to_first_token_seconds_count{{{b}}}[$range])) > 0)"
    return TrafficQueries(
        new_units=SeriesQuery(f"sum by (arm) ({window_count(f'ewallet_llm_ab_new_units_total{{{e}}}')})",
                              f"max by (arm) (timestamp(ewallet_llm_ab_new_units_total{{{e}}}))"),
        served=SeriesQuery(
            f"sum by (cohort, assigned_arm, served_arm, fallback) ({requests}) > 0",
            f"max by (cohort, assigned_arm, served_arm, fallback) (timestamp(ewallet_llm_ab_requests_total{{{e}}})) "
            f"and on (cohort, assigned_arm, served_arm, fallback) "
            f"(sum by (cohort, assigned_arm, served_arm, fallback) ({requests}) > 0)"),
        version_mismatches=SeriesQuery(f"sum({window_count(f'ewallet_llm_ab_version_mismatches_total{{{e}}}')})",
                                       f"max(timestamp(ewallet_llm_ab_version_mismatches_total{{{e}}}))"),
        metrics={
            "error_rate": SeriesQuery(f"{_by(errors)} / {has_requests}", f"{ts_served} and on (arm) {has_requests}"),
            "rate_limited_rate": SeriesQuery(f"{_by(limited)} / {has_requests}",
                                             f"{ts_served} and on (arm) {has_requests}"),
            "invalid_tool_rate": SeriesQuery(f"{_by(invalid)} / {has_requests}",
                                             f"{ts_served} and on (arm) {has_requests}"),
            "latency_p95_s": SeriesQuery(
                "histogram_quantile(0.95, sum by (arm, le) (label_replace("
                f'{window_count(f"ewallet_llm_ab_latency_seconds_bucket{{{e}}}")}, "arm", "$1", "served_arm", "(.*)")))'
                f" and on (arm) {has_latency}",
                f'max by (arm) (label_replace(timestamp(ewallet_llm_ab_latency_seconds_count{{{e}}}), "arm", "$1", '
                f'"served_arm", "(.*)")) and on (arm) {has_latency}'),
            "backend_up": SeriesQuery(f"min by (arm) (up{{{b}}})", scraped),
            "ttft_p95_s": SeriesQuery(
                f"histogram_quantile(0.95, sum by (arm, le) (increase(vllm:time_to_first_token_seconds_bucket{{{b}}}"
                f"[$range]))) and on (arm) {has_ttft}",
                f"{scraped} and on (arm) {has_ttft}"),
            "gpu_oom_events": SeriesQuery(oom, f"{scraped} and on (arm) {oom}"),
            "completion_tokens": SeriesQuery(
                f'{_by(window_count(f"ewallet_llm_ab_tokens_total{{{e},kind=\'completion\'}}"))}',
                f'max by (arm) (label_replace(timestamp(ewallet_llm_ab_tokens_total{{{e},kind="completion"}}), "arm", '
                f'"$1", "served_arm", "(.*)"))'),
        },
    )


LLM_QUERIES = llm_queries()


def runtime_document(view: Mapping[str, Any]) -> dict[str, Any]:
    """The comparable runtime from the Coordinator's ``GET /v1/runtime`` (no stamp, counters or config hash)."""
    return {"experiment": view.get("experiment"), "revision": view.get("revision"), "salt": view.get("salt"),
            "arms": view.get("arms"), "model": view.get("model"), "request": view.get("request"),
            "prompt": view.get("prompt")}


@dataclass(frozen=True)
class Routing:
    """Deployment routing of one arm on agentgateway (not part of the AB-2 identity, which is the model)."""

    alias: str
    backend: str


@dataclass
class LlmPlanner:
    """The AB-2 ``RuntimePlanner`` for LLM inference. Read-only; ``current`` is the live runtime document."""

    current: Callable[[str], "Mapping[str, Any] | None"]
    routing: Mapping[str, Routing]
    sampling: Mapping[str, Any]          # {"temperature": t, "max_tokens": n}: shared by both arms (fairness)

    def target_runtime(self, exp: store.Experiment, target: State) -> Mapping[str, Any]:
        if target not in STAGE_WEIGHTS:
            raise EvidenceUnavailable("UNSUPPORTED_TARGET", f"the controller plans stage weights only, not {target.value}")
        weights = dict(zip((CONTROL, CANDIDATE), STAGE_WEIGHTS[target]))
        identities = {CONTROL: exp.definition.control, CANDIDATE: exp.definition.candidate}
        arms = {arm: {"alias": self.routing[arm].alias, "served_model": identities[arm].fields["served_name"],
                      "backend": self.routing[arm].backend, "weight": weights[arm], **dict(self.sampling)}
                for arm in (CONTROL, CANDIDATE)}
        return {"experiment": exp.key, "revision": target.value, "salt": exp.definition.cohort_salt, "arms": arms,
                "model": None, "request": None, "prompt": (exp.baseline_snapshot or {}).get("prompt")}

    def current_revision(self, exp: store.Experiment) -> Mapping[str, Any] | None:
        return self.current(exp.key)


@dataclass
class LlmEvidenceReader:
    """Hashed offline artifacts plus Prometheus traffic, querying only the metrics the stage's rules use."""

    artifacts: HashedArtifactReader
    prometheus: PrometheusEvidenceReader

    def offline_artifacts(self, exp: store.Experiment):
        return self.artifacts.offline_artifacts(exp)

    def traffic(self, exp: store.Experiment, window: Mapping[str, Any], *, now: float) -> TrafficEvidence:
        stage = State.VERIFY_100 if exp.state is State.PROMOTION_PENDING_APPROVAL else exp.state
        used = {rule.metric for rule in exp.definition.stages[stage].rules}
        queries = self.prometheus.queries
        if queries is not None:
            queries = replace(queries, metrics={k: v for k, v in queries.metrics.items() if k in used})
        return replace(self.prometheus, queries=queries).traffic(exp, window, now=now)


OFFLINE_METRICS = ("task_success_rate", "correct_tool_rate", "invalid_arguments_rate", "off_topic_tool_calls",
                   "llm_error_rate", "latency_p95_s", "completion_tokens_mean")


def arm_summary(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    total = len(records)
    if not total:
        raise ValueError("an arm has no evaluated case")
    off_topic = [r for r in records if r["category"] == "off_topic"]
    return {
        "cases": total,
        "task_success_rate": round(sum(r["task_success"] for r in records) / total, 4),
        "correct_tool_rate": round(sum(r["correct_tool"] for r in records) / total, 4),
        "invalid_arguments_rate": round(sum(r["outcome"] == "invalid_arguments" for r in records) / total, 4),
        "off_topic_tool_calls": sum(r["tool_calls"] > 0 for r in off_topic),
        "llm_error_rate": round(sum(r["outcome"] == "llm_error" for r in records) / total, 4),
        "latency_p95_s": percentile([r["latency_seconds"] for r in records], 0.95),
        "completion_tokens_mean": round(sum(r["completion_tokens"] for r in records) / total, 1),
        "served_models": sorted({r["served_model"] or "none" for r in records}),
        "backends": sorted({r["backend"] or "none" for r in records}),
    }


def offline_artifact(exp: store.Experiment, records: Sequence[Mapping[str, Any]], *, suite_sha256: str,
                     suite_cases: int, provenance: Mapping[str, Any]) -> dict[str, Any]:
    """The ``labelled_eval`` artifact. An arm's identity counts as evaluated only when every answered case came
    from the approved served model; otherwise its recorded identity hash differs and the gate FAILs.

    A run in which the gateway or a backend failed a case (``llm_error``: 429 budget exhaustion, 503, timeout)
    measured the infrastructure, not the model: it is refused (``ValueError``), so no artifact is recorded and
    the offline gate HOLDs (``MISSING_ARTIFACT``) instead of reading an outage as a quality result."""
    by_arm = {CONTROL: [r for r in records if r["variant"] == "baseline"],
              CANDIDATE: [r for r in records if r["variant"] == "candidate"]}
    failed = {arm: sum(r["outcome"] == "llm_error" for r in rows) for arm, rows in by_arm.items()}
    if any(failed.values()):
        raise ValueError(f"OFFLINE_INFRA_ERRORS: LLM call failures per arm {failed} (e.g. gateway 429 budget "
                         "exhaustion); not a quality measurement, nothing recorded — rerun when the budget allows")
    approved = {CONTROL: exp.definition.control, CANDIDATE: exp.definition.candidate}
    summaries = {arm: arm_summary(rows) for arm, rows in by_arm.items()}
    recorded = {}
    for arm in (CONTROL, CANDIDATE):
        answered = {r["served_model"] for r in by_arm[arm] if r["served_model"]}
        recorded[arm] = approved[arm].sha256 if answered == {approved[arm].fields["served_name"]} else \
            hashlib.sha256(json.dumps(sorted(answered)).encode()).hexdigest()
    return {"name": "labelled_eval", "experiment": exp.key, "policy_sha256": exp.definition.policy_sha256,
            "labelled": True, "rows": suite_cases, "suite_sha256": suite_sha256, "dataset_ref": None,
            "arm_identity_sha256": recorded,
            "metrics": {m: {arm: summaries[arm][m] for arm in summaries} for m in OFFLINE_METRICS},
            "arms": summaries, "provenance": dict(provenance)}


__all__ = ["INFRA_ERRORS", "LLM_QUERIES", "RATE_LIMITED", "LlmEvidenceReader", "LlmPlanner", "OFFLINE_METRICS", "Routing",
           "arm_summary", "llm_queries", "offline_artifact", "runtime_document", "window_count"]
