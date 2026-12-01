"""AB-5: the Agent request-configuration adapters of the AB-2 controller (one champion model, one sampling change).

Reuses the AB-4 Coordinator telemetry and readback unchanged: an agent experiment writes the same ``llm_ab_*``
series (``served_arm`` comes from the sampling the request really carried, ``version_mismatches`` counts answers
from another model or route than the champion's) and the same ``GET /v1/runtime`` document. What differs:

* ``agent_queries`` — both arms are answered by ONE backend (the champion behind the Global ModelConfig route), so
  ``backend_up`` is that backend's ``up`` for each arm (rollback readiness of the control is the champion's
  health); the policy's required ``llm_tokens`` budget reads the Coordinator's prompt + completion tokens of the
  experiment in the window.
* ``AgentPlanner`` — the runtime each stage must run: per arm the ModelConfig alias and route, the served model of
  the approved champion (identity ``model`` = ``<served name>=<repo>@<revision>``, so a policy naming another
  champion expects another answerer and FAILs on the one that answers), the arm's sampling, its content-addressed
  ``config_version`` and the approved tool contract; the prompt is the baseline's pin and must be the identity's.
  A sampling parameter the Coordinator cannot send is refused, never substituted.
* ``offline_artifact`` — the labelled evaluation (``ops.abtest.agent_rubric``) bound to the identities that really
  ran: an arm counts as evaluated only when every case carried its prompt, tool contract and config version and
  every LLM call requested the ModelConfig alias with the arm's sampling and was answered by the champion.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any, Callable, Mapping, Sequence

from ai_platform.llm_agent.agent_ab import SAMPLING, sampling_version
from ops.abtest import store
from ops.abtest.agent_rubric import METRICS, summarise
from ops.abtest.controller import EvidenceUnavailable, SeriesQuery, TrafficQueries
from ops.abtest.evaluate import CANDIDATE, CONTROL
from ops.abtest.llm import llm_queries, window_count
from ops.abtest.state import STAGE_WEIGHTS, State


def _both_arms(expr: str) -> str:
    """One label-less series, once per arm (the shared champion backend answers for both)."""
    return " or ".join(f'label_replace({expr}, "arm", "{arm}", "", "")' for arm in (CONTROL, CANDIDATE))


def agent_queries(*, coordinator_job: str = "otel-collector", champion_job: str = "llm-backends") -> TrafficQueries:
    base = llm_queries(coordinator_job=coordinator_job)
    up = f'up{{job="{champion_job}"}}'
    tokens = f'ewallet_llm_ab_tokens_total{{experiment="$experiment",job="{coordinator_job}"}}'
    metrics = {name: spec for name, spec in base.metrics.items() if name not in ("backend_up", "ttft_p95_s",
                                                                                  "gpu_oom_events")}
    metrics["backend_up"] = SeriesQuery(_both_arms(f"min({up})"), _both_arms(f"max(timestamp({up}))"))
    return replace(base, metrics=metrics,
                   usage={"llm_tokens": SeriesQuery(f"sum({window_count(tokens)})", f"max(timestamp({tokens}))")})


AGENT_QUERIES = agent_queries()


@dataclass(frozen=True)
class AgentRouting:
    """Where both arms go: the Global ModelConfig alias and its gateway route label (deployment facts)."""

    alias: str
    backend: str


def champion_served_name(identity) -> str:
    """The served model the approved champion answers with (identity ``model``: ``<served>=<repo>@<revision>``)."""
    served, separator, source = str(identity.fields["model"]).partition("=")
    if not separator or not served or "@" not in source:
        raise EvidenceUnavailable("MALFORMED_IDENTITY", "agent identity model must be <served>=<repo>@<revision>")
    return served


def arm_sampling(identity) -> dict[str, float]:
    sampling = dict(identity.fields["sampling"])
    if set(sampling) != set(SAMPLING):
        raise EvidenceUnavailable("UNSUPPORTED_SAMPLING", f"the Coordinator sends exactly {list(SAMPLING)}, "
                                                          f"not {sorted(sampling)}")
    return sampling


@dataclass
class AgentPlanner:
    """The AB-2 ``RuntimePlanner`` for Agent request configuration. Read-only; ``current`` reads the live runtime."""

    current: Callable[[str], "Mapping[str, Any] | None"]
    routing: AgentRouting

    def target_runtime(self, exp: store.Experiment, target: State) -> Mapping[str, Any]:
        if target not in STAGE_WEIGHTS:
            raise EvidenceUnavailable("UNSUPPORTED_TARGET", f"the controller plans stage weights only, not {target.value}")
        weights = dict(zip((CONTROL, CANDIDATE), STAGE_WEIGHTS[target]))
        identities = {CONTROL: exp.definition.control, CANDIDATE: exp.definition.candidate}
        prompt = (exp.baseline_snapshot or {}).get("prompt") or {}
        for identity in identities.values():
            if (prompt.get("version"), prompt.get("sha256")) != (identity.fields["prompt_key"],
                                                                 identity.fields["prompt_sha256"]):
                raise EvidenceUnavailable("PROMPT_MISMATCH", "the baseline runs another prompt than the approved one")
        arms = {}
        for arm, identity in identities.items():
            sampling = arm_sampling(identity)
            arms[arm] = {"alias": self.routing.alias, "served_model": champion_served_name(identity),
                         "backend": self.routing.backend, "weight": weights[arm], **sampling,
                         "config_version": sampling_version(sampling),
                         "tool_contract_sha256": identity.fields["tool_contract_sha256"]}
        return {"experiment": exp.key, "revision": target.value, "salt": exp.definition.cohort_salt, "arms": arms,
                "model": None, "request": None, "prompt": dict(prompt)}

    def current_revision(self, exp: store.Experiment) -> Mapping[str, Any] | None:
        return self.current(exp.key)


def _ran_as_approved(rows: Sequence[Mapping[str, Any]], identity, routing: AgentRouting) -> bool:
    sampling, champion = arm_sampling(identity), champion_served_name(identity)
    for row in rows:
        if (row["prompt_sha256"], row["tool_contract_sha256"], row["config_version"]) != (
                identity.fields["prompt_sha256"], identity.fields["tool_contract_sha256"], sampling_version(sampling)):
            return False
        for call in row["llm_calls"]:
            sent = {"temperature": call["temperature"], "max_tokens": call["max_tokens"]}
            if call["model"] != routing.alias or any(float(sent[k]) != float(sampling[k]) for k in SAMPLING) \
                    or (call.get("served_model"), call.get("backend")) != (champion, routing.backend):
                return False
    return True


def offline_artifact(exp: store.Experiment, records: Sequence[Mapping[str, Any]], *, suite_sha256: str,
                     suite_cases: int, routing: AgentRouting, provenance: Mapping[str, Any]) -> dict[str, Any]:
    """The ``labelled_eval`` artifact. A run in which any LLM call failed (gateway 429 budget, 503, timeout)
    measured the infrastructure: it is refused (``ValueError``), nothing is recorded and the gate HOLDs."""
    by_arm = {CONTROL: [r for r in records if r["variant"] == "baseline"],
              CANDIDATE: [r for r in records if r["variant"] == "candidate"]}
    failed = {arm: sum(r["grade"]["llm_error"] for r in rows) for arm, rows in by_arm.items()}
    if any(failed.values()):
        raise ValueError(f"OFFLINE_INFRA_ERRORS: LLM call failures per arm {failed}; not a quality measurement, "
                         "nothing recorded — rerun when the budget allows")
    if any(len(rows) != suite_cases or len({r["id"] for r in rows}) != suite_cases for rows in by_arm.values()):
        raise ValueError(f"OFFLINE_INCOMPLETE: every arm must run all {suite_cases} cases exactly once")
    approved = {CONTROL: exp.definition.control, CANDIDATE: exp.definition.candidate}
    summaries = {arm: summarise([r["grade"] for r in rows]) for arm, rows in by_arm.items()}
    recorded = {}
    for arm, rows in by_arm.items():
        observed = sorted({json.dumps([r["prompt_sha256"], r["tool_contract_sha256"], r["config_version"]])
                           for r in rows})
        recorded[arm] = approved[arm].sha256 if _ran_as_approved(rows, approved[arm], routing) else \
            hashlib.sha256(json.dumps(observed).encode()).hexdigest()
    return {"name": "labelled_eval", "experiment": exp.key, "policy_sha256": exp.definition.policy_sha256,
            "labelled": True, "rows": suite_cases, "suite_sha256": suite_sha256, "dataset_ref": None,
            "arm_identity_sha256": recorded,
            "metrics": {m: {arm: summaries[arm][m] for arm in summaries} for m in METRICS},
            "arms": summaries, "provenance": dict(provenance)}


__all__ = ["AGENT_QUERIES", "AgentPlanner", "AgentRouting", "agent_queries", "arm_sampling", "champion_served_name",
           "offline_artifact"]
