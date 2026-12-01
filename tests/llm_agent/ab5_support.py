"""AB-5 agent experiment configs for tests (no Coordinator import: usable from the tooling environment)."""

from __future__ import annotations

from ai_platform.llm_agent.agent_ab import sampling_version

EXPERIMENT = "ab5-agent-temp.r1"
MODEL, SERVED, ROUTE = "ewallet-fraud-llm", "ewallet-fraud-llm-v1", "primary"   # ModelConfig alias, champion
CONTROL = {"temperature": 0.0, "max_tokens": 384}
CANDIDATE = {"temperature": 0.3, "max_tokens": 384}


def variant(name: str, weight: int, sampling: dict) -> dict:
    return {"name": name, "weight": weight, **sampling, "served_model": SERVED, "backend": ROUTE,
            "config_version": sampling_version(sampling)}


def config(weights=(90, 10), revision="CANARY_10", candidate=CANDIDATE, **changes) -> dict:
    return {"experiment_id": EXPERIMENT, "salt": "ab5-salt", "kind": "agent", "sticky": True, "revision": revision,
            "variants": [variant("baseline", weights[0], CONTROL), variant("candidate", weights[1], candidate)],
            **changes}
