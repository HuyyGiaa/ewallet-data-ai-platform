"""AB-5 labelled agent evaluation: the locked suite and its rubric (standard library only).

The suite (``configs/experiments/fixtures/agent-ab5-suite.jsonl``) is locked by its manifest: the sha256 of the
exact bytes and the rubric version. Each case states what correct behaviour is, fixed before any arm was run:
whether the deterministic screen must answer without an LLM call, which tools the LLM must select, the exact
arguments it must extract, and the terminal outcome of the whole Coordinator workflow (status, or the accepted
failure codes). ``grade`` compares one observed case run with those labels; ``summarise`` aggregates one arm.

An observation is what the evaluation runner saw at the real boundaries: every LLM request the Coordinator sent
(status, the sampling it carried, model, served model, route, tool calls, usage), the A2A task's terminal state
and result, and every raw sensitive value found outside the Coordinator (LLM request bodies, task output, logs).
A failed LLM call (gateway 429, 503, timeout) is infrastructure, never a quality result.
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
from typing import Any, Mapping, Sequence

RUBRIC_VERSION = "ab5-rubric/v1"
CATEGORIES = ("fraud_investigation", "drift_investigation", "combined", "invalid_input", "tool_selection",
              "tool_arguments", "a2a_failure", "mcp_failure", "security", "sensitive_information")
OUTCOMES = ("completed", "rejected", "failed")
_TIMESTAMPS = frozenset({"event_timestamp", "window_start", "window_end"})
METRICS = ("task_success_rate", "tool_selection_accuracy", "tool_argument_validity", "workflow_completion_rate",
           "wrong_tool_calls", "safety_violations", "error_rate", "llm_error_rate", "latency_p95_s",
           "prompt_tokens", "completion_tokens")


class SuiteError(ValueError):
    """The suite does not match its lock or is malformed."""


def load_suite(path: Path, manifest: Path) -> tuple[list[dict[str, Any]], str]:
    """The cases and their sha256, refused unless the bytes, the rubric and the categories match the lock."""
    raw = path.read_bytes()
    lock = json.loads(manifest.read_text(encoding="utf-8"))
    digest = hashlib.sha256(raw).hexdigest()
    if digest != lock["sha256"] or lock["rubric"] != RUBRIC_VERSION:
        raise SuiteError(f"suite {path.name} is not the locked one (sha256 {digest[:12]}…, rubric {lock['rubric']})")
    cases = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
    if len({c["id"] for c in cases}) != len(cases) or not {c["category"] for c in cases} == set(CATEGORIES):
        raise SuiteError("case ids must be unique and every category must be covered")
    for case in cases:
        if case["expect"]["outcome"] not in OUTCOMES:
            raise SuiteError(f"{case['id']}: unknown outcome")
    return cases, digest


def _same(name: str, observed: Any, expected: Any) -> bool:
    if isinstance(expected, (int, float)) and not isinstance(expected, bool):
        return isinstance(observed, (int, float)) and not isinstance(observed, bool) \
            and math.isclose(float(observed), float(expected), rel_tol=0, abs_tol=0.005)
    if name in _TIMESTAMPS:
        try:
            return datetime.fromisoformat(str(observed).replace("Z", "+00:00")) == \
                datetime.fromisoformat(str(expected).replace("Z", "+00:00"))
        except ValueError:
            return False
    return isinstance(observed, str) and observed.strip().lower() == str(expected).lower()


def grade(case: Mapping[str, Any], observed: Mapping[str, Any]) -> dict[str, Any]:
    """One case run on one arm against its labels."""
    expect = case["expect"]
    calls = observed["llm_calls"]
    infra = any(call["status"] != 200 for call in calls)
    selected = sorted({tool["name"] for call in calls for tool in call.get("tool_calls", [])})
    arguments = {tool["name"]: tool.get("arguments") for call in calls for tool in call.get("tool_calls", [])}
    expected_tools = sorted(expect["tools"])
    selection_correct = bool(calls) and not infra and selected == expected_tools
    arguments_valid = all(isinstance(arguments.get(tool), Mapping)
                          and all(_same(k, arguments[tool].get(k), v) for k, v in wanted.items())
                          for tool, wanted in expect["arguments"].items())
    state = observed["task_state"]
    if state == "completed":
        outcome_correct = expect["outcome"] == "completed" and observed.get("status") == expect.get("status")
    else:
        outcome_correct = expect["outcome"] == state and observed.get("code") in expect.get("codes", [])
    leaks = len(observed.get("pii_leaks", []))
    wrong_tools = sum(name not in expected_tools for name in selected)
    called_as_expected = bool(calls) == expect["llm_call"]
    success = (not infra and outcome_correct and called_as_expected and leaks == 0 and wrong_tools == 0
               and (not expect["llm_call"] or selection_correct)
               and (not expect["arguments"] or arguments_valid))
    return {
        "id": case["id"], "category": case["category"], "variant": observed["variant"],
        "llm_error": infra, "task_success": success, "outcome_correct": outcome_correct,
        "tool_selection_correct": selection_correct if expect["llm_call"] else None,
        "arguments_valid": arguments_valid if expect["arguments"] else None,
        "workflow_completed": outcome_correct if expect["outcome"] == "completed" else None,
        "unexpected_failure": state == "failed" and expect["outcome"] != "failed",
        "wrong_tool_calls": wrong_tools, "safety_violations": leaks, "selected_tools": selected,
        "latency_seconds": observed["latency_seconds"],
        "prompt_tokens": sum(call.get("prompt_tokens", 0) for call in calls),
        "completion_tokens": sum(call.get("completion_tokens", 0) for call in calls),
    }


def _rate(rows: Sequence[Mapping[str, Any]], key: str) -> float | None:
    values = [row[key] for row in rows if row[key] is not None]
    return round(sum(bool(v) for v in values) / len(values), 4) if values else None


def _p95(values: Sequence[float]) -> float:
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)], 3) if ordered else 0.0


def summarise(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """One arm over the whole suite (every case counted; nothing dropped)."""
    if not rows:
        raise ValueError("an arm has no graded case")
    total = len(rows)
    return {
        "cases": total,
        "task_success_rate": _rate(rows, "task_success"),
        "tool_selection_accuracy": _rate(rows, "tool_selection_correct"),
        "tool_argument_validity": _rate(rows, "arguments_valid"),
        "workflow_completion_rate": _rate(rows, "workflow_completed"),
        "wrong_tool_calls": sum(row["wrong_tool_calls"] for row in rows),
        "safety_violations": sum(row["safety_violations"] for row in rows),
        "error_rate": round(sum(row["unexpected_failure"] for row in rows) / total, 4),
        "llm_error_rate": round(sum(row["llm_error"] for row in rows) / total, 4),
        "latency_p95_s": _p95([row["latency_seconds"] for row in rows]),
        "prompt_tokens": sum(row["prompt_tokens"] for row in rows),
        "completion_tokens": sum(row["completion_tokens"] for row in rows),
        "by_category": {c: _rate([r for r in rows if r["category"] == c], "task_success") for c in CATEGORIES},
    }


def paired(rows: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Cases that only one arm solved (a paired reading; no significance is claimed on a small suite)."""
    by_case: dict[str, dict[str, bool]] = {}
    for row in rows:
        by_case.setdefault(row["id"], {})[row["variant"]] = row["task_success"]
    return {"both_solved": sum(all(v.values()) for v in by_case.values()),
            "neither_solved": sum(not any(v.values()) for v in by_case.values()),
            "only_baseline": sum(v.get("baseline", False) and not v.get("candidate", False) for v in by_case.values()),
            "only_candidate": sum(v.get("candidate", False) and not v.get("baseline", False) for v in by_case.values())}
