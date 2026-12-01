"""Bounded natural-language intake for the BYO fraud Coordinator.

An analyst question typed into kagent Chat is converted into the existing typed
``G3BusinessRequest``.  The LLM (vLLM behind agentgateway, native OpenAI tool
calling with vLLM's ``hermes`` parser) only *selects* the single approved tool
and *extracts* its arguments.  Every argument is then validated against the
analyst's own text, so an identifier, amount or timestamp that does not appear
verbatim is rejected instead of being invented.  Execution afterwards is the
unchanged deterministic Coordinator path; no business value comes from the LLM.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
import dataclasses
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
from typing import Literal

import httpx
from opentelemetry import propagate, trace
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ai_platform.inference.schemas import FraudPredictionRequest
from ai_platform.llm_agent.agent_ab import AgentExperiment, AgentExperimentError, ExperimentPlanner
from ai_platform.llm_agent.business_request import G3BusinessRequest
from ai_platform.llm_agent.business_request import is_typed_wire_text as _is_typed_wire_text
from ai_platform.llm_agent.model_config import (
    APPROVED_LLM_BASE_URL,
    APPROVED_LLM_HOST,
    APPROVED_LLM_PORT,
    MAX_LLM_TIMEOUT_SECONDS,
    ModelConfigError,
    approved_llm_base_url,
    ResolvedModelConfig,
    log_resolution,
    resolve_from_env,
    validate_base_url as _validate_base_url,
)
from ai_platform.llm_agent.prompt_safety import ScreenResult, screen_prompt


DEFAULT_LLM_MODEL = "ewallet-fraud-llm"
TOOL_NAME = "investigate_transaction"
INTAKE_REVISION = "nl-intake/v1"
MAX_PROMPT_CHARS = 2_000
MAX_LLM_RESPONSE_BYTES = 65_536
# Projection and policy query of the accepted N10-E1 business request; the LLM
# never chooses which features or which knowledge query are executed.
DEFAULT_FEATURE_NAMES = (
    "account_behavior__account_tx_count_1h",
    "account_behavior__account_tx_count_24h",
    "user_behavior__user_avg_amount_30d",
    "merchant_behavior__merchant_tx_count_24h",
)
DEFAULT_POLICY_QUERY = "payment anomaly policy and step-up authentication requirements"

# Short instruction measured on the deployed Qwen3-0.6B (N11 Gate A, temperature
# 0): a longer prompt with refusal guidance made the model answer in free text
# (an invented risk level) instead of calling the tool. Grounding and refusal
# are enforced in code below, never delegated to the prompt; free-text model
# content is never shown to the analyst.
SYSTEM_PROMPT = "You are a fraud operations assistant. Use the provided tool when it matches the request."

_ID = {"type": "string", "description": "UUID copied exactly from the user message"}
TOOL_SCHEMA: dict[str, object] = {
    "type": "function",
    "function": {
        "name": TOOL_NAME,
        "description": "Investigate one wallet transaction: Feast features, KServe fraud score and cited fraud policy.",
        "parameters": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "transaction_id": _ID,
                "transaction_type": {"type": "string", "enum": ["payment", "transfer", "deposit", "withdraw"]},
                "user_id": _ID,
                "account_id": _ID,
                "device_id": _ID,
                "merchant_id": _ID,
                "counterparty_account_id": _ID,
                "amount_vnd": {"type": "number"},
                "channel": {"type": "string", "enum": ["app", "web", "atm"]},
                "event_timestamp": {"type": "string", "description": "ISO-8601 timestamp with timezone"},
                "include_policy_citations": {"type": "boolean"},
            },
            "required": [
                "transaction_id", "transaction_type", "user_id", "account_id",
                "device_id", "amount_vnd", "channel", "event_timestamp",
            ],
        },
    },
}

_UUID = re.compile(r"(?<![0-9a-fA-F-])[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(?![0-9a-fA-F-])")
_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?(?:Z|[+-]\d{2}:?\d{2})"
)
_NUMBER = re.compile(r"(?<![\w.,-])\d[\d.,]*(?![\w-])")
# Longest/closest label wins; "counterparty account" must not become account_id.
_ROLE_LABELS: tuple[tuple[str, str], ...] = (
    ("counterparty_account_id", r"counterparty(?:[ _]account)?|tài khoản nhận|người nhận"),
    ("merchant_id", r"merchant|người bán|cửa hàng"),
    ("device_id", r"device|thiết bị"),
    ("account_id", r"account|tài khoản"),
    ("user_id", r"user|người dùng|khách hàng"),
    ("transaction_id", r"transaction|giao dịch|txn|payment|transfer|deposit|withdraw"),
)
_TYPE_WORDS = {
    "payment": r"\bpayment\b|thanh toán",
    "transfer": r"\btransfer\b|chuyển tiền|chuyển khoản",
    "deposit": r"\bdeposit\b|nạp tiền",
    "withdraw": r"\bwithdraw(?:al)?\b|rút tiền",
}
_CHANNEL_WORDS = {"app": r"\bapp\b|ứng dụng", "web": r"\bweb\b", "atm": r"\batm\b"}
_POLICY_WORDS = re.compile(r"chính sách|policy|trích dẫn|citation|quy định", re.I)
_ID_FIELDS = ("transaction_id", "user_id", "account_id", "device_id", "merchant_id", "counterparty_account_id")


BACKEND_HEADER = "x-ewallet-backend"   # the agentgateway route that answered (set per backend route)


class IntakeFailure(ValueError):
    """Stable, user-visible rejection; never carries backend or LLM output."""

    def __init__(self, code: str, message: str, *, http_status: int | None = None, backend: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status   # the gateway status behind llm_unavailable (429, 503, ...), for telemetry
        self.backend = backend           # the route label of an error response; empty = the gateway itself answered


class InvestigateArguments(BaseModel):
    """Exact tool arguments; unknown keys from the model are rejected."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    transaction_id: str = Field(min_length=36, max_length=36)
    transaction_type: Literal["payment", "transfer", "deposit", "withdraw"]
    user_id: str = Field(min_length=36, max_length=36)
    account_id: str = Field(min_length=36, max_length=36)
    device_id: str = Field(min_length=36, max_length=36)
    merchant_id: str | None = Field(default=None, min_length=36, max_length=36)
    counterparty_account_id: str | None = Field(default=None, min_length=36, max_length=36)
    amount_vnd: float = Field(gt=0, allow_inf_nan=False)
    channel: Literal["app", "web", "atm"]
    event_timestamp: str = Field(min_length=16, max_length=40)
    include_policy_citations: bool = False


@dataclass(frozen=True)
class ToolSelection:
    """One structured tool call returned by the LLM, plus audit metadata."""

    name: str
    arguments: Mapping[str, object]
    response_id: str
    finish_reason: str
    prompt_tokens: int
    completion_tokens: int
    variant: str = ""
    served_model: str = ""
    backend: str = ""
    # The sampling the request body really carried (temperature, max_tokens): request-side attribution.
    request_sampling: Mapping[str, float] = dataclasses.field(default_factory=dict)


@dataclass(frozen=True)
class MultiSelection:
    """All tool calls of one LLM response, plus the response's audit metadata."""

    selections: tuple[ToolSelection, ...]
    response_id: str
    finish_reason: str
    prompt_tokens: int
    completion_tokens: int
    variant: str = ""
    served_model: str = ""
    backend: str = ""
    request_sampling: Mapping[str, float] = dataclasses.field(default_factory=dict)


@dataclass(frozen=True)
class IntakeResult:
    request: G3BusinessRequest
    selection: ToolSelection


def is_typed_wire_text(text: str) -> bool:
    """The established two-line protocol keeps its exact deterministic path."""

    return _is_typed_wire_text(text)


def _environment_key() -> str:
    return os.getenv("EWALLET_LLM_API_KEY", "").strip()


class OpenAIToolPlanner:
    """Native OpenAI-compatible tool selection through the shared agentgateway."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        model: str = DEFAULT_LLM_MODEL,
        timeout_seconds: float = 190.0,
        key_reader: Callable[[], str] = _environment_key,
        transport: httpx.AsyncBaseTransport | None = None,
        temperature: float = 0,
        max_tokens: int = 384,
        variant: str = "",
        tools: tuple[Mapping[str, object], ...] = (TOOL_SCHEMA,),
        max_tool_calls: int = 1,
        system_prompt: str = SYSTEM_PROMPT,
        config_version: str = "",
    ) -> None:
        # None: the agentgateway route of this process's approved Gateway environment.
        base_url = approved_llm_base_url() if base_url is None else base_url
        _validate_base_url(base_url)
        names = [str(tool["function"]["name"]) for tool in tools]  # type: ignore[index]
        if not names or len(set(names)) != len(names):
            raise ValueError("planner tools must be non-empty and unique")
        if not 1 <= max_tool_calls <= len(names):
            raise ValueError("max_tool_calls must be between 1 and the number of tools")
        if not 1.0 <= timeout_seconds <= MAX_LLM_TIMEOUT_SECONDS:
            raise ValueError("LLM timeout must be between 1 and 200 seconds")
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", model):
            raise ValueError("LLM model name is invalid")
        self._url = f"{base_url}/chat/completions"
        self._model = model
        self._timeout = timeout_seconds
        self._key_reader = key_reader
        self._transport = transport
        self._temperature = temperature
        self._max_tokens = max_tokens
        self.variant = variant
        self.config_version = config_version
        self._tools = tuple(tools)
        self._tool_names = frozenset(names)
        self._max_tool_calls = max_tool_calls
        # The built-in SYSTEM_PROMPT, or the registry-approved prompt (system_prompt_from_env).
        self._system_prompt = system_prompt
        # AB-1 attribution: the sha256 of the exact system message this planner sends, put on the LLM span.
        self.prompt_sha256 = hashlib.sha256(system_prompt.encode("utf-8")).hexdigest()
        # AB-5 attribution: the granted tool schemas, canonical JSON (the same contract for both arms).
        self.tool_contract_sha256 = hashlib.sha256(
            json.dumps(list(self._tools), sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

    @property
    def request_config(self) -> dict[str, object]:
        """What every request of this planner carries: the model alias and the sampling (``_body``)."""
        return {"model": self._model, "temperature": self._temperature, "max_tokens": self._max_tokens}

    def available(self) -> bool:
        return bool(self._key_reader().strip())

    def for_context(self, context_id: str) -> "OpenAIToolPlanner":
        """Without an experiment every conversation uses this planner."""
        return self

    def _offered(self, tools: Collection[str] | None) -> tuple[Mapping[str, object], ...]:
        """The granted tools, or the subset ``tools`` of them that this request may use."""

        if tools is None:
            return self._tools
        names = frozenset(tools)
        if not names or not names <= self._tool_names:
            raise ValueError("offered tools must be a non-empty subset of the granted tools")
        return tuple(tool for tool in self._tools if tool["function"]["name"] in names)  # type: ignore[index]

    def _body(self, text: str, tools: tuple[Mapping[str, object], ...] | None = None) -> dict[str, object]:
        return {
            "model": self._model,
            "temperature": self._temperature,
            "max_tokens": self._max_tokens,
            "stream": False,
            "tool_choice": "auto",
            "tools": list(self._tools if tools is None else tools),
            "messages": [
                {"role": "system", "content": self._system_prompt},
                {"role": "user", "content": text},
            ],
        }

    async def _complete(self, text: str, tools: tuple[Mapping[str, object], ...] | None = None,
                        ) -> tuple[dict, dict, list, dict, httpx.Response, dict]:
        key = self._key_reader().strip()
        if not key:
            raise IntakeFailure("llm_credential_unavailable", "Coordinator LLM credential is unavailable")
        headers = {"authorization": f"Bearer {key}", "content-type": "application/json"}
        propagate.inject(headers)
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout, follow_redirects=False, transport=self._transport,
            ) as client:
                body = self._body(text, tools)
                response = await client.post(self._url, headers=headers, json=body)
        except httpx.TimeoutException as exc:
            raise IntakeFailure("llm_timeout", "LLM tool selection exceeded its deadline") from exc
        except httpx.HTTPError as exc:
            raise IntakeFailure("llm_unavailable", "LLM gateway request failed") from exc
        if response.status_code != 200:
            raise IntakeFailure("llm_unavailable", f"LLM gateway returned HTTP {response.status_code}",
                                http_status=response.status_code,
                                backend=response.headers.get(BACKEND_HEADER, "")[:64])
        if len(response.content) > MAX_LLM_RESPONSE_BYTES:
            raise IntakeFailure("llm_response_too_large", "LLM response exceeds its byte budget")
        try:
            payload = response.json()
            choice = payload["choices"][0]
            message = choice["message"]
            usage = payload.get("usage") or {}
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise IntakeFailure("llm_invalid_response", "LLM response is not a chat completion") from exc
        calls = message.get("tool_calls") or []
        sent = {"temperature": body["temperature"], "max_tokens": body["max_tokens"]}
        return payload, choice, calls, usage, response, sent

    def _selection(self, call: object, payload: dict, choice: dict, usage: dict,
                   response: httpx.Response, sent: Mapping[str, float]) -> ToolSelection:
        try:
            function = call["function"]  # type: ignore[index]
            name = function["name"]
            raw_arguments = function["arguments"]
        except (KeyError, TypeError) as exc:
            raise IntakeFailure("llm_invalid_response", "LLM tool call is malformed") from exc
        if name not in self._tool_names:
            raise IntakeFailure("unauthorized_tool", "LLM selected a tool that the Coordinator does not grant")
        try:
            arguments = json.loads(raw_arguments) if isinstance(raw_arguments, str) else raw_arguments
        except json.JSONDecodeError as exc:
            raise IntakeFailure("invalid_tool_arguments", "LLM tool arguments are not valid JSON") from exc
        if not isinstance(arguments, dict):
            raise IntakeFailure("invalid_tool_arguments", "LLM tool arguments must be an object")
        return ToolSelection(
            name=name,
            arguments=arguments,
            response_id=str(payload.get("id", ""))[:128],
            finish_reason=str(choice.get("finish_reason", ""))[:32],
            prompt_tokens=int(usage.get("prompt_tokens") or 0),
            completion_tokens=int(usage.get("completion_tokens") or 0),
            variant=self.variant,
            served_model=str(payload.get("model", ""))[:128],
            backend=response.headers.get(BACKEND_HEADER, "")[:64],
            request_sampling=dict(sent),
        )

    async def select(self, text: str) -> ToolSelection:
        payload, choice, calls, usage, response, sent = await self._complete(text)
        if not calls:
            raise IntakeFailure(
                "unsupported_request",
                "Yêu cầu không phải là một điều tra gian lận cho một giao dịch cụ thể; không có công cụ nào được chọn",
            )
        if len(calls) != 1:
            raise IntakeFailure("multiple_tool_calls", "LLM selected more than one tool")
        return self._selection(calls[0], payload, choice, usage, response, sent)

    async def select_many(self, text: str, tools: Collection[str] | None = None) -> MultiSelection:
        """One LLM call; at most ``max_tool_calls`` selections, each tool at most once.

        ``tools`` narrows the offer to the tools this request's deterministic screen allows: the LLM
        then extracts arguments for a scope it no longer chooses. On GKE the CPU model, offered both
        workflow tools for a fraud-only question, selected drift 3/3 and was (correctly) rejected.
        """

        offered = self._offered(tools)
        offered_names = frozenset(tool["function"]["name"] for tool in offered)  # type: ignore[index]
        payload, choice, calls, usage, response, sent = await self._complete(text, offered)
        if len(calls) > min(self._max_tool_calls, len(offered)):
            raise IntakeFailure("multiple_tool_calls", "LLM selected more tools than the Coordinator allows")
        selections = tuple(self._selection(call, payload, choice, usage, response, sent) for call in calls)
        if any(item.name not in offered_names for item in selections):
            raise IntakeFailure("unauthorized_tool", "LLM selected a tool that this request does not offer")
        if len({item.name for item in selections}) != len(selections):
            raise IntakeFailure("multiple_tool_calls", "LLM selected the same tool more than once")
        return MultiSelection(
            selections=selections,
            response_id=str(payload.get("id", ""))[:128],
            finish_reason=str(choice.get("finish_reason", ""))[:32],
            prompt_tokens=int(usage.get("prompt_tokens") or 0),
            completion_tokens=int(usage.get("completion_tokens") or 0),
            variant=self.variant,
            served_model=str(payload.get("model", ""))[:128],
            backend=response.headers.get(BACKEND_HEADER, "")[:64],
            request_sampling=dict(sent),
        )


def assignment_store_from_env():
    """The sticky-assignment store (AB-3/AB-4): ``EWALLET_AB_ASSIGNMENT_REDIS_URL``, never logged."""
    url = os.getenv("EWALLET_AB_ASSIGNMENT_REDIS_URL", "").strip()
    if not url:
        raise AgentExperimentError("a sticky experiment needs EWALLET_AB_ASSIGNMENT_REDIS_URL")
    import redis.asyncio

    from ai_platform.inference.ab_assignment import RedisAssignmentStore
    return RedisAssignmentStore(redis.asyncio.Redis.from_url(url, socket_timeout=1.0))


def planner_from_env(
    *,
    tools: tuple[Mapping[str, object], ...] = (TOOL_SCHEMA,),
    max_tool_calls: int = 1,
) -> OpenAIToolPlanner | ExperimentPlanner | None:
    """Natural-language intake is opt-in and bound to the approved LLM route.

    ``EWALLET_AGENT_AB_CONFIG`` replaces the single planner with one per arm; a malformed document stops the
    Coordinator. The model comes from the Global ModelConfig (or the single-model setting): an agent experiment
    (AB-5) requests it on both arms and varies only the sampling; an LLM experiment (AB-4) keeps it as the
    control's alias.
    """

    if os.getenv("EWALLET_NL_INTAKE_ENABLED", "false").lower() != "true":
        return None
    # Resolved once, before the planner exists: a managed prompt that cannot be verified stops startup.
    system_prompt = system_prompt_from_env()
    timeout_seconds = float(os.getenv("EWALLET_LLM_TIMEOUT_SECONDS", "190"))
    resolved = model_config_from_env()
    if resolved is None:
        base_url = os.getenv("EWALLET_LLM_BASE_URL", approved_llm_base_url()).strip()
        model = os.getenv("EWALLET_LLM_MODEL", DEFAULT_LLM_MODEL).strip()
    else:
        base_url, model = resolved.base_url, resolved.model
        # The ModelConfig timeout is the ceiling; the agent's own deadline may be shorter.
        timeout_seconds = min(timeout_seconds, resolved.timeout_seconds)
    raw_experiment = os.getenv("EWALLET_AGENT_AB_CONFIG", "").strip()
    if raw_experiment:
        experiment = AgentExperiment.from_json(raw_experiment)
        store = assignment_store_from_env()
        if experiment.kind == "llm" and experiment.variants[0].model != model:
            # AB-4: the Global ModelConfig stays authoritative: its model is the control arm's alias
            raise AgentExperimentError("the LLM A/B control alias must be the Global ModelConfig model")
        return ExperimentPlanner(
            experiment,
            {
                variant.name: OpenAIToolPlanner(
                    base_url=base_url,
                    # AB-5: the ModelConfig model on both arms (the variant names none); AB-4: the arm's alias
                    model=variant.model if experiment.kind == "llm" else model,
                    timeout_seconds=timeout_seconds,
                    temperature=variant.temperature,
                    max_tokens=variant.max_tokens,
                    variant=variant.name,
                    tools=tools,
                    max_tool_calls=max_tool_calls,
                    system_prompt=system_prompt,
                    config_version=variant.config_version,
                )
                for variant in experiment.variants
            },
            store=store,
        )
    return OpenAIToolPlanner(base_url=base_url, model=model, timeout_seconds=timeout_seconds,
                             tools=tools, max_tool_calls=max_tool_calls, system_prompt=system_prompt)


# Managed system prompt (CI/CD V2-P2). ops/llm_agent/prompt_registry.py ``configmap`` resolves the approved
# version from the Prompt Registry, checks it against the Git manifest sha256 and writes the ConfigMap
# <agent>-prompt-managed (system.md + prompt.json); Helm mounts it here and pins version and sha256.
MANAGED_PROMPT_DIR = Path("/var/run/ewallet/prompt")
_PROMPT_VERSION = re.compile(r"^[a-z0-9-]{1,63}/v[0-9]{1,4}$")


class ManagedPromptError(ValueError):
    """The registry-managed system prompt is missing, unapproved or tampered."""


def system_prompt_from_env(environ: Mapping[str, str] = os.environ, *,
                           prompt_dir: Path | None = None) -> str:
    """``EWALLET_NL_PROMPT_SOURCE``: ``builtin`` (default, SYSTEM_PROMPT), ``registry`` or ``langfuse``.

    ``registry`` and ``langfuse`` require ``EWALLET_NL_PROMPT_VERSION`` (``<agent>/<version>``) and
    ``EWALLET_NL_PROMPT_SHA256`` (pinned by Helm from the Git manifest). The mounted prompt is used
    only when its metadata names that version, its source is exactly the configured one (never the
    pinned-Git fallback) and its bytes hash to the pinned sha256. ``langfuse`` (AB-1) also requires
    ``EWALLET_NL_PROMPT_LANGFUSE_NAME`` and ``EWALLET_NL_PROMPT_LANGFUSE_VERSION``, which the artifact
    written by ops/llm_agent/prompt_langfuse.py must repeat. The Coordinator never calls Langfuse.
    Anything else raises: no fallback to SYSTEM_PROMPT.
    """

    source = environ.get("EWALLET_NL_PROMPT_SOURCE", "builtin")
    if source == "builtin":
        return SYSTEM_PROMPT
    if source not in ("registry", "langfuse"):
        raise ManagedPromptError("EWALLET_NL_PROMPT_SOURCE must be builtin, registry or langfuse")
    version = environ.get("EWALLET_NL_PROMPT_VERSION", "")
    expected = environ.get("EWALLET_NL_PROMPT_SHA256", "")
    if not _PROMPT_VERSION.fullmatch(version) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ManagedPromptError("EWALLET_NL_PROMPT_VERSION and EWALLET_NL_PROMPT_SHA256 must pin one prompt")
    prompt_dir = MANAGED_PROMPT_DIR if prompt_dir is None else prompt_dir
    try:
        content = (prompt_dir / "system.md").read_bytes()
        meta = json.loads((prompt_dir / "prompt.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ManagedPromptError(f"managed prompt {version} is not mounted or unreadable") from exc
    if not isinstance(meta, dict) or f"{meta.get('agent')}/{meta.get('version')}" != version:
        raise ManagedPromptError(f"mounted prompt is not {version}")
    if meta.get("source") != source:
        raise ManagedPromptError(f"mounted prompt was not resolved from the configured source {source}")
    provenance: dict[str, object] = {}
    if source == "langfuse":
        name = environ.get("EWALLET_NL_PROMPT_LANGFUSE_NAME", "")
        pinned = environ.get("EWALLET_NL_PROMPT_LANGFUSE_VERSION", "")
        if not re.fullmatch(r"[A-Za-z0-9._/-]{1,255}", name) or not re.fullmatch(r"[1-9][0-9]{0,8}", pinned):
            raise ManagedPromptError("EWALLET_NL_PROMPT_LANGFUSE_NAME and _VERSION must pin one Langfuse prompt")
        got = meta.get("langfuse_version")
        if meta.get("langfuse_name") != name or isinstance(got, bool) or got != int(pinned):
            raise ManagedPromptError(f"mounted prompt is not Langfuse {name} version {pinned}")
        provenance = {"langfuse_name": name, "langfuse_version": int(pinned)}
    digest = hashlib.sha256(content).hexdigest()
    if meta.get("sha256") != expected or digest != expected:
        raise ManagedPromptError(f"managed prompt {version} sha256 {digest} differs from the pinned {expected}")
    # Identity and checksum only; the prompt body is not logged.
    print(json.dumps({"event": "nl_prompt.resolved", "prompt": version, "sha256": digest, "source": source,
                      **provenance}), file=sys.stderr)
    return content.decode("utf-8")


def model_config_from_env() -> ResolvedModelConfig | None:
    """``EWALLET_LLM_CONFIG_SOURCE=modelconfig``: the global ModelConfig CR is the only authority.

    The default ``env`` source keeps the Helm-rendered values (local profiles, tests). With
    ``modelconfig`` the base URL and model come only from the CR, so a leftover
    ``EWALLET_LLM_BASE_URL`` or ``EWALLET_LLM_MODEL`` is a second authority and stops the
    agent, as does a missing gateway client key. Any error raises ModelConfigError at startup.
    """

    source = os.getenv("EWALLET_LLM_CONFIG_SOURCE", "env").strip()
    if source == "env":
        return None
    if source != "modelconfig":
        raise ModelConfigError("modelconfig_misconfigured", "EWALLET_LLM_CONFIG_SOURCE must be env or modelconfig")
    duplicated = [name for name in ("EWALLET_LLM_BASE_URL", "EWALLET_LLM_MODEL") if os.getenv(name)]
    if duplicated:
        raise ModelConfigError("modelconfig_misconfigured",
                               f"{', '.join(duplicated)} must not be set when the ModelConfig is the source")
    if not _environment_key():
        raise ModelConfigError("llm_credential_unavailable", "EWALLET_LLM_API_KEY is not mounted")
    resolved = resolve_from_env()
    log_resolution(resolved)
    return resolved


def labelled_identifiers(text: str) -> dict[str, str]:
    """Deterministically assign each UUID in the text to its closest preceding label."""

    roles: dict[str, str] = {}
    for match in _UUID.finditer(text):
        window = text[max(0, match.start() - 48):match.start()].lower()
        best: tuple[int, int, str] | None = None
        for role, pattern in _ROLE_LABELS:
            for label in re.finditer(pattern, window):
                candidate = (label.end(), label.end() - label.start(), role)
                if best is None or candidate[:2] > best[:2]:
                    best = candidate
        if best is None:
            continue
        role, value = best[2], match.group(0).lower()
        if role in roles and roles[role] != value:
            raise IntakeFailure("ambiguous_identifier", f"Có nhiều giá trị cho {role}; hãy chỉ ra đúng một giao dịch")
        roles[role] = value
    return roles


def _numbers(text: str) -> list[float]:
    values: list[float] = []
    for token in _NUMBER.findall(text):
        token = token.rstrip(".,")
        for candidate in (token, token.replace(",", ""), token.replace(".", "").replace(",", ".")):
            try:
                value = float(candidate)
            except ValueError:
                continue
            if math.isfinite(value):
                values.append(value)
    return values


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00").replace(" ", "T", 1))


def _single_mention(text: str, words: Mapping[str, str], field: str) -> str:
    found = [name for name, pattern in words.items() if re.search(pattern, text, re.I)]
    if len(found) != 1:
        raise IntakeFailure(
            "missing_or_ambiguous_field",
            f"Cần chỉ rõ đúng một {field} của giao dịch (tìm thấy {len(found)})",
        )
    return found[0]


def ground_arguments(text: str, raw: Mapping[str, object]) -> InvestigateArguments:
    """Accept LLM arguments only when each value is literally present in the text."""

    normalized = {
        key: value for key, value in raw.items()
        if not (key in {"merchant_id", "counterparty_account_id"} and value in ("", None))
    }
    try:
        arguments = InvestigateArguments.model_validate(normalized)
    except ValidationError as exc:
        raise IntakeFailure("invalid_tool_arguments", "LLM tool arguments failed schema validation") from exc

    present = {item.group(0).lower() for item in _UUID.finditer(text)}
    labelled = labelled_identifiers(text)
    chosen: dict[str, str] = {}
    for field in _ID_FIELDS:
        value = getattr(arguments, field)
        if value is None:
            continue
        value = value.lower()
        if value not in present:
            raise IntakeFailure("ungrounded_argument", f"{field} không xuất hiện trong câu hỏi")
        if field in labelled and labelled[field] != value:
            raise IntakeFailure("ungrounded_argument", f"{field} không khớp với nhãn trong câu hỏi")
        chosen[field] = value
    for field, value in labelled.items():
        if chosen.get(field) != value:
            raise IntakeFailure("ungrounded_argument", f"{field} trong câu hỏi không được giữ nguyên")
    if len(set(chosen.values())) != len(chosen):
        raise IntakeFailure("ambiguous_identifier", "Một định danh được dùng cho nhiều vai trò")

    if not any(math.isclose(arguments.amount_vnd, value, rel_tol=0, abs_tol=0.005) for value in _numbers(text)):
        raise IntakeFailure("ungrounded_argument", "Số tiền không xuất hiện trong câu hỏi")
    stamps = [_parse_timestamp(item.group(0)) for item in _TIMESTAMP.finditer(text)]
    if not stamps:
        raise IntakeFailure("missing_or_ambiguous_field", "Cần event_timestamp ISO-8601 có múi giờ của giao dịch")
    try:
        chosen_stamp = _parse_timestamp(arguments.event_timestamp)
    except ValueError as exc:
        raise IntakeFailure("invalid_tool_arguments", "event_timestamp is not ISO-8601") from exc
    if chosen_stamp.tzinfo is None or chosen_stamp not in stamps:
        raise IntakeFailure("ungrounded_argument", "event_timestamp không xuất hiện trong câu hỏi")
    if arguments.transaction_type != _single_mention(text, _TYPE_WORDS, "loại giao dịch"):
        raise IntakeFailure("ungrounded_argument", "transaction_type không khớp với câu hỏi")
    if arguments.channel != _single_mention(text, _CHANNEL_WORDS, "kênh giao dịch"):
        raise IntakeFailure("ungrounded_argument", "channel không khớp với câu hỏi")
    return arguments


def request_id_for(context_id: str, message_id: str) -> str:
    digest = hashlib.sha256(f"{context_id}\0{message_id}".encode("utf-8")).hexdigest()[:32]
    return f"nl-{digest}"


def business_request(text: str, arguments: InvestigateArguments, request_id: str) -> G3BusinessRequest:
    """Build the existing typed contract; every field is validated by its own model."""

    try:
        transaction = FraudPredictionRequest(
            transaction_id=arguments.transaction_id.lower(),
            event_timestamp=_parse_timestamp(arguments.event_timestamp),
            user_id=arguments.user_id.lower(),
            account_id=arguments.account_id.lower(),
            device_id=arguments.device_id.lower(),
            merchant_id=arguments.merchant_id.lower() if arguments.merchant_id else None,
            counterparty_account_id=(
                arguments.counterparty_account_id.lower() if arguments.counterparty_account_id else None
            ),
            type=arguments.transaction_type,
            amount=arguments.amount_vnd,
            currency="VND",
            channel=arguments.channel,
        )
    except (ValidationError, ValueError) as exc:
        raise IntakeFailure("missing_or_ambiguous_field", f"Giao dịch thiếu trường bắt buộc: {exc.__class__.__name__}") from exc
    with_policy = arguments.include_policy_citations or bool(_POLICY_WORDS.search(text))
    tools = ("feature_lookup", "fraud_scoring") + (("knowledge_search",) if with_policy else ())
    return G3BusinessRequest(
        request_id=request_id,
        target_agent="feature-rag-specialist",
        capabilities=("fraud-evidence",),
        requested_tools=tools,
        transaction=transaction,
        feature_names=DEFAULT_FEATURE_NAMES,
        knowledge_query=DEFAULT_POLICY_QUERY if with_policy else None,
    )


async def plan(
    text: str,
    *,
    planner: OpenAIToolPlanner,
    context_id: str,
    message_id: str,
    on_screen: Callable[[ScreenResult], None] | None = None,
) -> IntakeResult:
    """Screen PII, pre-check, call the LLM once, ground its arguments and build the typed request.

    The PII screen runs first: masked text is the only text the LLM and the
    grounding step ever see, so a detected value can never become an argument.
    """

    text = text.strip()
    if not text or len(text) > MAX_PROMPT_CHARS:
        raise IntakeFailure("invalid_prompt", f"Câu hỏi phải có từ 1 đến {MAX_PROMPT_CHARS} ký tự")
    screen = screen_prompt(text)
    if on_screen is not None:
        on_screen(screen)
    text = screen.text
    if not _UUID.search(text):
        raise IntakeFailure(
            "missing_transaction_identifiers",
            "Agent này chỉ hỗ trợ điều tra gian lận cho một giao dịch cụ thể; hãy cung cấp transaction, "
            "user, account, device (và merchant với payment) dạng UUID, số tiền, kênh và event_timestamp",
        )
    labelled_identifiers(text)  # fail fast on ambiguous identifiers before spending an LLM call
    tracer = trace.get_tracer(__name__)
    with tracer.start_as_current_span("g3.coordinator.nl_intake.llm_tool_selection") as span:
        span.set_attribute("gen_ai.operation.name", "chat")
        span.set_attribute("gen_ai.request.model", planner._model)
        if getattr(planner, "prompt_sha256", ""):
            span.set_attribute("ewallet.prompt.sha256", planner.prompt_sha256)
        selection = await planner.select(text)
        span.set_attribute("gen_ai.tool.name", selection.name)
        span.set_attribute("gen_ai.response.id", selection.response_id)
        span.set_attribute("gen_ai.response.finish_reasons", [selection.finish_reason])
        span.set_attribute("gen_ai.usage.input_tokens", selection.prompt_tokens)
        span.set_attribute("gen_ai.usage.output_tokens", selection.completion_tokens)
        annotate_ab_span(span, planner, selection)
    arguments = ground_arguments(text, selection.arguments)
    request = business_request(text, arguments, request_id_for(context_id, message_id))
    return IntakeResult(request=request, selection=selection)


def annotate_ab_span(span: trace.Span, planner: OpenAIToolPlanner, selection: ToolSelection | MultiSelection) -> None:
    """A/B attribution on the LLM span: the arm, its sampling-config version, the sampling the request really
    carried and what answered (the trace is the request-side proof; vLLM's request log is the backend side)."""
    if not selection.variant:
        return
    span.set_attribute("ewallet.ab.variant", selection.variant)
    if planner.config_version:
        span.set_attribute("ewallet.ab.config_version", planner.config_version)
    for key, value in selection.request_sampling.items():
        span.set_attribute(f"gen_ai.request.{key}", value)
    span.set_attribute("gen_ai.response.model", selection.served_model)
    span.set_attribute("ewallet.llm.backend", selection.backend)


def render_summary(result: Mapping[str, object], request: G3BusinessRequest, selection: ToolSelection) -> str:
    """Deterministic analyst answer; every value is copied from validated evidence."""

    tx = request.transaction
    lines = [
        "**Kết quả điều tra gian lận**",
        "",
        f"- Giao dịch `{tx.transaction_id}`: {tx.type.value}, {tx.amount} {tx.currency}, kênh {tx.channel.value}, "
        f"thời điểm {tx.event_timestamp.isoformat()}",
    ]
    score = result.get("fraud_score")
    if isinstance(score, Mapping):
        verdict = "GIAN LẬN" if score.get("fraud_prediction") == 1 else "không gian lận"
        lines.append(
            f"- Mô hình `{score.get('model_name')}` v{score.get('model_version')}: "
            f"fraud_probability = {score.get('fraud_probability')}, dự đoán = {score.get('fraud_prediction')} ({verdict}); "
            f"feature_timestamp {score.get('feature_timestamp')}"
        )
    features = result.get("features")
    if isinstance(features, Mapping) and features:
        lines.append("- Feature từ Feast online store:")
        for name in sorted(features):
            item = features[name]
            if isinstance(item, Mapping):
                lines.append(f"  - `{name}` = {item.get('value')} (event_timestamp {item.get('event_timestamp')})")
    citations = result.get("citations")
    if isinstance(citations, list) and citations:
        lines.append("- Chính sách liên quan (trích dẫn từ RAG):")
        for index, item in enumerate(citations, start=1):
            if isinstance(item, Mapping):
                lines.append(
                    f"  {index}. `{item.get('document_id')}` / `{item.get('chunk_id')}` "
                    f"(score {item.get('score')}, {item.get('source_uri')})"
                )
    unavailable = result.get("unavailable")
    if isinstance(unavailable, list) and unavailable:
        lines.append(f"- Không khả dụng: {json.dumps(unavailable, ensure_ascii=False)}")
    lines += [
        "",
        f"Trạng thái: `{result.get('status')}` · request_id `{request.request_id}` · "
        f"LLM chọn công cụ `{selection.name}` ({selection.prompt_tokens}+{selection.completion_tokens} token) · "
        f"{INTAKE_REVISION}",
        "",
        "_Các giá trị được sao chép nguyên văn từ bằng chứng đã xác thực của Specialist (Feast, KServe, RAG); "
        "LLM chỉ dùng để chọn công cụ và trích xuất tham số từ câu hỏi._",
    ]
    return "\n".join(lines)
