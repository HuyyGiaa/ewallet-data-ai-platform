"""Official A2A server adapter for the deterministic G3 BYO Coordinator.

The adapter deliberately keeps orchestration in :mod:`programmatic_coordinator`.
It only translates A2A SDK request/event types, wires the kagent 0.10.3 task
store, exposes health endpoints and emits trace correlation attributes.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import hashlib
import logging
import re
import os
from threading import Event, Lock
import time
from typing import AsyncIterator, Callable

import httpx
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.apps import A2AFastAPIApplication
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import TaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentSkill, Part, TaskState, TextPart
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from kagent.core.a2a import KAgentRequestContextBuilder
from opentelemetry import propagate, trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

from ai_platform.llm_agent.business_request import a2a_message_send
from ai_platform.inference.ab_assignment import AssignmentStoreError
from ai_platform.llm_agent.agent_ab import ARM_OF, CANDIDATE, ExperimentPlanner
from ai_platform.llm_agent.agent_metrics import (
    ab_outcome,
    initialize_llm_ab,
    llm_ab_outcome,
    record_agent_ab,
    record_llm_ab,
    record_llm_ab_new_unit,
    InflightTrackingExecutor,
    initialize as initialize_agent_metrics,
    record_invocation,
    record_prompt_screen,
)
from ai_platform.llm_agent.byo_runtime import (
    AppResources,
    flush_agent_metrics,
    ControllerTokenHook,
    audit,
    configure_telemetry,
    controller_task_store,
    listen_port,
    shutdown_grace_seconds,
)
from ai_platform.llm_agent.nl_intake import (
    IntakeFailure,
    OpenAIToolPlanner,
    is_typed_wire_text,
    plan as plan_intake,
    planner_from_env,
    render_summary,
)
from ai_platform.llm_agent.programmatic_coordinator import (
    CoordinatorFailure,
    GatewayCall,
    GatewayPolicy,
    ProgrammaticCoordinator,
    RateLimitBackoff,
    RateLimitedFailure,
)
from ai_platform.llm_agent.gateway_backoff import RATE_LIMITED, retry_after_seconds
from ai_platform.llm_agent.idempotency import IdempotencyScope
from ai_platform.llm_agent.redis_idempotency import idempotency_store_from_env
from ai_platform.llm_agent.gateway_environment import PRODUCTION_GATEWAY, resolve_gateway_environment
from ai_platform.llm_agent.workflow_intake import (
    WORKFLOW_TOOLS,
    WorkflowIntakeResult,
    plan_workflow,
    render_workflow_summary,
)


LOGGER = logging.getLogger(__name__)
APP_NAME = "fraud-coordinator"
APP_VERSION = "1.0.0"
# Production Agent Card address (the default); the running process resolves its approved environment.
APP_URL = PRODUCTION_GATEWAY.agent_card_url("fraud-coordinator")
MAX_REQUEST_BYTES = 8_192
MAX_ERROR_CHARS = 512
DEFAULT_TASK_TIMEOUT_SECONDS = 480.0
MAX_TASK_TIMEOUT_SECONDS = 600.0
# Input problems are rejections (the analyst can fix the question); LLM or
# gateway outages are failures. Neither path ever produces a prediction.
_INTAKE_REJECTIONS = frozenset({
    "invalid_prompt", "missing_transaction_identifiers", "unsupported_request",
    "ambiguous_identifier", "missing_or_ambiguous_field", "ungrounded_argument",
    "invalid_tool_arguments", "unauthorized_tool", "multiple_tool_calls",
    "nl_intake_disabled", "incomplete_tool_selection",
})
_UNSET = object()
WORKFLOWS_ENV = "EWALLET_COORDINATOR_WORKFLOWS"
_WORKFLOW_SETS = {"fraud": frozenset({"fraud"}), "fraud,drift": frozenset({"fraud", "drift"})}


def workflows_from_env() -> frozenset[str]:
    """``fraud`` (default, recorded production) or ``fraud,drift`` (integration profile)."""

    raw = ",".join(sorted(item.strip() for item in os.getenv(WORKFLOWS_ENV, "fraud").split(",") if item.strip()))
    normalized = {"drift,fraud": "fraud,drift"}.get(raw, raw)
    if normalized not in _WORKFLOW_SETS:
        raise RuntimeError(f"{WORKFLOWS_ENV} must be fraud or fraud,drift")
    return _WORKFLOW_SETS[normalized]


def _required_environment(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is required for the production Coordinator")
    return value


def _runtime_scope() -> IdempotencyScope:
    """Use only source-configured mesh identity, never a forwarded user header."""

    return IdempotencyScope(
        tenant=_required_environment("EWALLET_IDEMPOTENCY_TENANT"),
        principal=_required_environment("EWALLET_IDEMPOTENCY_PRINCIPAL"),
    )


def _safe_error(code: str, message: str) -> str:
    """Return a bounded, stable error artifact without backend response data."""

    return json.dumps(
        {
            "status": "error",
            "code": code[:64],
            "message": message[:MAX_ERROR_CHARS],
            "coordinator_revision": "programmatic-coordinator/byo-v1",
        },
        separators=(",", ":"),
        sort_keys=True,
    )


class TracedGatewayTransport:
    """Bounded synchronous HTTP transport with W3C trace propagation."""

    def __init__(self, client: httpx.Client | None = None) -> None:
        self._client = client or httpx.Client(follow_redirects=False)

    def __call__(self, call: GatewayCall) -> dict[str, object]:
        headers = dict(call.headers)
        propagate.inject(headers)
        try:
            response = self._client.post(
                call.url,
                headers=headers,
                json=call.payload,
                timeout=call.timeout_seconds,
            )
            response.raise_for_status()
            raw = response.content
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == RATE_LIMITED:
                raise RateLimitedFailure(retry_after_seconds(exc.response.headers)) from exc
            raise CoordinatorFailure("a2a_transport_error", "A2A Gateway request failed") from exc
        except (httpx.HTTPError, TimeoutError) as exc:
            raise CoordinatorFailure("a2a_transport_error", "A2A Gateway request failed") from exc
        if len(raw) > 32_768:
            raise CoordinatorFailure("response_too_large", "A2A response exceeds its byte budget")
        try:
            value = response.json()
        except ValueError as exc:
            raise CoordinatorFailure("invalid_a2a_response", "A2A Gateway returned invalid JSON") from exc
        if not isinstance(value, dict):
            raise CoordinatorFailure("invalid_a2a_response", "A2A Gateway response must be an object")
        return value


def deterministic_synthesis(_request: object, _evidence: object) -> str:
    """Provide bounded prose without adding any mutable business value."""

    return "Bằng chứng chuyên gia đã được xác thực; các giá trị nguồn được giữ nguyên bên dưới."


class CoordinatorExecutor(AgentExecutor):
    """Translate official A2A SDK lifecycle events to the deterministic core."""

    def __init__(
        self,
        coordinator_factory: Callable[[], ProgrammaticCoordinator] | None = None,
        timeout_seconds: float = DEFAULT_TASK_TIMEOUT_SECONDS,
        idempotency_scope: IdempotencyScope | None = None,
        planner: OpenAIToolPlanner | None | object = _UNSET,
        workflows: frozenset[str] | None = None,
    ) -> None:
        if not 0.1 <= timeout_seconds <= MAX_TASK_TIMEOUT_SECONDS:
            raise ValueError("timeout_seconds must be between 0.1 and 600")
        self._workflows = workflows_from_env() if workflows is None else workflows
        if not self._workflows or not self._workflows <= {"fraud", "drift"} or "fraud" not in self._workflows:
            raise ValueError("workflows must be {fraud} or {fraud, drift}")
        self._multi_capability = "drift" in self._workflows
        self._timeout_seconds = timeout_seconds
        if coordinator_factory is not None and idempotency_scope is None:
            raise ValueError("idempotency_scope is required with a custom Coordinator factory")
        self._scope = idempotency_scope
        self._coordinator_factory = coordinator_factory
        self._coordinator = coordinator_factory() if coordinator_factory is not None else None
        if planner is _UNSET:
            planner = (planner_from_env(tools=WORKFLOW_TOOLS, max_tool_calls=2)
                       if self._multi_capability else planner_from_env())
        self._planner = planner
        self._cancellations: dict[str, Event] = {}
        self._intake_tasks: dict[str, asyncio.Task] = {}
        self._lock = Lock()
        self._tracer = trace.get_tracer(__name__)

    def _experiment(self) -> ExperimentPlanner | None:
        """The configured A/B experiment (AB-4 LLM inference or AB-5 agent request configuration), if any."""
        return self._planner if isinstance(self._planner, ExperimentPlanner) else None

    async def start_experiment(self) -> None:
        """Zero-initialise the experiment's series; a PREPARED config creates its exposure history."""
        experiment = self._experiment()
        if experiment is None:
            return
        initialize_llm_ab(experiment.experiment.experiment_id)
        try:
            await experiment.initialize()
        except AssignmentStoreError:
            LOGGER.warning("A/B exposure history could not be initialised (the readback stays unknown)")

    def _ensure_runtime(self) -> tuple[ProgrammaticCoordinator, IdempotencyScope]:
        """Initialize production Redis wiring lazily, without a memory fallback."""

        with self._lock:
            if self._scope is None:
                self._scope = _runtime_scope()
            if self._coordinator is None:
                self._coordinator = self._default_coordinator()
            return self._coordinator, self._scope

    def _default_coordinator(self) -> ProgrammaticCoordinator:
        return ProgrammaticCoordinator(
            transport=TracedGatewayTransport(),
            synthesizer=deterministic_synthesis,
            idempotency_store=idempotency_store_from_env(),
            gateway=GatewayPolicy.from_env(os.environ, timeout_seconds=self._timeout_seconds),
            lease_ms=int(os.getenv("EWALLET_IDEMPOTENCY_LEASE_MS", "600000")),
            completed_ttl_ms=int(os.getenv("EWALLET_IDEMPOTENCY_COMPLETED_TTL_MS", "86400000")),
            duplicate_wait_seconds=float(os.getenv("EWALLET_IDEMPOTENCY_WAIT_SECONDS", "15")),
            duplicate_poll_seconds=float(os.getenv("EWALLET_IDEMPOTENCY_POLL_SECONDS", "0.1")),
            rate_limit_backoff=RateLimitBackoff.from_env(os.environ),
        )

    def ready(self) -> None:
        coordinator, _ = self._ensure_runtime()
        coordinator.ready()

    @staticmethod
    def _payload(context: RequestContext) -> dict[str, object]:
        message = context.message
        if message is None:
            raise CoordinatorFailure("invalid_business_request", "A2A message is required")
        return {
            "jsonrpc": "2.0",
            "id": message.message_id,
            "method": "message/send",
            "params": {"message": message.model_dump(mode="json", by_alias=True, exclude_none=True)},
        }

    @staticmethod
    def _single_text(context: RequestContext) -> str | None:
        message = context.message
        if message is None or len(message.parts) != 1:
            return None
        root = message.parts[0].root
        return root.text if isinstance(root, TextPart) else None

    async def _intake(self, context: RequestContext, text: str, updater: TaskUpdater):
        """Natural-language question -> LLM tool call -> grounded typed request."""

        if self._planner is None:
            raise IntakeFailure(
                "nl_intake_disabled",
                "Natural-language intake is disabled; send the typed CALL_AGENT=/REQUEST_JSON= protocol",
            )
        await updater.update_status(
            TaskState.working,
            message=_agent_message("Đang dùng LLM (agentgateway → vLLM) để chọn công cụ và trích xuất tham số giao dịch…"),
        )
        experiment = self._experiment()
        assignment = None
        store_fallback = False
        if experiment is not None:
            # sticky per conversation; the candidate attempt is counted before it is sent
            assignment = await experiment.assign(context.context_id or "")
            planner = assignment.planner
            if assignment.created:
                record_llm_ab_new_unit(experiment.experiment.experiment_id, assignment.arm)
            if assignment.variant == CANDIDATE:
                try:
                    await experiment.count_candidate_attempt()
                except AssignmentStoreError:
                    planner, store_fallback = experiment.baseline(), True
        else:
            planner = self._planner
        started = time.perf_counter()
        planning = plan_workflow if self._multi_capability else plan_intake
        task = asyncio.create_task(planning(
            text,
            planner=planner,
            context_id=context.context_id or "",
            message_id=context.message.message_id if context.message else "",
            on_screen=lambda result: _on_screen(result, context.task_id),
        ))
        with self._lock:
            self._intake_tasks[context.task_id or ""] = task
        try:
            intake = await task
        except IntakeFailure as failure:
            if planner.variant:
                record_agent_ab(
                    planner.variant, ab_outcome(failure.code), latency_seconds=time.perf_counter() - started
                )
            if assignment is not None:
                # no answer to attribute: the attempted route (the control when the store forced a fallback)
                served = "control" if store_fallback else assignment.arm
                record_llm_ab(experiment.experiment.experiment_id, cohort=assignment.cohort,
                              assigned_arm=assignment.arm, served_arm=served, fallback=store_fallback,
                              outcome=llm_ab_outcome(failure.code, getattr(failure, "http_status", None),
                                                     getattr(failure, "backend", "")),
                              latency_seconds=time.perf_counter() - started)
            raise
        finally:
            with self._lock:
                self._intake_tasks.pop(context.task_id or "", None)
        selection = intake.selection
        if selection.variant:
            record_agent_ab(
                selection.variant, ab_outcome(None), latency_seconds=time.perf_counter() - started,
                prompt_tokens=selection.prompt_tokens, completion_tokens=selection.completion_tokens,
            )
        if assignment is not None:
            answered = experiment.attribute(assignment.variant, selection.served_model, selection.backend,
                                            selection.request_sampling)
            record_llm_ab(experiment.experiment.experiment_id, cohort=assignment.cohort,
                          assigned_arm=assignment.arm, served_arm=answered.served_arm,
                          fallback=answered.fallback or store_fallback, outcome="success",
                          latency_seconds=time.perf_counter() - started, prompt_tokens=selection.prompt_tokens,
                          completion_tokens=selection.completion_tokens, version_mismatch=answered.version_mismatch)
        target = getattr(intake.request, "target_agent", "feature-rag-specialist,drift-specialist")
        sources = getattr(intake, "sources", {"fraud-evidence": "llm"})
        audit(
            "coordinator.llm_tool_selected",
            request_id=intake.request.request_id, task_id=context.task_id, mode="natural-language",
            tool=intake.selection.name, target_agent=target,
            capabilities=",".join(f"{name}:{source}" for name, source in sorted(sources.items())),
            prompt_tokens=intake.selection.prompt_tokens, completion_tokens=intake.selection.completion_tokens,
            **({"ab_variant": selection.variant, "served_model": selection.served_model,
                "llm_backend": selection.backend, "ab_config_version": planner.config_version or "-",
                "llm_response_id": selection.response_id or "-",
                **{f"request_{key}": value for key, value in selection.request_sampling.items()}}
               if selection.variant else {}),
        )
        await updater.update_status(
            TaskState.working,
            message=_agent_message(
                f"LLM đã chọn công cụ `{intake.selection.name}`; đang ủy quyền cho "
                f"{target} qua A2A Gateway (request_id {intake.request.request_id})…"
            ),
        )
        return intake

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        if not context.task_id or not context.context_id:
            raise ValueError("A2A SDK must assign task_id and context_id before execution")
        task_id, context_id = context.task_id, context.context_id
        updater = TaskUpdater(event_queue, task_id, context_id)
        coordinator, scope = self._ensure_runtime()
        cancellation = Event()
        with self._lock:
            self._cancellations[task_id] = cancellation
        await updater.start_work()

        message_id = context.message.message_id if context.message else "missing"
        text = self._single_text(context)
        natural_language = text is not None and not is_typed_wire_text(text)
        mode = "natural-language" if natural_language else "typed"
        started = asyncio.get_running_loop().time()
        with self._tracer.start_as_current_span("g3.coordinator.execute") as span:
            span.set_attribute("g3.request_id", message_id)
            span.set_attribute("g3.intake_mode", mode)
            span.set_attribute("ewallet.agent", APP_NAME)
            span.set_attribute("ewallet.coordinator.workflows", sorted(self._workflows))
            span.set_attribute("a2a.task_id", task_id)
            span.set_attribute("a2a.context_id", context_id)
            audit("coordinator.task_started", task_id=task_id, context_id=context_id, mode=mode)
            request_id = message_id
            terminal = "failed"
            try:
                intake = None
                if natural_language:
                    intake = await self._intake(context, text or "", updater)
                    request_id = intake.request.request_id
                    span.set_attribute("g3.request_id", request_id)
                    payload: dict[str, object] = a2a_message_send(intake.request)
                else:
                    payload = self._payload(context)
                result = await asyncio.wait_for(
                    asyncio.to_thread(
                        coordinator.handle,
                        payload,
                        scope=scope,
                        session_id=context_id,
                        cancelled=cancellation,
                    ),
                    timeout=self._timeout_seconds + 1.0,
                )
                if cancellation.is_set():
                    terminal = "cancelled"
                    return
                result["coordinator_revision"] = (
                    "programmatic-coordinator/byo-v1" if result.get("contract_version") == "g3-orchestration/v1"
                    else "programmatic-coordinator/byo-workflow-v1"
                )
                span.set_attribute("ewallet.result.status", str(result.get("status")))
                if intake is not None and intake.selection.variant:
                    result["agent_experiment"] = {
                        "variant": intake.selection.variant,
                        "served_model": intake.selection.served_model,
                        "llm_backend": intake.selection.backend,
                        "request_sampling": dict(intake.selection.request_sampling),
                    }
                if intake is not None:
                    answer = (render_workflow_summary(result, intake) if isinstance(intake, WorkflowIntakeResult)
                              else render_summary(result, intake.request, intake.selection))
                    await updater.add_artifact(
                        [Part(root=TextPart(text=answer))],
                        artifact_id=f"answer-{task_id}",
                        name="analyst-answer",
                        last_chunk=True,
                    )
                artifact = json.dumps(result, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
                await updater.add_artifact(
                    [Part(root=TextPart(text=artifact))],
                    artifact_id=f"result-{task_id}",
                    name=("validated-fraud-investigation" if result.get("contract_version") == "g3-orchestration/v1"
                          else f"validated-{result.get('workflow', 'workflow')}-investigation"),
                    last_chunk=True,
                )
                await updater.complete()
                terminal = "completed"
                span.set_attribute("g3.status", "completed")
                audit("coordinator.task_completed", request_id=request_id, task_id=task_id, mode=mode,
                      status=str(result.get("status")), duration_ms=self._elapsed_ms(started))
            except asyncio.CancelledError:
                terminal = "cancelled"
                span.set_attribute("g3.status", "cancelled")
                audit("coordinator.task_cancelled", request_id=request_id, task_id=task_id, mode=mode)
                return
            except asyncio.TimeoutError:
                cancellation.set()
                span.set_attribute("g3.status", "timeout")
                audit("coordinator.task_failed", request_id=request_id, task_id=task_id, mode=mode, code="timeout")
                await updater.failed(message=_agent_message(_safe_error("timeout", "Coordinator deadline exceeded")))
            except IntakeFailure as exc:
                span.set_attribute("g3.status", exc.code)
                audit("coordinator.intake_rejected" if exc.code in _INTAKE_REJECTIONS else "coordinator.task_failed",
                      request_id=request_id, task_id=task_id, mode=mode, code=exc.code)
                message = _agent_message(
                    f"Yêu cầu không được thực thi [{exc.code}]: {str(exc)[:MAX_ERROR_CHARS]}\n\n"
                    + _safe_error(exc.code, str(exc))
                )
                if exc.code in _INTAKE_REJECTIONS:
                    await updater.reject(message=message)
                    terminal = "rejected"
                else:
                    await updater.failed(message=message)
            except CoordinatorFailure as exc:
                span.set_attribute("g3.status", exc.code)
                audit("coordinator.task_failed", request_id=request_id, task_id=task_id, mode=mode, code=exc.code)
                message = _agent_message(_safe_error(exc.code, str(exc)))
                if exc.code in {"invalid_business_request", "invalid_session", "idempotency_conflict"}:
                    await updater.reject(message=message)
                    terminal = "rejected"
                else:
                    await updater.failed(message=message)
            except Exception:
                LOGGER.exception("BYO Coordinator execution failed", extra={"task_id": task_id})
                span.set_attribute("g3.status", "internal_error")
                audit("coordinator.task_failed", request_id=request_id, task_id=task_id, mode=mode,
                      code="internal_error")
                await updater.failed(message=_agent_message(_safe_error("internal_error", "Coordinator failed closed")))
            finally:
                record_invocation(APP_NAME, mode, terminal)
                with self._lock:
                    self._cancellations.pop(task_id, None)

    @staticmethod
    def _elapsed_ms(started: float) -> int:
        return int((asyncio.get_running_loop().time() - started) * 1000)

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        if not context.task_id or not context.context_id:
            raise ValueError("task_id and context_id are required for cancellation")
        with self._lock:
            cancellation = self._cancellations.get(context.task_id)
            intake_task = self._intake_tasks.get(context.task_id)
        if cancellation is not None:
            cancellation.set()
        if intake_task is not None:
            intake_task.cancel()
        updater = TaskUpdater(event_queue, context.task_id, context.context_id)
        await updater.cancel(message=_agent_message(_safe_error("cancelled", "Coordinator task cancelled")))


def _on_screen(result, task_id: str | None) -> None:
    record_prompt_screen(APP_NAME, result)
    if result.detected:
        audit("coordinator.prompt_pii_masked", task_id=task_id, mode="natural-language",
              pii_types=",".join(sorted(name for name, count in result.counts.items() if count)))


def _agent_message(text: str):
    from a2a.utils import new_agent_text_message

    return new_agent_text_message(text)


def agent_card() -> AgentCard:
    """Return the Agent Card matching the existing fraud-coordinator identity."""

    return AgentCard(
        name="fraud_coordinator",
        description="Fraud Investigation Coordinator",
        version=APP_VERSION,
        url=resolve_gateway_environment().agent_card_url("fraud-coordinator"),
        preferredTransport="JSONRPC",
        protocolVersion="0.3",
        # kagent Chat always uses message/stream; the executor publishes the same
        # TaskUpdater events for streaming and non-streaming JSON-RPC calls.
        capabilities=AgentCapabilities(streaming=True, stateTransitionHistory=True),
        defaultInputModes=["text"],
        defaultOutputModes=["text"],
        skills=[AgentSkill(
            id="investigate-transaction",
            name="Investigate a transaction",
            description=(
                "Grounded fraud investigation with model score, features and policy citations. "
                "Accepts the typed CALL_AGENT=/REQUEST_JSON= protocol or one natural-language question "
                "naming the transaction, user, account, device (merchant for payments) UUIDs, amount, "
                "channel and ISO-8601 event_timestamp."
            ),
            inputModes=["text"],
            outputModes=["text"],
            tags=["fraud", "investigation"],
        )] + ([AgentSkill(
            id="investigate-with-drift",
            name="Drift analysis and combined investigation",
            description=(
                "PSI drift of one monitored feature (drift-specialist) against an explicit baseline revision and "
                "window <ISO-8601> to <ISO-8601>, alone or combined with a transaction investigation "
                "(feature-rag-specialist). Typed CALL_AGENT=drift-specialist or CALL_WORKFLOW=combined requests "
                "are also accepted."
            ),
            inputModes=["text"],
            outputModes=["text"],
            tags=["fraud", "drift", "orchestration"],
        )] if "drift" in workflows_from_env() else []),
    )


EXPERIMENT_KEY = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$")


def llm_runtime_view(executor: "CoordinatorExecutor"):
    """What the Coordinator runs for AB-4/AB-5: per arm the request each live planner sends (alias, sampling,
    config version, tool contract) and the identity that must answer, plus the prompt pin and the stamp."""
    raw = os.getenv("EWALLET_AGENT_AB_CONFIG", "").strip()
    config_sha256 = hashlib.sha256(raw.encode()).hexdigest() if raw else None
    store = None
    url = os.getenv("EWALLET_AB_ASSIGNMENT_REDIS_URL", "").strip()
    if url:
        import redis.asyncio

        from ai_platform.inference.ab_assignment import RedisAssignmentStore
        store = RedisAssignmentStore(redis.asyncio.Redis.from_url(url, socket_timeout=1.0))
    prompt = {"source": os.getenv("EWALLET_NL_PROMPT_SOURCE", "builtin"),
              "version": os.getenv("EWALLET_NL_PROMPT_VERSION") or None,
              "sha256": os.getenv("EWALLET_NL_PROMPT_SHA256") or None,
              "langfuse_version": os.getenv("EWALLET_NL_PROMPT_LANGFUSE_VERSION") or None}

    async def read(experiment_key: str | None) -> dict:
        planner = executor._experiment()
        exp = planner.experiment if planner is not None else None
        arms = None if exp is None else {ARM_OF[v.name]: _arm_view(exp.kind, v, planner.planner(v.name))
                                         for v in exp.variants}
        name = experiment_key or (exp.experiment_id if exp else None)
        requests = None
        if store is not None and name:
            try:
                requests = await store.candidate_requests(name)
            except AssignmentStoreError:
                requests = None   # unknown, never 0
        single = executor._planner if exp is None and isinstance(executor._planner, OpenAIToolPlanner) else None
        model = single.request_config["model"] if single is not None else None
        # the baseline's request sampling as it runs (a rollback restores it; never read from configuration)
        request = {k: single.request_config[k] for k in ("temperature", "max_tokens")} if single is not None else None
        return {"execution_id": os.getenv("EWALLET_RUNTIME_EXECUTION_ID") or None, "kind": exp.kind if exp else None,
                "experiment": exp.experiment_id if exp else None, "revision": exp.revision if exp else None,
                "salt": exp.salt if exp else None, "arms": arms, "model": model, "request": request, "prompt": prompt,
                "config_sha256": config_sha256, "candidate_requests": requests,
                "candidate_requests_experiment": name if store is not None else None}

    return read


def _arm_view(kind: str, variant, planner: OpenAIToolPlanner) -> dict[str, object]:
    """One arm as it runs: the live planner's request (never the config's intent) and the expected answerer."""
    request = planner.request_config
    view = {"alias": request["model"], "served_model": variant.served_model, "backend": variant.backend,
            "weight": variant.weight, "temperature": request["temperature"], "max_tokens": request["max_tokens"]}
    if kind == "agent":
        view.update(config_version=planner.config_version, tool_contract_sha256=planner.tool_contract_sha256)
    return view


def build_app(
    *,
    task_store: TaskStore | None = None,
    executor: AgentExecutor | None = None,
) -> FastAPI:
    """Build the production/local FastAPI app from public A2A SDK contracts."""

    configure_telemetry(APP_NAME, APP_VERSION)
    initialize_agent_metrics(APP_NAME)
    flush_agent_metrics()
    resources = AppResources(None, None)
    if task_store is None:
        task_store, resources = controller_task_store(APP_NAME)
    effective_executor = executor or CoordinatorExecutor()
    request_handler = DefaultRequestHandler(
        agent_executor=InflightTrackingExecutor(APP_NAME, effective_executor),
        task_store=task_store,
        request_context_builder=KAgentRequestContextBuilder(task_store=task_store),
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if isinstance(effective_executor, CoordinatorExecutor):
            await effective_executor.start_experiment()
            flush_agent_metrics()
        yield
        if resources.controller_client is not None:
            await resources.controller_client.aclose()

    app = FastAPI(title="G3 BYO Fraud Coordinator", version=APP_VERSION, lifespan=lifespan)
    app.add_api_route("/health", lambda: PlainTextResponse("OK"), methods=["GET"])

    def ready() -> PlainTextResponse:
        if resources.token_hook is not None and not resources.token_hook.available():
            return PlainTextResponse("projected kagent token unavailable", status_code=503)
        if isinstance(effective_executor, CoordinatorExecutor):
            try:
                effective_executor.ready()
            except Exception:
                LOGGER.warning("Shared idempotency authority is not ready", exc_info=True)
                return PlainTextResponse(
                    "shared idempotency authority unavailable",
                    status_code=503,
                )
        return PlainTextResponse("READY")

    app.add_api_route("/ready", ready, methods=["GET"])
    if isinstance(effective_executor, CoordinatorExecutor):
        view = llm_runtime_view(effective_executor)

        async def runtime(experiment: str | None = None):
            """Read-only AB-4 readback: the running LLM A/B config, its stamp and durable exposure count."""
            if experiment is not None and not EXPERIMENT_KEY.fullmatch(experiment):
                return PlainTextResponse("experiment must be an experiment key", status_code=422)
            return await view(experiment)

        app.add_api_route("/v1/runtime", runtime, methods=["GET"])
    A2AFastAPIApplication(
        agent_card=agent_card(),
        http_handler=request_handler,
        max_content_length=MAX_REQUEST_BYTES,
    ).add_routes_to_app(app)
    FastAPIInstrumentor.instrument_app(app)
    return app


app = build_app()


def main() -> None:
    """Serve the Coordinator on the configured port."""

    import uvicorn

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    uvicorn.run(app, host="0.0.0.0", port=listen_port(os.environ), access_log=True,
                timeout_graceful_shutdown=shutdown_grace_seconds(os.environ))


if __name__ == "__main__":
    main()
