"""FastAPI application factory for Block B online inference."""

from __future__ import annotations

import hashlib

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from ai_platform.inference.ab_router import (
    ABExperimentConfig,
    ABRouter,
    FEAST_ONLINE,
    AssignmentStoreError,
    RedisAssignmentStore,
    redis_kwargs_from_feast,
)
from ai_platform.inference.ab_telemetry import default_ab_telemetry
from ai_platform.inference.assembler import CanonicalFeatureAssembler
from ai_platform.inference.config import (
    InferenceSettings,
    configure_feast_redis_timeouts,
)
from ai_platform.inference.errors import ConfigurationError, InferenceError
from ai_platform.inference.feast_online import FeastOnlineAdapter
from ai_platform.inference.http_common import error_response as _error_response
from ai_platform.inference.http_common import normalize_correlation_id
from ai_platform.inference.kserve import KServeV2Client
from ai_platform.inference.observability import (
    TelemetryHooks,
    default_telemetry,
)
from ai_platform.inference.schemas import (
    DependencyReadinessResponse,
    ErrorResponse,
    FraudPredictionRequest,
    FraudPredictionResponse,
    HealthResponse,
)
from ai_platform.inference.service import InferenceService
from ai_platform.inference.wire import FraudV2WireContract


def _build_service(
    settings: InferenceSettings, telemetry: TelemetryHooks
) -> InferenceService:
    from feast import FeatureStore

    store = FeatureStore(repo_path=str(settings.feast_repo_path))
    configure_feast_redis_timeouts(
        store, timeout_seconds=settings.feast_timeout_seconds
    )
    return InferenceService(
        router=_build_router(settings, _build_store(settings)),
        feature_provider=FeastOnlineAdapter(
            store, timeout_seconds=settings.feast_timeout_seconds
        ),
        assembler=CanonicalFeatureAssembler(),
        predictor=KServeV2Client(
            base_url=settings.kserve_base_url,
            model_name=settings.model_name,
            model_version=settings.model_version,
            timeout_seconds=settings.kserve_timeout_seconds,
            wire_contract=FraudV2WireContract(),
        ),
        telemetry=telemetry,
    )


def _build_store(settings: InferenceSettings) -> RedisAssignmentStore | None:
    if settings.ab_assignment_redis_url is None:
        return None
    import redis.asyncio

    if settings.ab_assignment_redis_url == FEAST_ONLINE:
        if not settings.feast_redis_connection_string:
            raise ConfigurationError("feast-online needs EWALLET_REDIS_CONNECTION_STRING")
        kwargs = redis_kwargs_from_feast(settings.feast_redis_connection_string)
        return RedisAssignmentStore(redis.asyncio.Redis(socket_timeout=1.0, **kwargs))
    return RedisAssignmentStore(
        redis.asyncio.Redis.from_url(settings.ab_assignment_redis_url, socket_timeout=1.0)
    )


class RuntimeView:
    """What this process runs, for a release executor's read-only readback (AB-3)."""

    def __init__(self, settings: InferenceSettings | None, config: ABExperimentConfig | None,
                 config_sha256: str | None, store: RedisAssignmentStore | None) -> None:
        self.settings, self.config, self.config_sha256, self.store = settings, config, config_sha256, store

    async def read(self, experiment: str | None) -> dict:
        config = self.config
        if config is None:
            versions = {"control": self.settings.model_version} if self.settings else {}
            weights = None
        else:
            versions = {arm.name: arm.model_version for arm in config.arms}
            weights = {arm.name: arm.weight for arm in config.arms}
        requests = None
        name = experiment or (config.experiment_id if config else None)
        if self.store is not None and name:
            try:
                requests = await self.store.candidate_requests(name)
            except AssignmentStoreError:
                requests = None   # unknown, never 0 (a missing counter is unknown too)
        return {
            "execution_id": self.settings.runtime_execution_id if self.settings else None,
            "experiment": config.experiment_id if config else None,
            "revision": config.revision if config else None,
            "salt": config.salt if config else None,
            "sticky": bool(config and config.sticky),
            "weights": weights,
            "versions": versions,
            "config_sha256": self.config_sha256,
            "candidate_requests": requests,
            "candidate_requests_experiment": name if self.store is not None else None,
        }


def _build_router(settings: InferenceSettings, store: RedisAssignmentStore | None = None) -> ABRouter | None:
    """Build the experiment router; no config means the single-model path."""
    if settings.ab_config_path is None:
        return None
    config = ABExperimentConfig.from_file(settings.ab_config_path)
    if config.sticky and store is None:
        raise ConfigurationError("a sticky experiment needs EWALLET_AB_ASSIGNMENT_REDIS_URL")
    if config.model_name != settings.model_name:
        raise ConfigurationError("experiment model_name differs from the service model")
    predictors = {
        arm.name: KServeV2Client(
            base_url=arm.base_url,
            model_name=config.model_name,
            model_version=arm.model_version,
            timeout_seconds=arm.timeout_seconds,
            wire_contract=FraudV2WireContract(),
        )
        for arm in config.arms
    }
    telemetry = default_ab_telemetry()
    telemetry.initialize(config.experiment_id, {arm.name: arm.model_version for arm in config.arms},
                         config.arms[0].name)
    return ABRouter(config.split(), predictors, telemetry=telemetry,
                    store=store if config.sticky else None, revision=config.revision,
                    initialize_exposure=config.initialize_exposure)


_EXPERIMENT = r"^[a-z0-9][a-z0-9-]{2,62}\.r[1-9][0-9]*$"


def _runtime_view(settings: InferenceSettings | None, service: InferenceService | None) -> RuntimeView:
    """Describe the configured runtime; an injected service (tests) has no settings to describe."""
    if service is not None and settings is None:
        return RuntimeView(None, None, None, None)
    config = sha = None
    if settings.ab_config_path is not None:
        raw = settings.ab_config_path.read_bytes()
        config, sha = ABExperimentConfig.from_file(settings.ab_config_path), hashlib.sha256(raw).hexdigest()
    return RuntimeView(settings, config, sha, _build_store(settings))


def _get_service(request: Request) -> InferenceService:
    return request.app.state.inference_service


def create_app(
    *,
    settings: InferenceSettings | None = None,
    service: InferenceService | None = None,
    telemetry: TelemetryHooks | None = None,
) -> FastAPI:
    hooks = telemetry or default_telemetry()
    if service is None and settings is None:
        settings = InferenceSettings.from_env()
    inference_service = service or _build_service(settings, hooks)
    app = FastAPI(title="E-Wallet Fraud Inference", version="1.0.0")
    app.state.inference_service = inference_service
    app.state.telemetry = hooks
    app.state.runtime_view = _runtime_view(settings, service)

    @app.middleware("http")
    async def correlation_and_trace_context(request: Request, call_next):
        correlation_id = normalize_correlation_id(
            request.headers.get("x-correlation-id")
        )
        request.state.correlation_id = correlation_id
        detach = None
        try:
            from opentelemetry import context, propagate

            token = context.attach(propagate.extract(dict(request.headers)))
            detach = lambda: context.detach(token)
        except ImportError:
            pass
        try:
            response = await call_next(request)
        finally:
            if detach is not None:
                detach()
        response.headers["x-correlation-id"] = correlation_id
        return response

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        hooks.record_error("invalid_request")
        details = tuple(
            {
                "location": [str(part) for part in item["loc"]],
                "message": item["msg"],
                "type": item["type"],
            }
            for item in exc.errors()
        )
        return _error_response(
            status_code=422,
            code="invalid_request",
            message="Request validation failed",
            correlation_id=request.state.correlation_id,
            details=details,
        )

    @app.exception_handler(InferenceError)
    async def inference_error(request: Request, exc: InferenceError):
        return _error_response(
            status_code=exc.status_code,
            code=exc.code,
            message=exc.public_message,
            correlation_id=request.state.correlation_id,
            retryable=exc.retryable,
        )

    @app.exception_handler(Exception)
    async def internal_error(request: Request, exc: Exception):
        hooks.record_error("internal_error")
        return _error_response(
            status_code=500,
            code="internal_error",
            message="Internal inference error",
            correlation_id=request.state.correlation_id,
        )

    @app.post(
        "/v1/fraud/predict",
        response_model=FraudPredictionResponse,
        response_model_exclude_none=True,
        responses={
            422: {"model": ErrorResponse},
            424: {"model": ErrorResponse},
            502: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
            504: {"model": ErrorResponse},
        },
    )
    async def predict(
        payload: FraudPredictionRequest,
        request: Request,
        dependency: InferenceService = Depends(_get_service),
    ) -> FraudPredictionResponse:
        return await dependency.predict(
            payload, correlation_id=request.state.correlation_id
        )

    @app.get("/v1/runtime")
    async def runtime(experiment: str | None = Query(default=None, pattern=_EXPERIMENT)) -> dict:
        """Read-only: the running experiment config, its release stamp and the durable exposure count."""
        return await app.state.runtime_view.read(experiment)

    @app.get("/health/live", response_model=HealthResponse)
    async def live() -> HealthResponse:
        return HealthResponse(status="ok")

    @app.get(
        "/health/ready",
        response_model=DependencyReadinessResponse,
        responses={503: {"model": ErrorResponse}},
    )
    async def ready(
        dependency: InferenceService = Depends(_get_service),
    ) -> DependencyReadinessResponse:
        await dependency.ready()
        return DependencyReadinessResponse()

    return app
