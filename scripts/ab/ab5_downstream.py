"""AB-5 local downstream of the Coordinator: an A2A Gateway stand-in in front of the REAL BYO Specialists.

REAL: the Feature-RAG and Drift Specialist A2A servers (official a2a-sdk), the production drift-mcp app
(``create_drift_app``: service-token authentication, per-tool grants, PSI over hashed artifacts) reached through
the official MCP Streamable HTTP client. LOCAL_SIMULATED (labelled): the A2A Gateway (exact ``x-kagent-host``
routes, as policy-gateways.yaml), the MCP Gateway route and the Feature-RAG MCP backend (Feast, KServe, RAG: the
fake session of ``tests/llm_agent/test_g3_byo_feature_rag_specialist``). Drift data is the explicitly synthetic
fixture of ``ops/llm_agent/drift_artifacts.py``. Nothing here is production data and nothing reaches a network
service. The same wiring as ``tests/llm_agent/test_agi_end_to_end``, reused rather than rebuilt.

Faults are injected at the boundary they name (``FAULTS``): ``a2a-unrouted`` (the gateway has no route for the
Specialist), ``mcp-denied`` (the Drift Specialist presents a credential that is authenticated but not granted
``drift_detection``), ``mcp-tool-error`` (the Feature-RAG backend answers ``fraud_scoring`` with an MCP error),
``drift-data-missing`` (the drift window manifest checksum does not match).

``serve`` runs it as the local A2A Gateway on port 8083 for the online rehearsal; the fault comes from a JSON file
read on every call, so a rehearsal can switch it without a restart.
"""

from __future__ import annotations

import argparse
from contextlib import asynccontextmanager
import json
from pathlib import Path
from typing import Any, Callable, Mapping

from a2a.server.tasks import InMemoryTaskStore
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from ai_platform.llm_agent import byo_drift_specialist, byo_feature_rag_specialist
from ai_platform.llm_agent.business_request import business_request_from_a2a
from ai_platform.llm_agent.programmatic_coordinator import CoordinatorFailure, GatewayCall
from ai_platform.llm_agent.tools.service import create_drift_app
from tests.llm_agent.agi_support import DRIFT_TOKEN, FEATURE_RAG_TOKEN, DriftFixture
from tests.llm_agent.test_agi_end_to_end import mcp_route
from tests.llm_agent.test_g3_byo_feature_rag_specialist import FakeSession, structured

FAULTS = ("ok", "a2a-unrouted", "mcp-denied", "mcp-tool-error", "drift-data-missing")
FRAUD_HOST, DRIFT_HOST = "feature-rag-specialist.ewallet-agents", "drift-specialist.ewallet-agents"


class Unrouted(LookupError):
    """The A2A Gateway has no route for this ``x-kagent-host``."""


class Downstream:
    """The Specialists behind one A2A Gateway; ``call`` answers one gateway request with the fault in effect."""

    def __init__(self) -> None:
        self.fixture = DriftFixture()
        self.hosts: list[str] = []

    def close(self) -> None:
        self.fixture.close()

    def call(self, host: str, payload: Mapping[str, Any], fault: str) -> dict[str, Any]:
        if fault not in FAULTS:
            raise ValueError(f"unknown fault {fault!r}")
        self.hosts.append(host)
        if fault == "a2a-unrouted" or host not in (FRAUD_HOST, DRIFT_HOST):
            raise Unrouted(host)
        app = self._drift(fault) if host == DRIFT_HOST else self._feature_rag(payload, fault)
        with TestClient(app) as client:
            response = client.post("/", json=dict(payload))
        response.raise_for_status()
        return response.json()

    def _drift(self, fault: str):
        broken = {"EWALLET_DRIFT_WINDOW_MANIFEST_SHA256": "0" * 64} if fault == "drift-data-missing" else {}
        token = FEATURE_RAG_TOKEN if fault == "mcp-denied" else DRIFT_TOKEN
        client = byo_drift_specialist.DriftMCPClient(
            token_reader=lambda: token,
            session_factory=mcp_route(create_drift_app(self.fixture.server_env(**broken)), route="/drift/mcp"))
        return byo_drift_specialist.build_app(task_store=InMemoryTaskStore(),
                                              executor=byo_drift_specialist.DriftSpecialistExecutor(mcp_client=client))

    def _feature_rag(self, payload: Mapping[str, Any], fault: str):
        request = business_request_from_a2a(payload)
        lookup = structured("feature_lookup", request)["result"]
        # the synthetic backend projects exactly the requested features, as the real Feast lookup must
        lookup["historical_features"] = {name: {"value": 1, "event_timestamp": "2026-05-31T23:59:56+00:00"}
                                         for name in request.feature_names}
        lookup["feature_contract"]["historical_returned"] = len(request.feature_names)
        session = FakeSession(request, overrides={"feature_lookup": {"result": lookup}},
                              is_error={"fraud_scoring": True} if fault == "mcp-tool-error" else {})

        @asynccontextmanager
        async def open_session(endpoint, headers, timeout):
            session.request_id = headers["X-Request-Id"]
            yield session

        client = byo_feature_rag_specialist.FeatureRagMCPClient(token_reader=lambda: FEATURE_RAG_TOKEN,
                                                                 session_factory=open_session)
        return byo_feature_rag_specialist.build_app(
            task_store=InMemoryTaskStore(),
            executor=byo_feature_rag_specialist.FeatureRagSpecialistExecutor(mcp_client=client, planner=None))

    def transport(self, fault: Callable[[], str]) -> Callable[[GatewayCall], dict[str, Any]]:
        """The Coordinator's in-process A2A transport: an unrouted host fails as the real transport does."""
        def send(call: GatewayCall) -> dict[str, Any]:
            try:
                return self.call(call.headers.get("x-kagent-host", ""), call.payload, fault())
            except Unrouted as error:
                raise CoordinatorFailure("a2a_transport_error", "A2A Gateway request failed") from error
        return send


def gateway_app(downstream: Downstream, fault_file: Path) -> FastAPI:
    """The local A2A Gateway: ``POST /`` routed by ``x-kagent-host``; 404 for no route, as the gateway answers."""
    app = FastAPI()

    @app.post("/")
    def route(body: dict, request: Request):   # sync: the Specialists run on their own TestClient loop
        fault = json.loads(fault_file.read_text()).get("mode", "ok") if fault_file.exists() else "ok"
        try:
            return downstream.call(request.headers.get("x-kagent-host", ""), body, fault)
        except Unrouted:
            return JSONResponse({"error": "no route"}, status_code=404)

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    return app


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=8083)
    parser.add_argument("--fault-file", type=Path, required=True)
    args = parser.parse_args(argv)
    import uvicorn

    downstream = Downstream()
    try:
        uvicorn.run(gateway_app(downstream, args.fault_file), host="0.0.0.0", port=args.port, log_level="warning")
    finally:
        downstream.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
