"""Minimal FastAPI application entry point."""

from __future__ import annotations

import asyncio
import logging

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse

from proxy.circuit_breaker import CircuitBreakerManager
from proxy.concurrency import ConcurrencyLimiter, FallbackThrottle
from proxy.config import Settings
from proxy.endpoint import chat_completions
from proxy.health_endpoint import health_endpoint
from proxy.incident_store import IncidentStore, IncidentType
from proxy.incidents_endpoint import list_incidents
from proxy.injection_detector import InjectionDetector
from proxy.latency_detector import LatencyDetector
from proxy.logging_config import configure_logging
from proxy.outage_detector import OutageDetector
from proxy.rate_limit_detector import RateLimitDetector
from proxy.shutdown import ShutdownManager
from proxy.toxic_detector import ToxicOutputDetector
from proxy.traffic_tracker import TrafficTracker


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = Settings()

    configure_logging(settings.LOG_LEVEL)
    logger = logging.getLogger(__name__)
    logger.info(
        "LLM Proxy starting — primary=%s, fallbacks=%s, bypass=%s",
        settings.PRIMARY_MODEL,
        settings.FALLBACK_MODELS,
        settings.BYPASS_MODE,
    )
    if settings.PRIMARY_PROVIDER_DIRECT_URL:
        logger.info("Bypass URL: %s", settings.PRIMARY_PROVIDER_DIRECT_URL)

    app = FastAPI(title="LLM Proxy", version="0.1.0")
    app.state.settings = settings

    # Build runbook URL overrides from settings
    runbook_urls: dict[IncidentType, str] = {}
    for itype, attr in (
        (IncidentType.LATENCY_SPIKE, "RUNBOOK_URL_LATENCY_SPIKE"),
        (IncidentType.OUTAGE, "RUNBOOK_URL_OUTAGE"),
        (IncidentType.RATE_LIMIT, "RUNBOOK_URL_RATE_LIMIT"),
        (IncidentType.PROMPT_INJECTION, "RUNBOOK_URL_PROMPT_INJECTION"),
        (IncidentType.TOXIC_OUTPUT, "RUNBOOK_URL_TOXIC_OUTPUT"),
        (IncidentType.CIRCUIT_STATE_CHANGE, "RUNBOOK_URL_CIRCUIT_STATE_CHANGE"),
    ):
        runbook_urls[itype] = getattr(settings, attr)

    incident_store = IncidentStore(
        pod_name=settings.POD_NAME or "",
        runbook_urls=runbook_urls,
    )
    incident_store.set_rate_warn_threshold(settings.INCIDENT_RATE_WARN_PER_MIN)
    app.state.incident_store = incident_store

    # Latency detector
    latency_detector = LatencyDetector(
        incident_store=incident_store,
        window_size=settings.LATENCY_WINDOW_SIZE,
        min_samples=settings.LATENCY_WINDOW_MIN_SAMPLES,
        spike_floor_ms=settings.LATENCY_SPIKE_FLOOR_MS,
        cold_start_threshold_ms=settings.LATENCY_COLD_START_THRESHOLD_MS,
        threshold_multiplier=settings.LATENCY_THRESHOLD_MULTIPLIER,
    )
    app.state.latency_detector = latency_detector

    # Outage detector
    outage_detector = OutageDetector(incident_store=incident_store)
    app.state.outage_detector = outage_detector

    # Rate limit detector
    rate_limit_detector = RateLimitDetector(incident_store=incident_store)
    app.state.rate_limit_detector = rate_limit_detector

    # Injection detector
    injection_detector = InjectionDetector(incident_store=incident_store)
    app.state.injection_detector = injection_detector

    # Toxic output detector
    toxic_detector = ToxicOutputDetector(
        incident_store=incident_store,
        buffer_max_bytes=settings.TOXIC_BUFFER_MAX_BYTES,
    )
    app.state.toxic_detector = toxic_detector

    # Circuit breaker manager
    circuit_breaker = CircuitBreakerManager(
        incident_store=incident_store,
        initial_open_duration_s=settings.CIRCUIT_OPEN_DURATION_INITIAL_S,
        max_open_duration_s=settings.CIRCUIT_OPEN_DURATION_MAX_S,
    )
    app.state.circuit_breaker = circuit_breaker

    # Concurrency limiter
    concurrency_limiter = ConcurrencyLimiter(
        max_concurrent=settings.MAX_CONCURRENT_REQUESTS,
        queue_size=settings.REQUEST_QUEUE_SIZE,
        queue_timeout_s=settings.QUEUE_WAIT_TIMEOUT_S,
    )
    app.state.concurrency_limiter = concurrency_limiter

    # Fallback concurrency throttle
    fallback_throttle = FallbackThrottle(
        max_concurrent=settings.FALLBACK_MAX_CONCURRENT_REQUESTS,
    )
    app.state.fallback_throttle = fallback_throttle

    # Traffic tracker for health endpoint
    traffic_tracker = TrafficTracker()
    app.state.traffic_tracker = traffic_tracker

    # Shutdown manager
    shutdown_manager = ShutdownManager(
        grace_period_s=float(settings.SHUTDOWN_GRACE_PERIOD_S),
    )
    app.state.shutdown_manager = shutdown_manager

    @app.on_event("startup")
    async def _install_signal_handlers() -> None:
        loop = asyncio.get_running_loop()
        shutdown_manager.install_signal_handler(loop)

    @app.get("/livez")
    async def livez() -> dict[str, str]:
        return {"status": "alive"}

    @app.get("/v1/health")
    async def health(request: Request) -> Response:
        return await health_endpoint(request)

    @app.get("/readyz")
    async def readyz() -> Response:
        shutdown_mgr: ShutdownManager = app.state.shutdown_manager
        if shutdown_mgr.is_shutting_down:
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready", "reason": "shutting_down"},
            )
        limiter: ConcurrencyLimiter = app.state.concurrency_limiter
        if limiter.is_fully_saturated():
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready"},
            )
        return JSONResponse(content={"status": "ready"})

    @app.post("/v1/chat/completions")
    async def post_chat_completions(request: Request) -> Response:
        return await chat_completions(request)

    if settings.METRICS_ENABLED:

        @app.get("/metrics")
        async def metrics() -> Response:
            from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

            return PlainTextResponse(
                content=generate_latest().decode("utf-8"),
                media_type=CONTENT_TYPE_LATEST,
            )

    if settings.USE_MOCK_PROVIDER:

        @app.post("/_mock/config")
        async def post_mock_config(request: Request) -> Response:
            """Configure mock provider behaviour at runtime (test only)."""
            from proxy.mock_provider import MockConfig, set_mock_config, reset_mock_config

            body = await request.json()
            if body.get("reset"):
                reset_mock_config()
                return JSONResponse({"status": "reset"})
            cfg = MockConfig(
                delay_ms=body.get("delay_ms", 0),
                error_code=body.get("error_code"),
                error_message=body.get("error_message", "mock error"),
                response_content=body.get("response_content",
                    "This is a mock response from the LLM proxy test provider."),
                response_headers=body.get("response_headers", {}),
                model_filter=body.get("model_filter"),
                stream_error_after_chunks=body.get("stream_error_after_chunks"),
                corrupt_response=body.get("corrupt_response", False),
            )
            set_mock_config(cfg)
            return JSONResponse({"status": "configured"})

        @app.post("/_mock/reset-state")
        async def post_reset_state() -> Response:
            """Reset all runtime state: circuit breakers, detectors, incidents (test only)."""
            from proxy.mock_provider import reset_mock_config

            reset_mock_config()
            circuit_breaker._breakers.clear()
            latency_detector._windows.clear()
            latency_detector._consecutive.clear()
            outage_detector._consecutive.clear()
            incident_store._buffer.clear()
            incident_store._recent_timestamps.clear()
            return JSONResponse({"status": "state_reset"})

    @app.get("/v1/incidents")
    async def get_incidents(
        request: Request,
        type: str | None = None,
        severity: str | None = None,
        since: str | None = None,
        page: int = 1,
        page_size: int = 50,
    ) -> Response:
        return await list_incidents(
            request,
            type=type,
            severity=severity,
            since=since,
            page=page,
            page_size=page_size,
        )

    return app


app = create_app()

if __name__ == "__main__":
    uvicorn.run("proxy.main:app", host="0.0.0.0", port=8000, reload=True)
