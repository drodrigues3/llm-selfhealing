"""GET /v1/health — health and circuit breaker status endpoint."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse

from proxy.circuit_breaker import CircuitBreakerManager, CircuitState
from proxy.concurrency import ConcurrencyLimiter, FallbackThrottle
from proxy.config import Settings
from proxy.incident_store import IncidentStore
from proxy.traffic_tracker import TrafficTracker


def _compute_status(
    breaker_models: dict[str, dict[str, Any]],
    traffic_shares: dict[str, float],
    total_requests: int,
    min_requests_5m: int,
    fallback_models: list[str],
    circuit_breaker: CircuitBreakerManager,
) -> tuple[str, str | None]:
    """Compute overall health status.

    Returns (status, data_quality).
    """
    if total_requests < min_requests_5m:
        return "healthy", "insufficient_samples"

    # Find OPEN breakers
    open_keys: list[str] = []
    for key, info in breaker_models.items():
        if info["circuit_state"] == CircuitState.OPEN.value:
            open_keys.append(key)

    if not open_keys:
        return "healthy", None

    # Check traffic share of OPEN breakers
    max_open_share = 0.0
    for key in open_keys:
        max_open_share = max(max_open_share, traffic_shares.get(key, 0.0))

    # All OPEN breakers had < 5% traffic share
    if max_open_share < 5.0:
        return "healthy", None

    # Check if any fallback circuit is also OPEN
    any_fallback_open = False
    for fb_model in fallback_models:
        fb_provider = fb_model.split("/", 1)[0] if "/" in fb_model else "unknown"
        fb_state = circuit_breaker.get_state(fb_provider, fb_model)
        if fb_state == CircuitState.OPEN:
            any_fallback_open = True
            break

    # Unhealthy: OPEN pair had >= 50% share OR fallback also OPEN
    if max_open_share >= 50.0 or any_fallback_open:
        return "unhealthy", None

    # Degraded: OPEN pair had >= 5% but < 50% share and fallback available
    return "degraded", None


async def health_endpoint(request: Request) -> JSONResponse:
    """Full health and circuit breaker status endpoint."""
    settings: Settings = request.app.state.settings
    circuit_breaker: CircuitBreakerManager = request.app.state.circuit_breaker
    incident_store: IncidentStore = request.app.state.incident_store
    limiter: ConcurrencyLimiter = request.app.state.concurrency_limiter
    fallback_throttle: FallbackThrottle = request.app.state.fallback_throttle
    traffic_tracker: TrafficTracker = request.app.state.traffic_tracker

    # Get all breaker info
    all_breakers = circuit_breaker.get_all_breakers()

    # Get traffic shares
    traffic_shares = traffic_tracker.get_traffic_shares()
    total_requests = traffic_tracker.get_total_requests()

    # Get incidents from last 5 minutes for per-model counts
    now_utc = datetime.now(timezone.utc)
    five_min_ago = now_utc.timestamp() - 300
    all_incidents = incident_store.get_all()
    recent_incidents: list[dict[str, str]] = []
    for inc in all_incidents:
        try:
            ts = datetime.fromisoformat(inc.timestamp_utc).timestamp()
            if ts >= five_min_ago:
                recent_incidents.append({"model": inc.model})
        except (ValueError, AttributeError):
            pass

    # Build per-(provider, model) response
    models: dict[str, dict[str, Any]] = {}
    # Include all known breakers and all models with traffic
    all_keys = set(all_breakers.keys()) | set(traffic_shares.keys())
    for key in all_keys:
        breaker_info = all_breakers.get(key, {
            "circuit_state": CircuitState.CLOSED.value,
            "current_open_duration_s": float(settings.CIRCUIT_OPEN_DURATION_INITIAL_S),
            "backoff_multiplier": 1,
        })

        incident_count = sum(1 for inc in recent_incidents if inc["model"] == key)

        models[key] = {
            "circuit_state": breaker_info["circuit_state"],
            "traffic_share_pct": round(traffic_shares.get(key, 0.0), 2),
            "current_open_duration_s": breaker_info["current_open_duration_s"],
            "backoff_multiplier": breaker_info["backoff_multiplier"],
            "incident_count_5m": incident_count,
        }

    # Compute status
    status, data_quality = _compute_status(
        breaker_models=models,
        traffic_shares=traffic_shares,
        total_requests=total_requests,
        min_requests_5m=settings.HEALTH_MIN_REQUESTS_5M,
        fallback_models=settings.FALLBACK_MODELS,
        circuit_breaker=circuit_breaker,
    )

    response: dict[str, Any] = {
        "status": status,
        "models": models,
        "concurrency": {
            "primary": {
                "active": limiter.active_requests,
                "queued": limiter.queued_requests,
            },
            "fallback": {
                "active": fallback_throttle.active_requests,
            },
            "max_concurrent": limiter.max_concurrent,
        },
        "bypass_mode": settings.BYPASS_MODE,
        "bypass_url": settings.PRIMARY_PROVIDER_DIRECT_URL or "",
        "incident_buffer": {
            "used": incident_store.used,
            "capacity": incident_store.capacity,
            "utilization_pct": round(incident_store.utilization_pct, 2),
        },
    }

    if data_quality is not None:
        response["data_quality"] = data_quality

    return JSONResponse(content=response, status_code=200)
