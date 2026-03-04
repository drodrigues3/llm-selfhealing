"""Prometheus metrics for the LLM proxy."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

# Request counter: labels provider, model, status (success/fallback/error)
REQUEST_TOTAL = Counter(
    "llm_proxy_request_total",
    "Total LLM proxy requests",
    ["provider", "model", "status"],
)

# Request duration histogram: labels provider, model, stream
REQUEST_DURATION_SECONDS = Histogram(
    "llm_proxy_request_duration_seconds",
    "Request duration in seconds",
    ["provider", "model", "stream"],
)

# Circuit breaker state gauge: 0=CLOSED, 1=HALF-OPEN, 2=OPEN
CIRCUIT_BREAKER_STATE = Gauge(
    "llm_proxy_circuit_breaker_state",
    "Circuit breaker state (0=CLOSED, 1=HALF-OPEN, 2=OPEN)",
    ["provider", "model"],
)

# Incident counter: labels type, severity
INCIDENT_TOTAL = Counter(
    "llm_proxy_incident_total",
    "Total incidents created",
    ["type", "severity"],
)

# TTFT histogram for streaming requests: labels provider, model
TTFT_SECONDS = Histogram(
    "llm_proxy_ttft_seconds",
    "Time to first token in seconds (streaming only)",
    ["provider", "model"],
)

# Active requests gauge: label path (primary/fallback)
ACTIVE_REQUESTS = Gauge(
    "llm_proxy_active_requests",
    "Currently active requests",
    ["path"],
)

# Queued requests gauge (no labels)
QUEUED_REQUESTS = Gauge(
    "llm_proxy_queued_requests",
    "Currently queued requests",
)

# Map CircuitState values to numeric gauge values
_CIRCUIT_STATE_VALUES = {
    "CLOSED": 0,
    "HALF_OPEN": 1,
    "OPEN": 2,
}


def record_circuit_state(provider: str, model: str, state: str) -> None:
    """Update the circuit breaker state gauge for a (provider, model)."""
    CIRCUIT_BREAKER_STATE.labels(provider=provider, model=model).set(
        _CIRCUIT_STATE_VALUES.get(state, 0)
    )
