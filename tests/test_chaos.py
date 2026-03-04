"""Chaos test suite — scenarios A, B, C.

Uses USE_MOCK_PROVIDER=true and httpx.AsyncClient with ASGI transport
to exercise failure scenarios end-to-end without network dependencies.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import httpx
import pytest

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

ENV_BASE: dict[str, str] = {
    "PRIMARY_MODEL": "mock/primary",
    "FALLBACK_MODELS": '["mock/fallback"]',
    "USE_MOCK_PROVIDER": "true",
    "METRICS_ENABLED": "false",
    "LOG_LEVEL": "WARNING",
    # Fast circuit breaker timings for tests
    "CIRCUIT_OPEN_DURATION_INITIAL_S": "5",
    "CIRCUIT_OPEN_DURATION_MAX_S": "10",
    "PRIMARY_TIMEOUT_S": "10",
    "FALLBACK_TIMEOUT_S": "10",
    # Lower latency thresholds for fast testing
    "LATENCY_WINDOW_SIZE": "100",
    "LATENCY_WINDOW_MIN_SAMPLES": "50",
    "LATENCY_COLD_START_THRESHOLD_MS": "500",
    "LATENCY_THRESHOLD_MULTIPLIER": "3.0",
    "LATENCY_SPIKE_FLOOR_MS": "200",
}


def _make_app(env_overrides: dict[str, str] | None = None) -> Any:
    """Create a fresh app with mock provider enabled."""
    env = {**ENV_BASE, **(env_overrides or {})}
    saved: dict[str, str | None] = {}
    for k, v in env.items():
        saved[k] = os.environ.get(k)
        os.environ[k] = v
    try:
        from proxy.main import create_app
        app = create_app()
    finally:
        for k, prev in saved.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev
    return app


async def _reset_state(client: httpx.AsyncClient) -> None:
    """Reset all runtime state between scenarios."""
    resp = await client.post("/_mock/reset-state", json={})
    assert resp.status_code == 200


async def _configure_mock(client: httpx.AsyncClient, **kwargs: Any) -> None:
    """Configure mock provider behaviour via API."""
    resp = await client.post("/_mock/config", json=kwargs)
    assert resp.status_code == 200


async def _reset_mock(client: httpx.AsyncClient) -> None:
    """Reset mock config to defaults."""
    resp = await client.post("/_mock/config", json={"reset": True})
    assert resp.status_code == 200


async def _chat(
    client: httpx.AsyncClient,
    messages: list[dict[str, str]] | None = None,
    stream: bool = False,
) -> httpx.Response:
    """Send a chat completion request."""
    body: dict[str, Any] = {
        "model": "mock/primary",
        "messages": messages or [{"role": "user", "content": "hello"}],
    }
    if stream:
        body["stream"] = True
    return await client.post("/v1/chat/completions", json=body)


async def _get_incidents(
    client: httpx.AsyncClient,
    incident_type: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch incidents, optionally filtered by type."""
    params: dict[str, str] = {"page_size": "200"}
    if incident_type:
        params["type"] = incident_type
    resp = await client.get("/v1/incidents", params=params)
    assert resp.status_code == 200
    data: list[dict[str, Any]] = resp.json()["incidents"]
    return data


# ---------------------------------------------------------------------------
# Scenario A — Delayed response: latency spike -> circuit opens
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scenario_a_delayed_response_latency_spike() -> None:
    """Mock introduces delay; 3 consecutive spikes in cold-start mode open circuit.

    Cold-start threshold is 500ms. Delay of 800ms should exceed it.
    After 3 consecutive spikes within 60s, circuit opens.
    Verify CIRCUIT_STATE_CHANGE incident with correlated_ids.
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        await _reset_state(client)

        # Configure mock with delay exceeding cold-start threshold (500ms)
        await _configure_mock(client, delay_ms=800, model_filter="primary")

        # Send 3 requests to trigger 3 consecutive latency spikes
        for i in range(3):
            resp = await _chat(client)
            # Requests should still succeed (spikes don't fail the request)
            assert resp.status_code == 200, f"Request {i+1} failed: {resp.text}"

        # Verify LATENCY_SPIKE incidents were created
        spike_incidents = await _get_incidents(client, "LATENCY_SPIKE")
        assert len(spike_incidents) >= 3, (
            f"Expected >= 3 LATENCY_SPIKE incidents, got {len(spike_incidents)}"
        )

        # Verify CIRCUIT_STATE_CHANGE incident (CLOSED -> OPEN)
        state_changes = await _get_incidents(client, "CIRCUIT_STATE_CHANGE")
        closed_to_open = [
            sc for sc in state_changes
            if sc["details"].get("from_state") == "CLOSED"
            and sc["details"].get("to_state") == "OPEN"
        ]
        assert len(closed_to_open) >= 1, (
            f"Expected CLOSED->OPEN transition, got: {state_changes}"
        )

        # Verify correlated_ids on the CIRCUIT_STATE_CHANGE incident
        transition = closed_to_open[0]
        assert len(transition["correlated_ids"]) > 0, (
            "CIRCUIT_STATE_CHANGE should have correlated_ids referencing spike incidents"
        )

        # Verify the correlated IDs reference actual LATENCY_SPIKE incidents
        spike_ids = {s["incident_id"] for s in spike_incidents}
        for cid in transition["correlated_ids"]:
            assert cid in spike_ids, (
                f"Correlated ID {cid} not found in spike incident IDs"
            )

        # After circuit opens, next request should be served by fallback
        await _reset_mock(client)  # Remove delay so fallback succeeds
        resp = await _chat(client)
        assert resp.status_code == 200
        served_by = resp.headers.get("x-served-by", "")
        assert "fallback" in served_by, (
            f"Expected fallback after circuit open, got: {served_by}"
        )


# ---------------------------------------------------------------------------
# Scenario B — Dropped stream mid-response
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scenario_b_dropped_stream_mid_response() -> None:
    """Mock sends 3 chunks then drops connection.

    Test asserts:
    - Terminal error SSE event emitted with stream_interrupted
    - OUTAGE incident created
    - No fallback attempt made (mid-stream — already committed to this model)
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        await _reset_state(client)

        # Configure mock to error after 3 chunks
        await _configure_mock(
            client,
            response_content="word1 word2 word3 word4 word5 word6 word7",
            stream_error_after_chunks=3,
            model_filter="primary",
        )

        # Send a streaming request
        resp = await _chat(client, stream=True)
        assert resp.status_code == 200  # SSE streaming returns 200 initially

        # Read the full SSE body
        body = resp.text
        lines = body.strip().split("\n")

        # Should contain some data chunks before the error
        data_lines = [l for l in lines if l.startswith("data: ") and l != "data: [DONE]"]
        assert len(data_lines) >= 1, "Expected at least some data chunks before error"

        # Should contain the terminal error event
        error_found = False
        for line in lines:
            if line.startswith("data: ") and "stream_interrupted" in line:
                error_found = True
                break
        assert error_found, (
            f"Expected stream_interrupted error event in SSE body, got:\n{body}"
        )

        # Should end with [DONE]
        done_lines = [l for l in lines if l == "data: [DONE]"]
        assert len(done_lines) >= 1, "Expected data: [DONE] after error event"

        # Verify OUTAGE incident created
        outage_incidents = await _get_incidents(client, "OUTAGE")
        assert len(outage_incidents) >= 1, (
            f"Expected OUTAGE incident from dropped stream, got {len(outage_incidents)}"
        )

        # Verify no fallback was attempted (mid-stream — no fallback possible)
        # The served_by in SSE comments should be primary, not fallback
        primary_comment = any("primary" in l for l in lines if l.startswith(": X-Served-By"))
        fallback_comment = any("fallback" in l for l in lines if l.startswith(": X-Served-By"))
        # If served-by comment was emitted (after first chunk), it should be primary
        if primary_comment or fallback_comment:
            assert primary_comment, "Stream should be served by primary (no mid-stream fallback)"
            assert not fallback_comment, "No fallback should occur mid-stream"


# ---------------------------------------------------------------------------
# Scenario C — Partial payload corruption (malformed JSON body)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scenario_c_partial_payload_corruption() -> None:
    """Mock returns malformed JSON body (simulated via corrupt_response flag).

    Test asserts:
    - OUTAGE incident created
    - Proxy returns HTTP 502 (not 500) with structured error body
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        await _reset_state(client)

        # Configure mock to return corrupt response for ALL models
        # (both primary and fallback fail)
        await _configure_mock(client, corrupt_response=True)

        resp = await _chat(client)

        # Should return 502 (not 500) — proxy handles gracefully
        assert resp.status_code == 502, (
            f"Expected 502 for corrupted response, got {resp.status_code}: {resp.text}"
        )

        # Response should have structured error body
        body = resp.json()
        assert body["error"] == "all_providers_failed", (
            f"Expected 'all_providers_failed' error, got: {body}"
        )
        assert "incident_ids" in body, "Response should include incident_ids"
        assert "attempted_models" in body, "Response should include attempted_models"

        # Verify OUTAGE incidents were created
        outage_incidents = await _get_incidents(client, "OUTAGE")
        assert len(outage_incidents) >= 1, (
            f"Expected OUTAGE incident(s) from corrupt response, got {len(outage_incidents)}"
        )

        # Verify at least one outage mentions the corruption
        error_messages = [o["details"].get("error_message", "") for o in outage_incidents]
        has_corrupt_msg = any("malformed" in msg.lower() or "json" in msg.lower()
                             for msg in error_messages)
        assert has_corrupt_msg, (
            f"Expected outage with malformed/JSON error message, got: {error_messages}"
        )
