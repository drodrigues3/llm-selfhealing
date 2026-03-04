"""Load test suite — sustained throughput, memory stability, no deadlock.

Uses httpx.AsyncClient with ASGI transport and USE_MOCK_PROVIDER=true.
Tagged with @pytest.mark.load — excluded from default runs.
Run explicitly with: pytest -m load
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx
import psutil
import pytest

# ---------------------------------------------------------------------------
# Shared helpers (same pattern as test_chaos.py)
# ---------------------------------------------------------------------------

ENV_BASE: dict[str, str] = {
    "PRIMARY_MODEL": "mock/primary",
    "FALLBACK_MODELS": '["mock/fallback"]',
    "USE_MOCK_PROVIDER": "true",
    "METRICS_ENABLED": "false",
    "LOG_LEVEL": "WARNING",
    "CIRCUIT_OPEN_DURATION_INITIAL_S": "60",
    "CIRCUIT_OPEN_DURATION_MAX_S": "600",
    "PRIMARY_TIMEOUT_S": "30",
    "FALLBACK_TIMEOUT_S": "20",
    # High concurrency limits for load testing
    "MAX_CONCURRENT_REQUESTS": "200",
    "FALLBACK_MAX_CONCURRENT_REQUESTS": "100",
    "REQUEST_QUEUE_SIZE": "100",
    "QUEUE_WAIT_TIMEOUT_S": "30",
}

CHAT_PAYLOAD: dict[str, Any] = {
    "model": "mock/primary",
    "messages": [{"role": "user", "content": "hello"}],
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


# ---------------------------------------------------------------------------
# Scenario: Sustained throughput
# ---------------------------------------------------------------------------


@pytest.mark.load
async def test_sustained_throughput() -> None:
    """100 RPS for 60 seconds (6000 total requests).

    Asserts:
    - p99 proxy overhead <= 30ms
    - Zero 5xx from the proxy itself
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)

    rps = 100
    duration_s = 60
    total_requests = rps * duration_s

    latencies: list[float] = []
    error_count = 0

    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        # Pre-warm: send a few requests to initialise internal state
        for _ in range(10):
            await client.post("/v1/chat/completions", json=CHAT_PAYLOAD)

        # Send requests in sub-batches within each second to approximate
        # real RPS more closely (avoids event loop contention from 100
        # simultaneous tasks). 10 sub-batches of 10 requests per second.
        sub_batches = 10
        sub_batch_size = rps // sub_batches
        sub_interval = 1.0 / sub_batches

        for _sec in range(duration_s):
            sec_start = time.monotonic()

            for sub in range(sub_batches):
                sub_start = time.monotonic()

                tasks = [_timed_request(client) for _ in range(sub_batch_size)]
                results = await asyncio.gather(*tasks, return_exceptions=True)

                for result in results:
                    if isinstance(result, BaseException):
                        error_count += 1
                    else:
                        status, latency_ms = result
                        latencies.append(latency_ms)
                        if status >= 500:
                            error_count += 1

                # Pace sub-batch
                sub_elapsed = time.monotonic() - sub_start
                if sub_elapsed < sub_interval:
                    await asyncio.sleep(sub_interval - sub_elapsed)

            # Pace: ensure full second elapsed
            sec_elapsed = time.monotonic() - sec_start
            if sec_elapsed < 1.0:
                await asyncio.sleep(1.0 - sec_elapsed)

    assert len(latencies) >= total_requests * 0.95, (
        f"Too many dropped requests: {len(latencies)}/{total_requests}"
    )

    # p99 calculation
    latencies.sort()
    p99_idx = int(len(latencies) * 0.99)
    p99_ms = latencies[p99_idx] if p99_idx < len(latencies) else latencies[-1]

    assert p99_ms <= 30.0, f"p99 latency {p99_ms:.2f}ms exceeds 30ms threshold"
    assert error_count == 0, f"{error_count} 5xx errors during sustained load"


async def _timed_request(client: httpx.AsyncClient) -> tuple[int, float]:
    """Send a single request and return (status_code, latency_ms)."""
    start = time.monotonic()
    resp = await client.post("/v1/chat/completions", json=CHAT_PAYLOAD)
    elapsed_ms = (time.monotonic() - start) * 1000
    return resp.status_code, elapsed_ms


# ---------------------------------------------------------------------------
# Scenario: Memory stability
# ---------------------------------------------------------------------------


@pytest.mark.load
async def test_memory_stability() -> None:
    """100 RPS for 60 seconds; RSS at end <= 1.5x RSS at start.

    Measured via psutil.Process().memory_info().rss.
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)
    proc = psutil.Process(os.getpid())

    rps = 100
    duration_s = 60

    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        # Pre-warm
        for _ in range(10):
            await client.post("/v1/chat/completions", json=CHAT_PAYLOAD)

        # Force GC and measure baseline
        import gc

        gc.collect()
        rss_start = proc.memory_info().rss

        for _ in range(duration_s):
            batch_start = time.monotonic()

            tasks = [
                client.post("/v1/chat/completions", json=CHAT_PAYLOAD)
                for _ in range(rps)
            ]
            await asyncio.gather(*tasks, return_exceptions=True)

            elapsed = time.monotonic() - batch_start
            if elapsed < 1.0:
                await asyncio.sleep(1.0 - elapsed)

        gc.collect()
        rss_end = proc.memory_info().rss

    ratio = rss_end / rss_start
    assert ratio <= 1.5, (
        f"Memory grew {ratio:.2f}x (start={rss_start / 1024 / 1024:.1f}MB, "
        f"end={rss_end / 1024 / 1024:.1f}MB)"
    )


# ---------------------------------------------------------------------------
# Scenario: No deadlock
# ---------------------------------------------------------------------------


@pytest.mark.load
async def test_no_deadlock() -> None:
    """After sustained load, all semaphore slots are released.

    active_requests in /v1/health returns to 0 within 5 seconds.
    """
    app = _make_app()
    transport = httpx.ASGITransport(app=app)

    rps = 100
    duration_s = 60

    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        # Pre-warm
        for _ in range(5):
            await client.post("/v1/chat/completions", json=CHAT_PAYLOAD)

        # Sustained load
        for _ in range(duration_s):
            batch_start = time.monotonic()

            tasks = [
                client.post("/v1/chat/completions", json=CHAT_PAYLOAD)
                for _ in range(rps)
            ]
            await asyncio.gather(*tasks, return_exceptions=True)

            elapsed = time.monotonic() - batch_start
            if elapsed < 1.0:
                await asyncio.sleep(1.0 - elapsed)

        # After load completes, check active_requests returns to 0
        deadline = time.monotonic() + 5.0
        active = -1
        while time.monotonic() < deadline:
            resp = await client.get("/v1/health")
            health = resp.json()
            active = health.get("concurrency", {}).get("primary", {}).get("active", -1)
            if active == 0:
                break
            await asyncio.sleep(0.1)

        assert active == 0, (
            f"active_requests did not return to 0 within 5s (stuck at {active})"
        )
