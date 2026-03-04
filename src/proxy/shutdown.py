"""Graceful shutdown handler for SIGTERM signals."""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from typing import Any

from proxy.logging_config import log_structured

logger = logging.getLogger(__name__)


class ShutdownManager:
    """Manages graceful shutdown on SIGTERM.

    - Sets a flag so new requests receive HTTP 503.
    - Waits for in-flight requests to drain up to a grace period.
    - Emits structured logs at shutdown start and complete.
    """

    def __init__(self, grace_period_s: float) -> None:
        self._grace_period_s = grace_period_s
        self._shutting_down = False
        self._active_requests = 0
        self._drain_event = asyncio.Event()
        self._drain_event.set()  # No active requests initially
        self._shutdown_complete: asyncio.Event | None = None
        self._initial_active = 0
        self._start_time = 0.0

    @property
    def is_shutting_down(self) -> bool:
        return self._shutting_down

    def track_request_start(self) -> None:
        """Call when a request starts processing."""
        self._active_requests += 1
        self._drain_event.clear()

    def track_request_end(self) -> None:
        """Call when a request finishes processing."""
        self._active_requests -= 1
        if self._active_requests <= 0:
            self._active_requests = 0
            self._drain_event.set()

    @property
    def active_requests(self) -> int:
        return self._active_requests

    def install_signal_handler(self, loop: asyncio.AbstractEventLoop) -> None:
        """Install SIGTERM handler on the given event loop."""
        try:
            loop.add_signal_handler(signal.SIGTERM, self._handle_sigterm, loop)
        except NotImplementedError:
            # Windows does not support add_signal_handler
            signal.signal(signal.SIGTERM, lambda s, f: loop.call_soon_threadsafe(self._handle_sigterm, loop))

    def _handle_sigterm(self, loop: asyncio.AbstractEventLoop) -> None:
        """Handle SIGTERM by initiating graceful shutdown."""
        if self._shutting_down:
            return  # Already shutting down
        self._shutting_down = True
        self._initial_active = self._active_requests
        self._start_time = time.monotonic()

        log_structured(logger, logging.INFO, {
            "event_type": "shutdown_initiated",
            "active_requests": self._active_requests,
        })

        # Schedule the drain coroutine
        loop.create_task(self._drain_and_exit())

    async def _drain_and_exit(self) -> None:
        """Wait for in-flight requests to drain, then exit."""
        if self._active_requests > 0:
            try:
                await asyncio.wait_for(
                    self._drain_event.wait(),
                    timeout=self._grace_period_s,
                )
            except asyncio.TimeoutError:
                pass  # Grace period expired

        elapsed = time.monotonic() - self._start_time
        drained = self._initial_active - self._active_requests
        timed_out = self._active_requests

        log_structured(logger, logging.INFO, {
            "event_type": "shutdown_complete",
            "drained_requests": drained,
            "timed_out_requests": timed_out,
            "elapsed_s": round(elapsed, 2),
        })

        # Exit cleanly
        raise SystemExit(0)
