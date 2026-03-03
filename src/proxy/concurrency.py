"""Concurrency limiter with FIFO queue for the proxy."""

from __future__ import annotations

import asyncio
import logging

logger = logging.getLogger(__name__)


class ConcurrencyLimiter:
    """Enforces concurrency limits with a bounded FIFO queue.

    - Up to ``max_concurrent`` requests run simultaneously (via asyncio.Semaphore).
    - Up to ``queue_size`` additional requests wait in a FIFO queue.
    - Overflow beyond the queue is rejected immediately.
    - Queued requests that wait longer than ``queue_timeout_s`` are ejected.
    """

    def __init__(
        self,
        max_concurrent: int,
        queue_size: int,
        queue_timeout_s: float,
    ) -> None:
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._max_concurrent = max_concurrent
        self._queue_size = queue_size
        self._queue_timeout_s = queue_timeout_s
        self._active: int = 0
        self._queued: int = 0

    @property
    def active_requests(self) -> int:
        return self._active

    @property
    def queued_requests(self) -> int:
        return self._queued

    @property
    def max_concurrent(self) -> int:
        return self._max_concurrent

    @property
    def queue_size(self) -> int:
        return self._queue_size

    def is_fully_saturated(self) -> bool:
        """Return True when both semaphore is full AND queue is full."""
        return (
            self._active >= self._max_concurrent
            and self._queued >= self._queue_size
        )

    async def acquire(self) -> None:
        """Acquire a slot, waiting in the queue if necessary.

        Raises:
            QueueFullError: if the queue is already at capacity.
            QueueTimeoutError: if the request waited longer than the timeout.
        """
        if self._semaphore.locked() and self._queued >= self._queue_size:
            raise QueueFullError()

        if self._semaphore.locked():
            self._queued += 1
            try:
                await asyncio.wait_for(
                    self._semaphore.acquire(),
                    timeout=self._queue_timeout_s,
                )
            except asyncio.TimeoutError:
                raise QueueTimeoutError()
            finally:
                self._queued -= 1
        else:
            await self._semaphore.acquire()

        self._active += 1

    def release(self) -> None:
        """Release a concurrency slot."""
        self._active -= 1
        self._semaphore.release()


class FallbackThrottle:
    """Separate concurrency limiter for the fallback path.

    Caps concurrent fallback requests at ``max_concurrent``.
    Requests exceeding the limit are rejected immediately (no queue).
    """

    def __init__(self, max_concurrent: int) -> None:
        self._max_concurrent = max_concurrent
        self._active: int = 0

    @property
    def active_requests(self) -> int:
        return self._active

    @property
    def max_concurrent(self) -> int:
        return self._max_concurrent

    def try_acquire(self) -> bool:
        """Try to acquire a fallback slot without blocking.

        Returns True if acquired, False if at capacity.
        Single-threaded async — no lock needed.
        """
        if self._active >= self._max_concurrent:
            return False
        self._active += 1
        return True

    def release(self) -> None:
        """Release a fallback concurrency slot."""
        self._active -= 1


class FallbackThrottledError(Exception):
    """Raised when the fallback concurrency limit is exceeded."""


class QueueFullError(Exception):
    """Raised when the request queue is at capacity."""


class QueueTimeoutError(Exception):
    """Raised when a queued request exceeds the wait timeout."""
