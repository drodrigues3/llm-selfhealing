"""Latency spike detector with rolling P95 window per (provider, model)."""

from __future__ import annotations

import logging
import math
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from proxy.incident_store import IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)


@dataclass
class _ConsecutiveSpikes:
    """Tracks strictly consecutive spikes for a (provider, model) pair."""

    count: int = 0
    first_spike_time: float = 0.0
    incident_ids: list[str] = field(default_factory=list)


class LatencyWindow:
    """Rolling P95 latency tracker for a single (provider, model) pair."""

    def __init__(
        self,
        window_size: int = 100,
        min_samples: int = 50,
        spike_floor_ms: float = 500,
        cold_start_threshold_ms: float = 2000,
        threshold_multiplier: float = 3.0,
    ) -> None:
        self._window_size = window_size
        self._min_samples = min_samples
        self._spike_floor_ms = spike_floor_ms
        self._cold_start_threshold_ms = cold_start_threshold_ms
        self._threshold_multiplier = threshold_multiplier
        self._samples: deque[float] = deque(maxlen=window_size)

    @property
    def sample_count(self) -> int:
        return len(self._samples)

    @property
    def is_cold_start(self) -> bool:
        return len(self._samples) < self._min_samples

    def p95(self) -> Optional[float]:
        """Calculate P95 via sorted-rank: value at index ceil(0.95 * N)."""
        n = len(self._samples)
        if n == 0:
            return None
        sorted_vals = sorted(self._samples)
        idx = math.ceil(0.95 * n) - 1  # 0-based index
        return sorted_vals[idx]

    def effective_threshold(self) -> float:
        """Return the effective spike threshold in ms."""
        if self.is_cold_start:
            return self._cold_start_threshold_ms
        p95_val = self.p95()
        if p95_val is None:
            return self._cold_start_threshold_ms
        return max(self._threshold_multiplier * p95_val, self._spike_floor_ms)

    def record(self, latency_ms: float) -> None:
        """Record a latency sample."""
        self._samples.append(latency_ms)


class LatencyDetector:
    """Detects latency spikes across all (provider, model) pairs.

    Creates LATENCY_SPIKE incidents and signals when the circuit breaker
    should open (3 strictly consecutive spikes within 60 seconds).
    """

    CONSECUTIVE_SPIKE_WINDOW_S = 60.0
    CONSECUTIVE_SPIKE_THRESHOLD = 3

    def __init__(
        self,
        incident_store: IncidentStore,
        window_size: int = 100,
        min_samples: int = 50,
        spike_floor_ms: float = 500,
        cold_start_threshold_ms: float = 2000,
        threshold_multiplier: float = 3.0,
    ) -> None:
        self._incident_store = incident_store
        self._window_size = window_size
        self._min_samples = min_samples
        self._spike_floor_ms = spike_floor_ms
        self._cold_start_threshold_ms = cold_start_threshold_ms
        self._threshold_multiplier = threshold_multiplier
        self._windows: dict[str, LatencyWindow] = {}
        self._consecutive: dict[str, _ConsecutiveSpikes] = {}

    def _key(self, provider: str, model: str) -> str:
        return f"{provider}/{model}" if "/" not in model else model

    def _get_window(self, key: str) -> LatencyWindow:
        if key not in self._windows:
            self._windows[key] = LatencyWindow(
                window_size=self._window_size,
                min_samples=self._min_samples,
                spike_floor_ms=self._spike_floor_ms,
                cold_start_threshold_ms=self._cold_start_threshold_ms,
                threshold_multiplier=self._threshold_multiplier,
            )
        return self._windows[key]

    def record_latency(
        self, provider: str, model: str, latency_ms: float
    ) -> Optional[str]:
        """Record a latency observation and detect spikes.

        Returns the incident_id if a spike was detected, or None.
        Also returns a signal to open the circuit breaker by raising
        the should_open flag on the return value — callers should check
        the `should_open_circuit` method after calling this.
        """
        key = self._key(provider, model)
        window = self._get_window(key)
        threshold = window.effective_threshold()
        cold_start = window.is_cold_start
        p95_val = window.p95()

        # Record the sample (after computing threshold against prior window)
        window.record(latency_ms)

        if latency_ms <= threshold:
            # Normal request — reset consecutive spike counter
            if key in self._consecutive:
                self._consecutive[key] = _ConsecutiveSpikes()
            return None

        # Spike detected — create incident
        incident = self._incident_store.create_incident(
            incident_type=IncidentType.LATENCY_SPIKE,
            severity=Severity.MEDIUM,
            provider=provider,
            model=model,
            details={
                "observed_ms": round(latency_ms, 2),
                "p95_baseline_ms": round(p95_val, 2) if p95_val is not None else None,
                "effective_threshold_ms": round(threshold, 2),
                "cold_start": cold_start,
            },
        )

        # Track consecutive spikes
        now = time.monotonic()
        if key not in self._consecutive:
            self._consecutive[key] = _ConsecutiveSpikes()

        spikes = self._consecutive[key]

        if spikes.count == 0:
            # First spike in a new run
            spikes.count = 1
            spikes.first_spike_time = now
            spikes.incident_ids = [incident.incident_id]
        else:
            # Check if still within the 60s window from the first spike
            if now - spikes.first_spike_time <= self.CONSECUTIVE_SPIKE_WINDOW_S:
                spikes.count += 1
                spikes.incident_ids.append(incident.incident_id)
            else:
                # Window expired — start a new run
                spikes.count = 1
                spikes.first_spike_time = now
                spikes.incident_ids = [incident.incident_id]

        return incident.incident_id

    def should_open_circuit(self, provider: str, model: str) -> Optional[list[str]]:
        """Check if the circuit breaker should open for a (provider, model).

        Returns a list of correlated incident IDs if the circuit should open,
        or None if it should stay closed.
        """
        key = self._key(provider, model)
        spikes = self._consecutive.get(key)
        if spikes is None:
            return None
        if spikes.count >= self.CONSECUTIVE_SPIKE_THRESHOLD:
            now = time.monotonic()
            if now - spikes.first_spike_time <= self.CONSECUTIVE_SPIKE_WINDOW_S:
                correlated = list(spikes.incident_ids)
                # Reset after signaling
                self._consecutive[key] = _ConsecutiveSpikes()
                return correlated
            else:
                # Window expired
                self._consecutive[key] = _ConsecutiveSpikes()
        return None

    def get_window(self, provider: str, model: str) -> Optional[LatencyWindow]:
        """Get the latency window for a (provider, model), if it exists."""
        key = self._key(provider, model)
        return self._windows.get(key)
