"""Per-(provider, model) circuit breaker with exponential backoff and probe mutex."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from proxy.incident_store import Incident, IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass
class _BreakerState:
    """Internal state for a single (provider, model) circuit breaker."""

    state: CircuitState = CircuitState.CLOSED
    opened_at: float = 0.0
    open_duration_s: float = 60.0
    backoff_multiplier: int = 1
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class CircuitBreakerManager:
    """Manages per-(provider, model) circuit breakers.

    Each breaker has three states: CLOSED (normal), OPEN (blocking), HALF-OPEN (probing).
    Exponential backoff doubles the open duration on each failed probe, capped at max_s.
    A probe mutex ensures exactly one request probes during HALF-OPEN.
    """

    def __init__(
        self,
        incident_store: IncidentStore,
        initial_open_duration_s: int = 60,
        max_open_duration_s: int = 600,
    ) -> None:
        self._incident_store = incident_store
        self._initial_open_duration_s = initial_open_duration_s
        self._max_open_duration_s = max_open_duration_s
        self._breakers: dict[str, _BreakerState] = {}

    @staticmethod
    def _key(provider: str, model: str) -> str:
        return f"{provider}/{model}" if "/" not in model else model

    def _get_breaker(self, key: str) -> _BreakerState:
        if key not in self._breakers:
            self._breakers[key] = _BreakerState(
                open_duration_s=float(self._initial_open_duration_s),
            )
        return self._breakers[key]

    def get_state(self, provider: str, model: str) -> CircuitState:
        """Get the current state of a breaker, transitioning OPEN -> HALF_OPEN if timer expired."""
        key = self._key(provider, model)
        breaker = self._get_breaker(key)

        if breaker.state == CircuitState.OPEN:
            elapsed = time.monotonic() - breaker.opened_at
            if elapsed >= breaker.open_duration_s:
                # Timer expired — transition to HALF_OPEN
                old_state = breaker.state
                breaker.state = CircuitState.HALF_OPEN
                self._create_state_change_incident(
                    key=key,
                    from_state=old_state,
                    to_state=CircuitState.HALF_OPEN,
                    trigger="open_duration_expired",
                    correlated_ids=[],
                )

        return breaker.state

    def is_open(self, provider: str, model: str) -> bool:
        """Return True if the circuit is OPEN (blocking requests)."""
        return self.get_state(provider, model) == CircuitState.OPEN

    def open_circuit(
        self,
        provider: str,
        model: str,
        correlated_ids: Optional[list[str]] = None,
        cooldown_override_s: Optional[float] = None,
    ) -> str:
        """Open the circuit breaker for a (provider, model).

        Returns the incident_id of the CIRCUIT_STATE_CHANGE incident.
        """
        key = self._key(provider, model)
        breaker = self._get_breaker(key)
        old_state = breaker.state

        if cooldown_override_s is not None:
            breaker.open_duration_s = min(cooldown_override_s, float(self._max_open_duration_s))
            breaker.backoff_multiplier = 1
        # If re-opening from HALF_OPEN (probe failed), double the backoff
        elif old_state == CircuitState.HALF_OPEN:
            breaker.backoff_multiplier = min(
                breaker.backoff_multiplier * 2,
                self._max_open_duration_s // self._initial_open_duration_s,
            )
            breaker.open_duration_s = min(
                float(self._initial_open_duration_s * breaker.backoff_multiplier),
                float(self._max_open_duration_s),
            )
        else:
            # First open or re-open from CLOSED — use initial duration
            if old_state == CircuitState.CLOSED:
                breaker.open_duration_s = float(self._initial_open_duration_s)
                breaker.backoff_multiplier = 1

        breaker.state = CircuitState.OPEN
        breaker.opened_at = time.monotonic()

        incident = self._create_state_change_incident(
            key=key,
            from_state=old_state,
            to_state=CircuitState.OPEN,
            trigger="detector_signal",
            correlated_ids=correlated_ids or [],
        )
        return incident.incident_id

    async def try_acquire_probe(self, provider: str, model: str) -> bool:
        """Try to acquire the probe mutex for HALF-OPEN probing.

        Returns True if this caller is the probe (lock acquired, non-blocking).
        The caller MUST call `report_probe_result` when done.
        """
        key = self._key(provider, model)
        breaker = self._get_breaker(key)
        if breaker.state != CircuitState.HALF_OPEN:
            return False
        # Non-blocking acquire — only the first concurrent request gets through
        acquired = breaker.probe_lock.locked() is False
        if acquired:
            await breaker.probe_lock.acquire()
            return True
        return False

    def report_probe_success(
        self,
        provider: str,
        model: str,
    ) -> str:
        """Report a successful probe — close the circuit and reset backoff.

        Returns the incident_id of the CIRCUIT_STATE_CHANGE incident.
        """
        key = self._key(provider, model)
        breaker = self._get_breaker(key)
        old_state = breaker.state

        breaker.state = CircuitState.CLOSED
        breaker.open_duration_s = float(self._initial_open_duration_s)
        breaker.backoff_multiplier = 1

        # Release probe lock
        if breaker.probe_lock.locked():
            breaker.probe_lock.release()

        incident = self._create_state_change_incident(
            key=key,
            from_state=old_state,
            to_state=CircuitState.CLOSED,
            trigger="probe_success",
            correlated_ids=[],
        )
        return incident.incident_id

    def report_probe_failure(
        self,
        provider: str,
        model: str,
        correlated_ids: Optional[list[str]] = None,
    ) -> str:
        """Report a failed probe — re-open with doubled backoff.

        Returns the incident_id of the CIRCUIT_STATE_CHANGE incident.
        """
        key = self._key(provider, model)
        breaker = self._get_breaker(key)

        # Release probe lock before re-opening
        if breaker.probe_lock.locked():
            breaker.probe_lock.release()

        return self.open_circuit(
            provider, model, correlated_ids=correlated_ids,
        )

    def get_breaker_info(self, provider: str, model: str) -> dict[str, object]:
        """Get breaker info for health/status endpoints."""
        key = self._key(provider, model)
        breaker = self._get_breaker(key)
        # Refresh state (may transition OPEN -> HALF_OPEN)
        current_state = self.get_state(provider, model)
        return {
            "circuit_state": current_state.value,
            "current_open_duration_s": breaker.open_duration_s,
            "backoff_multiplier": breaker.backoff_multiplier,
        }

    def get_all_breakers(self) -> dict[str, dict[str, object]]:
        """Get info for all known breakers."""
        result: dict[str, dict[str, object]] = {}
        for key in list(self._breakers.keys()):
            parts = key.split("/", 1)
            if len(parts) == 2:
                provider, model = parts[0], key
            else:
                provider, model = "unknown", key
            result[key] = self.get_breaker_info(provider, model)
        return result

    def _create_state_change_incident(
        self,
        key: str,
        from_state: CircuitState,
        to_state: CircuitState,
        trigger: str,
        correlated_ids: list[str],
    ) -> Incident:
        parts = key.split("/", 1)
        provider = parts[0] if len(parts) == 2 else "unknown"
        model = key

        breaker = self._breakers.get(key)
        open_duration = breaker.open_duration_s if breaker else float(self._initial_open_duration_s)
        backoff = breaker.backoff_multiplier if breaker else 1

        incident = self._incident_store.create_incident(
            incident_type=IncidentType.CIRCUIT_STATE_CHANGE,
            severity=Severity.HIGH,
            provider=provider,
            model=model,
            details={
                "from_state": from_state.value,
                "to_state": to_state.value,
                "trigger": trigger,
                "open_duration_s": open_duration,
                "backoff_multiplier": backoff,
            },
            correlated_ids=correlated_ids,
        )

        # Update Prometheus gauge
        from proxy.metrics import record_circuit_state

        record_circuit_state(provider, model, to_state.value)

        logger.warning(
            "Circuit state change — key=%s from=%s to=%s trigger=%s open_duration=%.0fs backoff=%d",
            key,
            from_state.value,
            to_state.value,
            trigger,
            open_duration,
            backoff,
        )

        return incident
