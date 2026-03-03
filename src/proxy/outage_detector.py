"""Provider outage detector — classifies 5xx errors and timeouts as OUTAGE incidents."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Optional

from proxy.incident_store import IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)

_OUTAGE_STATUS_CODES = {500, 502, 503, 504}

CONSECUTIVE_OUTAGE_THRESHOLD = 2
CONSECUTIVE_OUTAGE_WINDOW_S = 30.0


@dataclass
class _ConsecutiveOutages:
    """Tracks consecutive outages for a (provider, model) pair."""

    count: int = 0
    first_outage_time: float = 0.0
    incident_ids: list[str] = field(default_factory=list)


class OutageDetector:
    """Detects provider outages (5xx errors and timeouts).

    Creates OUTAGE incidents and signals when the circuit breaker
    should open (2 consecutive outages within 30 seconds).
    """

    def __init__(self, incident_store: IncidentStore) -> None:
        self._incident_store = incident_store
        self._consecutive: dict[str, _ConsecutiveOutages] = {}

    @staticmethod
    def _key(provider: str, model: str) -> str:
        return f"{provider}/{model}" if "/" not in model else model

    @staticmethod
    def is_outage_status(status_code: int) -> bool:
        """Return True if the HTTP status code is classified as an outage."""
        return status_code in _OUTAGE_STATUS_CODES

    def record_success(self, provider: str, model: str) -> None:
        """Record a successful request, resetting the consecutive outage counter."""
        key = self._key(provider, model)
        if key in self._consecutive:
            self._consecutive[key] = _ConsecutiveOutages()

    def record_outage(
        self,
        provider: str,
        model: str,
        http_status: int | str,
        error_message: str,
    ) -> str:
        """Record an outage event and create an OUTAGE incident.

        Args:
            provider: The provider name (e.g. 'openai').
            model: The model identifier (e.g. 'openai/gpt-4o').
            http_status: HTTP status code or 'TIMEOUT'.
            error_message: Description of the error.

        Returns:
            The incident_id of the created OUTAGE incident.
        """
        incident = self._incident_store.create_incident(
            incident_type=IncidentType.OUTAGE,
            severity=Severity.HIGH,
            provider=provider,
            model=model,
            details={
                "http_status": http_status,
                "error_message": error_message,
            },
        )

        # Track consecutive outages
        key = self._key(provider, model)
        now = time.monotonic()

        if key not in self._consecutive:
            self._consecutive[key] = _ConsecutiveOutages()

        outages = self._consecutive[key]

        if outages.count == 0:
            outages.count = 1
            outages.first_outage_time = now
            outages.incident_ids = [incident.incident_id]
        else:
            if now - outages.first_outage_time <= CONSECUTIVE_OUTAGE_WINDOW_S:
                outages.count += 1
                outages.incident_ids.append(incident.incident_id)
            else:
                # Window expired — start a new run
                outages.count = 1
                outages.first_outage_time = now
                outages.incident_ids = [incident.incident_id]

        return incident.incident_id

    def should_open_circuit(self, provider: str, model: str) -> Optional[list[str]]:
        """Check if the circuit breaker should open for a (provider, model).

        Returns a list of correlated incident IDs if the circuit should open,
        or None if it should stay closed.
        """
        key = self._key(provider, model)
        outages = self._consecutive.get(key)
        if outages is None:
            return None
        if outages.count >= CONSECUTIVE_OUTAGE_THRESHOLD:
            now = time.monotonic()
            if now - outages.first_outage_time <= CONSECUTIVE_OUTAGE_WINDOW_S:
                correlated = list(outages.incident_ids)
                # Reset after signaling
                self._consecutive[key] = _ConsecutiveOutages()
                return correlated
            else:
                # Window expired
                self._consecutive[key] = _ConsecutiveOutages()
        return None
