"""Token rate limit detector — classifies HTTP 429 as RATE_LIMIT incidents."""

from __future__ import annotations

import logging
from typing import Optional

from proxy.incident_store import IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)

DEFAULT_COOLDOWN_S = 60


class RateLimitDetector:
    """Detects provider rate limiting (HTTP 429).

    Creates RATE_LIMIT incidents and signals that the circuit breaker
    should open immediately on the first 429.
    """

    def __init__(self, incident_store: IncidentStore) -> None:
        self._incident_store = incident_store

    @staticmethod
    def is_rate_limited(status_code: int) -> bool:
        """Return True if the HTTP status code indicates rate limiting."""
        return status_code == 429

    def record_rate_limit(
        self,
        provider: str,
        model: str,
        retry_after_seconds: Optional[float] = None,
    ) -> tuple[str, float]:
        """Record a rate limit event and create a RATE_LIMIT incident.

        Args:
            provider: The provider name (e.g. 'openai').
            model: The model identifier (e.g. 'openai/gpt-4o').
            retry_after_seconds: Value from Retry-After header, or None.

        Returns:
            Tuple of (incident_id, cooldown_seconds) where cooldown_seconds
            is the Retry-After value or DEFAULT_COOLDOWN_S if not provided.
        """
        cooldown = retry_after_seconds if retry_after_seconds is not None else float(DEFAULT_COOLDOWN_S)

        incident = self._incident_store.create_incident(
            incident_type=IncidentType.RATE_LIMIT,
            severity=Severity.HIGH,
            provider=provider,
            model=model,
            details={
                "retry_after_seconds": cooldown,
            },
        )

        return incident.incident_id, cooldown
