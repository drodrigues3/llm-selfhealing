"""In-memory incident log with ring buffer and correlated IDs."""

from __future__ import annotations

import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from proxy.logging_config import log_structured

logger = logging.getLogger(__name__)

BUFFER_CAPACITY = 1000


class IncidentType(str, Enum):
    LATENCY_SPIKE = "LATENCY_SPIKE"
    OUTAGE = "OUTAGE"
    RATE_LIMIT = "RATE_LIMIT"
    PROMPT_INJECTION = "PROMPT_INJECTION"
    TOXIC_OUTPUT = "TOXIC_OUTPUT"
    CIRCUIT_STATE_CHANGE = "CIRCUIT_STATE_CHANGE"


class Severity(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


@dataclass
class Incident:
    """A single incident record."""

    incident_id: str
    type: IncidentType
    severity: Severity
    provider: str
    model: str
    timestamp_utc: str
    details: dict[str, Any]
    runbook_url: str
    resolved_at: Optional[str] = None
    fallback_used: bool = False
    correlated_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "type": self.type.value,
            "severity": self.severity.value,
            "provider": self.provider,
            "model": self.model,
            "timestamp_utc": self.timestamp_utc,
            "details": self.details,
            "runbook_url": self.runbook_url,
            "resolved_at": self.resolved_at,
            "fallback_used": self.fallback_used,
            "correlated_ids": self.correlated_ids,
        }


# Default runbook URLs keyed by incident type
_DEFAULT_RUNBOOK_URLS: dict[IncidentType, str] = {
    IncidentType.LATENCY_SPIKE: "RUNBOOK.md#latency-spike",
    IncidentType.OUTAGE: "RUNBOOK.md#outage",
    IncidentType.RATE_LIMIT: "RUNBOOK.md#rate-limit",
    IncidentType.PROMPT_INJECTION: "RUNBOOK.md#prompt-injection",
    IncidentType.TOXIC_OUTPUT: "RUNBOOK.md#toxic-output",
    IncidentType.CIRCUIT_STATE_CHANGE: "RUNBOOK.md#circuit-state-change",
}

# Mapping from IncidentType to Settings field name for runbook URL override
_RUNBOOK_SETTINGS_MAP: dict[IncidentType, str] = {
    IncidentType.LATENCY_SPIKE: "RUNBOOK_URL_LATENCY_SPIKE",
    IncidentType.OUTAGE: "RUNBOOK_URL_OUTAGE",
    IncidentType.RATE_LIMIT: "RUNBOOK_URL_RATE_LIMIT",
    IncidentType.PROMPT_INJECTION: "RUNBOOK_URL_PROMPT_INJECTION",
    IncidentType.TOXIC_OUTPUT: "RUNBOOK_URL_TOXIC_OUTPUT",
    IncidentType.CIRCUIT_STATE_CHANGE: "RUNBOOK_URL_CIRCUIT_STATE_CHANGE",
}


class IncidentStore:
    """Ring-buffer backed incident store with rate warning."""

    def __init__(self, pod_name: str, runbook_urls: Optional[dict[IncidentType, str]] = None) -> None:
        self._buffer: deque[Incident] = deque(maxlen=BUFFER_CAPACITY)
        self._pod_name = pod_name
        self._runbook_urls: dict[IncidentType, str] = dict(_DEFAULT_RUNBOOK_URLS)
        if runbook_urls:
            self._runbook_urls.update(runbook_urls)
        # Track incident creation timestamps for rate warning
        self._recent_timestamps: deque[float] = deque()
        self._rate_warn_threshold: int = 60  # default, can be overridden

    def set_rate_warn_threshold(self, threshold: int) -> None:
        self._rate_warn_threshold = threshold

    def create_incident(
        self,
        incident_type: IncidentType,
        severity: Severity,
        provider: str,
        model: str,
        details: dict[str, Any],
        correlated_ids: Optional[list[str]] = None,
        fallback_used: bool = False,
    ) -> Incident:
        """Create and store an incident, returning it."""
        incident_id = f"{self._pod_name}-{uuid.uuid4()}"
        now_utc = datetime.now(timezone.utc).isoformat()
        runbook_url = self._runbook_urls.get(incident_type, "")

        incident = Incident(
            incident_id=incident_id,
            type=incident_type,
            severity=severity,
            provider=provider,
            model=model,
            timestamp_utc=now_utc,
            details=details,
            runbook_url=runbook_url,
            correlated_ids=correlated_ids or [],
            fallback_used=fallback_used,
        )

        self._buffer.append(incident)
        self._check_rate_warning()

        # Structured log: WARN for LOW/MEDIUM, ERROR for HIGH
        log_level = logging.ERROR if severity == Severity.HIGH else logging.WARNING
        log_structured(logger, log_level, {
            "event_type": "incident_created",
            **incident.to_dict(),
        })

        # Update Prometheus metric
        from proxy.metrics import INCIDENT_TOTAL

        INCIDENT_TOTAL.labels(type=incident_type.value, severity=severity.value).inc()

        return incident

    def _check_rate_warning(self) -> None:
        """Emit a warning if incident creation rate exceeds threshold."""
        now = time.monotonic()
        self._recent_timestamps.append(now)
        # Prune timestamps older than 60 seconds
        cutoff = now - 60.0
        while self._recent_timestamps and self._recent_timestamps[0] < cutoff:
            self._recent_timestamps.popleft()
        count = len(self._recent_timestamps)
        if count > self._rate_warn_threshold:
            log_structured(logger, logging.WARNING, {
                "event_type": "high_incident_rate",
                "incidents_per_min": count,
                "threshold": self._rate_warn_threshold,
            })

    def resolve(self, incident_id: str) -> bool:
        """Mark an incident as resolved. Returns True if found."""
        for inc in self._buffer:
            if inc.incident_id == incident_id:
                inc.resolved_at = datetime.now(timezone.utc).isoformat()
                return True
        return False

    def get_all(self) -> list[Incident]:
        """Return all incidents oldest-first."""
        return list(self._buffer)

    def query(
        self,
        incident_type: Optional[str] = None,
        severity: Optional[str] = None,
        since: Optional[str] = None,
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[Incident], int]:
        """Query incidents with optional filters and pagination.

        Returns (page_results, total_matching).
        """
        page_size = max(1, min(page_size, 200))
        page = max(1, page)

        results: list[Incident] = []
        for inc in self._buffer:
            if incident_type and inc.type.value != incident_type:
                continue
            if severity and inc.severity.value != severity:
                continue
            if since and inc.timestamp_utc < since:
                continue
            results.append(inc)

        total = len(results)
        start = (page - 1) * page_size
        end = start + page_size
        return results[start:end], total

    @property
    def used(self) -> int:
        return len(self._buffer)

    @property
    def capacity(self) -> int:
        return BUFFER_CAPACITY

    @property
    def utilization_pct(self) -> float:
        return (len(self._buffer) / BUFFER_CAPACITY) * 100.0
