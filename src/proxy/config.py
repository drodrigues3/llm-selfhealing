"""Centralised configuration module with typed validation via pydantic-settings."""

from __future__ import annotations

import logging
import socket
from typing import Optional

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings

logger = logging.getLogger(__name__)


class Settings(BaseSettings):
    """All tuneable proxy parameters, readable from environment variables."""

    # --- Model routing ---
    PRIMARY_MODEL: str
    FALLBACK_MODELS: list[str] = []
    FALLBACK_MODEL: Optional[str] = None  # singular alias

    # --- Latency detector ---
    LATENCY_WINDOW_SIZE: int = 100
    LATENCY_WINDOW_MIN_SAMPLES: int = 50
    LATENCY_SPIKE_FLOOR_MS: float = 500
    LATENCY_COLD_START_THRESHOLD_MS: float = 2000
    LATENCY_THRESHOLD_MULTIPLIER: float = 3.0

    # --- Circuit breaker ---
    CIRCUIT_OPEN_DURATION_INITIAL_S: int = 60
    CIRCUIT_OPEN_DURATION_MAX_S: int = 600

    # --- Timeouts ---
    PRIMARY_TIMEOUT_S: int = 30
    FALLBACK_TIMEOUT_S: int = 20
    PROXY_TIMEOUT_S: Optional[int] = None  # computed default below

    # --- Bypass ---
    BYPASS_MODE: bool = False
    PRIMARY_PROVIDER_DIRECT_URL: Optional[str] = None

    # --- Content safety ---
    BLOCK_ON_INJECTION: bool = False
    BLOCK_ON_TOXIC: bool = False
    STREAMING_TOXIC_MODE: str = "detection"
    TOXIC_BUFFER_MAX_BYTES: int = 524288
    PREBUFFER_MAX_BYTES: int = 2097152

    # --- Concurrency ---
    MAX_CONCURRENT_REQUESTS: int = 50
    FALLBACK_MAX_CONCURRENT_REQUESTS: int = 20
    REQUEST_QUEUE_SIZE: int = 20
    QUEUE_WAIT_TIMEOUT_S: int = 10

    # --- Health / observability ---
    HEALTH_MIN_REQUESTS_5M: int = 20
    INCIDENT_RATE_WARN_PER_MIN: int = 60
    METRICS_ENABLED: bool = True
    LOG_LEVEL: str = "INFO"
    USE_MOCK_PROVIDER: bool = False

    # --- Shutdown ---
    SHUTDOWN_GRACE_PERIOD_S: int = 30

    # --- Runbook URLs (per incident type) ---
    RUNBOOK_URL_LATENCY_SPIKE: str = "RUNBOOK.md#latency-spike"
    RUNBOOK_URL_OUTAGE: str = "RUNBOOK.md#outage"
    RUNBOOK_URL_RATE_LIMIT: str = "RUNBOOK.md#rate-limit"
    RUNBOOK_URL_PROMPT_INJECTION: str = "RUNBOOK.md#prompt-injection"
    RUNBOOK_URL_TOXIC_OUTPUT: str = "RUNBOOK.md#toxic-output"
    RUNBOOK_URL_CIRCUIT_STATE_CHANGE: str = "RUNBOOK.md#circuit-state-change"

    # --- Pod identity ---
    POD_NAME: Optional[str] = None

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    @field_validator("FALLBACK_MODELS", mode="before")
    @classmethod
    def parse_fallback_models(cls, v: object) -> list[str]:
        if isinstance(v, str):
            return [m.strip() for m in v.split(",") if m.strip()]
        if isinstance(v, list):
            return v
        return []

    @model_validator(mode="after")
    def resolve_fallback_alias(self) -> "Settings":
        """If FALLBACK_MODELS is empty but FALLBACK_MODEL (singular) is set, use it."""
        if not self.FALLBACK_MODELS and self.FALLBACK_MODEL:
            self.FALLBACK_MODELS = [self.FALLBACK_MODEL]
        return self

    @model_validator(mode="after")
    def validate_required_fallback(self) -> "Settings":
        """Fail fast if no fallback models are configured."""
        if not self.FALLBACK_MODELS:
            raise ValueError(
                "At least one fallback model is required. "
                "Set FALLBACK_MODELS (comma-separated) or FALLBACK_MODEL."
            )
        return self

    @model_validator(mode="after")
    def compute_proxy_timeout(self) -> "Settings":
        """Compute default PROXY_TIMEOUT_S and warn if manually set too low."""
        default_timeout = self.PRIMARY_TIMEOUT_S + self.FALLBACK_TIMEOUT_S + 5
        if self.PROXY_TIMEOUT_S is None:
            self.PROXY_TIMEOUT_S = default_timeout
        elif self.PROXY_TIMEOUT_S <= self.PRIMARY_TIMEOUT_S:
            logger.warning(
                "PROXY_TIMEOUT_S (%ds) <= PRIMARY_TIMEOUT_S (%ds). "
                "There may be insufficient time for fallback.",
                self.PROXY_TIMEOUT_S,
                self.PRIMARY_TIMEOUT_S,
            )
        return self

    @model_validator(mode="after")
    def resolve_pod_name(self) -> "Settings":
        """Fall back to hostname if POD_NAME is not set."""
        if self.POD_NAME is None:
            self.POD_NAME = socket.gethostname()
        return self
