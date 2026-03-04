"""Tests for the configuration module: required vars, defaults, timeout warning, fallback parsing."""

from __future__ import annotations

import logging

import pytest

from proxy.config import Settings


class TestRequiredVars:
    """Missing required vars raise clear error."""

    def test_missing_primary_model_raises(self) -> None:
        with pytest.raises(Exception, match="PRIMARY_MODEL"):
            Settings(
                _env_file=None,
                FALLBACK_MODELS=["anthropic/claude-haiku-4-5-20251001"],
            )

    def test_missing_fallback_raises(self) -> None:
        with pytest.raises(Exception, match="fallback"):
            Settings(
                _env_file=None,
                PRIMARY_MODEL="openai/gpt-4o",
                FALLBACK_MODELS=[],
                FALLBACK_MODEL=None,
            )


class TestDefaults:
    """Default values applied correctly."""

    @pytest.fixture()
    def settings(self) -> Settings:
        return Settings(
            _env_file=None,
            PRIMARY_MODEL="openai/gpt-4o",
            FALLBACK_MODELS=["anthropic/claude-haiku-4-5-20251001"],
        )

    def test_latency_defaults(self, settings: Settings) -> None:
        assert settings.LATENCY_WINDOW_SIZE == 100
        assert settings.LATENCY_WINDOW_MIN_SAMPLES == 50
        assert settings.LATENCY_SPIKE_FLOOR_MS == 500
        assert settings.LATENCY_COLD_START_THRESHOLD_MS == 2000
        assert settings.LATENCY_THRESHOLD_MULTIPLIER == 3.0

    def test_circuit_breaker_defaults(self, settings: Settings) -> None:
        assert settings.CIRCUIT_OPEN_DURATION_INITIAL_S == 60
        assert settings.CIRCUIT_OPEN_DURATION_MAX_S == 600

    def test_timeout_defaults(self, settings: Settings) -> None:
        assert settings.PRIMARY_TIMEOUT_S == 30
        assert settings.FALLBACK_TIMEOUT_S == 20
        # PROXY_TIMEOUT_S = PRIMARY + FALLBACK + 5 = 55
        assert settings.PROXY_TIMEOUT_S == 55

    def test_concurrency_defaults(self, settings: Settings) -> None:
        assert settings.MAX_CONCURRENT_REQUESTS == 50
        assert settings.FALLBACK_MAX_CONCURRENT_REQUESTS == 20
        assert settings.REQUEST_QUEUE_SIZE == 20
        assert settings.QUEUE_WAIT_TIMEOUT_S == 10

    def test_bypass_defaults(self, settings: Settings) -> None:
        assert settings.BYPASS_MODE is False
        assert settings.PRIMARY_PROVIDER_DIRECT_URL is None


class TestProxyTimeoutWarning:
    """PROXY_TIMEOUT_S warning when <= PRIMARY_TIMEOUT_S."""

    def test_warning_when_proxy_timeout_low(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING):
            s = Settings(
                _env_file=None,
                PRIMARY_MODEL="openai/gpt-4o",
                FALLBACK_MODELS=["anthropic/claude-haiku-4-5-20251001"],
                PROXY_TIMEOUT_S=25,
                PRIMARY_TIMEOUT_S=30,
            )
        assert s.PROXY_TIMEOUT_S == 25
        assert any("insufficient" in r.message.lower() for r in caplog.records)

    def test_no_warning_when_proxy_timeout_sufficient(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING):
            Settings(
                _env_file=None,
                PRIMARY_MODEL="openai/gpt-4o",
                FALLBACK_MODELS=["anthropic/claude-haiku-4-5-20251001"],
                PROXY_TIMEOUT_S=100,
            )
        assert not any("insufficient" in r.message.lower() for r in caplog.records)


class TestFallbackModelsParsing:
    """FALLBACK_MODELS comma parsing and FALLBACK_MODEL singular alias."""

    def test_comma_separated_parsing(self) -> None:
        s = Settings(
            _env_file=None,
            PRIMARY_MODEL="openai/gpt-4o",
            FALLBACK_MODELS="anthropic/claude-haiku-4-5-20251001, openai/gpt-4o-mini",
        )
        assert s.FALLBACK_MODELS == [
            "anthropic/claude-haiku-4-5-20251001",
            "openai/gpt-4o-mini",
        ]

    def test_singular_alias(self) -> None:
        s = Settings(
            _env_file=None,
            PRIMARY_MODEL="openai/gpt-4o",
            FALLBACK_MODEL="anthropic/claude-haiku-4-5-20251001",
        )
        assert s.FALLBACK_MODELS == ["anthropic/claude-haiku-4-5-20251001"]

    def test_fallback_models_takes_precedence_over_singular(self) -> None:
        s = Settings(
            _env_file=None,
            PRIMARY_MODEL="openai/gpt-4o",
            FALLBACK_MODELS=["openai/gpt-4o-mini"],
            FALLBACK_MODEL="anthropic/claude-haiku-4-5-20251001",
        )
        # FALLBACK_MODELS non-empty, so FALLBACK_MODEL alias is not applied
        assert s.FALLBACK_MODELS == ["openai/gpt-4o-mini"]

    def test_whitespace_stripped(self) -> None:
        s = Settings(
            _env_file=None,
            PRIMARY_MODEL="openai/gpt-4o",
            FALLBACK_MODELS="  model-a  ,  model-b  ",
        )
        assert s.FALLBACK_MODELS == ["model-a", "model-b"]
