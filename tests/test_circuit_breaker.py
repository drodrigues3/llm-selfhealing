"""Tests for the circuit breaker module."""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from proxy.circuit_breaker import CircuitBreakerManager, CircuitState
from proxy.incident_store import IncidentStore, IncidentType


@pytest.fixture()
def store() -> IncidentStore:
    return IncidentStore(pod_name="test")


@pytest.fixture()
def cb(store: IncidentStore) -> CircuitBreakerManager:
    return CircuitBreakerManager(store, initial_open_duration_s=10, max_open_duration_s=80)


class TestStateMachine:
    """CLOSED -> OPEN -> HALF_OPEN -> CLOSED transitions."""

    def test_initial_state_is_closed(self, cb: CircuitBreakerManager) -> None:
        assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.CLOSED

    @patch("proxy.circuit_breaker.time.monotonic", return_value=1000.0)
    def test_closed_to_open(self, _mono: object, cb: CircuitBreakerManager) -> None:
        cb.open_circuit("openai", "openai/gpt-4o", correlated_ids=["inc-1"])
        assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.OPEN

    @patch("proxy.circuit_breaker.time.monotonic")
    def test_open_to_half_open_after_timer(
        self, mock_mono: object, cb: CircuitBreakerManager
    ) -> None:
        from unittest.mock import MagicMock

        mono = MagicMock(side_effect=[1000.0, 1000.0, 1010.1, 1010.1])
        with patch("proxy.circuit_breaker.time.monotonic", mono):
            cb.open_circuit("openai", "openai/gpt-4o")
            assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.HALF_OPEN

    async def test_half_open_to_closed_on_probe_success(
        self, cb: CircuitBreakerManager
    ) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[100.0, 100.0, 111.0, 111.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            # Timer expired -> HALF_OPEN
            state = cb.get_state("openai", "openai/gpt-4o")
            assert state == CircuitState.HALF_OPEN

        acquired = await cb.try_acquire_probe("openai", "openai/gpt-4o")
        assert acquired is True
        cb.report_probe_success("openai", "openai/gpt-4o")
        assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.CLOSED

    async def test_half_open_to_open_on_probe_failure(
        self, cb: CircuitBreakerManager
    ) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[100.0, 100.0, 111.0, 111.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            cb.get_state("openai", "openai/gpt-4o")  # trigger HALF_OPEN

        acquired = await cb.try_acquire_probe("openai", "openai/gpt-4o")
        assert acquired is True
        with patch("proxy.circuit_breaker.time.monotonic", return_value=200.0):
            cb.report_probe_failure("openai", "openai/gpt-4o", correlated_ids=["fail-1"])
            assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.OPEN


class TestExponentialBackoff:
    """Backoff doubles on each probe failure, capped at max."""

    def test_backoff_doubles(self, cb: CircuitBreakerManager, store: IncidentStore) -> None:
        call_count = 0

        def mono() -> float:
            nonlocal call_count
            call_count += 1
            # First open at t=0, check at t=11 (>10s initial), second open at t=11
            # Next check at t=22 (>20s backoff), etc.
            return float(call_count * 100)

        with patch("proxy.circuit_breaker.time.monotonic", mono):
            # First open — 10s duration
            cb.open_circuit("openai", "openai/gpt-4o")
            info = cb.get_breaker_info("openai", "openai/gpt-4o")
            assert info["current_open_duration_s"] == 10.0
            assert info["backoff_multiplier"] == 1

        # Transition to HALF_OPEN
        with patch("proxy.circuit_breaker.time.monotonic", return_value=9999.0):
            cb.get_state("openai", "openai/gpt-4o")

        # Fail probe — backoff doubles to 20s
        with patch("proxy.circuit_breaker.time.monotonic", return_value=10000.0):
            cb.report_probe_failure("openai", "openai/gpt-4o")
        info = cb.get_breaker_info("openai", "openai/gpt-4o")
        assert info["current_open_duration_s"] == 20.0
        assert info["backoff_multiplier"] == 2

    def test_backoff_capped_at_max(self, cb: CircuitBreakerManager) -> None:
        # Repeatedly fail probes until hitting cap (max=80s, initial=10s)
        for i in range(10):
            with patch("proxy.circuit_breaker.time.monotonic", return_value=float(i * 1000)):
                cb.open_circuit("openai", "openai/gpt-4o")
            with patch("proxy.circuit_breaker.time.monotonic", return_value=float(i * 1000 + 999)):
                cb.get_state("openai", "openai/gpt-4o")  # -> HALF_OPEN
            with patch("proxy.circuit_breaker.time.monotonic", return_value=float(i * 1000 + 999)):
                cb.report_probe_failure("openai", "openai/gpt-4o")

        info = cb.get_breaker_info("openai", "openai/gpt-4o")
        assert float(str(info["current_open_duration_s"])) <= 80.0

    def test_backoff_resets_on_success(self, cb: CircuitBreakerManager) -> None:
        # Open -> HALF_OPEN -> fail (double) -> HALF_OPEN -> success (reset)
        with patch("proxy.circuit_breaker.time.monotonic", return_value=0.0):
            cb.open_circuit("openai", "openai/gpt-4o")
        with patch("proxy.circuit_breaker.time.monotonic", return_value=999.0):
            cb.get_state("openai", "openai/gpt-4o")
            cb.report_probe_failure("openai", "openai/gpt-4o")

        # Now open again with doubled backoff
        with patch("proxy.circuit_breaker.time.monotonic", return_value=9999.0):
            cb.get_state("openai", "openai/gpt-4o")  # -> HALF_OPEN
            cb.report_probe_success("openai", "openai/gpt-4o")

        info = cb.get_breaker_info("openai", "openai/gpt-4o")
        assert info["current_open_duration_s"] == 10.0  # reset to initial
        assert info["backoff_multiplier"] == 1


class TestProbeMutex:
    """Probe mutex: exactly one concurrent request proceeds."""

    async def test_only_one_probe_acquires(self, cb: CircuitBreakerManager) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[0.0, 0.0, 999.0, 999.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            cb.get_state("openai", "openai/gpt-4o")  # -> HALF_OPEN

        acquired_1 = await cb.try_acquire_probe("openai", "openai/gpt-4o")
        acquired_2 = await cb.try_acquire_probe("openai", "openai/gpt-4o")
        assert acquired_1 is True
        assert acquired_2 is False

        # Clean up
        cb.report_probe_success("openai", "openai/gpt-4o")

    async def test_concurrent_probes_serialize(self, cb: CircuitBreakerManager) -> None:
        """Multiple concurrent requests: exactly one proceeds as probe."""
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[0.0, 0.0, 999.0, 999.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            cb.get_state("openai", "openai/gpt-4o")

        results = await asyncio.gather(
            cb.try_acquire_probe("openai", "openai/gpt-4o"),
            cb.try_acquire_probe("openai", "openai/gpt-4o"),
            cb.try_acquire_probe("openai", "openai/gpt-4o"),
        )
        assert sum(results) == 1  # exactly one True
        cb.report_probe_success("openai", "openai/gpt-4o")


class TestIndependentBreakers:
    """Each (provider, model) has an independent breaker."""

    def test_different_models_independent(self, cb: CircuitBreakerManager) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", return_value=0.0):
            cb.open_circuit("openai", "openai/gpt-4o")
            assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.OPEN
            assert cb.get_state("openai", "openai/gpt-4o-mini") == CircuitState.CLOSED

    def test_different_providers_independent(self, cb: CircuitBreakerManager) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", return_value=0.0):
            cb.open_circuit("openai", "openai/gpt-4o")
            assert cb.get_state("openai", "openai/gpt-4o") == CircuitState.OPEN
            assert cb.get_state("anthropic", "anthropic/claude-haiku-4-5-20251001") == CircuitState.CLOSED


class TestStateChangeIncidents:
    """Every transition creates a CIRCUIT_STATE_CHANGE incident with correlated_ids."""

    def test_open_creates_incident(self, cb: CircuitBreakerManager, store: IncidentStore) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", return_value=0.0):
            incident_id = cb.open_circuit("openai", "openai/gpt-4o", correlated_ids=["src-1"])

        incidents = store.get_all()
        matching = [i for i in incidents if i.incident_id == incident_id]
        assert len(matching) == 1
        inc = matching[0]
        assert inc.type == IncidentType.CIRCUIT_STATE_CHANGE
        assert inc.details["from_state"] == "CLOSED"
        assert inc.details["to_state"] == "OPEN"
        assert "src-1" in inc.correlated_ids

    def test_half_open_creates_incident(
        self, cb: CircuitBreakerManager, store: IncidentStore
    ) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[0.0, 0.0, 999.0, 999.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            cb.get_state("openai", "openai/gpt-4o")  # triggers OPEN -> HALF_OPEN

        # Should have 2 incidents: CLOSED->OPEN and OPEN->HALF_OPEN
        incidents = [
            i for i in store.get_all() if i.type == IncidentType.CIRCUIT_STATE_CHANGE
        ]
        assert len(incidents) == 2
        assert incidents[1].details["from_state"] == "OPEN"
        assert incidents[1].details["to_state"] == "HALF_OPEN"

    async def test_probe_success_creates_incident(
        self, cb: CircuitBreakerManager, store: IncidentStore
    ) -> None:
        with patch("proxy.circuit_breaker.time.monotonic", side_effect=[0.0, 0.0, 999.0, 999.0]):
            cb.open_circuit("openai", "openai/gpt-4o")
            cb.get_state("openai", "openai/gpt-4o")

        await cb.try_acquire_probe("openai", "openai/gpt-4o")
        cb.report_probe_success("openai", "openai/gpt-4o")

        incidents = [
            i for i in store.get_all() if i.type == IncidentType.CIRCUIT_STATE_CHANGE
        ]
        last = incidents[-1]
        assert last.details["from_state"] == "HALF_OPEN"
        assert last.details["to_state"] == "CLOSED"
