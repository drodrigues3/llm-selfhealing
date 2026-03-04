"""Tests for the latency detector module: P95 calculation, cold start, thresholds, spike counter."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from proxy.incident_store import IncidentStore, IncidentType
from proxy.latency_detector import LatencyDetector, LatencyWindow


# ---------------------------------------------------------------------------
# LatencyWindow unit tests
# ---------------------------------------------------------------------------


class TestP95Calculation:
    """P95 via sorted-rank on full and partial windows."""

    def test_p95_full_window(self) -> None:
        """P95 of 100 evenly spaced values [1..100] should be 95."""
        w = LatencyWindow(window_size=100, min_samples=50)
        for i in range(1, 101):
            w.record(float(i))
        assert w.sample_count == 100
        assert w.p95() == 95.0

    def test_p95_fewer_samples_than_window(self) -> None:
        """P95 of 10 values [1..10] → index ceil(0.95*10)-1 = 9 → value 10."""
        w = LatencyWindow(window_size=100, min_samples=50)
        for i in range(1, 11):
            w.record(float(i))
        assert w.sample_count == 10
        assert w.p95() == 10.0

    def test_p95_single_sample(self) -> None:
        w = LatencyWindow(window_size=100, min_samples=50)
        w.record(42.0)
        assert w.p95() == 42.0

    def test_p95_empty_returns_none(self) -> None:
        w = LatencyWindow(window_size=100, min_samples=50)
        assert w.p95() is None

    def test_p95_window_eviction(self) -> None:
        """After filling past window_size, oldest values are evicted."""
        w = LatencyWindow(window_size=5, min_samples=1)
        for v in [10, 20, 30, 40, 50]:
            w.record(float(v))
        assert w.sample_count == 5
        # Add one more — evicts 10
        w.record(60.0)
        assert w.sample_count == 5
        # Remaining: [20, 30, 40, 50, 60], P95 index=ceil(0.95*5)-1=4 → 60
        assert w.p95() == 60.0


class TestColdStart:
    """Cold start threshold used when below min_samples."""

    def test_cold_start_flag_true(self) -> None:
        w = LatencyWindow(window_size=100, min_samples=50)
        for i in range(49):
            w.record(float(i))
        assert w.is_cold_start is True

    def test_cold_start_flag_false_at_min(self) -> None:
        w = LatencyWindow(window_size=100, min_samples=50)
        for i in range(50):
            w.record(float(i))
        assert w.is_cold_start is False

    def test_cold_start_threshold_used(self) -> None:
        w = LatencyWindow(
            window_size=100, min_samples=50, cold_start_threshold_ms=2000
        )
        for i in range(10):
            w.record(100.0)
        assert w.effective_threshold() == 2000.0

    def test_multiplier_threshold_used_after_warmup(self) -> None:
        w = LatencyWindow(
            window_size=100,
            min_samples=5,
            spike_floor_ms=500,
            threshold_multiplier=3.0,
        )
        for _ in range(5):
            w.record(200.0)
        # P95 = 200, threshold = max(3*200, 500) = 600
        assert w.is_cold_start is False
        assert w.effective_threshold() == 600.0


class TestFloorThreshold:
    """Floor threshold applied correctly."""

    def test_floor_dominates_when_p95_low(self) -> None:
        w = LatencyWindow(
            window_size=100,
            min_samples=5,
            spike_floor_ms=500,
            threshold_multiplier=3.0,
        )
        for _ in range(10):
            w.record(10.0)
        # P95 = 10, multiplied = 30, floor = 500 → effective = 500
        assert w.effective_threshold() == 500.0

    def test_multiplier_dominates_when_p95_high(self) -> None:
        w = LatencyWindow(
            window_size=100,
            min_samples=5,
            spike_floor_ms=500,
            threshold_multiplier=3.0,
        )
        for _ in range(10):
            w.record(500.0)
        # P95 = 500, multiplied = 1500, floor = 500 → effective = 1500
        assert w.effective_threshold() == 1500.0


# ---------------------------------------------------------------------------
# LatencyDetector integration tests
# ---------------------------------------------------------------------------


@pytest.fixture()
def store() -> IncidentStore:
    return IncidentStore(pod_name="test")


@pytest.fixture()
def detector(store: IncidentStore) -> LatencyDetector:
    return LatencyDetector(
        incident_store=store,
        window_size=10,
        min_samples=3,
        spike_floor_ms=100,
        cold_start_threshold_ms=500,
        threshold_multiplier=3.0,
    )


class TestConsecutiveSpikeCounter:
    """Consecutive spike counter resets on normal request."""

    @patch("proxy.latency_detector.time.monotonic", return_value=1000.0)
    def test_spike_creates_incident(
        self, _mono: object, detector: LatencyDetector, store: IncidentStore
    ) -> None:
        # Cold start threshold = 500; send latency above it
        incident_id = detector.record_latency("openai", "openai/gpt-4o", 600.0)
        assert incident_id is not None
        incidents = [i for i in store.get_all() if i.type == IncidentType.LATENCY_SPIKE]
        assert len(incidents) == 1

    @patch("proxy.latency_detector.time.monotonic", return_value=1000.0)
    def test_normal_request_resets_counter(
        self, _mono: object, detector: LatencyDetector
    ) -> None:
        # Two spikes, then a normal request, then two more spikes => should NOT open
        detector.record_latency("openai", "openai/gpt-4o", 600.0)  # spike 1
        detector.record_latency("openai", "openai/gpt-4o", 700.0)  # spike 2
        detector.record_latency("openai", "openai/gpt-4o", 50.0)  # normal — resets
        detector.record_latency("openai", "openai/gpt-4o", 600.0)  # spike 1 (new run)
        detector.record_latency("openai", "openai/gpt-4o", 700.0)  # spike 2

        result = detector.should_open_circuit("openai", "openai/gpt-4o")
        assert result is None  # only 2 consecutive, not 3

    @patch("proxy.latency_detector.time.monotonic", return_value=1000.0)
    def test_three_consecutive_spikes_opens_circuit(
        self, _mono: object, detector: LatencyDetector
    ) -> None:
        detector.record_latency("openai", "openai/gpt-4o", 600.0)
        detector.record_latency("openai", "openai/gpt-4o", 700.0)
        detector.record_latency("openai", "openai/gpt-4o", 800.0)

        result = detector.should_open_circuit("openai", "openai/gpt-4o")
        assert result is not None
        assert len(result) == 3  # 3 correlated incident IDs

    def test_spikes_outside_60s_window_dont_open(
        self, detector: LatencyDetector
    ) -> None:
        """Three spikes but first two at t=0, third at t=61 → window expired."""
        with patch("proxy.latency_detector.time.monotonic", return_value=0.0):
            detector.record_latency("openai", "openai/gpt-4o", 600.0)
            detector.record_latency("openai", "openai/gpt-4o", 700.0)
        with patch("proxy.latency_detector.time.monotonic", return_value=61.0):
            detector.record_latency("openai", "openai/gpt-4o", 800.0)
            result = detector.should_open_circuit("openai", "openai/gpt-4o")
        assert result is None

    @patch("proxy.latency_detector.time.monotonic", return_value=1000.0)
    def test_first_spike_does_not_open_circuit(
        self, _mono: object, detector: LatencyDetector
    ) -> None:
        detector.record_latency("openai", "openai/gpt-4o", 600.0)
        result = detector.should_open_circuit("openai", "openai/gpt-4o")
        assert result is None
