"""Tests for the incident store: ring buffer, utilisation, rate warning, pagination, correlated IDs."""

from __future__ import annotations

import logging
from unittest.mock import patch

import pytest

from proxy.incident_store import BUFFER_CAPACITY, IncidentStore, IncidentType, Severity


@pytest.fixture()
def store() -> IncidentStore:
    return IncidentStore(pod_name="test")


def _create_n_incidents(store: IncidentStore, n: int) -> list[str]:
    """Helper to create N incidents and return their IDs."""
    ids: list[str] = []
    for i in range(n):
        inc = store.create_incident(
            incident_type=IncidentType.OUTAGE,
            severity=Severity.MEDIUM,
            provider="openai",
            model="openai/gpt-4o",
            details={"seq": i},
        )
        ids.append(inc.incident_id)
    return ids


class TestRingBuffer:
    """Ring buffer wrap-around: insert 1001, assert oldest dropped."""

    def test_buffer_capacity(self, store: IncidentStore) -> None:
        ids = _create_n_incidents(store, BUFFER_CAPACITY + 1)
        assert store.used == BUFFER_CAPACITY
        # Oldest incident (ids[0]) should have been evicted
        all_ids = {i.incident_id for i in store.get_all()}
        assert ids[0] not in all_ids
        # Most recent should still be present
        assert ids[-1] in all_ids

    def test_capacity_constant(self, store: IncidentStore) -> None:
        assert store.capacity == BUFFER_CAPACITY


class TestBufferUtilisation:
    """Buffer utilisation counters."""

    def test_empty_store(self, store: IncidentStore) -> None:
        assert store.used == 0
        assert store.utilization_pct == 0.0

    def test_partial_fill(self, store: IncidentStore) -> None:
        _create_n_incidents(store, 100)
        assert store.used == 100
        assert store.utilization_pct == pytest.approx(10.0)

    def test_full_fill(self, store: IncidentStore) -> None:
        _create_n_incidents(store, BUFFER_CAPACITY)
        assert store.used == BUFFER_CAPACITY
        assert store.utilization_pct == pytest.approx(100.0)


class TestRateWarning:
    """Incident rate warning threshold."""

    def test_rate_warning_emitted(self, store: IncidentStore, caplog: pytest.LogCaptureFixture) -> None:
        store.set_rate_warn_threshold(5)
        with patch("proxy.incident_store.time.monotonic", return_value=100.0):
            with caplog.at_level(logging.WARNING):
                _create_n_incidents(store, 10)
        # log_structured puts data in record.structured, not record.message
        assert any(
            getattr(r, "structured", {}).get("event_type") == "high_incident_rate"
            for r in caplog.records
        )

    def test_no_warning_below_threshold(self, store: IncidentStore, caplog: pytest.LogCaptureFixture) -> None:
        store.set_rate_warn_threshold(100)
        with patch("proxy.incident_store.time.monotonic", return_value=100.0):
            with caplog.at_level(logging.WARNING):
                _create_n_incidents(store, 5)
        assert not any(
            getattr(r, "structured", {}).get("event_type") == "high_incident_rate"
            for r in caplog.records
        )


class TestPaginationAndFiltering:
    """Pagination and filtering."""

    def test_default_pagination(self, store: IncidentStore) -> None:
        _create_n_incidents(store, 100)
        page, total = store.query()
        assert total == 100
        assert len(page) == 50  # default page_size

    def test_custom_page_size(self, store: IncidentStore) -> None:
        _create_n_incidents(store, 100)
        page, total = store.query(page_size=10, page=2)
        assert total == 100
        assert len(page) == 10

    def test_page_size_capped_at_200(self, store: IncidentStore) -> None:
        _create_n_incidents(store, 300)
        page, total = store.query(page_size=500)
        assert len(page) == 200

    def test_filter_by_type(self, store: IncidentStore) -> None:
        store.create_incident(
            IncidentType.OUTAGE, Severity.HIGH, "openai", "gpt-4o", {}
        )
        store.create_incident(
            IncidentType.LATENCY_SPIKE, Severity.MEDIUM, "openai", "gpt-4o", {}
        )
        page, total = store.query(incident_type="OUTAGE")
        assert total == 1
        assert page[0].type == IncidentType.OUTAGE

    def test_filter_by_severity(self, store: IncidentStore) -> None:
        store.create_incident(
            IncidentType.OUTAGE, Severity.HIGH, "openai", "gpt-4o", {}
        )
        store.create_incident(
            IncidentType.OUTAGE, Severity.LOW, "openai", "gpt-4o", {}
        )
        page, total = store.query(severity="HIGH")
        assert total == 1
        assert page[0].severity == Severity.HIGH


class TestCorrelatedIds:
    """Correlated IDs linking."""

    def test_correlated_ids_stored(self, store: IncidentStore) -> None:
        inc = store.create_incident(
            IncidentType.OUTAGE,
            Severity.HIGH,
            "openai",
            "gpt-4o",
            {},
            correlated_ids=["inc-aaa", "inc-bbb"],
        )
        assert inc.correlated_ids == ["inc-aaa", "inc-bbb"]

    def test_default_empty_correlated_ids(self, store: IncidentStore) -> None:
        inc = store.create_incident(
            IncidentType.OUTAGE, Severity.HIGH, "openai", "gpt-4o", {}
        )
        assert inc.correlated_ids == []

    def test_incident_id_prefixed_with_pod_name(self, store: IncidentStore) -> None:
        inc = store.create_incident(
            IncidentType.OUTAGE, Severity.HIGH, "openai", "gpt-4o", {}
        )
        assert inc.incident_id.startswith("test-")

    def test_to_dict_roundtrip(self, store: IncidentStore) -> None:
        inc = store.create_incident(
            IncidentType.OUTAGE,
            Severity.HIGH,
            "openai",
            "gpt-4o",
            {"key": "val"},
            correlated_ids=["x"],
        )
        d = inc.to_dict()
        assert d["type"] == "OUTAGE"
        assert d["severity"] == "HIGH"
        assert d["correlated_ids"] == ["x"]
        assert d["details"]["key"] == "val"
