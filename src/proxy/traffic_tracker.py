"""Per-(provider, model) traffic tracker using fixed 60-second time buckets."""

from __future__ import annotations

import time
from collections import defaultdict

# 5 buckets of 60 seconds each = rolling 5-minute window
_BUCKET_DURATION_S = 60
_NUM_BUCKETS = 5


class TrafficTracker:
    """Tracks per-(provider, model) request counts in a rolling 5-minute window.

    Uses fixed 60-second time buckets for efficient counting.
    """

    def __init__(self) -> None:
        # key -> list of (bucket_index, count) pairs
        self._counts: dict[str, dict[int, int]] = defaultdict(lambda: defaultdict(int))
        self._total_counts: dict[int, int] = defaultdict(int)

    @staticmethod
    def _key(provider: str, model: str) -> str:
        return model if "/" in model else f"{provider}/{model}"

    @staticmethod
    def _bucket(now: float) -> int:
        return int(now // _BUCKET_DURATION_S)

    def record_request(self, provider: str, model: str) -> None:
        """Record a request for a (provider, model) pair."""
        now = time.monotonic()
        bucket = self._bucket(now)
        key = self._key(provider, model)
        self._counts[key][bucket] += 1
        self._total_counts[bucket] += 1

    def _active_buckets(self, now: float) -> range:
        current = self._bucket(now)
        return range(current - _NUM_BUCKETS + 1, current + 1)

    def get_total_requests(self) -> int:
        """Total requests across all models in the rolling window."""
        now = time.monotonic()
        active = self._active_buckets(now)
        return sum(self._total_counts.get(b, 0) for b in active)

    def get_traffic_shares(self) -> dict[str, float]:
        """Return traffic_share_pct per (provider, model) key."""
        now = time.monotonic()
        active = self._active_buckets(now)
        total = sum(self._total_counts.get(b, 0) for b in active)
        if total == 0:
            return {}

        result: dict[str, float] = {}
        for key, buckets in self._counts.items():
            count = sum(buckets.get(b, 0) for b in active)
            if count > 0:
                result[key] = (count / total) * 100.0
        return result

    def get_incident_count_5m(self, incidents: list[dict[str, str]], model_key: str) -> int:
        """Count incidents for a model key in the last 5 minutes.

        Takes a list of incident dicts with 'model' field.
        """
        count = 0
        for inc in incidents:
            if inc.get("model") == model_key:
                count += 1
        return count

    def cleanup(self) -> None:
        """Remove stale buckets older than the window."""
        now = time.monotonic()
        min_bucket = self._bucket(now) - _NUM_BUCKETS
        # Clean per-key buckets
        for key in list(self._counts.keys()):
            stale = [b for b in self._counts[key] if b <= min_bucket]
            for b in stale:
                del self._counts[key][b]
            if not self._counts[key]:
                del self._counts[key]
        # Clean total buckets
        stale_total = [b for b in self._total_counts if b <= min_bucket]
        for b in stale_total:
            del self._total_counts[b]
