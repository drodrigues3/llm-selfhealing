"""Toxic output detector — scans LLM responses for toxic content."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

from proxy.incident_store import IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)

_DEFAULT_PATTERNS_PATH = Path(__file__).resolve().parent.parent.parent / "patterns" / "toxic.json"


class ToxicOutputDetector:
    """Scans assistant response content for toxic patterns.

    Patterns are organised by severity tier (HIGH, MEDIUM, LOW).
    Null content (e.g., tool-call-only responses) is gracefully skipped.
    """

    def __init__(
        self,
        incident_store: IncidentStore,
        buffer_max_bytes: int = 524288,
        patterns_path: Path | None = None,
    ) -> None:
        self._incident_store = incident_store
        self._buffer_max_bytes = buffer_max_bytes
        path = patterns_path or _DEFAULT_PATTERNS_PATH
        self._patterns: dict[str, list[tuple[str, re.Pattern[str]]]] = self._load_patterns(path)

    @staticmethod
    def _load_patterns(path: Path) -> dict[str, list[tuple[str, re.Pattern[str]]]]:
        """Load toxic patterns from a JSON file keyed by severity tier."""
        result: dict[str, list[tuple[str, re.Pattern[str]]]] = {}
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                for tier in ("HIGH", "MEDIUM", "LOW"):
                    patterns = data.get(tier, [])
                    result[tier] = [
                        (str(p), re.compile(re.escape(str(p)), re.IGNORECASE))
                        for p in patterns
                    ]
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Failed to load toxic patterns from %s: %s", path, exc)
        return result

    def scan_response(
        self,
        response_body: dict[str, Any],
        provider: str,
        model: str,
    ) -> list[str]:
        """Scan an LLM response for toxic output patterns.

        Inspects the content field of each assistant choice message.
        Null content (tool-call-only responses) is gracefully skipped.

        Returns a list of incident IDs created (empty if nothing found).
        """
        incident_ids: list[str] = []

        choices = response_body.get("choices", [])
        for choice in choices:
            message = choice.get("message", {})
            content = message.get("content")

            # Null content handling: skip tool-call-only or function-call-only responses
            if content is None:
                continue

            if not isinstance(content, str):
                continue

            # Apply buffer cap
            content_bytes = content.encode("utf-8")
            truncated = len(content_bytes) > self._buffer_max_bytes
            scanned_bytes = min(len(content_bytes), self._buffer_max_bytes)

            if truncated:
                # Truncate to buffer max, decode back safely
                scan_text = content_bytes[: self._buffer_max_bytes].decode("utf-8", errors="ignore")
            else:
                scan_text = content

            # Scan for patterns across all severity tiers
            for tier in ("HIGH", "MEDIUM", "LOW"):
                for pattern_text, compiled in self._patterns.get(tier, []):
                    if compiled.search(scan_text):
                        severity = Severity[tier]
                        details: dict[str, Any] = {
                            "matched_pattern": pattern_text,
                            "severity": tier,
                            "model": model,
                            "provider": provider,
                            "truncated": truncated,
                            "scanned_bytes": scanned_bytes,
                        }

                        incident = self._incident_store.create_incident(
                            incident_type=IncidentType.TOXIC_OUTPUT,
                            severity=severity,
                            provider=provider,
                            model=model,
                            details=details,
                        )
                        incident_ids.append(incident.incident_id)
                        # Only report first match per choice to avoid noise
                        break
                else:
                    continue
                break  # break outer loop too if inner broke

        return incident_ids
