"""Prompt injection detector — scans user and assistant messages for injection patterns."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

from proxy.incident_store import IncidentStore, IncidentType, Severity

logger = logging.getLogger(__name__)

_DEFAULT_PATTERNS_PATH = Path(__file__).resolve().parent.parent.parent / "patterns" / "injection.json"


class InjectionDetector:
    """Scans messages for prompt injection patterns.

    Only 'user' and 'assistant' roles are scanned — 'system' is excluded.
    """

    def __init__(
        self,
        incident_store: IncidentStore,
        patterns_path: Path | None = None,
    ) -> None:
        self._incident_store = incident_store
        path = patterns_path or _DEFAULT_PATTERNS_PATH
        self._patterns: list[str] = self._load_patterns(path)
        # Pre-compile case-insensitive regexes for each pattern
        self._compiled: list[tuple[str, re.Pattern[str]]] = [
            (p, re.compile(re.escape(p), re.IGNORECASE)) for p in self._patterns
        ]

    @staticmethod
    def _load_patterns(path: Path) -> list[str]:
        """Load injection patterns from a JSON file."""
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                return [str(p) for p in data]
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Failed to load injection patterns from %s: %s", path, exc)
        return []

    def scan_messages(
        self,
        messages: list[dict[str, Any]],
        provider: str,
        model: str,
    ) -> list[str]:
        """Scan messages for injection patterns.

        Only 'user' and 'assistant' roles are scanned.

        Returns a list of incident IDs created (empty if no injections found).
        """
        incident_ids: list[str] = []

        for msg in messages:
            role = msg.get("role", "")
            if role not in ("user", "assistant"):
                continue

            content = msg.get("content")
            if not isinstance(content, str):
                continue

            for pattern_text, compiled in self._compiled:
                if compiled.search(content):
                    injection_type = "direct" if role == "user" else "indirect"
                    incident = self._incident_store.create_incident(
                        incident_type=IncidentType.PROMPT_INJECTION,
                        severity=Severity.HIGH,
                        provider=provider,
                        model=model,
                        details={
                            "matched_pattern": pattern_text,
                            "message_role": role,
                            "injection_type": injection_type,
                        },
                    )
                    incident_ids.append(incident.incident_id)
                    # Only report first match per message to avoid noise
                    break

        return incident_ids
