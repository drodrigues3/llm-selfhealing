"""Structured JSON logging configuration using Python stdlib logging."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any


class JSONFormatter(logging.Formatter):
    """Format log records as single-line JSON."""

    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
        }

        # If the message is already a structured dict (set via record.__dict__),
        # merge it into the log object.
        structured: dict[str, Any] | None = getattr(record, "structured", None)
        if structured is not None:
            log_obj.update(structured)
        else:
            log_obj["message"] = record.getMessage()

        return json.dumps(log_obj, default=str)


def configure_logging(level: str) -> None:
    """Configure root logger with JSON formatter."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    # Remove existing handlers to avoid duplicate output
    for handler in root.handlers[:]:
        root.removeHandler(handler)

    handler = logging.StreamHandler()
    handler.setFormatter(JSONFormatter())
    root.addHandler(handler)


def log_structured(
    logger: logging.Logger,
    level: int,
    data: dict[str, Any],
) -> None:
    """Emit a structured JSON log line with the given fields."""
    record = logger.makeRecord(
        name=logger.name,
        level=level,
        fn="",
        lno=0,
        msg="",
        args=(),
        exc_info=None,
    )
    record.structured = data
    logger.handle(record)
