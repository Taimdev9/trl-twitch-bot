"""Structured logging configuration.

Uses only the standard library. Log records are emitted as single-line JSON
so they are easy to filter in Render's log viewer and in local terminals.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any


class JsonFormatter(logging.Formatter):
    """Format every log record as a compact JSON object."""

    _RESERVED: frozenset[str] = frozenset(
        {
            "name",
            "msg",
            "args",
            "levelname",
            "levelno",
            "pathname",
            "filename",
            "module",
            "exc_info",
            "exc_text",
            "stack_info",
            "lineno",
            "funcName",
            "created",
            "msecs",
            "relativeCreated",
            "thread",
            "threadName",
            "processName",
            "process",
            "message",
            "asctime",
        }
    )

    def format(self, record: logging.LogRecord) -> str:
        # Use the record's own creation timestamp (seconds since epoch, UTC)
        # rather than the time the formatter runs. This keeps the log entry
        # accurate even if the handler is delayed or called from a queue.
        event_time = datetime.fromtimestamp(record.created, tz=timezone.utc)

        payload: dict[str, Any] = {
            "ts": event_time.isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Include any ``extra=...`` fields passed to the logging call.
        for key, value in record.__dict__.items():
            if key not in self._RESERVED and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Configure the root logger with a JSON handler.

    Safe to call multiple times; the root logger's handlers are replaced
    so repeated calls (e.g. in tests) do not duplicate output.
    """
    root = logging.getLogger()
    root.setLevel(level.upper())

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())

    root.handlers.clear()
    root.addHandler(handler)

    # Keep third-party loggers from being overly verbose by default.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
