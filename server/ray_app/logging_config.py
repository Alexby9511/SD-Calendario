"""Logging helpers with the project log format."""

import logging
from datetime import datetime, timezone
from typing import Optional

_CONFIGURED = False


class UTCFormatter(logging.Formatter):
    """Formats log timestamps in UTC using the project date format."""
    def formatTime(
        self, record: logging.LogRecord, datefmt: Optional[str] = None
    ) -> str:
        """Format a log record timestamp in UTC."""
        timestamp = datetime.fromtimestamp(record.created, timezone.utc)
        if datefmt:
            return timestamp.strftime(datefmt)
        return timestamp.isoformat()


def _formatter() -> logging.Formatter:
    """Create the UTC formatter used by service loggers."""
    return UTCFormatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def get_logger(component: str, level: Optional[int] = None) -> logging.Logger:
    """Return a logger that emits the project log format."""
    global _CONFIGURED
    logger = logging.getLogger(f"sdcal.{component}")
    if not _CONFIGURED:
        handler = logging.StreamHandler()
        handler.setFormatter(_formatter())
        root = logging.getLogger("sdcal")
        if not root.handlers:
            root.addHandler(handler)
            root.setLevel(logging.INFO)
        _CONFIGURED = True
    if level is not None:
        logger.setLevel(level)
    return logger
