"""
utils/logger.py — Professional dual-channel logging system.

Features:
  - Console handler with colored output (via ANSI codes)
  - Rotating file handler with configurable size + backup count
  - Consistent format across all modules
  - Windows-safe color handling (checks for TTY)

Usage:
    from utils.logger import get_logger
    logger = get_logger(__name__)
    logger.info("Price updated: $%.2f", price)
"""

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

from utils.config import settings


# ── ANSI color codes ─────────────────────────────────────────────────────────
_RESET = "\033[0m"
_COLORS = {
    "DEBUG":    "\033[36m",   # cyan
    "INFO":     "\033[32m",   # green
    "WARNING":  "\033[33m",   # yellow
    "ERROR":    "\033[31m",   # red
    "CRITICAL": "\033[35m",   # magenta
}

_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)-30s | %(message)s"
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


class _ColorFormatter(logging.Formatter):
    """Formatter that injects ANSI color codes for console output."""

    def __init__(self) -> None:
        super().__init__(fmt=_LOG_FORMAT, datefmt=_DATE_FORMAT)

    def format(self, record: logging.LogRecord) -> str:
        msg = super().format(record)
        color = _COLORS.get(record.levelname, "")
        return f"{color}{msg}{_RESET}" if color else msg


class _PlainFormatter(logging.Formatter):
    """Plain formatter for file output (no ANSI codes)."""

    def __init__(self) -> None:
        super().__init__(fmt=_LOG_FORMAT, datefmt=_DATE_FORMAT)


# ── Module-level setup (called once) ─────────────────────────────────────────
_initialized = False


def _setup_root_logger() -> None:
    global _initialized
    if _initialized:
        return
    _initialized = True

    root = logging.getLogger()
    root.setLevel(getattr(logging, settings.log_level, logging.INFO))

    # Clear any pre-existing handlers
    root.handlers.clear()

    # ── Console handler ───────────────────────────────────────────────────────
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(getattr(logging, settings.log_level, logging.INFO))
    use_color = hasattr(sys.stdout, "isatty") and sys.stdout.isatty()
    console.setFormatter(_ColorFormatter() if use_color else _PlainFormatter())
    root.addHandler(console)

    # ── Rotating file handler ─────────────────────────────────────────────────
    log_path = Path(settings.log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        file_handler = RotatingFileHandler(
            filename=log_path,
            maxBytes=settings.log_max_bytes,
            backupCount=settings.log_backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(logging.DEBUG)  # always verbose in file
        file_handler.setFormatter(_PlainFormatter())
        root.addHandler(file_handler)
    except OSError as exc:
        # Don't crash if log file can't be created (e.g., read-only fs)
        root.warning("Could not create log file at %s: %s", log_path, exc)

    # Silence noisy third-party loggers
    logging.getLogger("websockets").setLevel(logging.WARNING)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """
    Return a configured logger for the given module name.
    Automatically initializes the root logger on first call.

    Args:
        name: Typically __name__ of the calling module.

    Returns:
        Configured logging.Logger instance.
    """
    _setup_root_logger()
    return logging.getLogger(name)
