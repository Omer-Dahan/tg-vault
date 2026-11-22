"""
oplog.py - a readable trace of every Telegram operation, and the file it lands in.

`operation(...)` wraps one Telegram call (connect, send, download, scan, a whole
trial or job) and writes `start`, then `ok` with the elapsed time or `failed`
with the exception type and reason. `setup_file_log` points the whole `tgvault`
logger tree at a rotating file next to the database, and `tail` reads the last
lines back so the API can hand them to the web UI.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Iterator

LOG_FILE_NAME = "tgvault.log"
LOG_MAX_BYTES = 1_000_000
LOG_BACKUPS = 3
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"

ops_logger = logging.getLogger("tgvault.ops")


def _fields(context: dict[str, Any]) -> str:
    return " ".join(f"{key}={value}" for key, value in context.items() if value is not None)


@contextmanager
def operation(name: str, **context: Any) -> Iterator[None]:
    """Log the start and the outcome of one Telegram operation; never swallows errors."""
    fields = _fields(context)
    started = time.monotonic()
    ops_logger.info("%s start %s", name, fields)
    try:
        yield
    except Exception as exc:
        reason = str(exc) or "no detail"
        ops_logger.error("%s failed after %.1fs %s: %s: %s", name, time.monotonic() - started,
                         fields, type(exc).__name__, reason)
        raise
    except BaseException as exc:
        # Cancellation or an abandoned generator: say so rather than leave a dangling start.
        kind = "cancelled" if isinstance(exc, asyncio.CancelledError) else "closed early"
        ops_logger.warning("%s %s after %.1fs %s", name, kind, time.monotonic() - started, fields)
        raise
    ops_logger.info("%s ok in %.1fs %s", name, time.monotonic() - started, fields)


def setup_file_log(path: Path) -> Path:
    """Send everything under the `tgvault` logger to `path`; safe to call twice."""
    path = Path(path).resolve()
    root = logging.getLogger("tgvault")
    for handler in root.handlers:
        if getattr(handler, "baseFilename", None) == str(path):
            return path
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(path, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS, encoding="utf-8")
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    root.addHandler(handler)
    if root.level == logging.NOTSET or root.level > logging.INFO:
        root.setLevel(logging.INFO)
    return path


def tail(path: Path | None, lines: int = 200) -> list[str]:
    if path is None or not Path(path).is_file():
        return []
    with open(path, encoding="utf-8", errors="replace") as handle:
        return [line.rstrip("\n") for line in deque(handle, maxlen=max(1, lines))]
