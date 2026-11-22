"""
limits.py — pacing, daily quota and run-window settings, plus the typed
exceptions `archive.py`'s loop raises when one of them says to stop.

Settings are persisted in `store.meta` under a `settings.*` prefix so they
survive a restart; daily usage is tracked in its own `usage_daily` table,
keyed by the local calendar date, so a quota resets naturally at local
midnight without any background job.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, fields
from datetime import datetime, time as dt_time, timedelta
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS usage_daily (
    day         TEXT PRIMARY KEY,
    bytes       INTEGER NOT NULL,
    messages    INTEGER NOT NULL
);
"""

_DEFAULTS: dict[str, Any] = {
    "delay_min_s": 3.0,
    "delay_max_s": 8.0,
    "bytes_per_day": 20 * 1024 ** 3,
    "messages_per_day": 2000,
    "window_enabled": True,
    "window_start": "01:00",
    "window_end": "08:00",
    "flood_wait_max_s": 300,
    "on_peer_flood": "stop",
}


class OutsideWindow(Exception):
    """Raised by the archive loop when the run window forbids work right now."""


class QuotaExceeded(Exception):
    """Raised by the archive loop when today's byte or message cap is spent."""


class Blocked(Exception):
    """Raised by the archive loop on a flood condition too severe to just wait out."""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()


def _encode(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    return str(value)


def _decode(key: str, raw: str) -> Any:
    default = _DEFAULTS[key]
    if isinstance(default, bool):
        return raw == "1"
    if isinstance(default, float):
        return float(raw)
    if isinstance(default, int):
        return int(raw)
    return raw


@dataclass
class Settings:
    delay_min_s: float = 3.0
    delay_max_s: float = 8.0
    bytes_per_day: int = 20 * 1024 ** 3
    messages_per_day: int = 2000
    window_enabled: bool = True
    window_start: str = "01:00"
    window_end: str = "08:00"
    flood_wait_max_s: int = 300
    on_peer_flood: str = "stop"

    @classmethod
    def load(cls, conn: sqlite3.Connection) -> "Settings":
        """Read `settings.*` from `meta`, falling back to defaults for
        anything missing — never raises on a fresh DB."""
        from . import store as store_mod

        values: dict[str, Any] = {}
        for key, default in _DEFAULTS.items():
            raw = store_mod.meta_get(conn, f"settings.{key}")
            values[key] = _decode(key, raw) if raw is not None else default
        return cls(**values)

    def save(self, conn: sqlite3.Connection) -> None:
        from . import store as store_mod

        for f in fields(self):
            store_mod.meta_set(conn, f"settings.{f.name}", _encode(getattr(self, f.name)))


def _parse_time(value: str) -> dt_time:
    hour, minute = value.split(":")
    return dt_time(int(hour), int(minute))


def in_window(settings: Settings, *, now: datetime | None = None) -> bool:
    """True when `window_enabled` is False, or the local time falls inside
    `[window_start, window_end)` (wrapping past midnight if end < start)."""
    if not settings.window_enabled:
        return True
    now_t = (now or datetime.now()).time()
    start = _parse_time(settings.window_start)
    end = _parse_time(settings.window_end)
    if start <= end:
        return start <= now_t < end
    return now_t >= start or now_t < end


def next_window_start(settings: Settings, *, now: datetime | None = None) -> str:
    """The next local timestamp at which `window_start` opens, as a string."""
    now = now or datetime.now()
    start = _parse_time(settings.window_start)
    candidate = now.replace(hour=start.hour, minute=start.minute, second=0, microsecond=0)
    if candidate <= now:
        candidate += timedelta(days=1)
    return candidate.strftime("%Y-%m-%d %H:%M")


def usage_today(conn: sqlite3.Connection) -> tuple[int, int]:
    """`(bytes, messages)` charged against today's local date so far."""
    day = datetime.now().strftime("%Y-%m-%d")
    row = conn.execute(
        "SELECT bytes, messages FROM usage_daily WHERE day = ?", (day,)
    ).fetchone()
    if row is None:
        return (0, 0)
    return (row["bytes"], row["messages"])


def charge(conn: sqlite3.Connection, *, nbytes: int, messages: int = 1) -> None:
    """Add `nbytes`/`messages` to today's local-date usage row."""
    day = datetime.now().strftime("%Y-%m-%d")
    conn.execute(
        "INSERT INTO usage_daily (day, bytes, messages) VALUES (?, ?, ?) "
        "ON CONFLICT(day) DO UPDATE SET bytes = bytes + excluded.bytes, "
        "messages = messages + excluded.messages",
        (day, nbytes, messages),
    )
    conn.commit()


def check_window(conn: sqlite3.Connection, settings: Settings) -> None:
    """Raise `OutsideWindow` if the run window currently forbids work."""
    if settings.window_enabled and not in_window(settings):
        raise OutsideWindow(
            f"outside run window ({settings.window_start}-{settings.window_end}); "
            f"next start {next_window_start(settings)}"
        )


def check_quota(conn: sqlite3.Connection, settings: Settings) -> None:
    """Raise `QuotaExceeded` if today's byte or message cap is already spent."""
    used_bytes, used_messages = usage_today(conn)
    if used_bytes >= settings.bytes_per_day:
        raise QuotaExceeded("daily byte quota reached; resumable tomorrow")
    if used_messages >= settings.messages_per_day:
        raise QuotaExceeded("daily message quota reached; resumable tomorrow")
