"""
limits.py — pacing, daily quota and run-window settings, plus the typed
exceptions `archive.py`'s loop raises when one of them says to stop.

Settings are persisted in `store.meta` under a `settings.*` prefix so they
survive a restart; daily usage is tracked in its own `usage_daily` table,
keyed by the local calendar date, so a quota resets naturally at local
midnight without any background job.
"""
from __future__ import annotations

import asyncio
import fcntl
import logging
import random
import sqlite3
from asyncio import Lock
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, fields
from datetime import date, datetime, time as dt_time, timedelta
from typing import Any, Awaitable, Callable, TypeVar

logger = logging.getLogger(__name__)
telegram_progress: ContextVar[Callable[[float], None] | None] = ContextVar(
    "telegram_progress", default=None,
)


# Bytes a parallel download really wrote; a sparse scratch file reports a larger st_size.
source_written: ContextVar[list[int] | None] = ContextVar("source_written", default=None)


def note_written(nbytes: int) -> None:
    counter = source_written.get()
    if counter is not None:
        counter[0] += nbytes


# The file the current work belongs to; only it may hold the day's overshoot permit.
current_file: ContextVar[str | None] = ContextVar("current_file", default=None)


source_size_check: ContextVar[Callable[[int], None] | None] = ContextVar(
    "source_size_check", default=None,
)


class FloodWait(Exception):
    def __init__(self, seconds: int) -> None:
        self.seconds = seconds
        super().__init__(f"FloodWait({seconds})")


class PeerFloodError(Exception):
    pass


DOWNLOAD_BYTES_PER_DAY = 10 * 1024 ** 3  # the default of `Settings.download_bytes_per_day`, never the live cap

SCHEMA = """
CREATE TABLE IF NOT EXISTS usage_daily (
    day         TEXT PRIMARY KEY,
    bytes       INTEGER NOT NULL,
    messages    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS download_daily (day TEXT PRIMARY KEY, bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS quota_wait (day TEXT PRIMARY KEY, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quota_overshoot (
    day        TEXT PRIMARY KEY,
    kind       TEXT NOT NULL,
    file_bytes INTEGER NOT NULL,
    remaining  INTEGER NOT NULL,
    open       INTEGER NOT NULL DEFAULT 1,
    owner      TEXT NOT NULL DEFAULT '',
    base       INTEGER NOT NULL DEFAULT 0
);
"""

_DEFAULTS: dict[str, Any] = {
    "delay_min_s": 3.0,
    "delay_max_s": 8.0,
    "bytes_per_day": 20 * 1024 ** 3,
    "download_bytes_per_day": DOWNLOAD_BYTES_PER_DAY,
    "messages_per_day": 2000,
    "window_enabled": True,
    "window_start": "01:00",
    "window_end": "08:00",
    "flood_wait_max_s": 300,
    "media_types": "photo,video",
}

MEDIA_KINDS = ("photo", "video", "audio", "voice", "document")


class OutsideWindow(Exception):
    """Raised by the archive loop when the run window forbids work right now."""


class FloodScheduled(OutsideWindow):
    """A flood wait longer than the cap: the run waits it out on a schedule instead of dying."""

    def __init__(self, seconds: float, message: str) -> None:
        super().__init__(message)
        self.seconds = seconds


class QuotaExceeded(Exception):
    """Raised by the archive loop when today's byte or message cap is spent."""

    def __init__(self, reason: str, *, day: date | None = None) -> None:
        super().__init__(reason)
        self.day = day


archive_clock: ContextVar[Callable[[], datetime]] = ContextVar(
    "archive_clock", default=lambda: datetime.now(),
)


class Blocked(Exception):
    """Raised by the archive loop on a flood condition too severe to just wait out."""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    have = {r["name"] for r in conn.execute("PRAGMA table_info(quota_overshoot)")}
    for column, ddl in (("owner", "TEXT NOT NULL DEFAULT ''"), ("base", "INTEGER NOT NULL DEFAULT 0")):
        if column not in have:
            conn.execute(f"ALTER TABLE quota_overshoot ADD COLUMN {column} {ddl}")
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
    download_bytes_per_day: int = DOWNLOAD_BYTES_PER_DAY
    messages_per_day: int = 2000
    window_enabled: bool = True
    window_start: str = "01:00"
    window_end: str = "08:00"
    flood_wait_max_s: int = 300
    media_types: str = "photo,video"

    @property
    def media_kinds(self) -> frozenset[str]:
        """The media kinds the owner chose to archive; unknown names are ignored."""
        return frozenset(k for k in self.media_types.split(",") if k in MEDIA_KINDS)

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


T = TypeVar("T")


class FloodPolicy:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.wait_seconds = 0.0
        self._waited = 0.0  # one flood budget, kept across retries that fail on the transport
        self._pacing_lock = Lock()

    async def pace(self) -> None:
        async with self._pacing_lock:
            delay = random.uniform(self.settings.delay_min_s, self.settings.delay_max_s)
            if delay:
                progress = telegram_progress.get()
                if progress is not None:
                    progress(delay)
                await asyncio.sleep(delay)

    async def call(self, operation: Callable[[], Awaitable[T]]) -> T:
        while True:
            try:
                result = await operation()
                self._waited = 0.0
                return result
            except FloodWait as exc:
                seconds = max(1, exc.seconds)
                ceiling = self.settings.flood_wait_max_s
                if self._waited + seconds > ceiling:
                    self._waited = 0.0
                    raise FloodScheduled(
                        seconds,
                        f"טלגרם דורשת המתנה של {seconds:g} שניות, מעבר למגבלה של {ceiling} שניות. "
                        "הריצה ממתינה וממשיכה מעצמה.",
                    ) from exc
                async with self._pacing_lock:
                    logger.warning("Telegram FloodWait: waiting %s seconds before retrying", seconds)
                    progress = telegram_progress.get()
                    if progress is not None:
                        progress(seconds)
                    await asyncio.sleep(seconds)
                self._waited += seconds
                self.wait_seconds += seconds
            except PeerFloodError as exc:
                self._waited = 0.0
                raise Blocked(
                    "טלגרם הגבילה את הפעילות מול יעד (PeerFlood). "
                    "הריצה נעצרה. יש לבדוק את מצב החשבון לפני שמנסים להמשיך."
                ) from exc
            except (ConnectionError, TimeoutError, EOFError):
                raise  # a transport fault: the caller reconnects and the same budget carries on
            except BaseException:
                self._waited = 0.0
                raise


def _parse_time(value: str) -> dt_time:
    hour, minute = value.split(":")
    return dt_time(int(hour), int(minute))


def in_window(settings: Settings, *, now: datetime | None = None) -> bool:
    """True when `window_enabled` is False, or the local time falls inside
    `[window_start, window_end)` (wrapping past midnight if end < start)."""
    if not settings.window_enabled:
        return True
    now_t = (now or archive_clock.get()()).time()
    start = _parse_time(settings.window_start)
    end = _parse_time(settings.window_end)
    if start <= end:
        return start <= now_t < end
    return now_t >= start or now_t < end


def next_window_start(settings: Settings, *, now: datetime | None = None) -> str:
    """The next local timestamp at which `window_start` opens, as a string."""
    return window_opening(settings, now or archive_clock.get()()).strftime("%Y-%m-%d %H:%M")


def window_opening(settings: Settings, now: datetime) -> datetime:
    candidate = datetime.combine(now.date(), _parse_time(settings.window_start))
    if candidate <= now:
        candidate += timedelta(days=1)
    return candidate


def resume_time(settings: Settings, now: datetime, *,
                quota_day: date | None = None) -> datetime:
    if quota_day is not None:
        reset = datetime.combine(quota_day + timedelta(days=1), dt_time.min)
        now = max(now, reset)
    return now if in_window(settings, now=now) else window_opening(settings, now)


def usage_today(conn: sqlite3.Connection, *, now: datetime | None = None) -> tuple[int, int]:
    """`(bytes, messages)` charged against today's local date so far."""
    day = (now or archive_clock.get()()).date().isoformat()
    row = conn.execute(
        "SELECT bytes, messages FROM usage_daily WHERE day = ?", (day,)
    ).fetchone()
    if row is None:
        return (0, 0)
    return (row["bytes"], row["messages"])


def charge(conn: sqlite3.Connection, *, nbytes: int, messages: int = 1) -> None:
    """Add `nbytes`/`messages` to today's local-date usage row."""
    day = archive_clock.get()().date().isoformat()
    conn.execute(
        "INSERT INTO usage_daily (day, bytes, messages) VALUES (?, ?, ?) "
        "ON CONFLICT(day) DO UPDATE SET bytes = bytes + excluded.bytes, "
        "messages = messages + excluded.messages",
        (day, nbytes, messages),
    )
    conn.commit()


def check_window(conn: sqlite3.Connection, settings: Settings, *, now: datetime | None = None) -> None:
    """Raise `OutsideWindow` if the run window currently forbids work."""
    if settings.window_enabled and not in_window(settings, now=now):
        raise OutsideWindow(
            f"מחוץ לחלון הפעולה המותר ({settings.window_start}-{settings.window_end}). "
            f"חלון הפעולה הבא ייפתח ב-{next_window_start(settings, now=now)}"
        )


def _downloaded(conn: sqlite3.Connection, day: date) -> int:
    row = conn.execute("SELECT bytes FROM download_daily WHERE day = ?", (day.isoformat(),)).fetchone()
    return row["bytes"] if row else 0


def _exhausted(conn: sqlite3.Connection, day: date, reason: str) -> None:
    with conn:
        conn.execute("INSERT OR IGNORE INTO quota_wait VALUES (?, ?)", (day.isoformat(), reason))
    raise QuotaExceeded(reason, day=day)


def overshoot_today(conn: sqlite3.Connection, *, now: datetime | None = None) -> dict | None:
    """The day's one file that was let through over the daily cap, or None."""
    day_date = (now or archive_clock.get()()).date()
    row = conn.execute("SELECT kind, file_bytes, remaining, open, base FROM quota_overshoot WHERE day = ?",
                       (day_date.isoformat(),)).fetchone()
    if row is None:
        return None
    moved = max(0, _moved(conn, day_date, row["kind"]) - row["base"])  # what really went through
    return {
        "kind": row["kind"], "file_bytes": row["file_bytes"],
        "remaining": row["remaining"], "open": bool(row["open"]),
        "over_by": max(0, moved - row["remaining"]),
    }


def _moved(conn: sqlite3.Connection, day: date, kind: str) -> int:
    if kind == "download":
        return _downloaded(conn, day)
    return usage_today(conn, now=datetime.combine(day, datetime.min.time()))[0]


def _overshoot_open(conn: sqlite3.Connection, day: date) -> bool:
    """True when the permit is open AND belongs to the file this work is for."""
    scope = current_file.get()
    if scope is None:
        return False
    return conn.execute("SELECT 1 FROM quota_overshoot WHERE day = ? AND open = 1 AND owner = ?",
                        (day.isoformat(), scope)).fetchone() is not None


def close_overshoot(conn: sqlite3.Connection) -> None:
    """The overshooting file is finished or abandoned: from here the caps are walls again."""
    with conn:
        conn.execute("UPDATE quota_overshoot SET open = 0 WHERE open = 1")


def _try_overshoot(conn: sqlite3.Connection, day: date, kind: str, needed: int, remaining: int,
                   *, may_grant: bool = True) -> bool:
    """Let this one file finish over the cap. Once a day, to one file, and only while budget is left."""
    if _overshoot_open(conn, day):
        return True  # this very file already holds the permit (a retry)
    scope = current_file.get()
    if scope is None or not may_grant or remaining <= 0:
        return False
    with conn:
        granted = conn.execute(
            "INSERT OR IGNORE INTO quota_overshoot (day, kind, file_bytes, remaining, owner, base) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (day.isoformat(), kind, needed, remaining, scope, _moved(conn, day, kind))).rowcount == 1
    if granted:
        from .oplog import ops_logger
        ops_logger.warning("quota overshoot kind=%s file_bytes=%d remaining=%d: "
                           "the one file allowed over today's cap", kind, needed, remaining)
    return granted


def require_telegram(conn: sqlite3.Connection, settings: Settings | None = None, *,
                     now: datetime | None = None) -> None:
    now = now if now is not None else archive_clock.get()()
    day = now.date()
    row = conn.execute("SELECT reason FROM quota_wait WHERE day = ?", (day.isoformat(),)).fetchone()
    if row is not None:
        raise QuotaExceeded(row["reason"], day=day)
    settings = settings if settings is not None else Settings.load(conn)
    used_bytes, used_messages = usage_today(conn, now=now)
    finishing = _overshoot_open(conn, day)  # the day's one file may still complete
    if not finishing and _downloaded(conn, day) >= settings.download_bytes_per_day:
        _exhausted(conn, day, "מכסת ההורדה היומית נוצלה")
    if not finishing and used_bytes >= settings.bytes_per_day:
        _exhausted(conn, day, "מכסת ההעלאה היומית נוצלה")
    if used_messages >= settings.messages_per_day:
        _exhausted(conn, day, "מכסת ההודעות היומית נוצלה: נותרו 0 הודעות")


def require_traffic(conn: sqlite3.Connection, settings: Settings | None = None, *,
                    now: datetime | None = None) -> None:
    """The one gate for a Telegram request: the run window must be open and the quota unspent."""
    now = now if now is not None else archive_clock.get()()
    settings = settings if settings is not None else Settings.load(conn)
    check_window(conn, settings, now=now)
    require_telegram(conn, settings, now=now)


@asynccontextmanager
async def source_download(conn: sqlite3.Connection, settings: Settings, size: int, scratch, *,
                          start: int = 0):
    async with upload_lock(conn):
        now = archive_clock.get()()
        require_traffic(conn, settings, now=now)
        day = now.date()
        remaining = settings.download_bytes_per_day - _downloaded(conn, day)

        def check_size(needed: int) -> None:
            if needed > remaining and not _try_overshoot(conn, day, "download", needed, remaining):
                _exhausted(conn, day, f"מכסת ההורדה היומית אינה מספיקה לקובץ: נותרו {remaining:,} בתים")

        check_size(size)
        token = source_size_check.set(check_size)
        written: list[int] = [0]
        written_token = source_written.set(written)
        try:
            yield
        finally:
            source_size_check.reset(token)
            source_written.reset(written_token)
            # A parallel download writes at offsets, so st_size of a cut one overstates it.
            received = written[0] or max(0, scratch.stat().st_size - start)  # a resume owes only its new bytes
            if received:
                with conn:
                    conn.execute(
                        "INSERT INTO download_daily VALUES (?, ?) "
                        "ON CONFLICT(day) DO UPDATE SET bytes = bytes + excluded.bytes",
                        (day.isoformat(), received),
                    )


def check_quota(conn: sqlite3.Connection, settings: Settings, *,
                nbytes: int, messages: int, may_grant: bool = True) -> None:
    """Check whether the pending uploads fit in today's remaining budget."""
    if not messages:
        return
    now = archive_clock.get()()
    require_traffic(conn, settings, now=now)
    used_bytes, used_messages = usage_today(conn, now=now)
    bytes_left = max(0, settings.bytes_per_day - used_bytes)
    messages_left = max(0, settings.messages_per_day - used_messages)
    if messages > messages_left:
        _exhausted(
            conn, now.date(),
            f"מכסת ההודעות היומית אינה מספיקה לקובץ: נדרשות {messages:,} הודעות, "
            f"נותרו {messages_left:,} הודעות",
        )
    if nbytes > bytes_left and not _try_overshoot(conn, now.date(), "upload", nbytes, bytes_left,
                                                        may_grant=may_grant):
        _exhausted(
            conn, now.date(),
            f"מכסת ההעלאה היומית אינה מספיקה לקובץ: נדרשים {nbytes:,} בתים, "
            f"נותרו {bytes_left:,} בתים",
        )


@asynccontextmanager
async def upload_lock(conn: sqlite3.Connection):
    # A separate lock file keeps admission and sending serialized across
    # processes without holding a SQLite write transaction during uploads.
    db_path = conn.execute("PRAGMA database_list").fetchone()["file"]
    if not db_path:  # An in-memory database belongs to this connection alone.
        yield
        return
    with open(f"{db_path}.upload.lock", "a") as lock_file:
        while True:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.1)
        yield
