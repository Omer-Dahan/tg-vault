"""
archive.py — resumable, chunked archive engine with job/range checkpointing.

Checkpoint idea ported from MirrioX's `app/worker/copy_engine.py`: a job over
a source chat's message ids is split into fixed-size `job_ranges` rows, each
range is atomically claimed before any work on it starts, and every source
message id actually archived is recorded (`processed_messages`) as it
happens. Resuming a killed job reclaims whatever range was in flight, skips
every message id already recorded for it, and relies on `store.store_file`'s
own content-hash dedup for anything that was uploaded but not yet recorded —
so a resume never re-sends an already-uploaded chunk and never drops a file.

Source selection (spec "Source selection"): only messages with `out=True`
(sent by one of our own accounts, never a peer's) whose media kind the owner
chose (`Settings.media_types`, photos and videos by default) are archived;
`sender_id` narrows that further when given. Excluded messages are never
downloaded, not just skipped after download.
"""
from __future__ import annotations

import asyncio
import errno
import hashlib
import inspect
import os
import re
import socket
import sqlite3
import sys
import time
import uuid
from contextlib import aclosing, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator

from . import chunker, crypto, oplog
from . import limits as limits_mod
from . import store as store_mod
from .login import SessionBusy
from .manifest import ManifestPublisher
from .progress import ProgressTracker
from .message_range import validate_scan_range
from .verify import verify_stored_file

RANGE_SIZE = 200
# A claim not refreshed for this long belongs to a dead run and may be taken over.
# A live run refreshes it before every message, so only a stall this long expires it.
CLAIM_LEASE_S = 30 * 60
CLAIM_HEARTBEAT_S = CLAIM_LEASE_S / 3  # renewed this often while a range is being worked
# A first trial run stops after this many files; every run re-reads its first
# files from the storage channel before trusting the rest.
TRIAL_FILE_LIMIT = 3
VERIFY_FIRST_FILES = 3

ARCHIVE_SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_messages (
    job_id          TEXT NOT NULL,
    message_id      INTEGER NOT NULL,
    file_id         TEXT,
    processed_at    INTEGER NOT NULL,
    PRIMARY KEY (job_id, message_id)
);
CREATE TABLE IF NOT EXISTS waiting_download_chunks (
    job_id          TEXT NOT NULL,
    message_id      INTEGER NOT NULL,
    chunk_index     INTEGER NOT NULL,
    content_hash    BLOB NOT NULL,
    ciphertext      BLOB NOT NULL,
    PRIMARY KEY (job_id, message_id, chunk_index)
);
CREATE TABLE IF NOT EXISTS abandoned_downloads (
    job_id          TEXT NOT NULL,
    message_id      INTEGER NOT NULL,
    reason          TEXT NOT NULL,
    at              INTEGER NOT NULL,
    kind            TEXT,
    size            INTEGER,
    PRIMARY KEY (job_id, message_id)
);
CREATE TABLE IF NOT EXISTS pending_verifications (
    job_id          TEXT NOT NULL,
    file_id         TEXT NOT NULL,
    PRIMARY KEY (job_id, file_id)
);
"""

LimitWait = Callable[[limits_mod.OutsideWindow | limits_mod.QuotaExceeded], Awaitable[None]]


# Rounds of one file's download that may end with no new byte on disk before the file is
# abandoned (InfiDrive's _CHUNK_READ_ATTEMPTS; a round that gains bytes resets the count).
DOWNLOAD_STALL_ROUNDS = 3
RESUME_ALIGN = 512 * 1024  # a resumed request must start on a part boundary


class DownloadAbandoned(RuntimeError):
    """A file's download kept ending with nothing gained.

    The file is quarantined for this job (media-bot-v2 and media-downloader-bot likewise skip
    an item that keeps failing, go on, and report it at the end) and the run goes on to the
    files after it. Like InfiDrive, a run never calls itself done with a file missing: the
    job ends `partial`, and the next run tries the file again."""
    message_id: int | None = None


def quarantined_files(conn: sqlite3.Connection, job_id: str) -> list[dict[str, Any]]:
    """The files this job could not download: message id, media kind, announced size."""
    return [{"message_id": r["message_id"], "kind": r["kind"], "size": r["size"] or 0}
            for r in conn.execute("SELECT message_id, kind, size FROM abandoned_downloads "
                                  "WHERE job_id = ? ORDER BY message_id", (job_id,))]


def quarantine_reason(files: list[dict[str, Any]]) -> str:
    ids = ", ".join(str(f["message_id"]) for f in files)
    return (f"{len(files)} קבצים לא הורדו והוצאו מהריצה (הודעות {ids}); שאר הקבצים נגובו. "
            "הריצה הבאה תנסה אותם מחדש.")


def abandoned_reason(exc: "DownloadAbandoned") -> str:
    return (f"הורדת הקובץ (הודעה {exc.message_id}) נתקעה שוב ושוב ללא התקדמות. "
            "הגיבוי נעצר והטווח נשאר פתוח; ההמשך ינסה את הקובץ מחדש.")


class ClaimLost(RuntimeError):
    """This run no longer owns the range it was closing; the job must not finish."""


class TrialLimitReached(Exception):
    """A trial run archived its allowed number of files and stops on purpose."""


_NETWORK_ERRNOS = frozenset({
    errno.ENETDOWN, errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EHOSTDOWN,
    errno.ETIMEDOUT, errno.ENETRESET, errno.ECONNABORTED, errno.EPIPE,
})
_FATAL_ERRNOS = frozenset({errno.ENOSPC, errno.EDQUOT, errno.EACCES, errno.EPERM, errno.EROFS})
# Telethon transport faults that a fresh connection cures (matched by name so the
# archive engine does not import Telethon).
_TELETHON_TRANSIENT = frozenset({
    "ServerError", "TimedOutError", "InvalidBufferError", "ReadCancelledError",
    "InvalidChecksumError", "SecurityError", "RpcCallFailError", "RpcMcgetFailError",
})


def quota_cause(exc: BaseException | None) -> limits_mod.QuotaExceeded | limits_mod.OutsideWindow | None:
    """The spent quota or closed window behind `exc`, however Telethon wrapped or re-raised it."""
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, (limits_mod.QuotaExceeded, limits_mod.OutsideWindow)):
            return exc
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return None


_RETRY_EXHAUSTED = re.compile(r"Request was unsuccessful \d+ time\(s\)")


def is_transient(exc: BaseException) -> bool:
    """True for a transport failure a new connection and a retry can cure.

    A disconnect, a reset, a timeout, an unreachable network or a short read.
    A real block, a flood wait (including a transport-level 429), the quota, a full
    disk, an expired session, a missing peer or any logic error is not.
    """
    if quota_cause(exc) is not None:
        return False  # the quota guard cuts the socket with a ConnectionError
    if getattr(exc, "code", None) == 429:
        return False  # Telegram's "too many requests" belongs to the flood policy
    if isinstance(exc, OSError) and exc.errno in _FATAL_ERRNOS:
        return False
    if isinstance(exc, ValueError) and _RETRY_EXHAUSTED.match(str(exc)):
        return True  # Telethon gave up after N failed attempts: a transport fault, not a bad request
    if isinstance(exc, SessionBusy):
        return True  # another process holds the session lease; it clears, so wait and retry
    if isinstance(exc, (ConnectionError, TimeoutError, EOFError, socket.gaierror)):
        return True  # EOFError covers asyncio.IncompleteReadError
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    return any(cls.__name__ in _TELETHON_TRANSIENT and cls.__module__.startswith("telethon")
               for cls in type(exc).__mro__)


@dataclass
class Reconnect:
    """Retry policy for transport failures: reconnect, back off, try the same step again.

    Delays run base, base*factor, ... up to `cap` seconds and restart from `base`
    after every step that succeeds. There is no attempt limit: a dropped
    connection never ends a run, only a real block or the owner's stop does.
    A spent daily quota is never retried: it is raised as `QuotaExceeded` first.
    """
    base: float = 2.0
    factor: float = 2.0
    cap: float = 300.0
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep
    on_drop: Callable[[], None] | None = None
    on_retry: Callable[[BaseException, int, float], None] | None = None
    on_recovered: Callable[[], None] | None = None
    quota_check: Callable[[], None] | None = None

    def delay(self, failures: int) -> float:
        try:
            return min(self.cap, self.base * self.factor ** (failures - 1))
        except OverflowError:
            return self.cap

    async def call(self, transport, operation: Callable[[], Awaitable[Any]]) -> Any:
        failures = 0
        while True:
            try:
                result = await operation()
            except Exception as exc:  # noqa: BLE001 - only transport faults are retried
                quota = quota_cause(exc)
                if quota is not None:
                    raise quota from exc
                if not is_transient(exc):
                    raise
                if self.quota_check is not None:
                    self.quota_check()  # raises QuotaExceeded: wait for the reset, no backoff
                failures += 1
                delay = self.delay(failures)
                oplog.ops_logger.warning(
                    "transport dropped (%s: %s); reconnecting, retry %d in %.0fs",
                    type(exc).__name__, exc or "no detail", failures, delay)
                if self.on_drop is not None:
                    self.on_drop()  # before the disconnect, which can itself take a while
                try:
                    await store_mod.disconnect_transport(transport)
                except Exception:  # noqa: BLE001 - a broken socket may fail to close cleanly
                    pass
                if self.on_retry is not None:
                    self.on_retry(exc, failures, delay)
                await self.sleep(delay)
                continue
            if failures:
                oplog.ops_logger.info("transport recovered after %d retries", failures)
                if self.on_recovered is not None:
                    self.on_recovered()
            return result


@dataclass
class RunPlan:
    """What one run promises: an optional file cap and how many files to verify."""
    file_limit: int | None = None
    verify_first: int = VERIFY_FIRST_FILES
    files_done: int = 0
    verified: list[dict[str, Any]] = field(default_factory=list)
    pending_verification: dict[str, Any] | None = None

    @property
    def exhausted(self) -> bool:
        return self.file_limit is not None and self.files_done >= self.file_limit

    @property
    def needs_verify(self) -> bool:
        return len(self.verified) < self.verify_first


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(ARCHIVE_SCHEMA)
    have = {row[1] for row in conn.execute("PRAGMA table_info(abandoned_downloads)")}
    for column, decl in (("kind", "TEXT"), ("size", "INTEGER")):
        if column not in have:  # a database from before quarantine records
            conn.execute(f"ALTER TABLE abandoned_downloads ADD COLUMN {column} {decl}")
    conn.commit()


def create_job(conn: sqlite3.Connection, *, source_chat: int, target_channel: int,
               api_range: tuple[int, int] | None = None, sender_id: int | None = None,
               trial: bool = False) -> str:
    """Start a job, with its full scan plan when launched through the API."""
    job_id = str(uuid.uuid4())
    with conn:
        conn.execute(
            "INSERT INTO jobs (id, source_chat, target_channel, status, created_at) "
            "VALUES (?, ?, ?, 'running', ?)",
            (job_id, source_chat, target_channel, int(time.time())),
        )
        if api_range is not None:
            min_id, max_id = api_range
            conn.execute(
                "INSERT INTO api_jobs (job_id, min_id, max_id, sender_id, trial) VALUES (?, ?, ?, ?, ?)",
                (job_id, min_id, max_id, sender_id, trial),
            )
            ensure_ranges(conn, job_id, min_id=min_id, max_id=max_id)
    return job_id


def ensure_ranges(conn: sqlite3.Connection, job_id: str, *, min_id: int, max_id: int,
                   range_size: int = RANGE_SIZE) -> None:
    """Split [min_id, max_id] into `range_size`-wide `job_ranges` rows for this job,
    if none exist yet. Safe to call every time `run_job` resumes: a job that already
    has ranges is left untouched, so claimed/done status survives a resume."""
    existing = conn.execute(
        "SELECT COUNT(*) AS c FROM job_ranges WHERE job_id = ?", (job_id,)
    ).fetchone()["c"]
    if existing:
        return
    validate_scan_range(min_id, max_id)
    now = int(time.time())
    start = min_id
    while start <= max_id:
        end = min(start + range_size - 1, max_id)
        conn.execute(
            "INSERT INTO job_ranges (job_id, start_id, end_id, status, claimed_by, updated_at) "
            "VALUES (?, ?, ?, 'pending', NULL, ?)",
            (job_id, start, end, now),
        )
        start = end + 1
    conn.commit()


def last_completed_id(conn: sqlite3.Connection, job_id: str) -> int | None:
    """Highest source message id this job already archived, or None on a fresh job."""
    row = conn.execute(
        "SELECT MAX(message_id) AS m FROM processed_messages WHERE job_id = ?", (job_id,)
    ).fetchone()
    return row["m"] if row is not None else None


def new_owner_id(kind: str = "worker") -> str:
    """An owner id names one process: kind, host, pid and a random part."""
    return f"{kind}:{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex}"


def _owner_is_dead(owner: str | None) -> bool:
    """True only when `owner` names a process on this host that no longer exists."""
    parts = (owner or "").split(":")
    if len(parts) != 4 or parts[1] != socket.gethostname() or not parts[2].isdigit():
        return False
    pid = int(parts[2])
    if pid == os.getpid():
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


def release_earlier_owners(conn: sqlite3.Connection, job_id: str, kind: str, current: str) -> None:
    """A manager starting in this process releases claims of earlier `kind` owners of
    this same process: they are gone, since one process runs one manager at a time."""
    prefix = new_owner_id(kind).rsplit(":", 1)[0] + ":"
    conn.execute(
        "UPDATE job_ranges SET status = 'pending', claimed_by = NULL, updated_at = ? "
        "WHERE job_id = ? AND status = 'claimed' AND claimed_by LIKE ? AND claimed_by != ?",
        (int(time.time()), job_id, prefix + "%", current))
    conn.commit()


def _requeue_stale_claims(conn: sqlite3.Connection, job_id: str, owner: str | None = None,
                          lease_s: int = CLAIM_LEASE_S) -> None:
    """Put back to 'pending' the claimed ranges this run may release.

    A range is released only when it belongs to `owner` (this run giving up its own)
    or when its claim is older than the lease (its run died). A range claimed by a
    live run is never touched, so two runs on one job do not take each other's work.
    No sibling project has cross-process ownership; this lease design is local.
    """
    now = int(time.time())
    conn.execute(
        "UPDATE job_ranges SET status = 'pending', claimed_by = NULL, updated_at = ? "
        "WHERE job_id = ? AND status = 'claimed' AND (claimed_by = ? OR updated_at < ?)",
        (now, job_id, owner, now - lease_s),
    )
    for row in conn.execute(
            "SELECT DISTINCT claimed_by FROM job_ranges WHERE job_id = ? AND status = 'claimed'",
            (job_id,)).fetchall():
        if _owner_is_dead(row["claimed_by"]):
            conn.execute(
                "UPDATE job_ranges SET status = 'pending', claimed_by = NULL, updated_at = ? "
                "WHERE job_id = ? AND status = 'claimed' AND claimed_by = ?",
                (now, job_id, row["claimed_by"]))
    conn.commit()


def touch_claim(conn: sqlite3.Connection, job_id: str, start_id: int, worker_id: str) -> None:
    """Refresh the lease of a range this run owns; ClaimLost when it no longer does."""
    cur = conn.execute(
        "UPDATE job_ranges SET updated_at = ? "
        "WHERE job_id = ? AND start_id = ? AND status = 'claimed' AND claimed_by = ?",
        (int(time.time()), job_id, start_id, worker_id),
    )
    conn.commit()
    if cur.rowcount != 1:
        raise ClaimLost(f"range {start_id} is no longer claimed by this run")


def reconcile_ranges(conn: sqlite3.Connection, job_id: str) -> None:
    """Close every range whose owner recorded that it walked it to its end.

    The evidence is the per-range `walked_end` marker, written by the claiming run
    when its walk finished. A higher recorded message id says nothing about a
    range that nobody walked, so it is never used as proof.
    """
    conn.execute(
        "UPDATE job_ranges SET status = 'done', claimed_by = NULL, updated_at = ? "
        "WHERE job_id = ? AND status != 'done' AND walked_end = 1",
        (int(time.time()), job_id),
    )
    conn.commit()


def mark_walked(conn: sqlite3.Connection, job_id: str, start_id: int, worker_id: str) -> bool:
    """Record that the owner walked this range to its end. Refused for a non-owner."""
    cur = conn.execute(
        "UPDATE job_ranges SET walked_end = 1, updated_at = ? "
        "WHERE job_id = ? AND start_id = ? AND status = 'claimed' AND claimed_by = ?",
        (int(time.time()), job_id, start_id, worker_id),
    )
    conn.commit()
    return cur.rowcount == 1


def _require_walked(conn: sqlite3.Connection, job_id: str, range_row: dict[str, Any]) -> None:
    if not mark_walked(conn, job_id, range_row["start_id"], range_row["claimed_by"]):
        raise ClaimLost(f"range {range_row['start_id']} is no longer claimed by this run")


def range_counts(conn: sqlite3.Connection, job_id: str) -> tuple[int, int]:
    """(done, total) ranges of a job, straight from the index."""
    row = conn.execute(
        "SELECT COUNT(*) AS total, COUNT(CASE WHEN status = 'done' THEN 1 END) AS done "
        "FROM job_ranges WHERE job_id = ?", (job_id,),
    ).fetchone()
    return row["done"], row["total"]


def claim_range(conn: sqlite3.Connection, job_id: str, worker_id: str) -> dict[str, Any] | None:
    """Atomically claim the LOWEST pending range of `job_id`.

    A run starts at the id the owner gave and moves forward through the range;
    the media filter keeps empty early stretches cheap.

    Returns the claimed row as a dict, or None once nothing is left to claim.
    The UPDATE's WHERE re-checks status = 'pending', so if another claimer
    already took this row between the SELECT and the UPDATE, `rowcount` is 0
    and this call returns None instead of handing out the same range twice.
    """
    row = conn.execute(
        "SELECT * FROM job_ranges WHERE job_id = ? AND status = 'pending' "
        "ORDER BY start_id ASC LIMIT 1",
        (job_id,),
    ).fetchone()
    if row is None:
        return None
    cur = conn.execute(
        "UPDATE job_ranges SET status = 'claimed', claimed_by = ?, updated_at = ? "
        "WHERE job_id = ? AND start_id = ? AND status = 'pending'",
        (worker_id, int(time.time()), job_id, row["start_id"]),
    )
    conn.commit()
    if cur.rowcount == 0:
        return None
    return dict(conn.execute(
        "SELECT * FROM job_ranges WHERE job_id = ? AND start_id = ?",
        (job_id, row["start_id"]),
    ).fetchone())


def complete_range(conn: sqlite3.Connection, job_id: str, start_id: int, worker_id: str) -> bool:
    """Close a range, only for the run that owns it and walked it to its end."""
    cur = conn.execute(
        "UPDATE job_ranges SET status = 'done', claimed_by = NULL, updated_at = ? "
        "WHERE job_id = ? AND start_id = ? AND status = 'claimed' AND claimed_by = ? "
        "AND walked_end = 1",
        (int(time.time()), job_id, start_id, worker_id),
    )
    conn.commit()
    return cur.rowcount == 1


def media_kind(message: Any) -> str | None:
    """Which owner-selectable kind a message carries, or None when it has no media.

    Stickers and GIFs count as plain documents; anything with a document that is
    not a recognised photo, video, audio or voice note is a "document".
    """
    if getattr(message, "photo", None):
        return "photo"
    if getattr(message, "gif", None) or getattr(message, "sticker", None):
        return "document"
    if getattr(message, "video", None) or getattr(message, "video_note", None):
        return "video"
    if getattr(message, "voice", None):
        return "voice"
    if getattr(message, "audio", None):
        return "audio"
    return "document" if getattr(message, "document", None) is not None else None


def _is_wanted(message: Any, sender_id: int | None, kinds: frozenset[str]) -> bool:
    """Source selection: `out=True`, an owner-chosen media kind, optionally one sender."""
    if not getattr(message, "out", False):
        return False
    if sender_id is not None and getattr(message, "sender_id", None) != sender_id:
        return False
    return media_kind(message) in kinds


async def _store_locked(conn: sqlite3.Connection, transport, path: Path,
                        master_key: bytes, target_channel: int, *,
                        source_chat: int, source_msg_id: int,
                        settings: limits_mod.Settings,
                        facts: dict[str, Any] | None = None,
                        on_stored: Callable[[str], None] | None = None,
                        on_progress: Callable[[int, int, int], None] | None = None) -> dict[str, Any]:
    async with limits_mod.upload_lock(conn):
        return await store_mod.store_file(
            conn, transport, path, master_key, target_channel,
            source_chat=source_chat, source_msg_id=source_msg_id, settings=settings,
            facts=facts, on_stored=on_stored, on_progress=on_progress,
        )


def message_facts(message: Any) -> dict[str, Any]:
    """What the source message says about its media; unknown values are None."""
    file_info = getattr(message, "file", None)

    def number(value: Any, kind: type) -> Any:
        return kind(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None

    date = getattr(message, "date", None)
    return {
        "original_date": int(date.timestamp()) if hasattr(date, "timestamp") else None,
        "media_kind": media_kind(message),
        "duration": number(getattr(file_info, "duration", None), float),
        "width": number(getattr(file_info, "width", None), int),
        "height": number(getattr(file_info, "height", None), int),
    }


def announced_size(message: Any) -> int:
    """Size the source message advertises, or 0 when it does not say."""
    size = getattr(getattr(message, "file", None), "size", None)
    if size is None:
        size = getattr(message, "file_size", None)
    return size if isinstance(size, int) else 0


def source_identity(message: Any) -> str | None:
    """Telegram's id for the message's file (photo or document), or None when unknown."""
    for kind in ("photo", "document"):
        media_id = getattr(getattr(message, kind, None), "id", None)
        if isinstance(media_id, int) and not isinstance(media_id, bool):
            return f"{kind}:{media_id}"
    return None


def _known_identity(conn: sqlite3.Connection, message: Any) -> bool:
    identity, size = source_identity(message), announced_size(message)
    if identity is None or size <= 0:
        return False
    return conn.execute(
        "SELECT 1 FROM source_identities s JOIN files f ON f.id = s.file_id "
        "WHERE s.identity = ? AND s.size = ?", (identity, size)).fetchone() is not None


async def backfill_identities(conn: sqlite3.Connection, transport, *, limit: int = 500,
                              settings: limits_mod.Settings | None = None,
                              wait: LimitWait | None = None) -> dict[str, int | bool]:
    """Record the source identity of already-indexed files that lack one.

    Reads message metadata only (never media, never charged to a quota). While
    the daily quota is spent no call is made: `wait` is awaited until the reset,
    or, without `wait`, the pass stops and reports `quota`. A message that cannot
    be read leaves its row untouched. Idempotent, and bounded by `limit` rows.
    """
    settings = settings if settings is not None else limits_mod.Settings.load(conn)
    rows = conn.execute(
        "SELECT f.id, f.source_chat, f.source_msg_id FROM files f "
        "WHERE f.source_chat IS NOT NULL AND f.source_msg_id IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM source_identities s WHERE s.file_id = f.id) "
        "ORDER BY f.created_at, f.id LIMIT ?", (limit,)).fetchall()
    filled = unreadable = 0
    for row in rows:
        while True:
            try:
                limits_mod.require_traffic(conn, settings)
                break
            except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                if wait is None:
                    return {"filled": filled, "unreadable": unreadable, "quota": True}
                await wait(exc)
        msg_id = row["source_msg_id"]
        try:
            found = None
            # Telegram's min_id/max_id bounds are exclusive: this yields msg_id only.
            async for message in transport.iter_messages(row["source_chat"], min_id=msg_id - 1,
                                                         max_id=msg_id + 1):
                if message.id == msg_id:
                    found = message
                    break
        except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow):
            raise
        except Exception:
            if (cause := quota_cause(sys.exc_info()[1])) is not None:
                raise cause  # the wire gate cut the request: not an unreadable message
            found = None
        identity = source_identity(found) if found is not None else None
        announced = announced_size(found) if found is not None else 0
        if identity is None or announced <= 0:
            unreadable += 1
            continue
        conn.execute("INSERT OR IGNORE INTO source_identities (identity, size, file_id) "
                     "VALUES (?, ?, ?)", (identity, announced, row["id"]))
        conn.commit()
        filled += 1
    return {"filled": filled, "unreadable": unreadable, "quota": False}


def _accepts_offset(fn) -> bool:
    try:
        return "offset" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


async def download_source(transport, message_id: int, path: Path, offset: int = 0) -> int:
    """Fetch a source message's media into `path` (streamed when the transport can)
    and return its size in bytes. With `offset`, `path` already holds that many bytes."""
    to_disk = getattr(transport, "download_media_to", None)
    if to_disk is not None:
        await (to_disk(message_id, path, offset=offset) if offset else to_disk(message_id, path))
    else:
        path.write_bytes(await transport.download_media(message_id))
    return path.stat().st_size


@contextmanager
def _source_scratch() -> Iterator[Path]:
    # An anonymous RAM-backed file also supports the parallel downloader's offsets.
    fd = os.memfd_create("tgvault-source", os.MFD_CLOEXEC)
    try:
        yield Path(f"/proc/self/fd/{fd}")
    finally:
        os.close(fd)


def _stage_download(conn, job_id: str, message_id: int, path: Path, master_key: bytes) -> None:
    with conn:
        for index, chunk in enumerate(chunker.iter_chunks(path, store_mod.pinned_chunk_size(conn))):
            conn.execute(
                "INSERT INTO waiting_download_chunks VALUES (?, ?, ?, ?, ?)",
                (job_id, message_id, index, hashlib.sha256(chunk).digest(),
                 crypto.encrypt_chunk(chunk, master_key)),
            )


def _restore_download(conn, job_id: str, message_id: int, path: Path, master_key: bytes) -> bool:
    rows = conn.execute(
        "SELECT content_hash, ciphertext FROM waiting_download_chunks "
        "WHERE job_id = ? AND message_id = ? ORDER BY chunk_index",
        (job_id, message_id),
    )
    found = False
    with path.open("wb") as output:
        for row in rows:
            found = True
            output.write(crypto.decrypt_chunk(row["ciphertext"], master_key, row["content_hash"]))
    return found


def discard_waiting_download(conn, job_id: str) -> None:
    conn.execute("DELETE FROM waiting_download_chunks WHERE job_id = ?", (job_id,))


async def wait_for_window(conn, settings: limits_mod.Settings, wait: LimitWait | None) -> None:
    while True:
        try:
            limits_mod.check_window(conn, settings)
            return
        except limits_mod.OutsideWindow as exc:
            if wait is None:
                raise
            await wait(exc)


async def _quota_messages(conn, transport, settings, source_chat, start_id, end_id, kinds):
    limits_mod.require_traffic(conn, settings)
    messages = transport.iter_messages(source_chat, min_id=start_id, max_id=end_id, media_kinds=kinds)
    async with aclosing(messages):
        while True:
            limits_mod.require_traffic(conn, settings)
            message = await anext(messages, None)
            if message is None:
                return
            yield message


async def _verify_pending(conn, transport, settings, master_key, plan, progress, job_id=None):
    if plan is None:
        return
    if plan.pending_verification is None and job_id is not None:
        # A verification a stopped run never finished (or failed) is owed again: the file is
        # already recorded, so nothing else would ever check it.
        owed = conn.execute(
            "SELECT f.* FROM pending_verifications v JOIN files f ON f.id = v.file_id "
            "WHERE v.job_id = ? LIMIT 1", (job_id,)).fetchone()
        if owed is not None:
            plan.pending_verification = dict(owed)
    if plan.pending_verification is None:
        return
    limits_mod.require_traffic(conn, settings)
    row = plan.pending_verification
    plan.verified.append(await verify_stored_file(
        conn, transport, master_key, row,
        on_chunk=progress.chunk if progress is not None else None,
    ))
    plan.pending_verification = None
    if job_id is not None:
        with conn:
            conn.execute("DELETE FROM pending_verifications WHERE job_id = ? AND file_id = ?",
                         (job_id, row["id"]))
        await _verify_pending(conn, transport, settings, master_key, plan, progress, job_id)


async def _heartbeat(conn: sqlite3.Connection, job_id: str, start_id: int, owner: str) -> None:
    """Renew the claim on a timer, so one long transfer or wait cannot outlive the lease."""
    while True:
        await asyncio.sleep(CLAIM_HEARTBEAT_S)
        try:
            touch_claim(conn, job_id, start_id, owner)
        except ClaimLost:
            return


async def _process_range(conn: sqlite3.Connection, transport, job_id: str,
                          range_row: dict[str, Any], **kwargs) -> int:
    """Process one range while a background heartbeat keeps its claim alive."""
    beat = asyncio.create_task(
        _heartbeat(conn, job_id, range_row["start_id"], range_row["claimed_by"]))
    try:
        return await _process_range_body(conn, transport, job_id, range_row, **kwargs)
    finally:
        beat.cancel()
        with suppress(asyncio.CancelledError):
            await beat


async def _process_range_body(conn: sqlite3.Connection, transport, job_id: str,
                          range_row: dict[str, Any], *, source_chat: int,
                          target_channel: int, master_key: bytes,
                          sender_id: int | None,
                          settings: limits_mod.Settings, publisher: ManifestPublisher,
                          progress: ProgressTracker | None = None,
                          plan: RunPlan | None = None,
                          wait: LimitWait | None = None,
                          reconnect: Reconnect | None = None) -> int:
    """Process one range; returns how many messages were skipped as already archived."""
    await _verify_pending(conn, transport, settings, master_key, plan, progress, job_id)
    skipped = 0
    start_id, end_id = range_row["start_id"], range_row["end_id"]
    owner = range_row["claimed_by"]
    touch_claim(conn, job_id, range_row["start_id"], owner)
    if progress is not None:
        progress.range_started(start_id, end_id)
    # Continue after the last completed message: nothing before it is listed,
    # let alone downloaded again.
    # Only ids inside THIS range count: another run's higher id elsewhere in the
    # job proves nothing about this range.
    last_done = conn.execute(
        "SELECT MAX(message_id) AS m FROM processed_messages "
        "WHERE job_id = ? AND message_id BETWEEN ? AND ?", (job_id, start_id, end_id),
    ).fetchone()["m"]
    if last_done is not None:
        start_id = last_done + 1
        if start_id > end_id:
            _require_walked(conn, job_id, range_row)
            return skipped
    kinds = settings.media_kinds
    # media_kinds lets Telegram skip unwanted history server-side; _is_wanted
    # re-checks every message so an unwanted one is never downloaded.
    messages = _quota_messages(conn, transport, settings, source_chat, start_id, end_id, kinds)
    async with aclosing(messages):
        async for message in messages:
            if message.id < start_id or message.id > end_id:
                continue
            touch_claim(conn, job_id, range_row["start_id"], owner)
            if not _is_wanted(message, sender_id, kinds):
                continue

            already = conn.execute(
                "SELECT 1 FROM processed_messages WHERE job_id = ? AND message_id = ?",
                (job_id, message.id),
            ).fetchone()
            if already is not None:
                continue

            # Already in the index (any job): never download it again, and it costs no quota.
            # A message deduped at upload time has no files row of its own; its
            # processed_messages link to the archived file is the evidence.
            if conn.execute("SELECT 1 FROM files WHERE source_chat = ? AND source_msg_id = ?",
                            (source_chat, message.id)).fetchone() is not None or conn.execute(
                    "SELECT 1 FROM processed_messages p JOIN jobs j ON j.id = p.job_id "
                    "JOIN files f ON f.id = p.file_id "
                    "WHERE j.source_chat = ? AND p.message_id = ?",
                    (source_chat, message.id)).fetchone() is not None or _known_identity(conn, message):
                skipped += 1
                if progress is not None:
                    progress.file_skipped()
                continue

            if plan is not None and plan.exhausted:
                raise TrialLimitReached()
            await wait_for_window(conn, settings, wait)

            limits_mod.current_file.set(f"{source_chat}:{message.id}")  # the permit belongs to this file
            if progress is not None:
                progress.step("download", message.id)
                progress.file_info(announced_size(message))
            with _source_scratch() as path:
                staged = _restore_download(conn, job_id, message.id, path, master_key)
                if staged:
                    size = path.stat().st_size
                else:
                    rounds = {"last": -1, "stalls": 0}
                    can_resume = _accepts_offset(getattr(transport, "download_media_to", None))

                    async def fetch() -> int:
                        # A dropped attempt leaves its bytes: continue after the whole parts.
                        have = path.stat().st_size // RESUME_ALIGN * RESUME_ALIGN if can_resume else 0
                        rounds["stalls"] = 0 if have > rounds["last"] else rounds["stalls"] + 1
                        if rounds["last"] >= 0 and rounds["stalls"] >= DOWNLOAD_STALL_ROUNDS:
                            raise DownloadAbandoned(
                                f"{DOWNLOAD_STALL_ROUNDS} download rounds in a row gained no bytes "
                                f"(stopped at {have} bytes)")
                        rounds["last"] = have
                        os.truncate(path, have)
                        async with limits_mod.source_download(conn, settings, announced_size(message), path,
                                                              start=have):
                            return await download_source(transport, message.id, path, have)

                    try:
                        size = await (reconnect.call(transport, fetch) if reconnect is not None else fetch())
                    except DownloadAbandoned as exc:
                        oplog.ops_logger.warning("download of message %s abandoned: %s", message.id, exc)
                        kind, announced = media_kind(message), announced_size(message)
                        oplog.ops_logger.warning(
                            "file quarantined job_id=%s message_id=%s kind=%s size=%s", job_id,
                            message.id, kind, announced)
                        with conn:
                            conn.execute("INSERT OR REPLACE INTO abandoned_downloads VALUES (?, ?, ?, ?, ?, ?)",
                                         (job_id, message.id, str(exc), int(time.time()), kind, announced))
                        exc.message_id = message.id
                        limits_mod.close_overshoot(conn)  # abandoned: the permit is released
                        continue  # quarantined: the run goes on to the files after it
                if progress is not None:
                    progress.file_info(size)

                def checkpoint(file_id: str) -> None:
                    conn.execute("DELETE FROM abandoned_downloads WHERE job_id = ? AND message_id = ?",
                                 (job_id, message.id))
                    conn.execute(
                        "INSERT OR IGNORE INTO processed_messages (job_id, message_id, file_id, processed_at) "
                        "VALUES (?, ?, ?, ?)",
                        (job_id, message.id, file_id, int(time.time())),
                    )
                    identity, announced = source_identity(message), announced_size(message)
                    if identity is not None and announced > 0:
                        conn.execute("INSERT OR IGNORE INTO source_identities (identity, size, file_id) "
                                     "VALUES (?, ?, ?)", (identity, announced, file_id))
                    if staged:
                        discard_waiting_download(conn, job_id)

                if progress is not None:
                    progress.step("archive")
                while True:
                    try:
                        def store_it():
                            return _store_locked(
                                conn, transport, path, master_key, target_channel,
                                source_chat=source_chat, source_msg_id=message.id,
                                settings=settings, facts=message_facts(message), on_stored=checkpoint,
                                on_progress=progress.chunk if progress is not None else None,
                            )

                        # The scratch file is kept: a dropped upload re-sends only what the
                        # server has not accepted (pending_uploads), without a new download.
                        row = await (reconnect.call(transport, store_it) if reconnect is not None
                                     else store_it())
                        break
                    except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                        if wait is None and isinstance(exc, limits_mod.OutsideWindow):
                            raise
                        if not staged:
                            _stage_download(conn, job_id, message.id, path, master_key)
                            staged = True
                        os.truncate(path, 0)
                        if isinstance(exc, limits_mod.QuotaExceeded):
                            raise
                        await wait(exc)
                        _restore_download(conn, job_id, message.id, path, master_key)
            if plan is not None:
                plan.files_done += 1
                if plan.needs_verify:
                    plan.pending_verification = row
                    with conn:
                        conn.execute("INSERT OR IGNORE INTO pending_verifications VALUES (?, ?)",
                                     (job_id, row["id"]))
                    await _verify_pending(conn, transport, settings, master_key, plan, progress, job_id)
            if progress is not None:
                progress.file_done(size)
                progress.step("manifest")
            while True:
                try:
                    if reconnect is not None:
                        await reconnect.call(transport, publisher.publish)
                    else:
                        await publisher.publish()
                    break
                except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                    if wait is None or isinstance(exc, limits_mod.QuotaExceeded):
                        raise
                    await wait(exc)
            limits_mod.close_overshoot(conn)
    _require_walked(conn, job_id, range_row)
    return skipped


async def run_job(conn: sqlite3.Connection, transport, *, job_id: str, source_chat: int,
                   target_channel: int, master_key: bytes, min_id: int, max_id: int,
                   sender_id: int | None = None, worker_id: str | None = None,
                   range_size: int = RANGE_SIZE,
                   settings: limits_mod.Settings | None = None,
                   reconnect: Reconnect | None = None) -> dict[str, Any]:
    """Archive `out=True` documents from `source_chat`'s [min_id, max_id] range.

    Claims and completes one `job_ranges` checkpoint at a time, recording each
    archived message id as it lands. If this raises partway through (process
    killed, transport error, ...), calling `run_job` again with the same
    `job_id` resumes: the in-flight range is reclaimed, already-recorded
    message ids are skipped, and `store.store_file`'s content-hash dedup
    covers anything uploaded but not yet recorded — so no chunk is ever
    re-sent and no file is ever lost.

    Pacing, the daily quota, the run window and flood handling (`limits.py`)
    can stop this before it finishes, without raising: the in-flight range is
    left `claimed` (not completed), so the next `run_job` call for this
    `job_id` reclaims and resumes it. The return value then carries a
    `status` other than `"done"` and a human `reason`.
    """
    _ensure_schema(conn)
    limits_mod.ensure_schema(conn)
    worker_id = worker_id or new_owner_id()
    ensure_ranges(conn, job_id, min_id=min_id, max_id=max_id, range_size=range_size)
    _requeue_stale_claims(conn, job_id, worker_id)
    reconcile_ranges(conn, job_id)
    last_done = last_completed_id(conn, job_id)
    resumed_from = last_done + 1 if last_done is not None else None

    skipped_total = 0
    settings = settings if settings is not None else limits_mod.Settings.load(conn)
    try:
        limits_mod.check_window(conn, settings)
    except limits_mod.OutsideWindow as exc:
        return {"job_id": job_id, "status": "waiting", "reason": str(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}

    try:
        try:
            _set_job_status(conn, job_id, "running")
            # Once per job, bounded, metadata only: protect files indexed before identities
            # existed. It stops quietly while the quota is spent (no `wait`), so it never
            # holds the job; the scan below then reports the quota itself.
            await backfill_identities(conn, transport, settings=settings)
            publisher = ManifestPublisher(conn, transport, target_channel, settings, master_key)
            while True:
                range_row = claim_range(conn, job_id, worker_id)
                if range_row is None:
                    break
                async def process() -> int:
                    return await _process_range(
                        conn, transport, job_id, range_row,
                        source_chat=source_chat, target_channel=target_channel,
                        master_key=master_key, sender_id=sender_id, settings=settings, publisher=publisher,
                        reconnect=reconnect,
                    )

                skipped_total += await (reconnect.call(transport, process) if reconnect is not None
                                        else process())
                if not complete_range(conn, job_id, range_row["start_id"], worker_id):
                    raise ClaimLost(f"range {range_row['start_id']} could not be closed")

            done, total = range_counts(conn, job_id)
            if done != total:
                raise ClaimLost(f"{total - done} range(s) are still open")
            await publisher.publish(final=True)
            missing = quarantined_files(conn, job_id)
            if missing:  # never `done` over a missing file
                _set_job_status(conn, job_id, "partial")
                return {"job_id": job_id, "status": "partial", "reason": quarantine_reason(missing),
                        "quarantined": missing}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
            _set_job_status(conn, job_id, "done")
            return {"job_id": job_id, "status": "done", "reason": None}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
        except limits_mod.OutsideWindow as exc:
            return {"job_id": job_id, "status": "waiting", "reason": str(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
        except limits_mod.QuotaExceeded as exc:
            return {"job_id": job_id, "status": "quota", "reason": str(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
        except ClaimLost as exc:
            _requeue_stale_claims(conn, job_id, worker_id)
            _set_job_status(conn, job_id, "error")
            return {"job_id": job_id, "status": "error", "reason": str(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
        except DownloadAbandoned as exc:
            _requeue_stale_claims(conn, job_id, worker_id)
            _set_job_status(conn, job_id, "error")
            return {"job_id": job_id, "status": "error", "reason": abandoned_reason(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
        except limits_mod.Blocked as exc:
            _set_job_status(conn, job_id, "blocked")
            return {"job_id": job_id, "status": "blocked", "reason": str(exc)}|_resumed(resumed_from)|{"skipped_archived": skipped_total}
    finally:
        # Whatever ended this run, the ranges it still holds go back; a killed process
        # cannot do this, which is what the lease is for.
        with suppress(Exception):
            _requeue_stale_claims(conn, job_id, worker_id)


def _resumed(resumed_from: int | None) -> dict[str, int]:
    return {} if resumed_from is None else {"resumed_from": resumed_from}


def _set_job_status(conn: sqlite3.Connection, job_id: str, status: str) -> None:
    conn.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, job_id))
    conn.commit()
