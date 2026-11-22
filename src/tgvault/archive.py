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
(sent by one of our own accounts, never a peer's) carry a document worth
archiving; `sender_id` narrows that further when given. Excluded messages are
never downloaded, not just skipped after download.
"""
from __future__ import annotations

import asyncio
import random
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from . import accounts as accounts_mod
from . import limits as limits_mod
from . import store as store_mod
from .message_range import validate_scan_range

RANGE_SIZE = 200

ARCHIVE_SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_messages (
    job_id          TEXT NOT NULL,
    message_id      INTEGER NOT NULL,
    file_id         TEXT,
    processed_at    INTEGER NOT NULL,
    PRIMARY KEY (job_id, message_id)
);
"""


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(ARCHIVE_SCHEMA)
    conn.commit()


def create_job(conn: sqlite3.Connection, *, source_chat: int, target_channel: int) -> str:
    """Start a new job row and return its id."""
    job_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO jobs (id, source_chat, target_channel, status, created_at) "
        "VALUES (?, ?, ?, 'running', ?)",
        (job_id, source_chat, target_channel, int(time.time())),
    )
    conn.commit()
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


def _requeue_stale_claims(conn: sqlite3.Connection, job_id: str) -> None:
    """Put any range still 'claimed' back to 'pending'.

    A range only reaches 'done' via `complete_range`, called after it fully
    finishes. If a previous run died mid-range, that range is left 'claimed'
    forever otherwise; resuming must reclaim it so its unfinished messages get
    another pass.
    """
    conn.execute(
        "UPDATE job_ranges SET status = 'pending', claimed_by = NULL, updated_at = ? "
        "WHERE job_id = ? AND status = 'claimed'",
        (int(time.time()), job_id),
    )
    conn.commit()


def claim_range(conn: sqlite3.Connection, job_id: str, worker_id: str) -> dict[str, Any] | None:
    """Atomically claim the earliest pending range of `job_id`.

    Returns the claimed row as a dict, or None once nothing is left to claim.
    The UPDATE's WHERE re-checks status = 'pending', so if another claimer
    already took this row between the SELECT and the UPDATE, `rowcount` is 0
    and this call returns None instead of handing out the same range twice.
    """
    row = conn.execute(
        "SELECT * FROM job_ranges WHERE job_id = ? AND status = 'pending' "
        "ORDER BY start_id LIMIT 1",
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


def complete_range(conn: sqlite3.Connection, job_id: str, start_id: int) -> None:
    conn.execute(
        "UPDATE job_ranges SET status = 'done', updated_at = ? WHERE job_id = ? AND start_id = ?",
        (int(time.time()), job_id, start_id),
    )
    conn.commit()


def _is_wanted(message: Any, sender_id: int | None) -> bool:
    """Source selection: `out=True` only, optionally narrowed by `sender_id`."""
    if not getattr(message, "out", False):
        return False
    if sender_id is not None and getattr(message, "sender_id", None) != sender_id:
        return False
    return getattr(message, "document", None) is not None


async def _store_with_flood_handling(conn: sqlite3.Connection, transport, path: Path,
                                      master_key: bytes, target_channel: int, *, name: str,
                                      source_chat: int, source_msg_id: int,
                                      settings: limits_mod.Settings | None) -> dict[str, Any]:
    """Wraps `store.store_file`, converting a transport `FloodWait`/`PeerFloodError`
    into either a slept-and-retried send or a `limits.Blocked` that stops the job."""
    flood_wait_max_s = settings.flood_wait_max_s if settings is not None else limits_mod.Settings().flood_wait_max_s
    try:
        return await store_mod.store_file(
            conn, transport, path, master_key, target_channel,
            name=name, source_chat=source_chat, source_msg_id=source_msg_id,
        )
    except accounts_mod.FloodWait as exc:
        if exc.seconds > flood_wait_max_s:
            raise limits_mod.Blocked(
                f"flood wait of {exc.seconds}s exceeds the configured limit; "
                "pause this account and retry manually later"
            ) from exc
        jitter = random.uniform(5.0, 10.0)
        await asyncio.sleep(exc.seconds + jitter)
        return await store_mod.store_file(
            conn, transport, path, master_key, target_channel,
            name=name, source_chat=source_chat, source_msg_id=source_msg_id,
        )
    except accounts_mod.PeerFloodError as exc:
        raise limits_mod.Blocked(
            "peer flood detected; stop sending to this chat and verify the account manually"
        ) from exc


async def _process_range(conn: sqlite3.Connection, transport, job_id: str,
                          range_row: dict[str, Any], *, source_chat: int,
                          target_channel: int, master_key: bytes,
                          sender_id: int | None,
                          settings: limits_mod.Settings | None = None) -> None:
    start_id, end_id = range_row["start_id"], range_row["end_id"]
    async for message in transport.iter_messages(source_chat, min_id=start_id, max_id=end_id):
        if message.id < start_id or message.id > end_id:
            continue
        if not _is_wanted(message, sender_id):
            continue

        already = conn.execute(
            "SELECT 1 FROM processed_messages WHERE job_id = ? AND message_id = ?",
            (job_id, message.id),
        ).fetchone()
        if already is not None:
            continue

        if settings is not None:
            limits_mod.check_window(conn, settings)
            limits_mod.check_quota(conn, settings)
            await asyncio.sleep(random.uniform(settings.delay_min_s, settings.delay_max_s))

        data = await transport.download_media(message.id)
        filename = (message.file.name if getattr(message, "file", None) else None) or f"{message.id}.bin"
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / filename
            path.write_bytes(data)
            row = await _store_with_flood_handling(
                conn, transport, path, master_key, target_channel,
                name=filename, source_chat=source_chat, source_msg_id=message.id,
                settings=settings,
            )

        conn.execute(
            "INSERT OR IGNORE INTO processed_messages (job_id, message_id, file_id, processed_at) "
            "VALUES (?, ?, ?, ?)",
            (job_id, message.id, row["id"], int(time.time())),
        )
        conn.commit()

        if settings is not None:
            limits_mod.charge(conn, nbytes=len(data), messages=1)


async def run_job(conn: sqlite3.Connection, transport, *, job_id: str, source_chat: int,
                   target_channel: int, master_key: bytes, min_id: int, max_id: int,
                   sender_id: int | None = None, worker_id: str = "worker",
                   range_size: int = RANGE_SIZE,
                   settings: limits_mod.Settings | None = None) -> dict[str, Any]:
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
    ensure_ranges(conn, job_id, min_id=min_id, max_id=max_id, range_size=range_size)
    _requeue_stale_claims(conn, job_id)

    if settings is not None:
        try:
            limits_mod.check_window(conn, settings)
            limits_mod.check_quota(conn, settings)
        except limits_mod.OutsideWindow as exc:
            return {"job_id": job_id, "status": "waiting", "reason": str(exc)}
        except limits_mod.QuotaExceeded as exc:
            return {"job_id": job_id, "status": "quota", "reason": str(exc)}

    while True:
        range_row = claim_range(conn, job_id, worker_id)
        if range_row is None:
            break
        try:
            await _process_range(
                conn, transport, job_id, range_row,
                source_chat=source_chat, target_channel=target_channel,
                master_key=master_key, sender_id=sender_id, settings=settings,
            )
        except limits_mod.OutsideWindow as exc:
            return {"job_id": job_id, "status": "waiting", "reason": str(exc)}
        except limits_mod.QuotaExceeded as exc:
            return {"job_id": job_id, "status": "quota", "reason": str(exc)}
        except limits_mod.Blocked as exc:
            return {"job_id": job_id, "status": "blocked", "reason": str(exc)}
        complete_range(conn, job_id, range_row["start_id"])

    conn.execute("UPDATE jobs SET status = 'done' WHERE id = ?", (job_id,))
    conn.commit()
    return {"job_id": job_id, "status": "done", "reason": None}
