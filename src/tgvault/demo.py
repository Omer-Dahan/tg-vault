"""
demo.py — 3-file demo run and verification gate.

Before a new source chat's full archive job, `run_demo` archives at most
3 out=True documents from that chat and immediately verifies each one by
re-downloading its chunks and recomputing sha256 against the stored hash —
the same check `restore.verify` does for a manifest, but against the fresh
upload instead of a sample. Passing the demo flips a `meta` flag scoped to
that source_chat; `start_full_run` refuses to run a full job for a chat
whose demo hasn't passed yet.
"""
from __future__ import annotations

import asyncio
import hashlib
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

from .login import SessionBusy, SessionExpired
from . import archive as archive_mod
from . import limits as limits_mod
from . import restore as restore_mod
from . import store as store_mod
from .manifest import ManifestPublisher
from .progress import ProgressTracker

DEMO_FILE_LIMIT = 3
# The demo only needs a few small files, so it never reads a whole range: it stops
# scanning once it has a pool of candidates, or has looked at enough messages.
DEMO_POOL_SIZE = 30
DEMO_SCAN_LIMIT = 300


class DemoNotPassedError(Exception):
    """Raised when a full run is attempted before its chat's demo run passed."""


class DemoVerifyError(Exception):
    """Raised when re-downloading a demo file's chunks through the storage
    channel fails outright, as opposed to succeeding but hashing wrong."""

    def __init__(self, filename: str, cause: Exception) -> None:
        self.filename = filename
        super().__init__(f"demo verification failed for {filename!r}: {cause}")


def _demo_meta_key(source_chat: int) -> str:
    return f"demo_passed:{source_chat}"


def is_demo_passed(conn, source_chat: int) -> bool:
    return store_mod.meta_get(conn, _demo_meta_key(source_chat)) == "1"


def _mark_demo_passed(conn, source_chat: int) -> None:
    store_mod.meta_set(conn, _demo_meta_key(source_chat), "1")


async def run_demo(conn, transport, *, source_chat: int, target_channel: int,
                    master_key: bytes, min_id: int, max_id: int,
                    sender_id: int | None = None,
                    verify_transport_factory: Callable[[], Any] | None = None,
                    on_step: Callable[[str, int | None], None] | None = None,
                    progress: ProgressTracker | None = None) -> dict[str, Any]:
    """Archive up to `DEMO_FILE_LIMIT` out=True documents from [min_id, max_id],
    verify each one's sha256 by re-downloading its own chunks, and report
    per-file results (name, size, sha256 match, chunk count, elapsed time).

    Verification reads chunks from the storage channel over the same
    connection. The optional factory supports transports whose download
    methods are bound to a single chat.

    Marks the demo passed for `source_chat` only if exactly `DEMO_FILE_LIMIT`
    files were archived and every one verified; a short or failed demo never
    sets the flag, so a later `start_full_run` for the same chat still refuses.
    """
    settings = limits_mod.Settings.load(conn)
    limits_mod.check_window(conn, settings)
    archive_mod._ensure_schema(conn)
    job_id = archive_mod.create_job(conn, source_chat=source_chat, target_channel=target_channel)
    try:
        return await _run_files(
            conn, transport, job_id=job_id, source_chat=source_chat, target_channel=target_channel,
            master_key=master_key, min_id=min_id, max_id=max_id, sender_id=sender_id,
            verify_transport_factory=verify_transport_factory, settings=settings, on_step=on_step,
            progress=progress,
        )
    except (asyncio.CancelledError, TimeoutError):
        archive_mod._set_job_status(conn, job_id, "interrupted")
        raise
    except Exception:
        archive_mod._set_job_status(conn, job_id, "error")
        raise


async def _run_files(conn, transport, *, job_id: str, source_chat: int, target_channel: int,
                     master_key: bytes, min_id: int, max_id: int, sender_id: int | None,
                     verify_transport_factory: Callable[[], Any] | None,
                     settings: limits_mod.Settings,
                     on_step: Callable[[str, int | None], None] | None,
                     progress: ProgressTracker | None = None) -> dict[str, Any]:
    def step(name: str, message_id: int | None = None) -> None:
        if on_step is not None:
            on_step(name, message_id)
        if progress is not None:
            progress.step(name, message_id)

    download_storage = getattr(transport, "download_storage_media", None)
    verify_transport = transport
    if download_storage is None and verify_transport_factory is not None:
        verify_transport = verify_transport_factory()

    publisher = ManifestPublisher(conn, transport, target_channel, settings)
    results: list[dict[str, Any]] = []
    step("scan")
    candidates: list[Any] = []
    examined = 0
    messages = transport.iter_messages(source_chat, min_id=min_id, max_id=max_id)
    try:
        async for message in messages:
            examined += 1
            if archive_mod._is_wanted(message, sender_id):
                candidates.append(message)
            if len(candidates) >= DEMO_POOL_SIZE or (
                examined >= DEMO_SCAN_LIMIT and len(candidates) >= DEMO_FILE_LIMIT
            ):
                break
    finally:
        aclose = getattr(messages, "aclose", None)
        if aclose is not None:
            await aclose()
    # Small files first keep the demo quick; unknown sizes go last, ties keep message order.
    candidates.sort(key=lambda m: (archive_mod.announced_size(m) == 0, archive_mod.announced_size(m)))
    candidates = candidates[:DEMO_FILE_LIMIT + 2]
    if progress is not None:
        progress.picked([
            {"message_id": m.id, "name": getattr(m, "filename", None) or f"{m.id}.bin",
             "size": archive_mod.announced_size(m)}
            for m in candidates[:DEMO_FILE_LIMIT]
        ])
    for message in candidates:
        started = time.monotonic()
        filename = getattr(message, "filename", None) or f"{message.id}.bin"
        step("download", message.id)
        if progress is not None:
            progress.file_info(filename, archive_mod.announced_size(message))
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / filename
            size = await archive_mod.download_source(transport, message.id, path)
            if progress is not None:
                progress.file_info(filename, size)
            step("archive", message.id)
            row = await archive_mod._store_locked(
                conn, transport, path, master_key, target_channel,
                name=filename, source_chat=source_chat, source_msg_id=message.id, settings=settings,
                on_progress=progress.chunk if progress is not None else None,
            )

        conn.execute(
            "INSERT OR IGNORE INTO processed_messages (job_id, message_id, file_id, processed_at) "
            "VALUES (?, ?, ?, ?)",
            (job_id, message.id, row["id"], int(time.time())),
        )
        conn.commit()

        chunks = conn.execute(
            "SELECT idx, message_id, chunk_hash FROM chunks WHERE file_id = ? ORDER BY idx",
            (row["id"],),
        ).fetchall()

        hasher = hashlib.sha256()
        step("verify", message.id)
        verified_bytes = 0
        for chunk_no, chunk in enumerate(chunks, start=1):
            try:
                plaintext = await restore_mod._download_chunk_plaintext(
                    verify_transport, master_key,
                    {"message_id": chunk["message_id"], "hash": chunk["chunk_hash"]},
                    download=download_storage,
                )
            except (SessionBusy, SessionExpired, limits_mod.Blocked, TimeoutError):
                raise
            except Exception as exc:
                raise DemoVerifyError(row["name"], exc) from exc
            hasher.update(plaintext)
            verified_bytes += len(plaintext)
            if progress is not None:
                progress.chunk(chunk_no, len(chunks), verified_bytes)
        sha_match = hasher.hexdigest() == row["sha256"]

        results.append({
            "name": row["name"],
            "size": row["size"],
            "sha256_match": sha_match,
            "chunks": len(chunks),
            "elapsed_seconds": time.monotonic() - started,
        })
        if progress is not None:
            progress.file_done(row["size"])
        if len(results) == DEMO_FILE_LIMIT:
            break

    step("manifest")
    await publisher.publish(final=True)
    conn.execute("UPDATE jobs SET status = 'done' WHERE id = ?", (job_id,))
    conn.commit()

    passed = len(results) == DEMO_FILE_LIMIT and all(r["sha256_match"] for r in results)
    if passed:
        _mark_demo_passed(conn, source_chat)

    return {"job_id": job_id, "files": results, "passed": passed}


async def start_full_run(conn, transport, *, source_chat: int, target_channel: int,
                          master_key: bytes, min_id: int, max_id: int,
                          sender_id: int | None = None, worker_id: str = "worker") -> str:
    """Run a full archive job for `source_chat`.

    Refuses with `DemoNotPassedError` until `run_demo` has passed for this
    exact `source_chat` — the full run is the default-locked path; the demo
    is what unlocks it.
    """
    if not is_demo_passed(conn, source_chat):
        raise DemoNotPassedError(
            f"demo has not passed for source_chat={source_chat}; run the 3-file demo first"
        )
    job_id = archive_mod.create_job(conn, source_chat=source_chat, target_channel=target_channel)
    return await archive_mod.run_job(
        conn, transport, job_id=job_id, source_chat=source_chat, target_channel=target_channel,
        master_key=master_key, min_id=min_id, max_id=max_id, sender_id=sender_id, worker_id=worker_id,
    )
