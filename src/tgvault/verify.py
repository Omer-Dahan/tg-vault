"""
verify.py - read a freshly archived file back from the storage channel.

The first files of every run are re-downloaded chunk by chunk from the channel
they were uploaded to, decrypted, and hashed again, so a broken upload is found
while the run can still stop, not months later at restore time.
"""
from __future__ import annotations

import hashlib
import sqlite3
from typing import Any, Callable

from . import limits as limits_mod
from . import restore as restore_mod
from .login import SessionBusy, SessionExpired


class FileVerifyError(Exception):
    """A stored file could not be read back from the storage channel, or hashed wrong."""

    def __init__(self, filename: str, cause: Exception | str) -> None:
        self.filename = filename
        super().__init__(f"verification failed for {filename!r}: {cause}")


async def verify_stored_file(conn: sqlite3.Connection, transport: Any, master_key: bytes,
                              row: dict[str, Any], *,
                              on_chunk: Callable[[int, int, int], None] | None = None) -> dict[str, Any]:
    """Re-download every chunk of `row` from the storage channel and compare sha256.

    A transport that knows the difference reads through `download_storage_media`
    (the channel the chunks went to); others fall back to `download_media`.
    Raises `FileVerifyError` on a failed read or a hash mismatch.
    """
    download = getattr(transport, "download_storage_media", None)
    chunks = conn.execute(
        "SELECT message_id, chunk_hash FROM chunks WHERE file_id = ? ORDER BY idx", (row["id"],),
    ).fetchall()
    hasher = hashlib.sha256()
    verified_bytes = 0
    for number, chunk in enumerate(chunks, start=1):
        try:
            plaintext = await restore_mod._download_chunk_plaintext(
                transport, master_key,
                {"message_id": chunk["message_id"], "hash": chunk["chunk_hash"]},
                download=download,
            )
        except (SessionBusy, SessionExpired, limits_mod.Blocked, limits_mod.QuotaExceeded, TimeoutError):
            raise
        except Exception as exc:
            from .archive import is_transient  # late: archive imports this module
            if is_transient(exc) or isinstance(exc, ConnectionError):
                raise  # a dropped connection is retried by the reconnect policy, not a bad file
            raise FileVerifyError(row["name"], exc) from exc
        hasher.update(plaintext)
        verified_bytes += len(plaintext)
        if on_chunk is not None:
            on_chunk(number, len(chunks), verified_bytes)
    if hasher.hexdigest() != row["sha256"]:
        raise FileVerifyError(row["name"], "sha256 does not match the stored hash")
    return {"name": row["name"], "size": row["size"], "chunks": len(chunks), "sha256_match": True}
