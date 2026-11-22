"""
streaming.py - read an archived file back as a byte range, straight to the caller.

A request for bytes [start, end] is mapped to the chunks it touches and, inside
each chunk, to the encrypted frames it touches. Only those frames are fetched
from the storage channel, decrypted one small group at a time and handed to the
caller, so memory stays at a few frames no matter how large the file is and no
plaintext is ever written to disk. Every frame is authenticated by AES-GCM, so
a wrong key or a damaged chunk fails the read instead of returning bad bytes.

A transport that offers `download_storage_range(message_id, offset, length)`
fetches just those bytes. One that does not falls back to downloading the one
chunk in hand (bounded by the chunk size) and slicing it.
"""
from __future__ import annotations

import sqlite3
from typing import Any, AsyncIterator

from . import crypto
from .store import pinned_chunk_size

FRAMES_PER_READ = 8
STORED_FRAME = crypto.FRAME_SIZE + crypto.TAG_LEN


class UnknownFile(LookupError):
    """No archived file has this id."""


class RangeNotSatisfiable(ValueError):
    """The requested range lies outside the file."""


def load_file(conn: sqlite3.Connection, file_id: str) -> tuple[sqlite3.Row, list[sqlite3.Row]]:
    row = conn.execute("SELECT * FROM files WHERE id = ?", (file_id,)).fetchone()
    if row is None:
        raise UnknownFile(file_id)
    chunks = conn.execute(
        "SELECT idx, message_id, chunk_hash, size, channel_id FROM chunks WHERE file_id = ? ORDER BY idx",
        (file_id,),
    ).fetchall()
    return row, chunks


PLAY_WINDOW = 4 * 1024 * 1024  # one answer to a player never spans more than this


def parse_range(header: str | None, size: int, window: int | None = None) -> tuple[int, int] | None:
    """Inclusive (start, end) for a single `bytes=` range, or None for the whole file.

    With `window`, no answer covers more than that many bytes: an open-ended or missing
    range becomes a window from its start, so a player asks again as it plays.

    Raises RangeNotSatisfiable when the range cannot be served. Several ranges
    in one header are not supported and are answered with the whole file, which
    HTTP allows.
    """
    if not header or not header.startswith("bytes=") or "," in header:
        if window is not None and size > 0:
            return 0, min(window, size) - 1
        return None
    first, _, last = header[len("bytes="):].strip().partition("-")
    try:
        if first == "":
            suffix = int(last)
            if suffix <= 0:
                raise RangeNotSatisfiable(header)
            start, end = max(0, size - suffix), size - 1
        else:
            start = int(first)
            end = min(int(last), size - 1) if last != "" else size - 1
    except ValueError:
        if window is not None and size > 0:
            return 0, min(window, size) - 1
        return None
    if size == 0 or start >= size or end < start:
        raise RangeNotSatisfiable(header)
    if window is not None:
        end = min(end, start + window - 1)
    return start, end


async def _read_stored(transport: Any, chunk: sqlite3.Row):
    """Return `read(offset, length)` over the stored (encrypted) bytes of one chunk."""
    set_channel = getattr(transport, "set_storage_channel", None)
    if set_channel is not None:
        set_channel(chunk["channel_id"])
    ranged = getattr(transport, "download_storage_range", None)
    if ranged is not None:
        async def read(offset: int, length: int) -> bytes:
            return await ranged(chunk["message_id"], offset, length)
        return read
    whole = getattr(transport, "download_storage_media", None) or transport.download_media
    stored = await whole(chunk["message_id"])

    async def read_slice(offset: int, length: int) -> bytes:
        return stored[offset: offset + length]
    return read_slice


async def stream_range(conn: sqlite3.Connection, transport: Any, master_key: bytes, file_id: str,
                       start: int, end: int) -> AsyncIterator[bytes]:
    """Yield the plaintext bytes [start, end] (inclusive) of an archived file."""
    row, chunks = load_file(conn, file_id)
    if start < 0 or end < start or end >= row["size"]:
        raise RangeNotSatisfiable(f"{start}-{end}/{row['size']}")
    chunk_size = pinned_chunk_size(conn)
    for chunk in chunks:
        chunk_start = chunk["idx"] * chunk_size
        chunk_end = chunk_start + chunk["size"] - 1
        if chunk_end < start or chunk_start > end:
            continue
        lo, hi = max(start, chunk_start) - chunk_start, min(end, chunk_end) - chunk_start
        content_hash = bytes.fromhex(chunk["chunk_hash"])
        aead = crypto.chunk_aead(master_key, content_hash)
        read = await _read_stored(transport, chunk)
        first, last = lo // crypto.FRAME_SIZE, hi // crypto.FRAME_SIZE
        for group in range(first, last + 1, FRAMES_PER_READ):
            frames = range(group, min(group + FRAMES_PER_READ, last + 1))
            plain_lens = [min(crypto.FRAME_SIZE, chunk["size"] - f * crypto.FRAME_SIZE) for f in frames]
            offset = crypto.HEADER_LEN + group * STORED_FRAME
            blob = await read(offset, sum(n + crypto.TAG_LEN for n in plain_lens))
            at = 0
            for f, plain_len in zip(frames, plain_lens):
                frame_ct = blob[at: at + plain_len + crypto.TAG_LEN]
                if len(frame_ct) != plain_len + crypto.TAG_LEN:
                    raise ValueError(f"stored chunk {chunk['idx']} is shorter than recorded")
                at += plain_len + crypto.TAG_LEN
                plain = crypto.decrypt_frame(aead, content_hash, f, frame_ct)
                base = f * crypto.FRAME_SIZE
                yield plain[max(lo - base, 0): hi - base + 1]
