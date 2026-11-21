"""
chunker.py — fixed-size, whole-file content addressing for the chunk store.

64 MiB plaintext chunks (pinned by store.pinned_chunk_size() on first use and
never changed afterwards — the dedup index is keyed by each chunk's sha256, so
a different boundary forks the dedup space for every file chunked under it).
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Iterator

CHUNK_SIZE = 64 * 1024 * 1024


def iter_chunks(path: str | Path, chunk_size: int = CHUNK_SIZE) -> Iterator[bytes]:
    """Yield `path`'s content in `chunk_size` pieces (the last one may be shorter)."""
    with open(path, "rb") as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                return
            yield data


def file_sha256(path: str | Path, chunk_size: int = CHUNK_SIZE) -> str:
    """sha256 of the whole file, streamed rather than loaded into memory at once."""
    h = hashlib.sha256()
    for piece in iter_chunks(path, chunk_size):
        h.update(piece)
    return h.hexdigest()
