"""
parallel_download.py - fetch one file as several ranges at once.

A single sequential request stream leaves most of the connection idle, so the
file is cut into aligned segments and a small pool of workers pulls them
concurrently, writing each part to its offset the moment it arrives. Memory is
bounded by `workers * part_size`: nothing is buffered beyond the part in hand.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import AsyncIterator, Awaitable, Callable

from . import limits

PART_SIZE = 512 * 1024
PARTS_PER_SEGMENT = 8
WORKERS = 4
# A file that fits in one segment cannot overlap anything, so the plain streaming
# client is used; only files spanning several segments go through the worker pool.
PARALLEL_THRESHOLD = PART_SIZE * PARTS_PER_SEGMENT

log = logging.getLogger("tgvault.ops")


def choose_strategy(size: object, has_document: bool) -> str:
    """Return "parallel" for large documents, "plain" for everything else."""
    if has_document and isinstance(size, int) and size > PARALLEL_THRESHOLD:
        return "parallel"
    return "plain"


def _write_all(fd: int, chunk: bytes, position: int) -> int:
    """pwrite the whole chunk, continuing after short writes; return bytes written.

    A write that makes no progress abandons the attempt: a hole must never be
    left behind for a later step to encrypt.
    """
    view = memoryview(chunk)
    done = 0
    while done < len(view):
        n = os.pwrite(fd, view[done:], position + done)
        if n <= 0:
            raise OSError(f"write made no progress at offset {position + done}")
        done += n
    return done


SEGMENT_ATTEMPTS = 3


class ShortDownload(ConnectionError):
    """A segment kept ending early; a new connection and a retry can cure it."""


# (offset, parts) -> the consecutive parts starting at offset, one bytes object each
FetchSegment = Callable[[int, int], AsyncIterator[bytes]]


async def download_ranges(fetch: FetchSegment, size: int, path: Path, *,
                          part_size: int = PART_SIZE, parts_per_segment: int = PARTS_PER_SEGMENT,
                          workers: int = WORKERS, label: str = "", start: int = 0,
                          charged: dict[int, int] | None = None) -> float:
    """Write `size` bytes to `path` using concurrent segment fetches; return bytes/second.

    `start` (a part boundary) continues a cut download: the bytes before it are already in
    `path` and are neither fetched nor rewritten. When this raises, the file is cut back to the
    contiguous prefix that is whole, so the next call can resume from its size.

    `charged` maps a part index to the absolute end of the bytes already counted against the
    quota; pass the same dict to every attempt at one file so a part cut off and fetched again
    is not charged twice.
    """
    charged = {} if charged is None else charged
    segment_size = part_size * parts_per_segment
    start = start // part_size * part_size
    offsets = ([start] if start < size else []) + [o for o in range(0, size, segment_size) if o > start]
    ends = {o: min((o // segment_size + 1) * segment_size, size) for o in offsets}
    finished: set[int] = set()
    queue: asyncio.Queue[int] = asyncio.Queue()
    for offset in offsets:
        queue.put_nowait(offset)
    received = 0
    started = time.monotonic()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | (0 if start else os.O_TRUNC), 0o600)

    async def worker() -> None:
        nonlocal received
        while True:
            try:
                offset = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            end = ends[offset]
            position = offset
            for _attempt in range(SEGMENT_ATTEMPTS):
                # Ask again only for the parts still missing, from a part boundary.
                start = offset + (position - offset) // part_size * part_size
                position = start
                parts = -(-(end - start) // part_size)
                async for chunk in fetch(start, parts):
                    chunk = chunk[: end - position]
                    if not chunk:
                        break
                    written = _write_all(fd, chunk, position)
                    position += written
                    index = (position - written) // part_size
                    seen = charged.get(index, 0)  # a part fetched again is not new traffic
                    fresh = max(0, position - max(position - written, seen))
                    charged[index] = max(seen, position)
                    received += fresh
                    limits.note_written(fresh)
                if position >= end:
                    break
                log.warning("download %s segment at %d ended at %d, expected %d; retrying the rest",
                            label, offset, position, end)
            if position != end:
                raise ShortDownload(f"short download: segment at {offset} ended at {position}, expected {end}")
            finished.add(offset)

    try:
        tasks = [asyncio.create_task(worker()) for _ in range(max(1, min(workers, len(offsets))))]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            whole = start
            for offset in offsets:
                if offset not in finished:
                    break
                whole = ends[offset]
            os.ftruncate(fd, whole)  # no hole survives: the file is exactly its whole prefix
            raise
    finally:
        os.close(fd)
    elapsed = max(time.monotonic() - started, 1e-6)
    rate = received / elapsed
    log.info("download %s strategy=parallel bytes=%d seconds=%.2f bytes_per_second=%d workers=%d",
             label, received, elapsed, rate, workers)
    return rate
