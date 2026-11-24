import hashlib

import pytest

from tgvault import archive, limits, parallel_download
from tgvault.parallel_download import download_ranges
from test_interruptions import (  # noqa: F401  (db_path is a fixture)
    MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, ServerTransport, db_path, open_db, sources,
)

PART = 1024


async def test_short_writes_are_completed_and_charged_as_written(tmp_path, monkeypatch):
    data = bytes(range(256)) * 100
    real = parallel_download.os.pwrite

    def short(fd, buf, offset):
        return real(fd, bytes(buf)[:300], offset)

    monkeypatch.setattr(parallel_download.os, "pwrite", short)

    async def fetch(offset, parts):
        for i in range(parts):
            yield data[offset + i * PART: offset + (i + 1) * PART]

    counter = [0]
    token = limits.source_written.set(counter)
    try:
        out = tmp_path / "f.bin"
        await download_ranges(fetch, len(data), out, part_size=PART, parts_per_segment=4, workers=2)
    finally:
        limits.source_written.reset(token)
    assert hashlib.sha256(out.read_bytes()).digest() == hashlib.sha256(data).digest()
    assert counter[0] == len(data)


async def test_stalled_write_is_abandoned(tmp_path, monkeypatch):
    monkeypatch.setattr(parallel_download.os, "pwrite", lambda fd, buf, off: 0)

    async def fetch(offset, parts):
        yield b"x" * PART

    with pytest.raises(OSError):
        await download_ranges(fetch, PART, tmp_path / "f", part_size=PART)


def _job(conn):
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    return job


async def test_lost_claim_cannot_finish_job(db_path, monkeypatch):
    conn = open_db(db_path)
    job = _job(conn)
    monkeypatch.setattr(archive, "complete_range", lambda *a, **k: False)
    result = await archive.run_job(
        conn, ServerTransport(sources(4)), job_id=job, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=4, range_size=2,
    )
    assert result["status"] != "done"
    status = conn.execute("SELECT status FROM jobs WHERE id = ?", (job,)).fetchone()["status"]
    assert status != "done"
    assert archive.range_counts(conn, job)[0] == 0


def test_completed_range_is_counted_once(db_path):
    conn = open_db(db_path)
    job = _job(conn)
    row = archive.claim_range(conn, job, "A")
    assert archive.mark_walked(conn, job, row["start_id"], "A")
    assert archive.complete_range(conn, job, row["start_id"], "A")
    assert not archive.complete_range(conn, job, row["start_id"], "A")
    assert archive.range_counts(conn, job) == (1, 2)
