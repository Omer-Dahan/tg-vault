"""One file a day may finish over the daily download cap; then the run waits for the reset."""
import asyncio
import contextlib

import pytest

from tgvault import limits
from tgvault.api import JobManager
from test_reconnect import (  # noqa: F401
    CHUNK, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, FlakyTransport, conn, documents, scalar,
)

FILE = CHUNK + 10


@pytest.mark.asyncio
async def test_one_file_finishes_over_the_cap_then_the_run_waits(conn, monkeypatch):
    monkeypatch.setattr(limits, "DOWNLOAD_BYTES_PER_DAY", FILE + FILE // 2)  # file 2 does not fit
    transport = FlakyTransport(documents(3))
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=3)
    for _ in range(500):
        await asyncio.sleep(0.01)
        job = manager.snapshot()["job"]
        if job["status"] == "waiting" and job["resume_at"]:
            break
    job = manager.snapshot()["job"]
    assert job["status"] == "waiting" and job["resume_at"]  # (c)
    assert scalar(conn, "SELECT COUNT(*) FROM files") == 2  # (a) the oversized one was archived
    assert transport.completed_downloads == [1, 2]  # (b) the third waits for the reset
    over = job["quota_overshoot"]  # (d)
    assert over["kind"] == "download" and over["over_by"] == FILE - FILE // 2 and not over["open"]
    assert scalar(conn, "SELECT bytes FROM download_daily") == 2 * FILE  # (e) the real bytes
    assert scalar(conn, "SELECT COUNT(*) FROM quota_overshoot") == 1
    manager.stop()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(manager._task, 10)


def test_nothing_left_means_no_overshoot(conn, monkeypatch):
    monkeypatch.setattr(limits, "DOWNLOAD_BYTES_PER_DAY", 100)
    day = limits.archive_clock.get()().date()
    conn.execute("INSERT INTO download_daily VALUES (?, 100)", (day.isoformat(),))
    with pytest.raises(limits.QuotaExceeded):
        limits.require_telegram(conn)
    assert limits.overshoot_today(conn) is None


@pytest.mark.asyncio
async def test_an_upload_larger_than_the_rest_of_the_day_is_sent_once(conn):
    from tgvault import archive, store
    from test_limits import FakeMessage, FakeTransport
    chunk = __import__("os").urandom(store.pinned_chunk_size(conn))
    transport = FakeTransport([FakeMessage(1, data=chunk + b"x"), FakeMessage(2, data=chunk + b"y"),
                               FakeMessage(3, data=b"z" * 50)])
    settings = limits.Settings(bytes_per_day=4097, window_enabled=False, delay_min_s=0, delay_max_s=0)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
                                   target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
                                   min_id=1, max_id=3, settings=settings)
    assert result["status"] == "quota", result
    assert scalar(conn, "SELECT COUNT(*) FROM files") == 1
    assert limits.usage_today(conn)[0] == sum(map(len, transport.sent_payloads))
    assert limits.overshoot_today(conn)["kind"] == "upload"
