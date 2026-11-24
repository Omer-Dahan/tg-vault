"""A stall interrupts the run instead of ending it; an error can be resumed; staged work survives."""
import asyncio

import pytest

from tgvault import api, archive, verify
from tgvault.api import JobManager
from test_reconnect import (  # noqa: F401
    CHUNK, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, FlakyTransport, conn, documents, scalar,
)


class Hanging(FlakyTransport):
    """The first upload stages the download (as a quota wait would) and then hangs."""

    def __init__(self, messages, conn, tmp_path):
        super().__init__(messages)
        self.conn, self.tmp_path, self.hung = conn, tmp_path, False

    async def send_file(self, data, filename, caption, **kwargs):
        if not self.hung:
            self.hung = True
            job_id = self.conn.execute("SELECT id FROM jobs").fetchone()[0]
            path = self.tmp_path / "src.bin"
            path.write_bytes(self.messages[1].data)
            archive._stage_download(self.conn, job_id, 1, path, MASTER_KEY)
            await asyncio.sleep(30)
        return await super().send_file(data, filename, caption, **kwargs)


def make(conn, transport):
    return JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)


async def until(manager, *statuses):
    async with asyncio.timeout(10):
        while manager.snapshot()["job"]["status"] not in statuses:
            await asyncio.sleep(0.01)
    return manager.snapshot()["job"]


async def stalled(conn, tmp_path, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.2)
    transport = Hanging(documents(1), conn, tmp_path)
    manager = make(conn, transport)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=1)
    job = await until(manager, "interrupted", "error", "done")
    await asyncio.wait_for(manager._task, 10)
    return manager, transport, job


@pytest.mark.asyncio
async def test_a_stall_interrupts_and_keeps_the_staged_download(conn, tmp_path, monkeypatch):
    manager, transport, job = await stalled(conn, tmp_path, monkeypatch)
    assert job["status"] == "interrupted" and job["error"]  # (a) with a reason
    assert scalar(conn, "SELECT COUNT(*) FROM waiting_download_chunks") > 0


@pytest.mark.asyncio
async def test_resume_continues_without_downloading_again(conn, tmp_path, monkeypatch):
    manager, transport, _ = await stalled(conn, tmp_path, monkeypatch)
    assert transport.download_attempts == [1]
    manager.resume()
    await asyncio.wait_for(manager._task, 10)
    assert manager.snapshot()["job"]["status"] == "done"
    assert transport.download_attempts == [1]  # (b)
    assert scalar(conn, "SELECT COUNT(*) FROM files") == 1


@pytest.mark.asyncio
async def test_an_error_job_can_be_resumed(conn, tmp_path, monkeypatch):
    manager, transport, _ = await stalled(conn, tmp_path, monkeypatch)
    manager._job.status = "error"
    archive._set_job_status(conn, manager._job.id, "error")
    manager.resume()  # (c)
    await asyncio.wait_for(manager._task, 10)
    assert manager.snapshot()["job"]["status"] == "done"
    assert transport.download_attempts == [1]


@pytest.mark.asyncio
async def test_a_verification_failure_still_stops_the_job_in_hebrew(conn, monkeypatch):
    async def bad(*args, **kwargs):
        raise verify.FileVerifyError("f1.bin", "sha256 mismatch")

    monkeypatch.setattr(archive, "verify_stored_file", bad)
    transport = FlakyTransport(documents(2))
    manager = make(conn, transport)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=2)
    await asyncio.wait_for(manager._task, 10)
    job = manager.snapshot()["job"]
    assert job["status"] == "error"  # (d)
    assert "אימות הקובץ" in job["error"] and "f1.bin" in job["error"] and "הגיבוי נעצר" in job["error"]
    assert scalar(conn, "SELECT COUNT(*) FROM files") >= 1  # what was archived stays
