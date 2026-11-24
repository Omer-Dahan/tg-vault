"""A run never reports `done` while a file it was meant to take is missing or unverified."""
import os
from datetime import date
from pathlib import Path

import pytest

from tgvault import archive, limits, telethon_io, verify
from tgvault.parallel_download import download_ranges
from test_download_resume import ALIGN, ResumingTransport, one_file, small_parts  # noqa: F401
from test_reconnect import (  # noqa: F401
    FlakyTransport, Doc, conn, run_to_the_end, scalar,
)
from test_telethon_mapping import FakeClient, FakeFile, FakeMessage, SOURCE_CHAT

PART = 1024


@pytest.mark.asyncio
async def test_a_file_abandoned_after_three_stalls_leaves_the_job_open(conn):
    transport = ResumingTransport(one_file())
    transport.cut_at[1] = [0] * 5  # every round ends with nothing on disk
    manager = await run_to_the_end(conn, transport, count=1)

    job = manager.snapshot()["job"]
    assert job["status"] == "error"
    assert "הגיבוי נעצר" in job["error"]  # a Hebrew reason, not a silent skip
    assert scalar(conn, "SELECT COUNT(*) FROM files") == 0
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'done'") == 0
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'pending'") == 1
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job["id"],)).fetchone()[0] == "error"


class Source(FakeMessage):
    def __init__(self, data: bytes, edited: int):
        super().__init__(5, file=FakeFile("a.bin"))
        self.file.size = len(data)
        self.document = type("D", (), {"id": 77})()
        self.edit_date = edited
        self.data = data


class SourceClient(FakeClient):
    def __init__(self, message):
        super().__init__({SOURCE_CHAT: [message]})
        self.message = message
        self.offsets: list[int] = []

    async def download_media(self, message, file):
        file.write(self.message.data)
        return True

    async def iter_download(self, doc, offset=0, request_size=0, **kw):
        self.offsets.append(offset)
        yield self.message.data[offset:]


async def _resume_after_cut(edited_again: bool, tmp_path: Path):
    old = os.urandom(telethon_io.PART_SIZE * 2)
    message = Source(old, edited=1)
    client = SourceClient(message)
    transport = telethon_io.TelethonTransport(client, chat=SOURCE_CHAT)
    path = tmp_path / "scratch"
    await transport.download_media_to(5, path)
    os.truncate(path, telethon_io.PART_SIZE)  # the attempt was cut after one part
    if edited_again:
        message.data = os.urandom(len(old))
        message.edit_date = 2
    await transport.download_media_to(5, path, offset=telethon_io.PART_SIZE)
    return client, path, old, message


@pytest.mark.asyncio
async def test_a_changed_source_restarts_instead_of_splicing(tmp_path):
    client, path, old, message = await _resume_after_cut(True, tmp_path)
    assert path.read_bytes() == message.data  # wholly the new file, no old prefix
    assert client.offsets == []  # no offset request: the whole file was fetched again


@pytest.mark.asyncio
async def test_an_unchanged_source_still_resumes(tmp_path):
    client, path, old, message = await _resume_after_cut(False, tmp_path)
    assert path.read_bytes() == old
    assert client.offsets == [telethon_io.PART_SIZE]


@pytest.mark.asyncio
async def test_a_retried_parallel_download_charges_each_byte_once(tmp_path):
    data = os.urandom(PART * 16)
    failing = {"on": True}

    async def fetch(offset, parts):
        for index in range(parts):
            start = offset + index * PART
            if failing["on"] and start >= PART * 12:
                return  # the second segment dies after four parts, every retry
            yield data[start:start + PART]

    counter = [0]
    token = limits.source_written.set(counter)
    ledger: dict[int, int] = {}
    out = tmp_path / "f"
    try:
        with pytest.raises(ConnectionError):
            await download_ranges(fetch, len(data), out, part_size=PART, parts_per_segment=8,
                                  workers=1, charged=ledger)
        failing["on"] = False
        start = out.stat().st_size
        await download_ranges(fetch, len(data), out, part_size=PART, parts_per_segment=8,
                              workers=1, start=start, charged=ledger)
    finally:
        limits.source_written.reset(token)
    assert out.read_bytes() == data
    assert counter[0] == len(data)


@pytest.mark.asyncio
async def test_resuming_after_a_failed_verification_checks_the_file(conn, monkeypatch):
    transport = ResumingTransport([Doc(1, os.urandom(3 * ALIGN))])
    real = verify.verify_stored_file
    calls = []

    async def failing(conn_, transport_, key, row, **kw):
        calls.append(row["id"])
        raise verify.FileVerifyError(row["name"], "bad read")
    monkeypatch.setattr(archive, "verify_stored_file", failing)
    manager = await run_to_the_end(conn, transport, count=1)
    job = manager.snapshot()["job"]
    assert job["status"] == "error"
    file_id = scalar(conn, "SELECT id FROM files")
    assert scalar(conn, "SELECT COUNT(*) FROM pending_verifications") == 1

    # The next run has a fresh plan; the file is recorded, so only the owed check can catch it.
    monkeypatch.setattr(archive, "verify_stored_file", real)
    archive._requeue_stale_claims(conn, job["id"], "api")
    range_row = archive.claim_range(conn, job["id"], "api")
    plan = archive.RunPlan()
    settings = limits.Settings.load(conn)
    await archive._verify_pending(conn, transport, settings, manager._master_key, plan, None, job["id"])
    assert len(plan.verified) == 1  # the recorded file was checked, not skipped
    assert scalar(conn, "SELECT COUNT(*) FROM pending_verifications") == 0
