"""What a retry or a wait would cure must not end the job."""
import asyncio
import hashlib
import os

import pytest

from tgvault import api, limits, store
from tgvault.api import JobManager
from tgvault.login import SessionBusy
from tgvault.parallel_download import download_ranges
from tests.test_reconnect import (DEADLINE, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL,
                                  FlakyTransport, conn, documents, run_to_the_end,
                                  assert_archived_once)  # noqa: F401

PART = 1024


@pytest.mark.asyncio
async def test_short_first_parallel_attempt_is_completed_and_hash_matches(tmp_path):
    data = os.urandom(PART * 20 + 7)
    calls = []

    async def fetch(offset, parts):
        calls.append(offset)
        short = len(calls) == 1  # the first attempt comes up short, the retry is whole
        for i in range(parts):
            start = offset + i * PART
            if short and i == 2:
                return
            yield data[start:start + PART]

    out = tmp_path / "f.bin"
    await download_ranges(fetch, len(data), out, part_size=PART, parts_per_segment=8, workers=1)
    assert hashlib.sha256(out.read_bytes()).digest() == hashlib.sha256(data).digest()
    assert len(calls) > 3


@pytest.mark.asyncio
async def test_session_busy_waits_for_the_lease_and_the_job_finishes(conn):
    transport = FlakyTransport(documents())
    real = transport.iter_messages
    busy = {"left": 2}

    async def iter_messages(*a, **kw):
        if busy["left"]:
            busy["left"] -= 1
            raise SessionBusy()
        async for m in real(*a, **kw):
            yield m

    transport.iter_messages = iter_messages
    manager = await run_to_the_end(conn, transport)
    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["error"] is None
    assert busy["left"] == 0


@pytest.mark.asyncio
async def test_watchdog_stays_silent_while_waiting_on_the_lease(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.3)  # backoff far longer than the watchdog
    transport = FlakyTransport(documents(2))
    real = transport.iter_messages
    busy = {"left": 1}

    async def iter_messages(*a, **kw):
        if busy["left"]:
            busy["left"] -= 1
            raise SessionBusy()
        async for m in real(*a, **kw):
            yield m

    transport.iter_messages = iter_messages
    manager = await run_to_the_end(conn, transport, count=2)
    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["error"] is None


@pytest.mark.asyncio
async def test_a_permanent_failure_still_ends_the_job_with_a_reason(conn):
    transport = FlakyTransport(documents(2))

    async def broken(message_id, path):
        raise ValueError("הקובץ פגום")

    transport.download_media_to = broken
    manager = await run_to_the_end(conn, transport, count=2)
    job = manager.snapshot()["job"]
    assert job["status"] == "error" and job["error"]
