"""A file that keeps failing is quarantined; the night goes on without it."""
import asyncio
import os

import pytest

from tgvault import archive
from tgvault.api import JobManager
from test_download_resume import ALIGN, ResumingTransport, SIZE, small_parts  # noqa: F401
from test_reconnect import Doc, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, DEADLINE, conn, scalar  # noqa: F401


def three_files():
    return [Doc(i, os.urandom(SIZE)) for i in (1, 2, 3)]


async def run(conn, transport, count=3):
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=count)
    await asyncio.wait_for(manager._task, DEADLINE)
    return manager


@pytest.mark.asyncio
async def test_a_failing_file_is_quarantined_and_the_rest_is_archived(conn):
    transport = ResumingTransport(three_files())
    transport.cut_at[2] = [0] * 20  # file 2 never gains a byte
    manager = await run(conn, transport)

    assert [r[0] for r in conn.execute("SELECT source_msg_id FROM files ORDER BY 1")] == [1, 3]  # (a)
    assert transport.asked.count((2, 0)) == archive.DOWNLOAD_STALL_ROUNDS  # bounded rounds
    job = manager.snapshot()["job"]
    assert job["quarantined"] == [{"message_id": 2, "kind": "video", "size": SIZE}]  # (b)
    assert job["status"] == "partial" and "2" in job["error"]  # (c)
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job["id"],)).fetchone()[0] == "partial"


@pytest.mark.asyncio
async def test_the_next_job_tries_the_quarantined_file_again(conn):
    transport = ResumingTransport(three_files())
    transport.cut_at[2] = [0] * 20
    await run(conn, transport)
    transport.cut_at[2] = []  # the file downloads now
    transport.asked.clear()
    manager = await run(conn, transport)

    assert (2, 0) in transport.asked  # (d)
    assert (1, 0) not in transport.asked  # archived files are not refetched
    assert [r[0] for r in conn.execute("SELECT source_msg_id FROM files ORDER BY 1")] == [1, 2, 3]
    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["quarantined"] == []
