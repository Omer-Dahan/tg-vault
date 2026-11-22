import os

import pytest

from tgvault import archive, store
from test_archive import (FakeMessage, FakeSourceTransport, MASTER_KEY, SOURCE_CHAT,
                          TARGET_CHANNEL, conn)  # noqa: F401


async def run(conn, transport, max_id):
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    return await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=max_id,
    )


@pytest.mark.asyncio
async def test_new_job_skips_messages_already_in_the_index(conn):
    size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(i, out=True, data=os.urandom(size)) for i in range(1, 6)]
    transport = FakeSourceTransport(messages)

    first = await run(conn, FakeSourceTransport(messages[:3]), 3)
    assert first["skipped_archived"] == 0

    result = await run(conn, transport, 5)

    assert transport.downloaded_ids == [4, 5]
    rows = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [r["source_msg_id"] for r in rows] == [1, 2, 3, 4, 5]
    assert result["skipped_archived"] == 3
