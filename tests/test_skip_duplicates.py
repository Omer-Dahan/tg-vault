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
async def test_message_archived_under_another_id_is_not_downloaded(conn):
    size = store.pinned_chunk_size(conn)
    same = os.urandom(size)
    original = FakeMessage(1, out=True, data=same)
    copy = FakeMessage(2, out=True, data=same)
    new = FakeMessage(3, out=True, data=os.urandom(size))

    # Message 2 is deduped at upload: no files row carries its own id.
    await run(conn, FakeSourceTransport([original, copy]), 2)
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM files WHERE source_msg_id = 2").fetchone()[0] == 0

    only_copy = FakeSourceTransport([original, copy])
    result = await run(conn, only_copy, 2)
    assert only_copy.downloaded_ids == []                      # (a)
    assert result["skipped_archived"] == 2                     # (b)
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1  # (c)

    mixed = FakeSourceTransport([original, copy, new])
    result = await run(conn, mixed, 3)
    assert mixed.downloaded_ids == [3]                         # (d)
    assert result["skipped_archived"] == 2
