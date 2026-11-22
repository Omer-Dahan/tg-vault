import os

import pytest

from tgvault import archive, store
from test_archive import FakeMessage, FakeSourceTransport, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, conn  # noqa: F401


@pytest.mark.asyncio
async def test_resume_continues_after_last_completed_file(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(i, out=True, data=os.urandom(chunk_size)) for i in range(1, 6)]
    # The 4th upload fails: files 1-3 are archived, the run dies on file 4.
    transport = FakeSourceTransport(messages, fail_send_at=4)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    kwargs = dict(job_id=job_id, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
                  master_key=MASTER_KEY, min_id=1, max_id=5)

    with pytest.raises(ConnectionError):
        await archive.run_job(conn, transport, **kwargs)
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 3

    transport.fail_send_at = None
    transport.downloaded_ids.clear()
    result = await archive.run_job(conn, transport, **kwargs)

    # (a) only the 2 remaining files were downloaded
    assert transport.downloaded_ids == [4, 5]
    # (b) 5 files, no duplicate rows
    rows = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [r["source_msg_id"] for r in rows] == [1, 2, 3, 4, 5]
    # (c) the resumed job says where it continued from
    assert result["status"] == "done"
    assert result.get("resumed_from") == 4
