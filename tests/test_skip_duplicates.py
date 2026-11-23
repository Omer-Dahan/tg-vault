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


class Media:
    def __init__(self, id):
        self.id = id


class Sized:
    def __init__(self, size):
        self.size = size


def identified(msg_id, data, *, kind, media_id, announced=None):
    message = FakeMessage(msg_id, out=True, data=data, document=False)
    message.video = False
    setattr(message, kind, Media(media_id))
    if kind == "document":
        message.video = message.document  # archived as video, identified by document id
    message.file = Sized(len(data) if announced is None else announced)
    return message


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["document", "photo"])
async def test_unseen_message_with_known_file_identity_is_not_downloaded(conn, kind):
    size = store.pinned_chunk_size(conn)
    data = os.urandom(size)
    original = identified(1, data, kind=kind, media_id=777)
    await run(conn, FakeSourceTransport([original]), 1)
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1

    # Re-sent copy: new message id, same identity and size, never processed.
    copy = identified(5, os.urandom(size), kind=kind, media_id=777)
    wrong_size = identified(6, os.urandom(size + 1), kind=kind, media_id=777)
    new = identified(7, os.urandom(size), kind=kind, media_id=888)
    transport = FakeSourceTransport([copy, wrong_size, new])
    result = await run(conn, transport, 7)

    assert 5 not in transport.downloaded_ids                       # (a)
    assert 6 in transport.downloaded_ids                           # (b)
    assert result["skipped_archived"] == 1                         # (c)
    assert 7 in transport.downloaded_ids                           # (d)
    assert transport.downloaded_ids == [6, 7]
    stored = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [r[0] for r in stored] == [1, 6, 7]
    print("download calls:", len(transport.downloaded_ids))
