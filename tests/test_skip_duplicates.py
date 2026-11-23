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


class MetaTransport(FakeSourceTransport):
    """Source transport that serves metadata and counts every call kind."""

    def __init__(self, messages, unreadable=()):
        super().__init__(messages)
        self.unreadable = set(unreadable)

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        if self.unreadable & set(range((min_id or 0) + 1, (max_id or 0))):
            raise ConnectionError("cannot read")
        async for m in super().iter_messages(chat, min_id=min_id, max_id=max_id, **kwargs):
            yield m


@pytest.mark.asyncio
async def test_backfill_gives_old_index_identities(conn):
    from tgvault import limits
    size = store.pinned_chunk_size(conn)
    msgs = [identified(i, os.urandom(size), kind="document", media_id=100 + i) for i in range(1, 6)]
    await run(conn, FakeSourceTransport(msgs), 5)
    # Simulate an index created before identities existed; one row keeps its identity.
    keep = conn.execute("SELECT file_id FROM source_identities WHERE identity = 'document:101'"
                        ).fetchone()[0]
    conn.execute("DELETE FROM source_identities WHERE file_id != ?", (keep,))
    conn.commit()
    before = conn.execute("SELECT * FROM source_identities").fetchall()
    unreadable_id = conn.execute("SELECT source_msg_id FROM files WHERE id NOT IN "
                                 "(SELECT file_id FROM source_identities) ORDER BY 1").fetchone()[0]
    usage = limits.usage_today(conn)

    meta = MetaTransport(msgs, unreadable=[unreadable_id])
    result = await archive.backfill_identities(conn, meta)
    print("rows filled:", result["filled"])
    assert result["filled"] == 3 and result["unreadable"] == 1          # (d)
    assert meta.downloaded_ids == [] and meta.send_count == 0           # (b)
    assert limits.usage_today(conn) == usage                            # (b)
    assert conn.execute("SELECT COUNT(*) FROM files f WHERE NOT EXISTS (SELECT 1 FROM "
                        "source_identities s WHERE s.file_id = f.id)").fetchone()[0] == 1  # (d)
    assert all(tuple(r) in [tuple(x) for x in conn.execute("SELECT * FROM source_identities")]
               for r in before)                                         # (c)
    again = await archive.backfill_identities(conn, MetaTransport(msgs))
    assert again["filled"] == 1                                         # repeatable

    # A re-sent copy of every archived file, under unseen message ids, is skipped.
    copies = [identified(50 + i, os.urandom(size), kind="document", media_id=100 + i)
              for i in range(1, 6)]
    transport = FakeSourceTransport(copies)
    result = await run(conn, transport, 60)
    assert transport.downloaded_ids == []                               # (a)
    assert result["skipped_archived"] == 5


@pytest.mark.asyncio
async def test_backfill_makes_no_call_while_quota_is_spent(conn):
    from tgvault import limits
    size = store.pinned_chunk_size(conn)
    msgs = [identified(1, os.urandom(size), kind="document", media_id=101)]
    await run(conn, FakeSourceTransport(msgs), 1)
    conn.execute("DELETE FROM source_identities")
    conn.commit()
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0, messages_per_day=1).save(conn)
    meta = MetaTransport(msgs)
    result = await archive.backfill_identities(conn, meta)
    assert result["quota"] is True and result["filled"] == 0


class CountingMeta(MetaTransport):
    def __init__(self, messages):
        super().__init__(messages)
        self.reads = []

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        self.reads.append((min_id, max_id))
        async for m in super().iter_messages(chat, min_id=min_id, max_id=max_id, **kwargs):
            yield m


@pytest.mark.asyncio
async def test_job_backfills_old_index_before_scanning(conn):
    size = store.pinned_chunk_size(conn)
    old = [identified(i, os.urandom(size), kind="document", media_id=100 + i) for i in range(1, 4)]
    await run(conn, FakeSourceTransport(old), 3)
    conn.execute("DELETE FROM source_identities")      # index built before identities existed
    conn.commit()

    copy = identified(10, os.urandom(size), kind="document", media_id=102)
    new = identified(11, os.urandom(size), kind="document", media_id=999)
    transport = CountingMeta(old + [copy, new])
    await run(conn, transport, 11)
    ids = {r[0] for r in conn.execute("SELECT identity FROM source_identities")}
    assert {"document:101", "document:102", "document:103"} <= ids          # (a)
    assert 10 not in transport.downloaded_ids                               # (b)
    assert transport.downloaded_ids == [11]                                 # (d)

    second = CountingMeta([])
    await run(conn, second, 11)
    assert not any(r == (m - 1, m + 1) for r in second.reads for m in range(1, 12))  # (c)
