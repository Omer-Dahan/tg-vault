import os

import pytest

from tgvault import archive, chunker, store, limits

MASTER_KEY = b"\x11" * 32
SOURCE_CHAT = 100
TARGET_CHANNEL = 1


class FakeMessage:
    def __init__(self, id, *, out, data=b"", document=True, sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.video = document
        self.filename = filename or f"m{id}.bin"
        self.data = data


class FakeSourceTransport:
    """In-memory stand-in for Telethon: no network, ever.

    `send_file`/`download_media` double as both the archive engine's upload
    path (store.store_file) and the source chat's media download path, same
    as a real Telethon client would.
    """

    def __init__(self, messages: list[FakeMessage], fail_send_at: int | None = None):
        self._messages = {m.id: m for m in messages}
        self._next_upload_id = 1000
        self.send_count = 0
        self.fail_send_at = fail_send_at
        self.sent_payloads: list[bytes] = []
        self.downloaded_ids: list[int] = []

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        if self.fail_send_at is not None and self.send_count + 1 == self.fail_send_at:
            self.send_count += 1
            raise ConnectionError("simulated kill")
        self.send_count += 1
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        self.downloaded_ids.append(message_id)
        return self._messages[message_id].data

    async def iter_messages(self, chat: int, min_id: int | None = None,
                             max_id: int | None = None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


@pytest.mark.asyncio
async def test_resume_after_kill_no_duplicate_sends_all_files_present(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size)),
        FakeMessage(2, out=True, data=os.urandom(chunk_size)),
        FakeMessage(3, out=True, data=os.urandom(chunk_size)),
    ]
    # Kill the run on the 3rd chunk's upload, after the first two already
    # landed, splitting the message ids across two range-checkpoints.
    transport = FakeSourceTransport(messages, fail_send_at=3)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)

    with pytest.raises(ConnectionError):
        await archive.run_job(
            conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
            target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
            min_id=1, max_id=3, range_size=2,
        )

    assert len(transport.sent_payloads) == 2  # 2 chunks landed before the kill
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 2

    # Resume: same job_id, same conn, a transport that no longer fails.
    transport.fail_send_at = None
    await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=3, range_size=2,
    )

    # Exactly 3 successful uploads total: the 2 that landed before the kill
    # were never re-sent, only the 3rd (never confirmed) chunk went again.
    assert len(transport.sent_payloads) == 3
    files = conn.execute("SELECT * FROM files ORDER BY source_msg_id").fetchall()
    assert [f["source_msg_id"] for f in files] == [1, 2, 3]
    statuses = {row["status"] for row in conn.execute(
        "SELECT status FROM job_ranges WHERE job_id = ?", (job_id,)
    )}
    assert statuses == {"done"}


@pytest.mark.asyncio
async def test_direction_filter_only_out_true_documents_archived(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size), sender_id=42),
        FakeMessage(2, out=False, data=os.urandom(chunk_size), sender_id=7),  # bot message
        FakeMessage(3, out=False, data=os.urandom(chunk_size), sender_id=7),  # bot message
        FakeMessage(4, out=True, data=os.urandom(chunk_size), sender_id=42),
    ]
    transport = FakeSourceTransport(messages)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)

    await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=4,
    )

    files = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [f["source_msg_id"] for f in files] == [1, 4]
    # The excluded out=False messages were never even downloaded.
    assert 2 not in transport.downloaded_ids
    assert 3 not in transport.downloaded_ids
    assert set(transport.downloaded_ids) == {1, 4}


@pytest.mark.asyncio
async def test_sender_id_filter_narrows_out_true_messages(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size), sender_id=42),
        FakeMessage(2, out=True, data=os.urandom(chunk_size), sender_id=99),
    ]
    transport = FakeSourceTransport(messages)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)

    await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=2, sender_id=42,
    )

    files = conn.execute("SELECT source_msg_id FROM files").fetchall()
    assert [f["source_msg_id"] for f in files] == [1]
    assert transport.downloaded_ids == [1]
