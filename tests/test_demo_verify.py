import os

import pytest

from tgvault import chunker, demo, store, limits

MASTER_KEY = b"\x33" * 32
SOURCE_CHAT = 321
TARGET_CHANNEL = 7


class FakeMessage:
    def __init__(self, id, *, out, data=b"", document=True, sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.filename = filename or f"m{id}.bin"
        self.data = data


class SourceTransport:
    """Bound to the source chat, like `transport_factory(chat=source_chat)`.

    `download_media` only knows about source-chat messages — any attempt to
    read back an uploaded chunk through this transport is a bug, since a
    chunk's `message_id` only means something within the channel it was
    sent to.
    """

    def __init__(self, messages, channel_store: dict):
        self._messages = {m.id: m for m in messages}
        self._channel_store = channel_store
        self._next_upload_id = 5000

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message

    async def download_media(self, message_id: int) -> bytes:
        if message_id not in self._messages:
            raise AssertionError(
                f"verification asked the source chat for message {message_id}, "
                "which only exists in the storage channel"
            )
        return self._messages[message_id].data

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self._channel_store[self._next_upload_id] = data
        return self._next_upload_id


class ChannelTransport:
    """Bound to the storage channel only (`chat=None`), serving exactly the
    chunks the source transport's `send_file` uploaded there."""

    def __init__(self, channel_store: dict, fail: bool = False):
        self._channel_store = channel_store
        self._fail = fail

    async def download_media(self, message_id: int) -> bytes:
        if self._fail:
            raise ConnectionError("channel download failed")
        return self._channel_store[message_id]


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


@pytest.mark.asyncio
async def test_verify_reads_the_storage_channel_not_the_source_chat(conn):
    chunk_size = store.pinned_chunk_size(conn)
    data = os.urandom(chunk_size)
    channel_store: dict[int, bytes] = {}
    source = SourceTransport([FakeMessage(1, out=True, data=data, filename="a.bin")], channel_store)
    channel = ChannelTransport(channel_store)

    report = await demo.run_demo(
        conn, source, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=1,
        verify_transport_factory=lambda: channel,
    )

    assert len(report["files"]) == 1
    assert report["files"][0]["sha256_match"] is True


@pytest.mark.asyncio
async def test_verify_failure_surfaces_as_typed_error_not_silent_mismatch(conn):
    chunk_size = store.pinned_chunk_size(conn)
    data = os.urandom(chunk_size)
    channel_store: dict[int, bytes] = {}
    source = SourceTransport([FakeMessage(1, out=True, data=data, filename="a.bin")], channel_store)
    channel = ChannelTransport(channel_store, fail=True)

    with pytest.raises(demo.DemoVerifyError) as exc_info:
        await demo.run_demo(
            conn, source, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
            master_key=MASTER_KEY, min_id=1, max_id=1,
            verify_transport_factory=lambda: channel,
        )

    assert exc_info.value.filename == "a.bin"
