import hashlib
import os

import pytest

from tgvault import chunker, store

MASTER_KEY = b"\x42" * 32


class FakeTransport:
    """In-memory stand-in for Telethon: no network, ever."""

    def __init__(self):
        self.messages: dict[int, bytes] = {}
        self._next_id = 1
        self.send_count = 0

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self.send_count += 1
        message_id = self._next_id
        self._next_id += 1
        self.messages[message_id] = data
        return message_id

    async def download_media(self, message_id: int) -> bytes:
        return self.messages[message_id]

    async def iter_messages(self, chat: int, **kwargs):
        return
        yield  # pragma: no cover - makes this an async generator


class FailingTransport(FakeTransport):
    """Fails the Nth send_file call (1-indexed), after any earlier ones succeed."""

    def __init__(self, fail_at: int):
        super().__init__()
        self.fail_at = fail_at

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        if self.send_count + 1 == self.fail_at:
            self.send_count += 1
            raise ConnectionError("simulated cancel")
        return await super().send_file(data, filename, caption)


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 16)
    return store.connect(tmp_path / "index.db")


def _write(tmp_path, name: str, data: bytes):
    path = tmp_path / name
    path.write_bytes(data)
    return path


@pytest.mark.asyncio
async def test_dedup_same_chunk_twice_one_send_refcount_two(conn, tmp_path):
    chunk_size = store.pinned_chunk_size(conn)
    piece = os.urandom(chunk_size)
    path = _write(tmp_path, "dup.bin", piece * 2)  # two identical chunks back to back
    transport = FakeTransport()

    row = await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)

    assert transport.send_count == 1  # uploaded once
    assert row["n_chunks"] == 2
    chunk_hash = hashlib.sha256(piece).hexdigest()
    store_row = conn.execute(
        "SELECT refcount FROM chunk_store WHERE chunk_hash = ? AND channel_id = ?",
        (chunk_hash, 1),
    ).fetchone()
    assert store_row["refcount"] == 2


@pytest.mark.asyncio
async def test_chunk_boundaries(conn, tmp_path):
    chunk_size = store.pinned_chunk_size(conn)
    transport = FakeTransport()

    for size, expected_chunks in [
        (chunk_size - 1, 1),
        (chunk_size, 1),
        (chunk_size + 1, 2),
        (2 * chunk_size, 2),
    ]:
        path = _write(tmp_path, f"f{size}.bin", os.urandom(size))
        row = await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)
        assert row["n_chunks"] == expected_chunks
        assert row["size"] == size


@pytest.mark.asyncio
async def test_blob_sha256_is_over_whole_file(conn, tmp_path):
    chunk_size = store.pinned_chunk_size(conn)
    data = os.urandom(chunk_size * 2 + 5)
    path = _write(tmp_path, "whole.bin", data)
    transport = FakeTransport()

    row = await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)

    assert row["sha256"] == hashlib.sha256(data).hexdigest()

    # Re-storing the same bytes under a new name is recognized by content, not
    # re-uploaded, and returns the existing row.
    other_path = _write(tmp_path, "copy.bin", data)
    second_send_count = transport.send_count
    row2 = await store.store_file(conn, transport, other_path, MASTER_KEY, channel_id=1)
    assert row2["id"] == row["id"]
    assert transport.send_count == second_send_count


@pytest.mark.asyncio
async def test_cancel_mid_upload_leaves_no_file_row(conn, tmp_path):
    chunk_size = store.pinned_chunk_size(conn)
    data = os.urandom(chunk_size * 3)
    path = _write(tmp_path, "cancelled.bin", data)
    transport = FailingTransport(fail_at=2)  # second chunk's send_file raises

    with pytest.raises(ConnectionError):
        await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)

    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 0
    assert conn.execute("SELECT COUNT(*) AS c FROM chunks").fetchone()["c"] == 0
    # The one chunk uploaded before the failure is still in chunk_store (reusable
    # on resume) but was never referenced, so its refcount stays at 0.
    assert conn.execute("SELECT COUNT(*) AS c FROM chunk_store").fetchone()["c"] == 1
    assert conn.execute("SELECT refcount FROM chunk_store").fetchone()["refcount"] == 0
