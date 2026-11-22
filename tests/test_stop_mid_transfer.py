"""Stopping a run reaches a terminal state within seconds even while a download or an
upload is hanging, with consistent counters and no phantom chunks."""
import asyncio
import os

import pytest

from tgvault import chunker, limits, store
from tgvault.api import JobManager

MASTER_KEY = b"\x55" * 32
SOURCE_CHAT = 9
TARGET_CHANNEL = 2
CHUNK = 4096
STOP_DEADLINE = 3.0


class Doc:
    def __init__(self, id, data):
        self.id = id
        self.out = True
        self.sender_id = None
        self.document = True
        self.video = True
        self.data = data
        self.file = type("F", (), {"name": f"f{id}.bin", "size": len(data)})()


class HangingTransport:
    """Fake Telegram whose Nth download or upload never returns until released."""

    def __init__(self, messages, *, hang_download_on=None, hang_send_on=None):
        self.messages = {m.id: m for m in messages}
        self.hang_download_on = hang_download_on
        self.hang_send_on = hang_send_on
        self.hung = asyncio.Event()
        self.release = asyncio.Event()
        self.downloads = 0
        self.sends = 0
        self.uploads: dict[int, bytes] = {}
        self.captions: dict[int, str] = {}
        self._next = 7000

    async def iter_messages(self, chat, min_id=None, max_id=None, search=None, **kwargs):
        if search is not None:
            for mid, caption in self.captions.items():
                if caption == search:
                    yield type("M", (), {"id": mid, "raw_text": caption, "document": True,
                                         "file": type("F", (), {"size": len(self.uploads[mid])})()})()
            return
        for m in self.messages.values():
            if min_id <= m.id <= max_id:
                yield m

    async def download_media(self, message_id):
        return self.messages[message_id].data

    async def download_media_to(self, message_id, path):
        self.downloads += 1
        if self.downloads == self.hang_download_on:
            path.write_bytes(self.messages[message_id].data[:10])  # a partial file on disk
            self.hung.set()
            await self.release.wait()
        path.write_bytes(self.messages[message_id].data)

    async def download_storage_media(self, message_id):
        return self.uploads[message_id]

    async def send_file(self, data, filename, caption, **kwargs):
        self.sends += 1
        if self.sends == self.hang_send_on:
            self.hung.set()
            await self.release.wait()
        self._next += 1
        self.uploads[self._next] = data
        self.captions[self._next] = caption
        return self._next


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def documents(count):
    return [Doc(i, os.urandom(CHUNK + 10)) for i in range(1, count + 1)]  # two chunks each


def table(conn, name):
    return conn.execute(f"SELECT COUNT(*) AS c FROM {name}").fetchone()["c"]


async def stop_while_hung(conn, transport):
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=3)
    await asyncio.wait_for(transport.hung.wait(), STOP_DEADLINE)
    manager.stop()
    await asyncio.wait_for(manager._task, STOP_DEADLINE)  # far less than the 60s idle timeout
    return manager


def assert_clean_stop(conn, manager):
    job = manager.snapshot()["job"]
    assert job["status"] == "stopped" and job["error"] is None
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job["id"],)).fetchone()["status"] == "stopped"
    assert job["done_ranges"] == 0
    assert conn.execute("SELECT COUNT(*) AS c FROM job_ranges WHERE status = 'claimed'").fetchone()["c"] == 0
    assert conn.execute("SELECT COUNT(*) AS c FROM job_ranges WHERE status = 'done'").fetchone()["c"] == 0
    assert manager.snapshot().get("activity") is None
    assert manager.runs._active == {}
    assert manager._range_task is None
    # No half-written file: no file row, no chunk rows, and no chunk is counted as referenced.
    assert table(conn, "files") == 0 and table(conn, "chunks") == 0
    assert conn.execute("SELECT COALESCE(SUM(refcount), 0) AS n FROM chunk_store").fetchone()["n"] == 0
    assert table(conn, "processed_messages") == 0


async def resume_to_the_end(conn, transport):
    transport.release.set()
    transport.hang_download_on = transport.hang_send_on = None
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=3)
    await asyncio.wait_for(manager._task, STOP_DEADLINE)
    assert manager.snapshot()["job"]["status"] == "done"
    assert table(conn, "files") == 3
    assert len(transport.uploads) == 6  # no chunk is ever uploaded twice


@pytest.mark.asyncio
async def test_stop_during_a_download_ends_within_seconds_and_leaves_nothing(conn):
    transport = HangingTransport(documents(3), hang_download_on=1)
    manager = await stop_while_hung(conn, transport)

    assert_clean_stop(conn, manager)
    assert transport.sends == 0 and table(conn, "chunk_store") == 0
    await resume_to_the_end(conn, transport)


@pytest.mark.asyncio
async def test_stop_during_an_upload_ends_within_seconds_and_leaves_no_phantom_chunk(conn):
    transport = HangingTransport(documents(3), hang_send_on=2)  # the second chunk of file 1
    manager = await stop_while_hung(conn, transport)

    assert_clean_stop(conn, manager)
    # The first chunk landed and is reusable; the hung one was never accepted and is only
    # remembered as an interrupted upload, never as a stored chunk.
    assert table(conn, "chunk_store") == 1 and len(transport.uploads) == 1
    assert table(conn, "pending_uploads") == 1
    await resume_to_the_end(conn, transport)
    assert table(conn, "pending_uploads") == 0
