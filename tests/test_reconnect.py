"""A dropped Telegram connection is not the end of a run: the job reconnects, backs
off, and carries on from its checkpoint, with no file fetched or stored twice."""
import asyncio
import logging
import os

import pytest

from tgvault import api, chunker, limits, store
from tgvault.api import JobManager

MASTER_KEY = b"\x66" * 32
SOURCE_CHAT = 9
TARGET_CHANNEL = 2
CHUNK = 4096
DEADLINE = 10.0
DROP = "Cannot send requests while disconnected"


class Doc:
    def __init__(self, id, data):
        self.id = id
        self.out = True
        self.sender_id = None
        self.document = True
        self.video = True
        self.data = data
        self.file = type("F", (), {"name": f"f{id}.bin", "size": len(data)})()


class FlakyTransport:
    """Fake Telegram that loses its connection like Telethon with auto_reconnect off:
    once dropped, every call raises until the client is disconnected and reconnected."""

    def __init__(self, messages):
        self.messages = {m.id: m for m in messages}
        self.broken = False
        self.disconnects = 0
        self.drop_download_of: int | None = None
        self.drop_send_on: int | None = None
        self.lose_reply = False  # the server keeps the chunk but the reply never arrives
        self.drop_listing_after: int | None = None
        self.download_attempts: list[int] = []
        self.completed_downloads: list[int] = []
        self.sends = 0
        self.uploads: dict[int, bytes] = {}
        self.captions: dict[int, str] = {}
        self._next = 7000

    def _check(self):
        if self.broken:
            raise ConnectionError(DROP)

    def _drop(self):
        self.broken = True
        raise ConnectionError(DROP)

    async def disconnect(self):
        self.disconnects += 1
        self.broken = False

    async def iter_messages(self, chat, min_id=None, max_id=None, search=None, **kwargs):
        self._check()
        if search is not None:
            for mid, caption in self.captions.items():
                if caption == search:
                    yield type("M", (), {"id": mid, "raw_text": caption, "document": True,
                                         "file": type("F", (), {"size": len(self.uploads[mid])})()})()
            return
        for m in self.messages.values():
            if min_id <= m.id <= max_id:
                if self.drop_listing_after is not None and m.id > self.drop_listing_after:
                    self.drop_listing_after = None
                    self._drop()
                yield m

    async def download_media(self, message_id):
        return self.messages[message_id].data

    async def download_media_to(self, message_id, path):
        self._check()
        self.download_attempts.append(message_id)
        if self.drop_download_of == message_id:
            self.drop_download_of = None
            path.write_bytes(self.messages[message_id].data[:10])  # a partial file
            self._drop()
        path.write_bytes(self.messages[message_id].data)
        self.completed_downloads.append(message_id)

    async def download_storage_media(self, message_id):
        return self.uploads[message_id]

    async def send_file(self, data, filename, caption, **kwargs):
        self._check()
        self.sends += 1
        if self.sends == self.drop_send_on:
            self.drop_send_on = None
            if self.lose_reply:
                self._next += 1
                self.uploads[self._next] = data
                self.captions[self._next] = caption
            self._drop()
        self._next += 1
        self.uploads[self._next] = data
        self.captions[self._next] = caption
        return self._next


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.01)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def documents(count=4):
    return [Doc(i, os.urandom(CHUNK + 10)) for i in range(1, count + 1)]  # two chunks each


def scalar(conn, sql):
    return conn.execute(sql).fetchone()[0]


async def run_to_the_end(conn, transport, count=4):
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=count)
    await asyncio.wait_for(manager._task, DEADLINE)
    return manager


def assert_archived_once(conn, transport, manager, count=4):
    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["error"] is None  # (a)
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job["id"],)).fetchone()[0] == "done"
    # (b) every file, the one in flight included, is in the index exactly once
    assert scalar(conn, "SELECT COUNT(*) FROM files") == count
    assert scalar(conn, "SELECT COUNT(DISTINCT source_msg_id) FROM files") == count
    assert scalar(conn, "SELECT COUNT(*) FROM processed_messages") == count
    assert len(transport.uploads) == 2 * count  # two chunks each, none stored twice
    assert scalar(conn, "SELECT COUNT(*) FROM pending_uploads") == 0
    for row in conn.execute("SELECT chunk_hash, refcount FROM chunk_store"):
        assert row["refcount"] == 1
    # (c) nothing that was already archived is fetched again
    assert transport.completed_downloads == list(range(1, count + 1))
    # (d) the counters are the index's
    done = scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'done'")
    total = scalar(conn, "SELECT COUNT(*) FROM job_ranges")
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'claimed'") == 0
    assert (job["done_ranges"], job["total_ranges"]) == (done, total) == (total, total)


@pytest.mark.asyncio
async def test_a_drop_mid_download_reconnects_and_the_file_lands_once(conn, caplog):
    transport = FlakyTransport(documents())
    transport.drop_download_of = 3
    with caplog.at_level(logging.INFO, logger="tgvault.ops"):
        manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 3, 4]  # only the cut download was repeated
    assert transport.disconnects == 2  # the reconnect, then the end-of-job cleanup
    assert any("transport dropped" in r.getMessage() and DROP in r.getMessage() for r in caplog.records)
    assert not any(r.levelno >= logging.ERROR for r in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize("lose_reply", [False, True])
async def test_a_drop_mid_upload_reconnects_and_the_file_lands_once(conn, lose_reply):
    transport = FlakyTransport(documents())
    transport.drop_send_on = 6  # the second chunk of the third file
    transport.lose_reply = lose_reply
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 4]  # the file in flight was not fetched again
    assert transport.disconnects == 2


@pytest.mark.asyncio
async def test_a_drop_while_listing_resumes_after_the_last_archived_id(conn):
    transport = FlakyTransport(documents())
    transport.drop_listing_after = 2
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 4]


@pytest.mark.asyncio
async def test_repeated_drops_never_end_the_job(conn):
    transport = FlakyTransport(documents())
    transport.drop_download_of = 2
    transport.drop_send_on = 5
    transport.drop_listing_after = 3
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.disconnects == 4


@pytest.mark.asyncio
async def test_a_real_failure_still_ends_the_job_as_an_error(conn):
    transport = FlakyTransport(documents())

    async def broken(message_id, path):
        raise ValueError("not a transport problem")

    transport.download_media_to = broken
    manager = await run_to_the_end(conn, transport)
    job = manager.snapshot()["job"]
    assert job["status"] == "error" and "not a transport problem" in job["error"]
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'claimed'") == 0
