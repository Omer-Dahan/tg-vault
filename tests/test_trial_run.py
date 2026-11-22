import asyncio
import os

import httpx
import pytest

from tgvault import archive, chunker, limits, store
from tgvault.api import JobManager, create_app

MASTER_KEY = b"\x44" * 32
SOURCE_CHAT = 9
TARGET_CHANNEL = 2
CHUNK = 4096
HEADERS = {"Authorization": "Bearer t"}


class Doc:
    def __init__(self, id, data):
        self.id = id
        self.out = True
        self.sender_id = None
        self.document = True
        self.video = True
        self.filename = f"f{id}.bin"
        self.data = data
        self.file_size = len(data)
        self.file = type("F", (), {"name": self.filename, "size": len(data)})()


class StorageTransport:
    """Source reads and storage reads are separate, like the real transport."""

    def __init__(self, messages, *, corrupt_upload=None):
        self._messages = {m.id: m for m in messages}
        self.uploads: dict[int, bytes] = {}
        self.storage_reads: list[int] = []
        self.corrupt_upload = corrupt_upload
        self._next = 7000

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for m in self._messages.values():
            if min_id <= m.id <= max_id:
                yield m

    async def download_media(self, message_id):
        return self._messages[message_id].data

    async def download_storage_media(self, message_id):
        self.storage_reads.append(message_id)
        data = self.uploads[message_id]
        if self.corrupt_upload is not None and len(self.storage_reads) == self.corrupt_upload:
            return data[:-1] + bytes([data[-1] ^ 1])
        return data

    async def send_file(self, data, filename, caption, **kwargs):
        self._next += 1
        self.uploads[self._next] = data
        return self._next


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def documents(count):
    return [Doc(i, os.urandom(CHUNK + 10)) for i in range(1, count + 1)]  # two chunks each


def start(conn, transport, *, trial, min_id=1, max_id=6):
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
                  min_id=min_id, max_id=max_id, trial=trial)
    return manager


def stored_names(conn):
    return [r["name"] for r in conn.execute("SELECT name FROM files ORDER BY name")]


@pytest.mark.asyncio
async def test_trial_run_stops_after_three_files_and_says_so(conn):
    transport = StorageTransport(documents(6))
    manager = start(conn, transport, trial=True)
    await manager._task

    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["trial"] is True
    assert job["error"] is None
    assert "ריצת הניסיון הסתיימה" in job["notice"]
    assert stored_names(conn) == ["f1.bin", "f2.bin", "f3.bin"]
    assert manager.runs._active == {}


@pytest.mark.asyncio
async def test_trial_does_not_gate_the_full_run_and_full_run_finishes_the_range(conn):
    transport = StorageTransport(documents(6))
    await start(conn, transport, trial=True)._task
    full = start(conn, transport, trial=False)
    await full._task

    job = full.snapshot()["job"]
    assert job["status"] == "done" and job["trial"] is False and job["notice"] is None
    assert stored_names(conn) == [f"f{i}.bin" for i in range(1, 7)]
    assert len(transport.uploads) == 12  # re-running the first files uploads nothing twice


@pytest.mark.asyncio
async def test_first_files_of_every_run_are_read_back_from_the_storage_channel(conn):
    transport = StorageTransport(documents(5))
    manager = start(conn, transport, trial=False, max_id=5)
    await manager._task

    assert manager.snapshot()["job"]["status"] == "done"
    assert stored_names(conn) == [f"f{i}.bin" for i in range(1, 6)]
    first_three = [r["message_id"] for r in conn.execute(
        "SELECT c.message_id FROM chunks c JOIN files f ON f.id = c.file_id "
        "WHERE f.name IN ('f1.bin', 'f2.bin', 'f3.bin') ORDER BY f.name, c.idx")]
    assert transport.storage_reads == first_three  # files four and five are not re-read
    assert len(transport.storage_reads) == archive.VERIFY_FIRST_FILES * 2


@pytest.mark.asyncio
async def test_a_bad_upload_stops_the_run_before_more_files_are_archived(conn):
    transport = StorageTransport(documents(5), corrupt_upload=3)  # second file's first chunk
    manager = start(conn, transport, trial=False, max_id=5)
    await manager._task

    job = manager.snapshot()["job"]
    assert job["status"] == "error"
    assert 'אימות הקובץ "f2.bin" מערוץ האחסון נכשל' in job["error"]
    assert stored_names(conn) == ["f1.bin", "f2.bin"]


@pytest.mark.asyncio
async def test_the_demo_endpoint_is_gone_and_a_job_starts_without_it(conn):
    transport = StorageTransport(documents(2))
    app = create_app(conn=conn, token="t", transport_factory=lambda chat=None: transport,
                     master_key=MASTER_KEY, approve=True)
    body = {"source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL, "min_id": 1, "max_id": 2}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://test") as client:
        assert (await client.post("/api/demo", headers=HEADERS, json=body)).status_code in (404, 405)
        started = await client.post("/api/job/start", headers=HEADERS, json={**body, "trial": True})
        assert started.status_code == 200
        assert started.json()["job"]["trial"] is True
        await asyncio.wait_for(app.state.manager._task, 3)
    assert app.state.manager.snapshot()["job"]["status"] == "done"


class RangeRecordingTransport(StorageTransport):
    """Honours `media_kinds` like the real filter and records every range the
    archive asks for, so a test can see where a run starts and how it moves."""

    def __init__(self, messages):
        super().__init__(messages)
        self.ranges_asked: list[tuple[int, int]] = []
        self.first_download_after_ranges = None

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        assert kwargs.get("media_kinds")
        self.ranges_asked.append((min_id, max_id))
        found = [m async for m in super().iter_messages(chat, min_id=min_id, max_id=max_id)]
        for m in sorted(found, key=lambda m: m.id):  # a run reads oldest first
            yield m

    async def download_media(self, message_id):
        if self.first_download_after_ranges is None:
            self.first_download_after_ranges = len(self.ranges_asked)
        return await super().download_media(message_id)


@pytest.mark.asyncio
async def test_a_run_starts_at_the_owners_id_and_moves_forward(conn):
    docs = [Doc(i, os.urandom(CHUNK + 10)) for i in (450, 650, 850)]
    transport = RangeRecordingTransport(docs)
    manager = start(conn, transport, trial=False, min_id=401, max_id=1000)
    await manager._task

    assert transport.ranges_asked == [(401, 600), (601, 800), (801, 1000)]
    assert all(low >= 401 for low, _ in transport.ranges_asked)
    assert stored_names(conn) == ["f450.bin", "f650.bin", "f850.bin"]
    assert manager.snapshot()["job"]["status"] == "done"


@pytest.mark.asyncio
async def test_an_empty_early_range_is_passed_through_without_downloads(conn):
    docs = [Doc(i, os.urandom(CHUNK + 10)) for i in (99_997, 99_998, 99_999, 100_000)]
    transport = RangeRecordingTransport(docs)
    manager = start(conn, transport, trial=False, max_id=100_000)
    await manager._task

    assert len(transport.ranges_asked) == 500
    assert transport.ranges_asked[0] == (1, 200)
    assert transport.first_download_after_ranges == 500  # nothing downloaded before the last range
    assert stored_names(conn) == ["f100000.bin", "f99997.bin", "f99998.bin", "f99999.bin"]
    assert manager.snapshot()["job"]["status"] == "done"


@pytest.mark.asyncio
async def test_full_run_progress_counts_archived_files_and_bytes(conn):
    transport = StorageTransport(documents(2))
    manager = start(conn, transport, trial=False, max_id=2)
    queue = manager.subscribe()
    await manager._task

    texts = []
    while not queue.empty():
        frame = queue.get_nowait()
        if frame.get("activity"):
            texts.append(frame["activity"]["text"])
    assert any("הועלו 2 קבצים" in t for t in texts)
    assert not any("התקדמות כוללת" in t for t in texts)
