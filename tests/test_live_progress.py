import asyncio
import os

import pytest

from tgvault import chunker, limits, store
from tgvault.api import JobManager

MASTER_KEY = b"\x22" * 32
CHUNK = 4096


class Doc:
    def __init__(self, id, data, name):
        self.id, self.out, self.sender_id, self.document = id, True, None, True
        self.video = True
        self.data = data
        self.file_size = len(data)
        self.file = type("F", (), {"name": name, "size": len(data)})()


class FakeTransport:
    def __init__(self, messages):
        self._messages = {m.id: m for m in messages}
        self._next = 9000
        self.uploads = {}

    async def send_file(self, data, filename, caption):
        self._next += 1
        self.uploads[self._next] = data
        return self._next

    async def download_media(self, message_id):
        if message_id in self.uploads:
            return self.uploads[message_id]
        return self._messages[message_id].data

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for m in self._messages.values():
            if min_id <= m.id <= max_id:
                yield m


@pytest.mark.asyncio
async def test_live_events_carry_per_file_and_byte_progress(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False).save(conn)
    size = CHUNK * 2 + 10
    transport = FakeTransport([Doc(1, os.urandom(size), "photo.jpg")])
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    queue = manager.subscribe()

    manager.start(source_chat=7, target_channel=2, min_id=1, max_id=1)
    await manager._task

    frames = []
    while not queue.empty():
        frames.append(queue.get_nowait())
    activities = [f["activity"] for f in frames if "activity" in f]

    steps = {a["step"] for a in activities}
    assert {"download", "archive", "manifest"} <= steps
    assert all(a["file"] is None or a["file"]["name"] in ("", "photo.jpg") for a in activities)

    uploads = [a for a in activities if a["step"] == "archive" and a["file"]["chunks_total"]]
    progress = list(dict.fromkeys(
        (a["file"]["chunks_done"], a["file"]["chunks_total"], a["file"]["bytes_done"]) for a in uploads
    ))
    assert progress == [(1, 3, CHUNK), (2, 3, CHUNK * 2), (3, 3, size)]
    assert uploads[-1]["file"]["size"] == size

    last = uploads[-1]
    assert last["step_label"] == "העלאת חלקים לערוץ האחסון"
    assert '"photo.jpg"' in last["text"] and "חלקים 3/3" in last["text"]
    assert activities[-1]["overall_percent"] == 100.0
    assert frames[-1].get("activity") is None  # nothing left running
    assert frames[-1]["job"]["status"] == "done"
