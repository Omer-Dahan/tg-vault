import os

import pytest

from tgvault import chunker, demo, store, limits

MASTER_KEY = b"\x22" * 32
SOURCE_CHAT = 200
TARGET_CHANNEL = 2


class FakeMessage:
    def __init__(self, id, *, out, data=b"", document=True, sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.filename = filename or f"m{id}.bin"
        self.data = data


class FakeTransport:
    """Shares one message_id space between source messages and uploaded
    chunks, same as a single real Telegram client would: downloading a
    chunk's message_id reads back the payload this same fake sent."""

    def __init__(self, messages: list[FakeMessage]):
        self._messages = {m.id: m for m in messages}
        self._uploads: dict[int, bytes] = {}
        self._next_upload_id = 5000
        self.sent_payloads: list[bytes] = []
        self.downloaded_ids: list[int] = []

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        self._uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        self.downloaded_ids.append(message_id)
        if message_id in self._uploads:
            return self._uploads[message_id]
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
async def test_demo_archives_exactly_three_files_and_all_verify(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size), filename="a.bin"),
        FakeMessage(2, out=True, data=os.urandom(chunk_size), filename="b.bin"),
        FakeMessage(3, out=True, data=os.urandom(chunk_size), filename="c.bin"),
        # A 4th out=True document present in range must be left for the full run.
        FakeMessage(4, out=True, data=os.urandom(chunk_size), filename="d.bin"),
    ]
    transport = FakeTransport(messages)

    report = await demo.run_demo(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=4,
    )

    assert len(report["files"]) == 3
    assert {f["name"] for f in report["files"]} == {"a.bin", "b.bin", "c.bin"}
    assert all(f["sha256_match"] for f in report["files"])
    assert all(f["chunks"] >= 1 for f in report["files"])
    assert all(f["elapsed_seconds"] >= 0 for f in report["files"])
    assert report["passed"] is True
    assert demo.is_demo_passed(conn, SOURCE_CHAT) is True
    assert 4 not in transport.downloaded_ids


@pytest.mark.asyncio
async def test_full_run_refused_until_demo_passes(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size)),
        FakeMessage(2, out=True, data=os.urandom(chunk_size)),
        FakeMessage(3, out=True, data=os.urandom(chunk_size)),
    ]
    transport = FakeTransport(messages)

    with pytest.raises(demo.DemoNotPassedError):
        await demo.start_full_run(
            conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
            master_key=MASTER_KEY, min_id=1, max_id=3,
        )

    await demo.run_demo(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=3,
    )
    assert demo.is_demo_passed(conn, SOURCE_CHAT) is True

    job_id = await demo.start_full_run(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=3,
    )
    assert job_id

    files = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [f["source_msg_id"] for f in files] == [1, 2, 3]


@pytest.mark.asyncio
async def test_demo_does_not_pass_with_fewer_than_three_files(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, out=True, data=os.urandom(chunk_size))]
    transport = FakeTransport(messages)

    report = await demo.run_demo(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=1,
    )

    assert len(report["files"]) == 1
    assert report["passed"] is False
    assert demo.is_demo_passed(conn, SOURCE_CHAT) is False

    with pytest.raises(demo.DemoNotPassedError):
        await demo.start_full_run(
            conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
            master_key=MASTER_KEY, min_id=1, max_id=1,
        )


class SizedMessage(FakeMessage):
    def __init__(self, id, size, **kwargs):
        super().__init__(id, out=True, data=os.urandom(size), **kwargs)
        self.file_size = size


@pytest.mark.asyncio
async def test_demo_picks_small_files_first_and_streams_downloads_to_disk(conn):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        SizedMessage(1, chunk_size * 4, filename="huge.bin"),
        SizedMessage(2, 300, filename="small2.bin"),
        SizedMessage(3, chunk_size * 2, filename="mid.bin"),
        SizedMessage(4, 100, filename="small1.bin"),
        SizedMessage(5, 500, filename="small3.bin"),
    ]
    transport = FakeTransport(messages)
    streamed = []

    async def download_media_to(message_id, path):
        streamed.append(message_id)
        path.write_bytes(transport._messages[message_id].data)

    transport.download_media_to = download_media_to

    report = await demo.run_demo(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=5,
    )

    assert [f["name"] for f in report["files"]] == ["small1.bin", "small2.bin", "small3.bin"]
    assert streamed == [4, 2, 5]
    assert 1 not in transport.downloaded_ids and 3 not in transport.downloaded_ids
    assert report["passed"] is True


class WideRangeTransport(FakeTransport):
    """A hundred-thousand-wide range of out=True documents, produced lazily so
    the test can see how far the demo read before it started real work."""

    def __init__(self):
        super().__init__([])
        self.yielded = 0
        self.yielded_at_first_download = None
        self.data = b"x" * 1024

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for message_id in range(max_id, min_id - 1, -1):
            self.yielded += 1
            yield FakeMessage(message_id, out=True, data=self.data)

    async def download_media(self, message_id):
        if self.yielded_at_first_download is None:
            self.yielded_at_first_download = self.yielded
        if message_id in self._uploads:
            return self._uploads[message_id]
        return self.data


@pytest.mark.asyncio
async def test_hundred_thousand_wide_range_does_not_scan_before_first_file(conn):
    from tgvault.progress import ProgressTracker

    transport = WideRangeTransport()
    progress = ProgressTracker(lambda: None)
    progress.start("demo", total_files=demo.DEMO_FILE_LIMIT)

    report = await demo.run_demo(
        conn, transport, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=100_000, progress=progress,
    )

    assert transport.yielded_at_first_download is not None
    assert transport.yielded_at_first_download <= demo.DEMO_SCAN_LIMIT
    assert transport.yielded <= demo.DEMO_SCAN_LIMIT
    assert len(report["files"]) == demo.DEMO_FILE_LIMIT
    snapshot = progress.snapshot()
    assert len(snapshot["picked"]) == demo.DEMO_FILE_LIMIT
    assert "נבחרו 3 קבצים" in snapshot["text"]
