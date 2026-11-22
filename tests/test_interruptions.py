"""A kill, a power cut or a network drop at any point must leave the archive
resumable with no duplicate upload and no half-written local state."""
import base64
import os

import pytest

from tgvault import archive, chunker, limits, store

MASTER_KEY = b"\x11" * 32
SOURCE_CHAT = 100
TARGET_CHANNEL = 1
INDEX_CHANNEL = 2


class Message:
    def __init__(self, id, *, data=b"", out=True, raw_text="", size=None):
        self.id = id
        self.out = out
        self.data = data
        self.sender_id = None
        self.document = True
        self.video = True
        self.raw_text = raw_text
        self.file = type("F", (), {"size": size, "name": None, "ext": ".bin"})()


class ServerTransport:
    """Fake Telegram with a server side: what was accepted stays accepted even
    when the reply is lost, which is how a duplicate upload happens."""

    def __init__(self, sources: list[Message]):
        self.sources = {m.id: m for m in sources}
        self.server: dict[int, Message] = {}  # uploaded messages, by message id
        self.next_id = 5000
        self.accepted_chunks = 0
        self.downloads: list[int] = []
        self.manifests = 0
        # Hooks that simulate the interruption on the Nth call.
        self.lose_reply_on: int | None = None
        self.fail_download_on: int | None = None
        self.fail_manifest = False
        self.raises: type[BaseException] = ConnectionError
        self._sends = 0
        self._downloads = 0

    async def send_file(self, data, filename, caption, channel=None):
        if channel == INDEX_CHANNEL:
            if self.fail_manifest:
                raise self.raises("network drop")
            self.manifests += 1
            return 9000 + self.manifests
        self._sends += 1
        self.next_id += 1
        self.accepted_chunks += 1
        self.server[self.next_id] = Message(self.next_id, raw_text=caption, size=len(data))
        if self.lose_reply_on == self._sends:
            raise self.raises("reply lost after the server accepted the upload")
        return self.next_id

    async def download_media(self, message_id):
        return self.sources[message_id].data

    async def download_media_to(self, message_id, path):
        self._downloads += 1
        if self.fail_download_on == self._downloads:
            raise self.raises("network drop while downloading")
        self.downloads.append(message_id)
        path.write_bytes(self.sources[message_id].data)

    async def iter_messages(self, chat, min_id=None, max_id=None, search=None, **kwargs):
        if search is not None:
            for message in self.server.values():
                if search in message.raw_text:
                    yield message
            return
        for message in self.sources.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


@pytest.fixture()
def db_path(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    return tmp_path / "index.db"


def open_db(db_path):
    conn = store.connect(db_path)
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def sources(n=3):
    return [Message(i, data=os.urandom(4096)) for i in range(1, n + 1)]


async def run(conn, transport, job_id):
    return await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=3, range_size=2,
    )


def assert_consistent(conn, n_files):
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == n_files
    assert not conn.in_transaction
    # Every refcount equals the number of chunk rows that use the chunk.
    for row in conn.execute("SELECT chunk_hash, channel_id, refcount FROM chunk_store"):
        used = conn.execute(
            "SELECT COUNT(*) FROM chunks WHERE chunk_hash = ? AND channel_id = ?",
            (row["chunk_hash"], row["channel_id"]),
        ).fetchone()[0]
        assert row["refcount"] == used
    assert conn.execute("SELECT COUNT(*) FROM pending_uploads").fetchone()[0] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("exc", [ConnectionError, KeyboardInterrupt])
async def test_upload_accepted_but_never_recorded_is_not_sent_twice(db_path, exc):
    transport = ServerTransport(sources())
    transport.lose_reply_on = 2
    transport.raises = exc
    conn = open_db(db_path)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    with pytest.raises(exc):
        await run(conn, transport, job_id)
    assert transport.accepted_chunks == 2  # the second one reached the server unrecorded
    conn.close()

    # Power cut: the process is gone, a new one opens the same database file.
    conn = open_db(db_path)
    assert conn.execute("SELECT COUNT(*) FROM pending_uploads").fetchone()[0] == 1
    transport.lose_reply_on = None
    await run(conn, transport, job_id)

    assert transport.accepted_chunks == 3  # the orphan was adopted, not re-sent
    assert_consistent(conn, 3)
    assert {r["status"] for r in conn.execute("SELECT status FROM job_ranges")} == {"done"}


@pytest.mark.asyncio
async def test_kill_while_committing_a_file_leaves_no_partial_rows(db_path):
    transport = ServerTransport(sources())
    conn = open_db(db_path)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    real = archive.store_mod.store_file
    calls = {"n": 0}

    async def dying_store(*args, on_stored=None, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            def die(file_id):
                on_stored(file_id)  # writes the processed_messages row
                raise KeyboardInterrupt  # killed before the commit
            return await real(*args, on_stored=die, **kwargs)
        return await real(*args, on_stored=on_stored, **kwargs)

    archive.store_mod.store_file = dying_store
    try:
        with pytest.raises(KeyboardInterrupt):
            await run(conn, transport, job_id)
    finally:
        archive.store_mod.store_file = real

    assert not conn.in_transaction  # rolled back, nothing for a later commit to publish
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM processed_messages").fetchone()[0] == 1
    conn.close()

    conn = open_db(db_path)
    await run(conn, transport, job_id)
    assert transport.accepted_chunks == 3  # the chunk uploaded before the kill was reused
    assert_consistent(conn, 3)


@pytest.mark.asyncio
async def test_network_drop_while_downloading_the_source_resumes_clean(db_path):
    transport = ServerTransport(sources())
    transport.fail_download_on = 2
    conn = open_db(db_path)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    with pytest.raises(ConnectionError):
        await run(conn, transport, job_id)
    assert transport.accepted_chunks == 1
    assert_consistent(conn, 1)

    transport.fail_download_on = None
    await run(conn, transport, job_id)
    assert transport.accepted_chunks == 3
    assert transport.downloads == [1, 2, 3]  # message 1 was not fetched again
    assert_consistent(conn, 3)


@pytest.mark.asyncio
async def test_kill_after_a_file_committed_but_before_its_range_closed(db_path, monkeypatch):
    transport = ServerTransport(sources())
    conn = open_db(db_path)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)

    def die(*_args, **_kwargs):
        raise KeyboardInterrupt
    monkeypatch.setattr(archive, "complete_range", die)
    with pytest.raises(KeyboardInterrupt):
        await run(conn, transport, job_id)
    monkeypatch.undo()
    assert transport.accepted_chunks == 2  # range 1-2 finished its work, then died
    conn.close()

    conn = open_db(db_path)
    transport.downloads.clear()
    await run(conn, transport, job_id)
    assert transport.downloads == [3]  # 1 and 2 were already recorded
    assert transport.accepted_chunks == 3
    assert_consistent(conn, 3)
    assert {r["status"] for r in conn.execute("SELECT status FROM job_ranges")} == {"done"}


@pytest.mark.asyncio
async def test_network_drop_while_publishing_the_manifest_is_retried(db_path):
    transport = ServerTransport(sources())
    conn = open_db(db_path)
    store.meta_set(conn, "index_channel", str(INDEX_CHANNEL))
    store.meta_set(conn, "target_channel", str(TARGET_CHANNEL))
    store.meta_set(conn, "kdf_salt", base64.b64encode(b"s" * 16).decode())
    transport.fail_manifest = True
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    with pytest.raises(ConnectionError):
        await run(conn, transport, job_id)
    assert_consistent(conn, 3)  # every file is safe locally
    assert store.meta_get(conn, f"manifest_digest:{INDEX_CHANNEL}") is None
    assert {r["status"] for r in conn.execute("SELECT status FROM job_ranges")} != {"done"} \
        or conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()[0] != "done"

    transport.fail_manifest = False
    await run(conn, transport, job_id)
    assert transport.accepted_chunks == 3
    assert transport.manifests == 1
    assert store.meta_get(conn, f"manifest_digest:{INDEX_CHANNEL}") is not None
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()[0] == "done"
