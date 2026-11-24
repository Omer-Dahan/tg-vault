"""One chunk, one message, one charge: a retry after a lost reply adopts the message
the server already holds, and a cut download is charged only for the bytes it wrote."""
import asyncio
import hashlib
import os

import pytest

from tgvault import api, chunker, crypto, limits, parallel_download, restore, store
from tgvault.api import JobManager

from test_reconnect import FlakyTransport, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, Doc, CHUNK


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.01)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


@pytest.mark.asyncio
async def test_lost_reply_yields_one_message_one_charge_and_a_cut_download_charges_its_bytes(conn, tmp_path):
    data = os.urandom(CHUNK + 10)  # two chunks
    transport = FlakyTransport([Doc(1, data)])
    transport.drop_send_on = 2  # the second chunk is accepted, then the reply is lost
    transport.lose_reply = True
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=1)
    await asyncio.wait_for(manager._task, 10)
    assert manager.snapshot()["job"]["status"] == "done"

    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
    for plain in chunks:
        tag = crypto.chunk_tag(MASTER_KEY, hashlib.sha256(plain).hexdigest())
        assert list(transport.captions.values()).count(tag) == 1  # (a) one message per chunk
    assert len(transport.uploads) == 2
    sent = sum(len(p) for p in transport.uploads.values())
    day_bytes, day_messages = conn.execute("SELECT bytes, messages FROM usage_daily").fetchone()
    assert (day_bytes, day_messages) == (sent, 2)  # (b) charged once per chunk
    print(f"messages={len(transport.uploads)} uploaded_bytes={sent} charged={day_bytes}/{day_messages}")

    # (c) a parallel download cut after writing at a high offset
    scratch = tmp_path / "scratch.bin"
    written = 5000
    gate = asyncio.Event()

    async def fetch(offset, parts):
        if offset == 0:
            await gate.wait()  # never released: the cut ends the attempt
        else:
            yield b"x" * written  # lands at a 32 MiB offset, then the segment ends short

    settings = limits.Settings.load(conn)
    before = conn.execute("SELECT COALESCE(SUM(bytes), 0) FROM download_daily").fetchone()[0]
    assert before == len(data)  # the archive run charged its one download
    size = 64 * 1024 * 1024
    with pytest.raises(ConnectionError):
        async with limits.source_download(conn, settings, size, scratch):
            await parallel_download.download_ranges(
                fetch, size, scratch, part_size=32 * 1024 * 1024, parts_per_segment=1, workers=2)
    assert scratch.stat().st_size > size // 2  # the sparse file reports far more than was written
    charged = conn.execute("SELECT SUM(bytes) FROM download_daily").fetchone()[0] - before
    assert charged <= written  # (c)
    print(f"download charged={charged} written={written} st_size={scratch.stat().st_size}")

    # (d) the archive still restores the file with a matching hash
    class StorageView:
        async def download_media(self, message_id):
            return await transport.download_storage_media(message_id)

    rows = conn.execute("SELECT message_id, chunk_hash, idx FROM chunks ORDER BY idx").fetchall()
    entry = {"sha256": hashlib.sha256(data).hexdigest(),
             "chunks": [{"idx": r["idx"], "message_id": r["message_id"], "hash": r["chunk_hash"]} for r in rows]}
    out = await restore.restore_file(StorageView(), MASTER_KEY, entry, tmp_path / "out", 1)
    assert hashlib.sha256(out.read_bytes()).hexdigest() == entry["sha256"]
