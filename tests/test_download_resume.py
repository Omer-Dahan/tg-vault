"""A download that fails continues from the bytes already on disk, charges each byte once,
and a file whose rounds gain nothing is abandoned with a reason."""
import hashlib
import os
from datetime import date

import pytest

from tgvault import archive
from test_reconnect import (  # noqa: F401
    DROP, FlakyTransport, Doc, conn, run_to_the_end, scalar,
)

ALIGN = 1024
SIZE = 10 * ALIGN


@pytest.fixture(autouse=True)
def small_parts(monkeypatch):
    monkeypatch.setattr(archive, "RESUME_ALIGN", ALIGN)


class ResumingTransport(FlakyTransport):
    def __init__(self, messages):
        super().__init__(messages)
        self.asked: list[tuple[int, int]] = []  # (message_id, offset) the transport was asked for
        self.cut_at: dict[int, list[int]] = {}  # message_id -> byte counts after which to drop

    async def download_media_to(self, message_id, path, offset=0):
        self._check()
        self.asked.append((message_id, offset))
        data = self.messages[message_id].data
        cuts = self.cut_at.get(message_id)
        if cuts:
            stop = cuts.pop(0)
            with path.open("r+b") as out:
                out.seek(offset)
                out.write(data[offset:stop])
            self._drop()
        with path.open("r+b") as out:
            out.seek(offset)
            out.write(data[offset:])
        self.completed_downloads.append(message_id)


def one_file():
    return [Doc(1, os.urandom(SIZE))]


def record_scratch_hash(monkeypatch):
    seen = []
    original = archive._store_locked

    def spy(conn, transport, path, *args, **kwargs):
        seen.append(hashlib.sha256(path.read_bytes()).hexdigest())
        return original(conn, transport, path, *args, **kwargs)
    monkeypatch.setattr(archive, "_store_locked", spy)
    return seen


@pytest.mark.asyncio
async def test_a_cut_download_asks_only_for_the_rest_and_charges_once(conn, monkeypatch):
    docs = one_file()
    transport = ResumingTransport(docs)
    transport.cut_at[1] = [6 * ALIGN]  # dropped at 60 percent
    hashes = record_scratch_hash(monkeypatch)
    manager = await run_to_the_end(conn, transport, count=1)

    assert manager.snapshot()["job"]["status"] == "done"
    assert transport.asked == [(1, 0), (1, 6 * ALIGN)]  # (a) only the remaining bytes
    charged = scalar(conn, "SELECT bytes FROM download_daily WHERE day = '%s'" % date.today().isoformat())
    assert charged == SIZE  # (b) once for the whole file, not failed attempt plus retry
    assert hashes == [hashlib.sha256(docs[0].data).hexdigest()]  # (d) the file is the source
    assert scalar(conn, "SELECT sha256 FROM files") == hashes[0]


@pytest.mark.asyncio
async def test_three_rounds_without_progress_abandon_the_file(conn):
    transport = ResumingTransport(one_file())
    transport.cut_at[1] = [0, 0, 0, 0, 0]  # every round ends with nothing on disk
    manager = await run_to_the_end(conn, transport, count=1)

    assert transport.asked == [(1, 0)] * archive.DOWNLOAD_STALL_ROUNDS  # (c) three rounds, no more
    row = conn.execute("SELECT message_id, reason FROM abandoned_downloads").fetchone()
    assert row["message_id"] == 1 and "gained no bytes" in row["reason"]
    assert scalar(conn, "SELECT COUNT(*) FROM files") == 0
    assert manager.snapshot()["job"]["status"] == "partial"  # never `done` over a missing file
