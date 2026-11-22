"""An open-ended play request is answered with a small window, never the whole file."""
import hashlib

import pytest

from tgvault import store, streaming
from test_partial_fetch import CHUNK, FILE_SIZE, KEY, MIB, VirtualChannel
from tgvault import crypto


def _setup(tmp_path):
    conn = store.connect(tmp_path / "index.db")
    n = -(-FILE_SIZE // CHUNK)
    sizes = [min(CHUNK, FILE_SIZE - i * CHUNK) for i in range(n)]
    hashes = [hashlib.sha256(bytes([i])).digest() for i in range(n)]
    conn.execute("INSERT INTO files (id, name, size, sha256, n_chunks, created_at) VALUES ('f','n',?,?,?,0)",
                 (FILE_SIZE, "0" * 64, n))
    for i in range(n):
        conn.execute("INSERT INTO chunks VALUES ('f',?,?,?,?,5)", (i, i + 1, hashes[i].hex(), sizes[i]))
    conn.commit()
    return conn, VirtualChannel(hashes, sizes), hashes


def _original(hashes, start, end):
    """The true plaintext span: the virtual channel serves zero bytes."""
    return bytes(end - start + 1)


async def _read(conn, ch, s, e):
    return b"".join([p async for p in streaming.stream_range(conn, ch, KEY, "f", s, e)])


def test_open_ended_range_is_a_small_window():
    s, e = streaming.parse_range("bytes=0-", FILE_SIZE, streaming.PLAY_WINDOW)
    print("window bytes:", e - s + 1, "of", FILE_SIZE)
    assert (s, e - s + 1) == (0, streaming.PLAY_WINDOW)
    assert e - s + 1 <= 8 * MIB and e - s + 1 < FILE_SIZE // 50
    assert streaming.parse_range(None, FILE_SIZE, streaming.PLAY_WINDOW) == (0, streaming.PLAY_WINDOW - 1)
    assert streaming.parse_range("bytes=0-", FILE_SIZE) == (0, FILE_SIZE - 1)


@pytest.mark.asyncio
async def test_window_hash_matches_original(tmp_path):
    conn, ch, hashes = _setup(tmp_path)
    s, e = streaming.parse_range("bytes=0-", FILE_SIZE, streaming.PLAY_WINDOW)
    got = await _read(conn, ch, s, e)
    assert hashlib.sha256(got).digest() == hashlib.sha256(_original(hashes, s, e)).digest()


@pytest.mark.asyncio
async def test_consecutive_windows_reassemble_whole_file(tmp_path):
    conn, ch, hashes = _setup(tmp_path)
    h, pos, windows = hashlib.sha256(), 0, 0
    while pos < FILE_SIZE:
        s, e = streaming.parse_range(f"bytes={pos}-", FILE_SIZE, streaming.PLAY_WINDOW)
        assert s == pos
        part = await _read(conn, ch, s, e)
        assert len(part) == e - s + 1
        h.update(part)
        pos, windows = e + 1, windows + 1
    assert pos == FILE_SIZE and windows == -(-FILE_SIZE // streaming.PLAY_WINDOW)
    assert h.digest() == hashlib.sha256(bytes(FILE_SIZE)).digest()


@pytest.mark.asyncio
async def test_mid_file_seek_fetches_only_its_window(tmp_path):
    conn, ch, _ = _setup(tmp_path)
    s, e = streaming.parse_range(f"bytes={150 * MIB}-", FILE_SIZE, streaming.PLAY_WINDOW)
    await _read(conn, ch, s, e)
    print("fetched:", ch.fetched)
    assert len(ch.fetched) == 1
    assert sum(ch.fetched.values()) <= streaming.PLAY_WINDOW + 2 * crypto.FRAME_SIZE * streaming.FRAMES_PER_READ
