"""A small range in the middle of a huge file must read only the span asked for."""
import hashlib

import pytest

from tgvault import chunker, crypto, store, streaming

MIB = 1024 * 1024
FILE_SIZE = 300 * MIB
CHUNK = chunker.CHUNK_SIZE            # 64 MiB, the real storage size
KEY = crypto.derive_master_key("pw", b"s" * 16, 1, 8, 1)
STORED_FRAME = crypto.FRAME_SIZE + crypto.TAG_LEN


class VirtualChannel:
    """Serves ranges of chunks that are never materialised; counts bytes per message."""

    def __init__(self, hashes, sizes):
        self.hashes, self.sizes = hashes, sizes
        self.fetched = {}

    async def download_storage_range(self, message_id, offset, length):
        idx = message_id - 1
        self.fetched[message_id] = self.fetched.get(message_id, 0) + length
        content_hash = self.hashes[idx]
        aead = crypto.chunk_aead(KEY, content_hash)
        out = bytearray()
        pos = offset - crypto.HEADER_LEN
        assert pos % STORED_FRAME == 0, "reads must start on a frame boundary"
        f = pos // STORED_FRAME
        while len(out) < length:
            plain = bytes(min(crypto.FRAME_SIZE, self.sizes[idx] - f * crypto.FRAME_SIZE))
            out += aead.encrypt(crypto._nonce(f), plain, content_hash)
            f += 1
        return bytes(out[:length])

    async def download_media(self, message_id):
        raise AssertionError("whole chunk download")

    download_storage_media = download_media


@pytest.mark.asyncio
async def test_200_bytes_in_the_middle_of_300_mib_fetch_one_chunks_worth_at_most(tmp_path):
    conn = store.connect(tmp_path / "index.db")
    n_chunks = -(-FILE_SIZE // CHUNK)
    sizes = [min(CHUNK, FILE_SIZE - i * CHUNK) for i in range(n_chunks)]
    hashes = [hashlib.sha256(bytes([i])).digest() for i in range(n_chunks)]
    conn.execute("INSERT INTO files (id, name, size, sha256, n_chunks, created_at) VALUES ('f','n',?,?,?,0)",
                 (FILE_SIZE, "0" * 64, n_chunks))
    for i in range(n_chunks):
        conn.execute("INSERT INTO chunks VALUES ('f',?,?,?,?,5)", (i, i + 1, hashes[i].hex(), sizes[i]))
    conn.commit()
    channel = VirtualChannel(hashes, sizes)

    start = 150 * MIB + 12345
    got = b"".join([p async for p in streaming.stream_range(conn, channel, KEY, "f", start, start + 199)])

    total = sum(channel.fetched.values())
    print("measured bytes per chunk message:", channel.fetched, "total:", total)
    assert got == bytes(200)
    assert len(channel.fetched) == 1
    assert total <= CHUNK
    assert total < FILE_SIZE
    assert total <= streaming.FRAMES_PER_READ * STORED_FRAME
