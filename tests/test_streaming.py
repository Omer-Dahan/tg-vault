import hashlib
import os

import httpx
import pytest
from cryptography.exceptions import InvalidTag

from tgvault import chunker, crypto, store, streaming
from tgvault.api import create_app

TOKEN = "t"
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
PASSPHRASE_KEY = crypto.derive_master_key("pw", b"s" * 16, 1, 8, 1)
CHUNK = 2 * crypto.FRAME_SIZE + 1000          # a chunk is two full frames and a short third one
SIZE = 3 * CHUNK - 500                         # three chunks, the last one shorter
MAX_READ = streaming.FRAMES_PER_READ * (crypto.FRAME_SIZE + crypto.TAG_LEN)


class RangeTransport:
    """Storage channel fake that serves byte ranges and refuses whole-chunk downloads."""

    def __init__(self, blobs):
        self.blobs = blobs
        self.reads = []
        self.disconnected = 0

    async def send_file(self, data, filename, caption, *, channel=None):
        self.blobs[len(self.blobs) + 1] = data
        return len(self.blobs)

    async def download_storage_range(self, message_id, offset, length):
        self.reads.append((message_id, offset, length))
        return self.blobs[message_id][offset: offset + length]

    async def download_media(self, message_id):
        raise AssertionError("a ranged read must not download a whole chunk")

    async def disconnect(self):
        self.disconnected += 1


class WholeChunkTransport(RangeTransport):
    download_storage_range = None

    async def download_media(self, message_id):
        self.reads.append((message_id, 0, len(self.blobs[message_id])))
        return self.blobs[message_id]


@pytest.fixture()
async def vault(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    conn = store.connect(tmp_path / "index.db")
    original = os.urandom(SIZE)
    source = tmp_path / "source.mp4"
    source.write_bytes(original)
    transport = RangeTransport({})
    row = await store.store_file(conn, transport, source, PASSPHRASE_KEY, 7,
                                  facts={"media_kind": "video"})
    source.unlink()
    assert row["n_chunks"] == 3
    return conn, transport, row["id"], original


def client_for(conn, transport, *, master_key=PASSPHRASE_KEY):
    app = create_app(conn=conn, token=TOKEN, master_key=master_key, transport_factory=lambda chat=None: transport)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def play_url(client, fid):
    resp = await client.post(f"/api/files/{fid}/play", headers=HEADERS)
    assert resp.status_code == 200
    return resp.json()["url"]


def snapshot(root):
    return sorted(str(p) for p in root.rglob("*") if p.is_file())


@pytest.mark.asyncio
async def test_full_read_hashes_to_the_archived_original_with_bounded_reads(vault, tmp_path):
    conn, transport, fid, original = vault
    before = snapshot(tmp_path)
    async with client_for(conn, transport) as client:
        resp = await client.get(await play_url(client, fid))
    assert resp.status_code == 206  # a bare request is answered with a window; this file fits in one
    assert resp.headers["content-range"] == f"bytes 0-{SIZE - 1}/{SIZE}"
    assert resp.headers["accept-ranges"] == "bytes" and resp.headers["content-type"] == "video/mp4"
    assert int(resp.headers["content-length"]) == SIZE
    assert hashlib.sha256(resp.content).hexdigest() == conn.execute(
        "SELECT sha256 FROM files WHERE id = ?", (fid,)).fetchone()["sha256"]
    assert resp.content == original
    assert transport.reads and max(length for _, _, length in transport.reads) <= MAX_READ
    assert transport.disconnected == 1
    assert snapshot(tmp_path) == before  # no plaintext (or anything else) written to disk


@pytest.mark.asyncio
async def test_ranged_read_fetches_only_the_frame_it_needs(vault):
    conn, transport, fid, original = vault
    async with client_for(conn, transport) as client:
        resp = await client.get(await play_url(client, fid), headers={"Range": "bytes=100-199"})
    assert resp.status_code == 206
    assert resp.headers["content-range"] == f"bytes 100-199/{SIZE}"
    assert resp.content == original[100:200]
    assert transport.reads == [(1, crypto.HEADER_LEN, crypto.FRAME_SIZE + crypto.TAG_LEN)]


@pytest.mark.asyncio
@pytest.mark.parametrize("spec,start,end", [
    (f"bytes={CHUNK - 10}-{CHUNK + 9}", CHUNK - 10, CHUNK + 9),                       # across a chunk boundary
    (f"bytes={crypto.FRAME_SIZE - 5}-{crypto.FRAME_SIZE + 4}", crypto.FRAME_SIZE - 5, crypto.FRAME_SIZE + 4),  # frame boundary
    (f"bytes={CHUNK}-{CHUNK}", CHUNK, CHUNK),                                          # first byte of chunk 2
    (f"bytes={CHUNK - 1}-{CHUNK - 1}", CHUNK - 1, CHUNK - 1),                          # last byte of chunk 1
    (f"bytes={SIZE - 50}-", SIZE - 50, SIZE - 1),                                      # open ended
    ("bytes=-77", SIZE - 77, SIZE - 1),                                                # suffix
    (f"bytes=5-{SIZE * 3}", 5, SIZE - 1),                                              # end past the file
])
async def test_chunk_and_frame_boundary_reads_match_the_original(vault, spec, start, end):
    conn, transport, fid, original = vault
    async with client_for(conn, transport) as client:
        resp = await client.get(await play_url(client, fid), headers={"Range": spec})
    assert resp.status_code == 206
    assert resp.headers["content-range"] == f"bytes {start}-{end}/{SIZE}"
    assert resp.content == original[start: end + 1]


@pytest.mark.asyncio
async def test_unsatisfiable_range_is_416(vault):
    conn, transport, fid, _ = vault
    async with client_for(conn, transport) as client:
        resp = await client.get(await play_url(client, fid), headers={"Range": f"bytes={SIZE}-"})
    assert resp.status_code == 416 and resp.headers["content-range"] == f"bytes */{SIZE}"
    assert transport.reads == []


@pytest.mark.asyncio
async def test_transport_without_range_support_reads_one_chunk_at_a_time(vault):
    conn, transport, fid, original = vault
    whole = WholeChunkTransport(transport.blobs)
    async with client_for(conn, whole) as client:
        resp = await client.get(await play_url(client, fid), headers={"Range": f"bytes={CHUNK - 3}-{CHUNK + 2}"})
    assert resp.content == original[CHUNK - 3: CHUNK + 3]
    assert [m for m, _, _ in whole.reads] == [1, 2]


@pytest.mark.asyncio
async def test_locked_vault_refuses_without_touching_telegram(vault):
    conn, transport, fid, _ = vault
    async with client_for(conn, transport, master_key=None) as client:
        resp = await client.post(f"/api/files/{fid}/play", headers=HEADERS)
    assert resp.status_code == 409
    assert transport.reads == []


@pytest.mark.asyncio
async def test_unknown_id_is_404_and_a_missing_token_is_401(vault):
    conn, transport, fid, _ = vault
    async with client_for(conn, transport) as client:
        unknown = await client.post("/api/files/00000000-0000-0000-0000-000000000000/play", headers=HEADERS)
        anonymous = await client.post(f"/api/files/{fid}/play")
    assert unknown.status_code == 404
    assert anonymous.status_code == 401
    assert transport.reads == []


@pytest.mark.asyncio
async def test_damaged_chunk_fails_instead_of_returning_bad_bytes(vault):
    conn, transport, fid, _ = vault
    blob = bytearray(transport.blobs[1])
    blob[crypto.HEADER_LEN + 5] ^= 1
    transport.blobs[1] = bytes(blob)
    async with client_for(conn, transport) as client:
        with pytest.raises(InvalidTag):
            await client.get(await play_url(client, fid), headers={"Range": "bytes=0-9"})
    assert transport.disconnected == 1
