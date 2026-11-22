import hashlib

import pytest

from test_play_address import Clock, client_with_clock
from test_streaming import HEADERS, vault  # noqa: F401


def plaintext_files(root, original):
    """Every file under root that holds a window of the original bytes."""
    probe = original[1000:1064]
    return [p for p in root.rglob("*") if p.is_file() and probe in p.read_bytes()]


async def download(client, fid):
    issued = await client.post(f"/api/files/{fid}/download", headers=HEADERS)
    assert issued.status_code == 200
    return issued.json()["url"], await client.get(issued.json()["url"])


@pytest.mark.asyncio
async def test_download_matches_leaves_no_plaintext_and_repeats(vault, tmp_path):
    conn, transport, fid, original = vault
    async with client_with_clock(conn, transport, Clock()) as client:
        url, first = await download(client, fid)
        assert first.status_code == 200
        assert first.headers["content-disposition"].startswith("attachment")
        assert hashlib.sha256(first.content).digest() == hashlib.sha256(original).digest()  # (a)
        assert plaintext_files(tmp_path, original) == []  # (b) nothing decrypted under the data dir
        assert (await client.get(url)).status_code == 410  # the spent address serves nothing
        _, second = await download(client, fid)  # (c) a fresh address works again
        assert hashlib.sha256(second.content).digest() == hashlib.sha256(original).digest()
    assert conn.execute("SELECT COUNT(*) FROM files WHERE id = ?", (fid,)).fetchone()[0] == 1
