import pytest

from test_streaming import HEADERS, PASSPHRASE_KEY, SIZE, RangeTransport, play_url, vault  # noqa: F401
from tgvault.api import create_app

import httpx


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def client_with_clock(conn, transport, clock, ttl=60.0, master_key=PASSPHRASE_KEY):
    app = create_app(conn=conn, token="t", master_key=master_key, play_ttl=ttl, clock=clock,
                     transport_factory=lambda chat=None: transport)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
async def test_address_plays_until_it_expires_then_is_gone(vault):
    conn, transport, fid, original = vault
    clock = Clock()
    async with client_with_clock(conn, transport, clock, ttl=60) as client:
        issued = await client.post(f"/api/files/{fid}/play", headers=HEADERS)
        assert issued.json()["expires_in"] == 60
        url = issued.json()["url"]
        assert "token" not in url and "t" != url
        clock.now += 59
        alive = await client.get(url, headers={"Range": "bytes=0-9"})  # no bearer header needed
        assert alive.status_code == 206 and alive.content == original[:10]
        assert alive.headers["content-disposition"] == "inline"
        clock.now += 2
        reads = len(transport.reads)
        dead = await client.get(url)
        assert dead.status_code == 410
        assert len(transport.reads) == reads


@pytest.mark.asyncio
async def test_address_is_unguessable_per_issue_and_rejects_forgeries(vault):
    conn, transport, fid, _ = vault
    clock = Clock()
    async with client_with_clock(conn, transport, clock) as client:
        first, second = await play_url(client, fid), await play_url(client, fid)
        assert first != second
        forged = await client.get(first[:-3] + "xxx")
        guessed = await client.get(f"/api/play/{fid}")
    assert forged.status_code == 410 and guessed.status_code == 410
    assert transport.reads == []


@pytest.mark.asyncio
async def test_address_does_not_survive_a_new_session(vault):
    conn, transport, fid, _ = vault
    clock = Clock()
    async with client_with_clock(conn, transport, clock) as first_session:
        url = await play_url(first_session, fid)
    async with client_with_clock(conn, transport, clock) as restarted:
        assert (await restarted.get(url)).status_code == 410


@pytest.mark.asyncio
async def test_a_locked_vault_serves_no_address(vault):
    conn, transport, fid, _ = vault
    async with client_with_clock(conn, transport, Clock(), master_key=None) as client:
        assert (await client.get("/api/play/anything")).status_code == 409
    assert transport.reads == []


@pytest.mark.asyncio
async def test_download_is_refused_everywhere(vault):
    conn, transport, fid, _ = vault
    async with client_with_clock(conn, transport, Clock()) as client:
        direct = await client.get(f"/api/files/{fid}/content", headers=HEADERS)
        direct_qs = await client.get(f"/api/files/{fid}/content?token=t")
        url = await play_url(client, fid)
        with_flag = await client.get(url + "?download=1")
        navigated = await client.get(url, headers={"Sec-Fetch-Dest": "document"})
        playing = await client.get(url, headers={"Sec-Fetch-Dest": "video", "Range": "bytes=0-3"})
    assert direct.status_code == direct_qs.status_code == 403
    assert with_flag.status_code == navigated.status_code == 403
    assert "attachment" not in playing.headers["content-disposition"]
    assert playing.status_code == 206
    assert transport.reads and all(m == 1 for m, _, _ in transport.reads)  # only the one playing read hit storage


@pytest.mark.asyncio
async def test_non_media_files_get_no_address(tmp_path, monkeypatch):
    from tgvault import store

    conn = store.connect(tmp_path / "index.db")
    transport = RangeTransport({})
    src = tmp_path / "a.zip"
    src.write_bytes(b"x" * 100)
    row = await store.store_file(conn, transport, src, PASSPHRASE_KEY, 7, name="a.zip")
    async with client_with_clock(conn, transport, Clock()) as client:
        resp = await client.post(f"/api/files/{row['id']}/play", headers=HEADERS)
    assert resp.status_code == 415
