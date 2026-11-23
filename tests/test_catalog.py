import httpx
import pytest

from tgvault import store
from tgvault.api import create_app

TOKEN = "t"
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
JPEG = b"\xff\xd8thumb\xff\xd9"


class ThumbTransport:
    def __init__(self, thumbs):
        self.thumbs = thumbs
        self.thumb_calls = []
        self.original_downloads = 0

    async def download_thumbnail(self, message_id):
        self.thumb_calls.append(message_id)
        return self.thumbs.get(message_id)

    async def download_media(self, message_id):
        self.original_downloads += 1
        raise AssertionError("the original must never be downloaded")

    async def download_media_to(self, message_id, path):
        self.original_downloads += 1
        raise AssertionError("the original must never be downloaded")


@pytest.fixture()
def conn(tmp_path):
    return store.connect(tmp_path / "index.db")


def add_file(conn, n, *, name=None, kind=None, source_msg_id="auto"):
    msg = n if source_msg_id == "auto" else source_msg_id
    fid = f"00000000-0000-0000-0000-{n:012d}"
    with conn:
        conn.execute(
            "INSERT INTO files (id, name, size, sha256, n_chunks, source_chat, source_msg_id, created_at, media_kind) "
            "VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)",
            (fid, name or str(n), 1000 + n, f"h{n}", -100 if msg is not None else None, msg, 1000 + n, kind),
        )
    return fid


def make_client(conn, tmp_path, transport=None, **kwargs):
    app = create_app(conn=conn, token=TOKEN, thumbnail_dir=tmp_path / "thumbs",
                     master_key=b"\x22" * 32,
                     transport_factory=(lambda chat=None: transport) if transport else None, **kwargs)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
async def test_listing_reports_name_size_type_timing_and_thumbnail_link(conn, tmp_path):
    fid = add_file(conn, 1, kind="video")
    add_file(conn, 2, source_msg_id=None)
    async with make_client(conn, tmp_path) as client:
        body = (await client.get("/api/files", headers=HEADERS)).json()
    assert body["total"] == 2
    newest, oldest = body["files"]
    assert newest["name"] == "2" and newest["type"] == "application/octet-stream"
    assert newest["thumbnail"] is None
    assert oldest == {
        "id": fid, "name": "1", "size": 1001, "type": "video/mp4",
        "archived_at": 1001, "source_chat": -100, "source_msg_id": 1,
        "kind": "video", "original_date": None, "duration": None, "width": None, "height": None,
        "thumbnail": f"/api/files/{fid}/thumbnail",
    }


@pytest.mark.asyncio
async def test_listing_pages_newest_first_without_gaps_or_repeats(conn, tmp_path):
    for n in range(1, 8):
        add_file(conn, n)
    seen = []
    async with make_client(conn, tmp_path) as client:
        first = (await client.get("/api/files?limit=3", headers=HEADERS)).json()
        assert (first["total"], first["offset"], first["next_offset"]) == (7, 0, 3)
        offset = 0
        while offset is not None:
            page = (await client.get(f"/api/files?limit=3&offset={offset}", headers=HEADERS)).json()
            seen += [f["name"] for f in page["files"]]
            offset = page["next_offset"]
        beyond = (await client.get("/api/files?offset=50", headers=HEADERS)).json()
        too_big = await client.get("/api/files?limit=100000", headers=HEADERS)
    assert seen == [str(n) for n in range(7, 0, -1)]
    assert beyond["files"] == [] and beyond["next_offset"] is None
    assert too_big.status_code == 400


@pytest.mark.asyncio
async def test_thumbnail_is_fetched_once_cached_and_never_downloads_the_original(conn, tmp_path):
    fid = add_file(conn, 5)
    transport = ThumbTransport({5: JPEG})
    async with make_client(conn, tmp_path, transport) as client:
        first = await client.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)
        second = await client.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)
    assert first.status_code == second.status_code == 200
    assert first.content == second.content == JPEG
    assert first.headers["content-type"] == "image/jpeg"
    assert transport.thumb_calls == [5]
    assert transport.original_downloads == 0
    assert not (tmp_path / "thumbs" / f"{fid}.jpg").exists()
    assert JPEG not in (tmp_path / "thumbs" / f"{fid}.enc").read_bytes()


@pytest.mark.asyncio
async def test_cached_thumbnail_survives_without_a_telegram_session(conn, tmp_path):
    fid = add_file(conn, 6)
    async with make_client(conn, tmp_path, ThumbTransport({6: JPEG})) as client:
        await client.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)
    async with make_client(conn, tmp_path) as offline:
        resp = await offline.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)
    assert resp.status_code == 200 and resp.content == JPEG


@pytest.mark.asyncio
async def test_a_message_without_preview_is_remembered_and_not_asked_again(conn, tmp_path):
    fid = add_file(conn, 7)
    transport = ThumbTransport({})
    async with make_client(conn, tmp_path, transport) as client:
        assert (await client.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)).status_code == 404
        assert (await client.get(f"/api/files/{fid}/thumbnail", headers=HEADERS)).status_code == 404
        listed = (await client.get("/api/files", headers=HEADERS)).json()
    assert transport.thumb_calls == [7]
    assert listed["files"][0]["thumbnail"] is None


@pytest.mark.asyncio
async def test_thumbnail_rejects_unknown_and_path_like_ids(conn, tmp_path):
    transport = ThumbTransport({})
    async with make_client(conn, tmp_path, transport) as client:
        unknown = await client.get("/api/files/00000000-0000-0000-0000-999999999999/thumbnail", headers=HEADERS)
        traversal = await client.get("/api/files/..%2F..%2Fetc/thumbnail", headers=HEADERS)
    assert unknown.status_code == 404 and traversal.status_code == 404
    assert transport.thumb_calls == []


@pytest.mark.asyncio
async def test_unauthenticated_requests_are_refused(conn, tmp_path):
    fid = add_file(conn, 8)
    transport = ThumbTransport({8: JPEG})
    async with make_client(conn, tmp_path, transport) as client:
        listing = await client.get("/api/files")
        wrong = await client.get("/api/files", headers={"Authorization": "Bearer nope"})
        thumb = await client.get(f"/api/files/{fid}/thumbnail")
        via_query = await client.get(f"/api/files/{fid}/thumbnail?token={TOKEN}")
    assert listing.status_code == wrong.status_code == thumb.status_code == 401
    assert via_query.status_code == 200
    assert transport.thumb_calls == [8]
