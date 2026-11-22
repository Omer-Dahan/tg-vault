import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pytest

from tgvault import archive, chunker, limits, store
from tgvault.api import create_app
from test_archive import FakeSourceTransport

MASTER_KEY = b"\x22" * 32
SOURCE_CHAT = -1001234
TARGET_CHANNEL = 1
HEADERS = {"Authorization": "Bearer t"}
SENT = datetime(2021, 3, 4, 5, 6, 7, tzinfo=timezone.utc)


class SourceMessage:
    def __init__(self, id, data, *, video=False, photo=False, date=SENT, file=None):
        self.id = id
        self.out = True
        self.sender_id = None
        self.data = data
        self.date = date
        self.video = video
        self.photo = photo
        self.document = None if photo else True
        self.file = file
        self.filename = getattr(file, "name", None)


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


async def archive_messages(conn, messages):
    transport = FakeSourceTransport(messages)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
        master_key=MASTER_KEY, min_id=1, max_id=100,
        settings=limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0,
                                 media_types="photo,video,document"),
    )


def client(conn, tmp_path):
    app = create_app(conn=conn, token="t", thumbnail_dir=tmp_path / "thumbs")
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
async def test_archive_stores_the_source_facts_and_the_api_returns_them(conn, tmp_path):
    clip = SimpleNamespace(name="clip.mp4", ext=".mp4", size=11, duration=12.5, width=1920, height=1080)
    picture = SimpleNamespace(name="pic.jpg", ext=".jpg", size=9, duration=None, width=640, height=480)
    await archive_messages(conn, [
        SourceMessage(7, b"video-bytes", video=True, file=clip),
        SourceMessage(8, b"photo-byte", photo=True, file=picture),
    ])

    row = conn.execute("SELECT * FROM files WHERE source_msg_id = 7").fetchone()
    assert (row["original_date"], row["media_kind"], row["duration"], row["width"], row["height"]) == (
        int(SENT.timestamp()), "video", 12.5, 1920, 1080)
    assert (row["source_chat"], row["source_msg_id"]) == (SOURCE_CHAT, 7)

    async with client(conn, tmp_path) as http:
        files = {f["source_msg_id"]: f for f in (await http.get("/api/files", headers=HEADERS)).json()["files"]}
    assert files[7]["kind"] == "video"
    assert files[7]["original_date"] == int(SENT.timestamp())
    assert files[7]["source_chat"] == SOURCE_CHAT
    assert (files[7]["duration"], files[7]["width"], files[7]["height"]) == (12.5, 1920, 1080)
    assert files[8]["kind"] == "photo"
    assert (files[8]["duration"], files[8]["width"], files[8]["height"]) == (None, 640, 480)


@pytest.mark.asyncio
async def test_a_message_without_media_details_stores_nulls_not_guesses(conn):
    await archive_messages(conn, [SourceMessage(3, b"plain", date=None)])
    row = conn.execute("SELECT * FROM files").fetchone()
    assert row["media_kind"] == "document"
    assert (row["original_date"], row["duration"], row["width"], row["height"]) == (None, None, None, None)


def test_message_facts_ignores_non_numeric_attributes():
    message = SimpleNamespace(date=SENT, document=True, file=SimpleNamespace(duration="x", width=True, height=None))
    facts = archive.message_facts(message)
    assert facts == {"original_date": int(SENT.timestamp()), "media_kind": "document",
                     "duration": None, "width": None, "height": None}


OLD_SCHEMA = """
CREATE TABLE files (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL,
    n_chunks INTEGER NOT NULL, source_chat INTEGER, source_msg_id INTEGER, created_at INTEGER NOT NULL
);
"""


@pytest.mark.asyncio
async def test_rows_from_before_the_facts_existed_migrate_and_fall_back(tmp_path):
    db = tmp_path / "old.db"
    legacy = sqlite3.connect(db)
    legacy.executescript(OLD_SCHEMA)
    legacy.execute("INSERT INTO files VALUES ('00000000-0000-0000-0000-000000000001', 'old.mp4', 5, 'h1', 1, -100, 4, 500)")
    legacy.execute("INSERT INTO files VALUES ('00000000-0000-0000-0000-000000000002', 'old.pdf', 5, 'h2', 1, NULL, NULL, 400)")
    legacy.commit()
    legacy.close()

    conn = store.connect(db)
    store.connect(db).close()  # opening twice must not fail on the existing columns
    async with client(conn, tmp_path) as http:
        files = (await http.get("/api/files", headers=HEADERS)).json()["files"]
    video, document = files
    assert (video["kind"], document["kind"]) == ("document", "document")
    assert sorted((video["name"], document["name"])) == ["1", "2"]  # source names are replaced by numbers
    for old in files:
        assert (old["original_date"], old["duration"], old["width"], old["height"]) == (None, None, None, None)
    assert video["archived_at"] == 500 and video["source_chat"] == -100 and video["source_msg_id"] == 4
