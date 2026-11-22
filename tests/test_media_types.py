import httpx
import pytest

from tgvault import archive, chunker, limits, store, telethon_io
from tgvault.api import create_app
from test_archive import FakeMessage, FakeSourceTransport, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL

TOKEN = "s3cr3t"
KINDS = ["photo", "video", "audio", "voice", "document"]


class MediaMessage(FakeMessage):
    """A source message carrying exactly one media kind (or none)."""

    def __init__(self, id, kind, *, out=True):
        super().__init__(id, out=out, data=bytes([id]) * 10, document=kind is not None)
        self.video = None
        for name in ("photo", "video", "audio", "voice"):
            setattr(self, name, True if name == kind else None)
        if kind is None:
            self.document = None


class RecordingTransport(FakeSourceTransport):
    def __init__(self, messages):
        super().__init__(messages)
        self.iter_kwargs: list[dict] = []

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        self.iter_kwargs.append(kwargs)
        async for message in super().iter_messages(chat, min_id=min_id, max_id=max_id, **kwargs):
            yield message


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    return store.connect(tmp_path / "index.db")


def messages():
    # ids 1..5 are one of each kind, 6 has no media, 7 is a peer's photo
    msgs = [MediaMessage(i, kind) for i, kind in enumerate(KINDS, start=1)]
    return msgs + [MediaMessage(6, None), MediaMessage(7, "photo", out=False)]


async def run(conn, transport, **settings):
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0, **settings).save(conn)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=7,
    )
    assert result["status"] == "done"


def test_default_is_photos_and_videos(conn):
    assert limits.Settings.load(conn).media_kinds == {"photo", "video"}


@pytest.mark.asyncio
async def test_default_archives_photos_and_videos_only(conn):
    transport = RecordingTransport(messages())
    await run(conn, transport)
    assert sorted(transport.downloaded_ids) == [1, 2]
    assert transport.iter_kwargs[0]["media_kinds"] == {"photo", "video"}


@pytest.mark.asyncio
@pytest.mark.parametrize("index,kind", list(enumerate(KINDS, start=1)))
async def test_each_choice_archives_only_that_kind(conn, index, kind):
    transport = RecordingTransport(messages())
    await run(conn, transport, media_types=kind)
    assert transport.downloaded_ids == [index]
    rows = conn.execute("SELECT source_msg_id FROM files").fetchall()
    assert [r["source_msg_id"] for r in rows] == [index]


@pytest.mark.asyncio
async def test_a_mixed_choice_archives_each_chosen_kind(conn):
    transport = RecordingTransport(messages())
    await run(conn, transport, media_types="audio,voice")
    assert sorted(transport.downloaded_ids) == [3, 4]


@pytest.mark.asyncio
async def test_unwanted_kinds_are_skipped_before_any_download(conn):
    """The transport hands over every message (as it does for mixes with no
    server-side filter); the unwanted ones must still never be downloaded."""
    transport = RecordingTransport(messages())
    await run(conn, transport, media_types="photo")
    assert transport.downloaded_ids == [1]
    assert transport.send_count == 1


def test_telegram_server_filter_matches_the_choice():
    f = telethon_io._server_filter
    assert f({"photo", "video"}) is telethon_io.types.InputMessagesFilterPhotoVideo
    assert f({"photo"}) is telethon_io.types.InputMessagesFilterPhotos
    assert f({"video"}) is telethon_io.types.InputMessagesFilterVideo
    assert f({"audio"}) is telethon_io.types.InputMessagesFilterMusic
    assert f({"voice"}) is telethon_io.types.InputMessagesFilterVoice
    assert f({"document"}) is telethon_io.types.InputMessagesFilterDocument
    assert f({"audio", "voice"}) is None
    assert f(None) is None


BODY = {
    "delay_min_s": 3.0, "delay_max_s": 8.0, "bytes_per_day": 20 * 1024 ** 3,
    "messages_per_day": 2000, "window_enabled": True, "window_start": "01:00",
    "window_end": "08:00", "flood_wait_max_s": 300,
}


@pytest.mark.asyncio
async def test_settings_api_reads_and_saves_the_media_choice(conn):
    app = create_app(conn=conn, token=TOKEN, dialogs_provider=lambda: [],
                     transport_factory=None, master_key=None, approve=True)
    headers = {"Authorization": f"Bearer {TOKEN}"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/api/settings", headers=headers)).json()["media_types"] == ["photo", "video"]

        saved = await client.put("/api/settings", headers=headers,
                                 json={**BODY, "media_types": ["voice", "audio", "voice"]})
        assert saved.status_code == 200
        assert saved.json()["media_types"] == ["audio", "voice"]
        assert limits.Settings.load(conn).media_kinds == {"audio", "voice"}

        # a body without the field keeps the saved choice
        kept = await client.put("/api/settings", headers=headers, json=BODY)
        assert kept.json()["media_types"] == ["audio", "voice"]

        for bad in ([], ["gif"]):
            resp = await client.put("/api/settings", headers=headers, json={**BODY, "media_types": bad})
            assert resp.status_code == 400
