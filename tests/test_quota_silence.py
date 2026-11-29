import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from telethon import types, utils
from telethon.sessions import StringSession

from tgvault import archive, dialogs, limits, store, telethon_io
from tgvault.api import create_app
from test_api import (
    ArchiveClock, FakeMessage, MASTER_KEY, SOURCE_CHAT, TOKEN,
    auth_headers, client_factory, conn, current_job,
)
from test_download_cleanup import plaintext_files


CHANNEL = -1000000000987
PEER = types.InputPeerChannel(987, 123)
SOURCE_BYTES = bytes(range(256)) * 5


class Telegram:
    """Record every call which could leave the real Telethon transport."""

    def __init__(self, monkeypatch, tmp_path, conn):
        self.calls = []
        self.sessions = []
        self.uploads = {}
        self.pool = telethon_io.SavedSessionPool(conn)
        self.path = tmp_path / "account.session"
        self.path.write_text("fake-key")
        monkeypatch.setenv("TGVAULT_API_ID", "1")
        monkeypatch.setenv("TGVAULT_API_HASH", "fake-hash")
        monkeypatch.setattr(telethon_io, "StringSession", str)
        monkeypatch.setattr(telethon_io, "TelegramClient", self.client)

    def client(self, *_args, **_kwargs):
        session = FakeClient(self)
        self.sessions.append(session)
        return session

    def transport(self, chat=None):
        return telethon_io.TelethonTransport.from_session_file(
            str(self.path), channel=CHANNEL, chat=chat, session_pool=self.pool,
        )


class FakeClient:
    def __init__(self, telegram):
        self.telegram = telegram
        self.connected = False
        self.calls = telegram.calls

    def is_connected(self):
        return self.connected

    async def connect(self):
        self.calls.append(("connect",))
        self.connected = True

    async def disconnect(self):
        self.connected = False

    async def get_me(self):
        self.calls.append(("get_me",))
        return SimpleNamespace(id=1)

    async def iter_dialogs(self):
        self.calls.append(("iter_dialogs",))
        yield SimpleNamespace(id=CHANNEL, input_entity=PEER, is_channel=True,
                              name="Storage", entity=None)

    async def get_dialogs(self, **kwargs):
        self.calls.append(("get_dialogs",))
        raise AssertionError("No dialog enumeration is needed to play a stored file")

    async def get_input_entity(self, chat):
        self.calls.append(("get_input_entity", chat))
        return PEER if chat == CHANNEL else chat

    async def iter_messages(self, chat, **kwargs):
        self.calls.append(("iter_messages", chat))
        yield FakeMessage(1, data=SOURCE_BYTES)

    async def get_messages(self, chat, *, ids):
        if isinstance(chat, types.InputPeerChannel):
            chat = utils.get_peer_id(chat)
        self.calls.append(("get_messages", chat))
        data = self.telegram.uploads[ids] if chat == CHANNEL else SOURCE_BYTES
        return SimpleNamespace(document=data, file=SimpleNamespace(size=len(data)))

    async def iter_download(self, document, **kwargs):
        self.calls.append(("iter_download",))
        start = kwargs["offset"]
        end = start + kwargs["limit"] * kwargs["request_size"]
        yield document[start:end]

    async def download_media(self, message, *, file, **kwargs):
        self.calls.append(("download_media",))
        if file is bytes:
            return message.document
        file.write(message.document)
        return file

    async def send_file(self, peer, buf, **kwargs):
        assert utils.get_peer_id(peer) == CHANNEL
        self.calls.append(("send_file", CHANNEL))
        next_id = len(self.telegram.uploads) + 1
        self.telegram.uploads[next_id] = buf.read()
        return SimpleNamespace(id=next_id)


@asynccontextmanager
async def watch_events(app):
    received = asyncio.Queue()
    sent = asyncio.Queue()
    received.put_nowait({"type": "http.request"})
    task = asyncio.create_task(app({
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
        "method": "GET", "path": "/api/events", "headers": [],
        "query_string": f"token={TOKEN}".encode(),
    }, received.get, sent.put))
    try:
        start = await asyncio.wait_for(sent.get(), 2)
        assert start["status"] == 200
        first = await asyncio.wait_for(sent.get(), 2)
        assert first["body"].startswith(b"data: ")
        yield task
    finally:
        received.put_nowait({"type": "http.disconnect"})
        await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_spent_download_quota_keeps_transport_silent_for_a_day(
    conn, client_factory, monkeypatch, tmp_path, caplog,
):
    caplog.set_level("INFO", logger="tgvault.ops")
    start = datetime(2026, 1, 5)
    clock = ArchiveClock(start)
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    with conn:
        conn.execute("INSERT INTO download_daily VALUES (?, ?)", (
            start.date().isoformat(), limits.Settings().bytes_per_day - len(SOURCE_BYTES),
        ))
    telegram = Telegram(monkeypatch, tmp_path, conn)
    cache = dialogs.DialogsCache(telegram.transport, storage_path=tmp_path / "dialogs.json")

    @asynccontextmanager
    async def telegram_lifespan():
        try:
            async with cache.lifespan():
                yield
        finally:
            await telegram.pool.close()

    app = create_app(
        conn=conn, token=TOKEN, approve=True, master_key=MASTER_KEY, wall_clock=clock,
        transport_factory=telegram.transport, dialogs_provider=cache.provider,
        dialogs_refresh=cache.refresh, telegram_lifespan=telegram_lifespan,
        thumbnail_dir=tmp_path / "thumbs",
    )
    manager = app.state.manager
    monkeypatch.setattr(manager, "_sleep_for_limit", clock.wait)
    scan = {"source_chat": SOURCE_CHAT, "min_id": 1, "max_id": 1}
    async with app.router.lifespan_context(app), client_factory(app) as client, watch_events(app) as sse:
        response = await client.post("/api/job/start", headers=auth_headers(),
                                     json={**scan, "target_channel": CHANNEL})
        assert response.status_code == 200
        await asyncio.wait_for(clock.waiting.wait(), 3)
        assert (await current_job(client))["status"] == "waiting"
        assert conn.execute("SELECT bytes FROM download_daily").fetchone()[0] == limits.Settings().bytes_per_day
        assert telegram.calls.count(("download_media",)) == 1
        assert telegram.calls[-1] == ("download_media",)
        assert not any(session.connected for session in telegram.sessions)
        telegram.calls.clear()
        caplog.clear()
        for hour in range(24):
            clock.advance(start + timedelta(hours=hour, minutes=59))
            for path in ("/api/state", "/api/files", "/api/dialogs", "/api/manifest-destinations", "/api/usage"):
                assert (await client.get(path, headers=auth_headers())).status_code == 200
            for path, body in (("/api/range/preview", scan), ("/api/dialogs/refresh", None)):
                response = await client.post(path, headers=auth_headers(), json=body)
                assert response.status_code == 429
            # The cache's independent startup/cadence path has the same gate.
            await cache._quiet_refresh()
            thumb = await client.get(
                "/api/files/00000000-0000-0000-0000-000000000001/thumbnail",
                headers=auth_headers(),
            )
            assert thumb.status_code == 404
            assert not sse.done()
            assert (await current_job(client))["status"] == "waiting"
            assert len(telegram.calls) == 0

        assert "telegram." not in caplog.text
        clock.advance(start + timedelta(days=1))
        await asyncio.wait_for(manager._task, 3)
        assert (await current_job(client))["status"] == "done"
        assert ("send_file", CHANNEL) in telegram.calls
        assert ("get_messages", SOURCE_CHAT) not in telegram.calls


@pytest.mark.asyncio
async def test_explicit_play_and_download_during_quota_read_only_storage(
    conn, client_factory, monkeypatch, tmp_path,
):
    telegram = Telegram(monkeypatch, tmp_path, conn)
    with archive._source_scratch() as source:
        source.write_bytes(SOURCE_BYTES)
        transport = telegram.transport()
        try:
            row = await store.store_file(
                conn, transport, source, MASTER_KEY, CHANNEL, facts={"media_kind": "video"},
            )
        finally:
            await transport.disconnect()

    with conn:
        conn.execute("INSERT INTO download_daily VALUES (?, ?)", (
            datetime.now().date().isoformat(), limits.Settings().bytes_per_day,
        ))
    telegram.calls.clear()
    app = create_app(conn=conn, token=TOKEN, master_key=MASTER_KEY, transport_factory=telegram.transport)
    async with client_factory(app) as client:
        assert (await client.get("/api/files", headers=auth_headers())).status_code == 200
        assert len(telegram.calls) == 0
        for action in ("play", "download"):
            ticket = await client.post(f"/api/files/{row['id']}/{action}", headers=auth_headers())
            assert ticket.status_code == 200
            assert len(telegram.calls) == 0
            stream = await client.get(ticket.json()["url"])
            assert stream.status_code == (206 if action == "play" else 200)
            assert stream.content == SOURCE_BYTES
            assert telegram.calls == [("connect",), ("get_messages", CHANNEL), ("iter_download",)]
            assert not any(session.connected for session in telegram.sessions)
            telegram.calls.clear()

    assert plaintext_files(tmp_path, SOURCE_BYTES) == []


def test_socket_drops_packet_queued_before_quota_was_spent(conn):
    client = telethon_io.TelegramClient(StringSession(), 1, "fake-hash")
    client.quota_check = lambda: limits.require_telegram(conn)
    connection = client._quota_connection("127.0.0.1", 443, 2, loggers=client._log)
    written = []
    connection._codec = SimpleNamespace(encode_packet=lambda data: data)
    connection._writer = SimpleNamespace(write=written.append)
    connection._send(b"before")
    assert written == [b"before"]

    settings = limits.Settings.load(conn)
    limits.charge(conn, nbytes=settings.bytes_per_day)
    with pytest.raises(ConnectionError):
        connection._send(b"queued")
    assert written == [b"before"]
