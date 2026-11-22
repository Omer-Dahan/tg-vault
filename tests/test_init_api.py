import asyncio

import httpx
import pytest

from tgvault import chunker, manifest, store
from tgvault.api import create_app

TOKEN = "s3cr3t"
SOURCE_CHAT = 200
TARGET_CHANNEL = 2
INDEX_CHANNEL = 3
PASSPHRASE = "a very long passphrase"


class FakeMessage:
    def __init__(self, id, *, out=True, data=b"", sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = True
        self.video = True
        self.filename = filename or f"m{id}.bin"
        self.data = data
        self.file_size = len(data)


class FakeTransport:
    def __init__(self, messages):
        self._messages = {m.id: m for m in messages}
        self.index_uploads = []
        self._next_upload_id = 5000
        self.sent_payloads = []
        self.uploads = {}

    async def send_file(self, data: bytes, filename: str, caption: str, *, channel=None) -> int:
        if channel is not None:
            self.index_uploads.append((channel, data))
            return len(self.index_uploads)
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        self.uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        if message_id in self.uploads:
            return self.uploads[message_id]
        await asyncio.sleep(0.01)
        return self._messages[message_id].data

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    return store.connect(tmp_path / "index.db")


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn, *, transport=None):
    return create_app(
        conn=conn,
        token=TOKEN,
        dialogs_provider=lambda: [],
        transport_factory=(lambda chat=None: transport) if transport is not None else None,
        master_key=None,
        approve=True,
    )


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


@pytest.mark.asyncio
async def test_fresh_vault_reports_not_initialized(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/init/status", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body["initialized"] is False
        assert body["has_session"] is False


@pytest.mark.asyncio
async def test_init_writes_meta_and_lets_a_job_start(conn, client_factory):
    transport = FakeTransport([FakeMessage(1, data=b"z" * 10)])
    app = make_app(conn, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/init",
            headers=auth_headers(),
            json={
                "passphrase": PASSPHRASE,
                "target_channel": TARGET_CHANNEL,
                "index_channel": INDEX_CHANNEL,
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"ok": True}

        resp = await client.get("/api/init/status", headers=auth_headers())
        assert resp.json()["initialized"] is True

    for key in ("kdf_salt", "kdf_t", "kdf_m", "kdf_p", "target_channel", "index_channel"):
        assert store.meta_get(conn, key) is not None
    assert store.meta_get(conn, "target_channel") == str(TARGET_CHANNEL)
    assert store.meta_get(conn, "index_channel") == str(INDEX_CHANNEL)

    store.meta_set(conn, "settings.window_enabled", "0")
    manager = app.state.manager
    snapshot = manager.start(
        source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=1,
    )
    assert snapshot["job"]["status"] == "running"
    while manager.snapshot()["job"]["status"] == "running":
        await asyncio.sleep(0.01)
    assert manager.snapshot()["job"]["status"] == "done"
    [(channel, snapshot)] = transport.index_uploads
    assert channel == INDEX_CHANNEL
    assert len(manifest.open_manifest(snapshot, PASSPHRASE)[0]["files"]) == 1


@pytest.mark.asyncio
async def test_second_init_returns_409(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        body = {
            "passphrase": PASSPHRASE,
            "target_channel": TARGET_CHANNEL,
            "index_channel": INDEX_CHANNEL,
        }
        resp = await client.post("/api/init", headers=auth_headers(), json=body)
        assert resp.status_code == 200

        resp = await client.post("/api/init", headers=auth_headers(), json=body)
        assert resp.status_code == 409


@pytest.mark.asyncio
async def test_short_passphrase_returns_400_and_writes_nothing(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/init",
            headers=auth_headers(),
            json={
                "passphrase": "short",
                "target_channel": TARGET_CHANNEL,
                "index_channel": INDEX_CHANNEL,
            },
        )
        assert resp.status_code == 400

    assert store.meta_get(conn, "kdf_salt") is None
    assert store.meta_get(conn, "target_channel") is None


@pytest.mark.asyncio
async def test_missing_channel_returns_400_and_writes_nothing(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/init",
            headers=auth_headers(),
            json={"passphrase": PASSPHRASE, "target_channel": TARGET_CHANNEL},
        )
        assert resp.status_code == 400

    assert store.meta_get(conn, "kdf_salt") is None


def test_dialogs_provider_returns_empty_with_no_session(tmp_path):
    from tgvault import dialogs as dialogs_mod

    cache = dialogs_mod.DialogsCache(lambda: None, storage_path=tmp_path / "dialogs.json")
    assert cache.provider() == []
