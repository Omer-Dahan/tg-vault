import httpx
import pytest

from tgvault import chunker, store, limits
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
        self.filename = filename or f"m{id}.bin"
        self.data = data
        self.file_size = len(data)


class FakeTransport:
    def __init__(self, messages, *, chat=None, uploads=None):
        self._messages = {m.id: m for m in messages}
        self._uploads: dict[int, bytes] = uploads if uploads is not None else {}
        self.index_uploads = []
        self._next_upload_id = 5000
        self.sent_payloads = []
        self.chat = chat

    async def send_file(self, data: bytes, filename: str, caption: str, *, channel=None) -> int:
        if channel is not None:
            self.index_uploads.append((channel, data))
            return len(self.index_uploads)
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        self._uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        if message_id in self._uploads:
            return self._uploads[message_id]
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
    from tgvault import login as login_mod

    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    monkeypatch.setattr(login_mod, "SESSIONS_DIR", tmp_path / "sessions")
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn, *, transport_holder=None):
    shared_uploads: dict[int, bytes] = {}

    def transport_factory(chat=None):
        transport = FakeTransport(
            [
                FakeMessage(1, data=b"z" * 10, filename="a.bin"),
                FakeMessage(2, data=b"z" * 10, filename="b.bin"),
                FakeMessage(3, data=b"z" * 10, filename="c.bin"),
            ],
            chat=chat,
            uploads=shared_uploads,
        )
        if transport_holder is not None:
            transport_holder.append(transport)
        return transport

    return create_app(
        conn=conn,
        token=TOKEN,
        accounts=[],
        dialogs_provider=lambda: [],
        transport_factory=transport_factory,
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
async def test_unlock_before_init_returns_409(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/unlock", headers=auth_headers(), json={"passphrase": PASSPHRASE},
        )
        assert resp.status_code == 409


@pytest.mark.asyncio
async def test_wrong_passphrase_is_401_and_installs_nothing(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        await client.post(
            "/api/init", headers=auth_headers(),
            json={
                "passphrase": PASSPHRASE,
                "target_channel": TARGET_CHANNEL,
                "index_channel": INDEX_CHANNEL,
            },
        )
        # Simulate a restart: a fresh app with no master key, same conn.
        restarted = make_app(conn)
        async with client_factory(restarted) as restarted_client:
            resp = await restarted_client.post(
                "/api/unlock", headers=auth_headers(), json={"passphrase": "totally wrong passphrase"},
            )
            assert resp.status_code == 401
            assert resp.json()["detail"] == "סיסמה שגויה"
            assert restarted.state.master_key is None

            state = await restarted_client.get("/api/state", headers=auth_headers())
            assert state.json()["unlocked"] is False


@pytest.mark.asyncio
async def test_unlock_then_demo_reaches_fake_transport_with_source_chat(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        await client.post(
            "/api/init", headers=auth_headers(),
            json={
                "passphrase": PASSPHRASE,
                "target_channel": TARGET_CHANNEL,
                "index_channel": INDEX_CHANNEL,
            },
        )

    holder: list = []
    restarted = make_app(conn, transport_holder=holder)
    async with client_factory(restarted) as client:
        demo_before_unlock = await client.post(
            "/api/demo", headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert demo_before_unlock.status_code == 409
        assert "נעולה" in demo_before_unlock.json()["detail"]

        resp = await client.post(
            "/api/unlock", headers=auth_headers(), json={"passphrase": PASSPHRASE},
        )
        assert resp.status_code == 200
        assert resp.json() == {"ok": True}

        state = await client.get("/api/state", headers=auth_headers())
        assert state.json()["unlocked"] is True
        assert state.json()["initialized"] is True

        demo_resp = await client.post(
            "/api/demo", headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert demo_resp.status_code == 200
        assert demo_resp.json()["passed"] is True

    assert [t.chat for t in holder] == [SOURCE_CHAT, None]
    [(channel, _)] = holder[0].index_uploads
    assert channel == INDEX_CHANNEL


@pytest.mark.asyncio
async def test_legacy_unlock_requires_recovery_and_leaves_verifier_missing(conn, client_factory):
    store.meta_set(conn, "kdf_salt", "MDEyMzQ1Njc4OWFiY2RlZg==")
    app = make_app(conn)
    async with client_factory(app) as client:
        response = await client.post(
            "/api/unlock", headers=auth_headers(), json={"passphrase": PASSPHRASE},
        )
    assert response.status_code == 409
    assert "גרסה קודמת" in response.json()["detail"]
    assert app.state.master_key is None
    assert store.meta_get(conn, "kdf_check") is None
