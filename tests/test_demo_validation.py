import httpx
import pytest

from tgvault import chunker, store, limits
from tgvault.api import CHAT_NOT_FOUND_MESSAGE, create_app

TOKEN = "s3cr3t"
MASTER_KEY = b"\x22" * 32
SOURCE_CHAT = 8577981702
TARGET_CHANNEL = 2


class EntityNotFoundTransport:
    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        raise ValueError("Could not find the input entity for PeerUser(user_id=8577981702)")
        yield  # pragma: no cover - makes this an async generator

    async def send_file(self, data, filename, caption):
        raise AssertionError("should not be reached")

    async def download_media(self, message_id):
        raise AssertionError("should not be reached")


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn, transport):
    return create_app(
        conn=conn,
        token=TOKEN,
        accounts=[],
        dialogs_provider=lambda: [],
        transport_factory=lambda chat=None: transport,
        master_key=MASTER_KEY,
        approve=True,
    )


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


@pytest.mark.asyncio
async def test_demo_returns_400_on_missing_entity(conn, client_factory):
    app = make_app(conn, EntityNotFoundTransport())
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/demo",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert resp.status_code == 400
        assert resp.json()["detail"] == CHAT_NOT_FOUND_MESSAGE


@pytest.mark.asyncio
async def test_range_preview_returns_400_on_missing_entity(conn, client_factory):
    app = make_app(conn, EntityNotFoundTransport())
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/range/preview",
            headers=auth_headers(),
            json={"source_chat": SOURCE_CHAT, "min_id": 1, "max_id": 3},
        )
        assert resp.status_code == 400
        assert resp.json()["detail"] == CHAT_NOT_FOUND_MESSAGE
