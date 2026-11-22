import httpx
import pytest

from tgvault import store
from tgvault.api import create_app

TOKEN = "s3cr3t"


@pytest.fixture()
def conn(tmp_path):
    return store.connect(tmp_path / "index.db")


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn):
    return create_app(
        conn=conn,
        token=TOKEN,
        accounts=[],
        dialogs_provider=lambda: [],
        transport_factory=None,
        master_key=None,
        approve=False,
    )


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


@pytest.mark.asyncio
async def test_vault_reports_nulls_on_fresh_db(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/vault", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body == {"initialized": False, "target_channel": None, "index_channel": None}


@pytest.mark.asyncio
async def test_vault_reports_stored_ids_after_init(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        init_resp = await client.post(
            "/api/init",
            headers=auth_headers(),
            json={
                "passphrase": "a-long-enough-passphrase",
                "target_channel": -100987654321,
                "index_channel": -100123456789,
            },
        )
        assert init_resp.status_code == 200

        resp = await client.get("/api/vault", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body == {
            "initialized": True,
            "target_channel": -100987654321,
            "index_channel": -100123456789,
        }


@pytest.mark.asyncio
async def test_vault_requires_token(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/vault")
        assert resp.status_code == 401
