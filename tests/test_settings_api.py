import httpx
import pytest

from tgvault import limits as limits_mod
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
        dialogs_provider=lambda: [],
        transport_factory=None,
        master_key=None,
        approve=True,
    )


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


DEFAULT_BODY = {
    "delay_min_s": 3.0,
    "delay_max_s": 8.0,
    "bytes_per_day": 20 * 1024 ** 3,
    "messages_per_day": 2000,
    "window_enabled": True,
    "window_start": "01:00",
    "window_end": "08:00",
    "flood_wait_max_s": 300,
}


@pytest.mark.asyncio
async def test_fresh_vault_returns_defaults(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/settings", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body["delay_min_s"] == 3.0
        assert body["bytes_per_day"] == 20 * 1024 ** 3
        assert body["usage_today"] == {"bytes": 0, "messages": 0}
        assert body["job"] == {"status": None}


@pytest.mark.asyncio
async def test_valid_put_round_trips(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        body = {**DEFAULT_BODY, "messages_per_day": 500, "window_start": "02:00"}
        resp = await client.put("/api/settings", headers=auth_headers(), json=body)
        assert resp.status_code == 200
        assert resp.json()["messages_per_day"] == 500
        assert resp.json()["window_start"] == "02:00"

        resp = await client.get("/api/settings", headers=auth_headers())
        assert resp.json()["messages_per_day"] == 500
        assert resp.json()["window_start"] == "02:00"


@pytest.mark.asyncio
async def test_out_of_range_put_is_rejected_and_changes_nothing(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        body = {**DEFAULT_BODY, "messages_per_day": 50000}
        resp = await client.put("/api/settings", headers=auth_headers(), json=body)
        assert resp.status_code == 400
        assert "מכסת" in resp.json()["detail"]

        resp = await client.get("/api/settings", headers=auth_headers())
        assert resp.json()["messages_per_day"] == 2000


@pytest.mark.asyncio
async def test_out_of_range_delay_is_rejected(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        body = {**DEFAULT_BODY, "delay_min_s": 0.1}
        resp = await client.put("/api/settings", headers=auth_headers(), json=body)
        assert resp.status_code == 400

        body = {**DEFAULT_BODY, "flood_wait_max_s": 5}
        resp = await client.put("/api/settings", headers=auth_headers(), json=body)
        assert resp.status_code == 400

        body = {**DEFAULT_BODY, "window_start": "25:99"}
        resp = await client.put("/api/settings", headers=auth_headers(), json=body)
        assert resp.status_code == 400


@pytest.mark.asyncio
async def test_usage_today_reflects_limits_charge(conn, client_factory):
    limits_mod.ensure_schema(conn)
    limits_mod.charge(conn, nbytes=1024, messages=3)
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/usage", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body["usage_today"] == {"bytes": 1024, "messages": 3}

        resp = await client.get("/api/settings", headers=auth_headers())
        assert resp.json()["usage_today"] == {"bytes": 1024, "messages": 3}


@pytest.mark.asyncio
async def test_download_cap_is_a_settings_field(conn, client_factory):
    from tgvault import limits
    default = limits.Settings.load(conn).download_bytes_per_day
    high = default * 3
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.put("/api/settings", headers=auth_headers(),
                                json={**DEFAULT_BODY, "download_bytes_per_day": high})
        assert resp.status_code == 200
        assert resp.json()["download_bytes_per_day"] == high
        resp = await client.get("/api/settings", headers=auth_headers())
        assert resp.json()["download_bytes_per_day"] == high
    assert limits.Settings.load(conn).download_bytes_per_day == high > default
