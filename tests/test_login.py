import os
import stat

import httpx
import pytest

from tgvault import store
from tgvault.api import create_app
from tgvault.login import LoginError, LoginManager, SessionPasswordNeededError

TOKEN = "s3cr3t"
MASTER_KEY = b"\x33" * 32


class FakeLoginClient:
    """In-memory stand-in for Telethon's TelegramClient during login."""

    def __init__(self, session_path, *, correct_code="12345", needs_password=False,
                 correct_password="hunter2"):
        self.session_path = session_path
        self.correct_code = correct_code
        self.needs_password = needs_password
        self.correct_password = correct_password
        self.connected = False
        self.password_stage = False

    async def connect(self):
        self.connected = True

    async def send_code_request(self, phone):
        self.phone = phone

    async def sign_in(self, phone=None, code=None, password=None):
        if password is not None:
            if password != self.correct_password:
                raise ValueError("SESSION_PASSWORD_INVALID")
            self.password_stage = False
            return
        if code != self.correct_code:
            raise ValueError("PHONE_CODE_INVALID")
        if self.needs_password and not self.password_stage:
            self.password_stage = True
            raise SessionPasswordNeededError()

    def session_string(self):
        return "fake-session-bytes"

    async def disconnect(self):
        self.connected = False


def make_factory(**kwargs):
    made = {}

    def factory(session_path):
        client = FakeLoginClient(session_path, **kwargs)
        made["client"] = client
        return client

    factory.made = made
    return factory


@pytest.mark.asyncio
async def test_full_wizard_no_2fa_writes_session_mode_0600(tmp_path):
    factory = make_factory()
    manager = LoginManager(factory, sessions_dir=tmp_path)

    started = await manager.start("acc1", "+15551234")
    assert started["status"] == "code_sent"
    login_id = started["login_id"]

    result = await manager.submit_code(login_id, "12345")
    assert result["status"] == "done"
    assert result["name"] == "acc1"

    session_path = tmp_path / "acc1.session"
    assert session_path.exists()
    assert session_path.read_text() == "fake-session-bytes"
    mode = stat.S_IMODE(os.stat(session_path).st_mode)
    assert mode == 0o600


@pytest.mark.asyncio
async def test_wizard_with_2fa_requires_password(tmp_path):
    factory = make_factory(needs_password=True)
    manager = LoginManager(factory, sessions_dir=tmp_path)

    started = await manager.start("acc2", "+15559999")
    login_id = started["login_id"]

    result = await manager.submit_code(login_id, "12345")
    assert result["status"] == "password_needed"

    session_path = tmp_path / "acc2.session"
    assert not session_path.exists()

    result = await manager.submit_password(login_id, "hunter2")
    assert result["status"] == "done"
    assert session_path.exists()


@pytest.mark.asyncio
async def test_wrong_code_raises_without_writing_session(tmp_path):
    factory = make_factory()
    manager = LoginManager(factory, sessions_dir=tmp_path)

    started = await manager.start("acc3", "+15550000")
    login_id = started["login_id"]

    with pytest.raises(LoginError):
        await manager.submit_code(login_id, "00000")

    session_path = tmp_path / "acc3.session"
    assert not session_path.exists()

    # the pending login is gone, so retrying it is also an error
    with pytest.raises(LoginError):
        await manager.submit_code(login_id, "12345")


def make_app(conn, *, login_factory=None, sessions_dir=None, approve=True):
    return create_app(
        conn=conn,
        token=TOKEN,
        master_key=MASTER_KEY,
        approve=approve,
        login_client_factory=login_factory,
        sessions_dir=sessions_dir,
    )


@pytest.fixture()
def conn(tmp_path):
    return store.connect(tmp_path / "index.db")


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


@pytest.mark.asyncio
async def test_api_wizard_three_steps(conn, client_factory, tmp_path):
    factory = make_factory()
    app = make_app(conn, login_factory=factory, sessions_dir=tmp_path)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/login/start", json={"name": "api-acc", "phone": "+15551111"},
            headers=auth_headers(),
        )
        assert resp.status_code == 200
        login_id = resp.json()["login_id"]
        assert resp.json()["status"] == "code_sent"

        resp = await client.post(
            "/api/login/code", json={"login_id": login_id, "code": "12345"},
            headers=auth_headers(),
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "done"

    session_path = tmp_path / "api-acc.session"
    assert session_path.exists()
    assert stat.S_IMODE(os.stat(session_path).st_mode) == 0o600


@pytest.mark.asyncio
async def test_api_wrong_code_returns_400_without_session(conn, client_factory, tmp_path):
    factory = make_factory()
    app = make_app(conn, login_factory=factory, sessions_dir=tmp_path)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/login/start", json={"name": "bad-acc", "phone": "+15552222"},
            headers=auth_headers(),
        )
        login_id = resp.json()["login_id"]

        resp = await client.post(
            "/api/login/code", json={"login_id": login_id, "code": "00000"},
            headers=auth_headers(),
        )
        assert resp.status_code == 400

    assert not (tmp_path / "bad-acc.session").exists()


@pytest.mark.asyncio
async def test_api_login_requires_token_and_approve(conn, client_factory, tmp_path):
    factory = make_factory()
    app = make_app(conn, login_factory=factory, sessions_dir=tmp_path, approve=False)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/login/start", json={"name": "x", "phone": "+1"},
        )
        assert resp.status_code == 401

        resp = await client.post(
            "/api/login/start", json={"name": "x", "phone": "+1"}, headers=auth_headers(),
        )
        assert resp.status_code == 403
