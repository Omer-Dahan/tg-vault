"""Unattended, restart-free `tgvault serve` startup: env-file loading and
session auto-resolution, so a second restart needs no flags re-entered."""
from __future__ import annotations

import argparse
import asyncio
import fcntl
import sys
from pathlib import Path
from types import SimpleNamespace

from telethon import errors

import httpx
import pytest

from test_login import FakeLoginClient
from test_unlock_api import FakeMessage, FakeTransport
from tgvault import api, chunker, cli, dialogs, limits, login, store, telethon_io


def test_load_env_file_sets_unset_vars_but_not_already_set_ones(tmp_path, monkeypatch):
    env_path = tmp_path / "telegram.env"
    env_path.write_text("TGVAULT_SESSION=alice\nTGVAULT_TOKEN=filetoken\n# a comment\n")
    monkeypatch.setenv("TGVAULT_TOKEN", "shell-wins")

    cli._load_env_file(env_path)

    assert __import__("os").environ["TGVAULT_SESSION"] == "alice"
    assert __import__("os").environ["TGVAULT_TOKEN"] == "shell-wins"


def test_default_session_resolution_uses_the_test_home(tmp_path):
    sessions = tmp_path / "home" / ".tgvault" / "sessions"
    sessions.mkdir(parents=True)
    (sessions / "test-session.session").touch()

    assert cli._resolve_session(None) == "test-session"


def test_resolve_session_falls_back_to_the_one_saved_session(tmp_path, monkeypatch):
    import tgvault.login as login_mod

    sessions_dir = tmp_path / "sessions"
    sessions_dir.mkdir()
    (sessions_dir / "only-one.session").write_text("")
    monkeypatch.setattr(login_mod, "SESSIONS_DIR", sessions_dir)

    args = argparse.Namespace(session=None)
    assert cli._resolve_session(args) == "only-one"

    args_env = argparse.Namespace(session=None)
    monkeypatch.setenv("TGVAULT_SESSION", "from-env")
    assert cli._resolve_session(args_env) == "from-env"


def test_resolve_session_raises_on_ambiguity_and_is_none_when_absent(tmp_path, monkeypatch):
    import tgvault.login as login_mod

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    monkeypatch.setattr(login_mod, "SESSIONS_DIR", empty_dir)
    assert cli._resolve_session(argparse.Namespace(session=None)) is None

    busy_dir = tmp_path / "busy"
    busy_dir.mkdir()
    (busy_dir / "a.session").write_text("")
    (busy_dir / "b.session").write_text("")
    monkeypatch.setattr(login_mod, "SESSIONS_DIR", busy_dir)
    with pytest.raises(cli.CliError):
        cli._resolve_session(argparse.Namespace(session=None))


@pytest.fixture
def served_vault(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(login, "SESSIONS_DIR", tmp_path / "sessions")
    monkeypatch.setattr(dialogs, "DEFAULT_STORAGE_PATH", tmp_path / "dialogs.json")
    monkeypatch.setattr(telethon_io, "TelethonLoginClient", lambda path, **kwargs: FakeLoginClient(path))
    monkeypatch.setattr(cli, "_lan_ip", lambda: "127.0.0.1")
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)

    db = tmp_path / "vault.db"
    with store.connect(db) as conn:
        store.initialize_vault(
            conn, passphrase="test passphrase", target_channel=2, index_channel=3,
        )
        limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)

    used_sessions = []
    uploads = {}

    def from_session_file(path, *, channel, chat, settings, session_pool):
        session = Path(path)
        assert session.is_file()
        used_sessions.append(session.stem)
        data = session.stem.encode()
        return FakeTransport(
            [FakeMessage(i, data=data + bytes([i])) for i in range(1, 4)],
            chat=chat, uploads=uploads,
        )

    monkeypatch.setattr(telethon_io.TelethonTransport, "from_session_file", from_session_file)
    apps = []
    monkeypatch.setattr(api, "serve", lambda app, **kwargs: apps.append(app))
    monkeypatch.setenv("TEST_VAULT_PASSPHRASE", "test passphrase")

    def start():
        assert cli.main([
            "serve", "--db", str(db), "--approve", "--token", "test-token",
            "--passphrase-env", "TEST_VAULT_PASSPHRASE",
        ]) == 0
        app, = apps
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
            headers={"Authorization": "Bearer test-token"},
        )
        return client, used_sessions

    return start


PREVIEW = {"source_chat": 200, "min_id": 1, "max_id": 3}
SCAN = {**PREVIEW, "target_channel": 2}
ORIGINAL_TRANSPORT_FACTORY = telethon_io.TelethonTransport.from_session_file


async def assert_archive_flow(client, session_name):
    preview = await client.post("/api/range/preview", json=PREVIEW)
    assert preview.status_code == 200, preview.text
    assert preview.json()["out_true"] == {"count": 3, "bytes": 3 * (len(session_name) + 1)}
    trial = await client.post("/api/job/start", json={**SCAN, "trial": True})
    assert trial.status_code == 200, trial.text
    await wait_for_job_done(client)
    start = await client.post("/api/job/start", json=SCAN)
    assert start.status_code == 200, start.text
    await wait_for_job_done(client)


async def wait_for_job_done(client):
    async with asyncio.timeout(5):
        while True:
            job = (await client.get("/api/state")).json()["job"]
            if job["status"] != "running":
                assert job["status"] == "done", job
                return job
            await asyncio.sleep(0.01)


async def test_wizard_login_enables_archive_flow_without_restart(served_vault):
    client, used_sessions = served_vault()
    async with client:
        assert (await client.get("/api/init/status")).json()["has_session"] is False
        started = await client.post("/api/login/start", json={"name": "alice", "phone": "+15551111"})
        login_id = started.json()["login_id"]
        logged_in = await client.post("/api/login/code", json={"login_id": login_id, "code": "12345"})
        assert logged_in.json()["status"] == "done"

        await assert_archive_flow(client, "alice")
        assert (await client.get("/api/init/status")).json()["has_session"] is True
        usage = (await client.get("/api/usage")).json()
        assert usage["usage_today"]["messages"] == 4  # Three chunks and one manifest.
        assert (await client.get("/api/accounts")).json()["accounts"] == [{
            "id": "alice",
            "sent_today": usage["usage_today"]["messages"],
            "daily_cap": usage["limits"]["messages_per_day"],
        }]
    assert used_sessions == ["alice"] * 3


async def test_serve_picks_up_changes_to_saved_session_selection(served_vault):
    login.SESSIONS_DIR.mkdir()
    for name in ("alice", "bob"):
        (login.SESSIONS_DIR / f"{name}.session").write_text("fake-session")
    env_file = Path(cli.ENV_FILE_NAME)
    env_file.write_text("TGVAULT_SESSION=alice\n")
    client, used_sessions = served_vault()
    async with client:
        assert (await client.post("/api/range/preview", json=PREVIEW)).status_code == 200
        env_file.write_text("TGVAULT_SESSION=bob\n")
        await assert_archive_flow(client, "bob")
        assert [a["id"] for a in (await client.get("/api/accounts")).json()["accounts"]] == ["bob"]

        (login.SESSIONS_DIR / "bob.session").unlink()
        assert (await client.get("/api/init/status")).json()["has_session"] is False
        start = await client.post("/api/job/start", json=SCAN)
        assert start.status_code == 409
        assert "יש להתחבר לטלגרם" in start.json()["detail"]
        assert (await client.get("/api/state")).json()["job"]["status"] == "done"
    assert used_sessions == ["alice"] + ["bob"] * 3


@pytest.mark.parametrize("endpoint", ["/api/range/preview", "/api/job/start"])
async def test_serve_explains_missing_session_in_hebrew(served_vault, endpoint):
    client, used_sessions = served_vault()
    async with client:
        body = PREVIEW if endpoint == "/api/range/preview" else SCAN
        response = await client.post(endpoint, json=body)
        assert response.status_code == 409
        assert "יש להתחבר לטלגרם" in response.json()["detail"]
        assert (await client.get("/api/state")).json()["job"] is None
    assert used_sessions == []


@pytest.mark.parametrize("error_name", [
    "AuthKeyUnregisteredError", "AuthKeyDuplicatedError", "UserDeactivatedError",
    "SessionRevokedError",
])
async def test_dead_session_interrupts_job_until_login(served_vault, monkeypatch, error_name):
    session = login.SESSIONS_DIR / "alice.session"
    session.parent.mkdir()
    session.write_text("dead-key")
    real_transport = telethon_io.TelethonTransport
    healthy_factory = real_transport.from_session_file

    disconnected = []
    stored = {}

    class DeadClient:
        async def connect(self):
            if error_name == "AuthKeyUnregisteredError":
                raise errors.AuthKeyUnregisteredError(None)

        async def get_input_entity(self, chat):
            return chat

        async def iter_messages(self, *args, **kwargs):
            yield FakeMessage(1, data=b"partial")
            raise getattr(errors, error_name)(None)

        async def get_messages(self, chat, *, ids):
            if chat == SCAN["target_channel"]:
                return FakeMessage(ids, data=stored[ids])
            return FakeMessage(ids, data=b"partial")

        async def download_media(self, message, *, file):
            if file is bytes:
                return message.data
            Path(file).write_bytes(message.data)
            return file

        async def send_file(self, channel, buf, **kwargs):
            stored[len(stored) + 1] = buf.read()
            return SimpleNamespace(id=len(stored))

        async def disconnect(self):
            disconnected.append(True)

    client, _ = served_vault()
    async with client:
        monkeypatch.setenv("TGVAULT_API_ID", "1")
        monkeypatch.setenv("TGVAULT_API_HASH", "fake")
        # A real transport with an in-memory Telegram client, no network or credentials.
        monkeypatch.setattr(telethon_io, "TelegramClient", lambda *args, **kwargs: DeadClient())
        monkeypatch.setattr(telethon_io, "StringSession", lambda value: value)
        monkeypatch.setattr(real_transport, "from_session_file", ORIGINAL_TRANSPORT_FACTORY)
        start = await client.post("/api/job/start", json=SCAN)
        job_id = start.json()["job"]["id"]
        async with asyncio.timeout(5):
            while (job := (await client.get("/api/state")).json()["job"])["status"] == "running":
                await asyncio.sleep(0.01)

        assert job["status"] == "session_expired"
        assert disconnected == [True]
        assert "להתחבר מחדש" in job["error"]
        assert not session.exists()
        assert (await client.get("/api/init/status")).json()["has_session"] is False
        assert (await client.get("/api/accounts")).json()["accounts"] == []
        assert (await client.post("/api/job/resume")).status_code == 409

        started = await client.post("/api/login/start", json={"name": "alice", "phone": "+15551111"})
        logged_in = await client.post(
            "/api/login/code", json={"login_id": started.json()["login_id"], "code": "12345"},
        )
        assert logged_in.json()["status"] == "done"
        monkeypatch.setattr(real_transport, "from_session_file", healthy_factory)
        assert (await client.post("/api/job/resume")).json()["job"]["id"] == job_id
        async with asyncio.timeout(5):
            while (job := (await client.get("/api/state")).json()["job"])["status"] == "running":
                await asyncio.sleep(0.01)
        assert job["status"] == "done"
        assert job["done_ranges"] == job["total_ranges"]


@pytest.mark.parametrize("failure", ["revoked", "network", "replaced"])
async def test_preview_handles_session_failure(served_vault, monkeypatch, failure):
    session = login.SESSIONS_DIR / "alice.session"
    session.parent.mkdir()
    session.write_text("original")
    monkeypatch.setenv("TGVAULT_API_ID", "1")
    monkeypatch.setenv("TGVAULT_API_HASH", "fake")

    disconnected = []

    class Client:
        async def connect(self):
            pass

        async def get_input_entity(self, chat):
            return chat

        async def iter_messages(self, *args, **kwargs):
            yield FakeMessage(1, data=b"partial")
            if failure == "network":
                raise OSError("network unavailable")
            if failure == "replaced":
                login._write_session(session, "new-key")
            raise errors.SessionRevokedError(None)

        async def disconnect(self):
            disconnected.append(True)

    client, _ = served_vault()
    monkeypatch.setattr(telethon_io, "TelegramClient", lambda *args, **kwargs: Client())
    monkeypatch.setattr(telethon_io, "StringSession", lambda value: value)
    monkeypatch.setattr(telethon_io.TelethonTransport, "from_session_file", ORIGINAL_TRANSPORT_FACTORY)
    app = client._transport.app
    async with app.router.lifespan_context(app), client:
        if failure == "network":
            with pytest.raises(OSError, match="network unavailable"):
                await client.post("/api/range/preview", json=PREVIEW)
            assert session.read_text() == "original"
        else:
            response = await client.post("/api/range/preview", json=PREVIEW)
            assert response.status_code == 409
            assert response.json()["code"] == "session_expired"
            assert "להתחבר מחדש" in response.json()["detail"]
            if failure == "replaced":
                assert session.read_text() == "new-key"
            else:
                assert not session.exists()
        assert disconnected == ([] if failure == "network" else [True])
        status = await client.get("/api/init/status")
        assert status.json()["has_session"] is (failure != "revoked")
    assert disconnected == [True]


async def test_dialogs_refresh_retires_unauthorized_session(served_vault, monkeypatch):
    session = login.SESSIONS_DIR / "alice.session"
    session.parent.mkdir()
    session.write_text("dead-key")
    monkeypatch.setenv("TGVAULT_API_ID", "1")
    monkeypatch.setenv("TGVAULT_API_HASH", "fake")
    first_fetch_done = asyncio.Event()

    class Client:
        async def connect(self):
            pass

        async def get_me(self):
            # Telethon converts UnauthorizedError into None in get_me().
            return None if first_fetch_done.is_set() else SimpleNamespace(id=1)

        async def iter_dialogs(self):
            first_fetch_done.set()
            for dialog in ():
                yield dialog

        async def disconnect(self):
            pass

    monkeypatch.setattr(telethon_io, "TelegramClient", lambda *args, **kwargs: Client())
    monkeypatch.setattr(telethon_io, "StringSession", lambda value: value)
    client, _ = served_vault()
    monkeypatch.setattr(telethon_io.TelethonTransport, "from_session_file", ORIGINAL_TRANSPORT_FACTORY)
    app = client._transport.app
    async with app.router.lifespan_context(app), client:
        await asyncio.wait_for(first_fetch_done.wait(), 2)
        refresh = await client.post("/api/dialogs/refresh")
        assert refresh.status_code == 409
        assert refresh.json()["code"] == "session_expired"
        assert "להתחבר מחדש" in refresh.json()["detail"]
        assert (await client.get("/api/init/status")).json()["has_session"] is False
        assert not session.exists()


async def test_browser_operations_share_one_connection(served_vault, monkeypatch):
    session = login.SESSIONS_DIR / "alice.session"
    session.parent.mkdir()
    session.write_text("fake-key")
    monkeypatch.setenv("TGVAULT_API_ID", "1")
    monkeypatch.setenv("TGVAULT_API_HASH", "fake")
    fetching = asyncio.Event()
    finish_refresh = asyncio.Event()
    clients = []
    messages = [FakeMessage(i, data=bytes([i])) for i in range(1, 4)]
    uploads = {}

    class Client:
        def __init__(self, *args, **kwargs):
            clients.append(self)
            self.connected = False
            self.connections = 0

        async def connect(self):
            self.connected = True
            self.connections += 1

        async def disconnect(self):
            self.connected = False

        async def get_input_entity(self, chat):
            return chat

        async def get_me(self):
            return SimpleNamespace(id=1)

        async def iter_dialogs(self):
            fetching.set()
            await finish_refresh.wait()
            for dialog in ():
                yield dialog

        async def iter_messages(self, chat, **kwargs):
            assert chat == SCAN["source_chat"]
            for message in messages:
                yield message

        async def get_messages(self, chat, *, ids):
            if chat == SCAN["source_chat"]:
                return messages[ids - 1].data
            assert chat == SCAN["target_channel"]
            return uploads[ids]

        async def download_media(self, message, *, file):
            if file is bytes:
                return message
            Path(file).write_bytes(message)
            return file

        async def send_file(self, channel, buf, **kwargs):
            assert self.connected
            message_id = len(uploads) + 1
            uploads[message_id] = buf.read()
            return SimpleNamespace(id=message_id)

    monkeypatch.setattr(telethon_io, "TelegramClient", Client)
    monkeypatch.setattr(telethon_io, "StringSession", str)
    client, _ = served_vault()
    monkeypatch.setattr(telethon_io.TelethonTransport, "from_session_file", ORIGINAL_TRANSPORT_FACTORY)
    app = client._transport.app
    async with app.router.lifespan_context(app), client:
        try:
            await asyncio.wait_for(fetching.wait(), 2)
            response, preview, settings = await asyncio.gather(
                client.post("/api/job/start", json={**SCAN, "trial": True}),
                client.post("/api/range/preview", json=PREVIEW),
                client.get("/api/settings"),
            )
            assert response.status_code == preview.status_code == settings.status_code == 200, (
                response.text, preview.text, settings.text,
            )
            await wait_for_job_done(client)
            assert clients[0].connected
            assert (await client.post("/api/range/preview", json=PREVIEW)).status_code == 200
        finally:
            finish_refresh.set()

    assert len(clients) == 1
    assert clients[0].connections == 1
    assert not clients[0].connected



async def test_external_holder_is_reported_and_server_recovers(served_vault, monkeypatch):
    session = login.SESSIONS_DIR / "alice.session"
    session.parent.mkdir()
    session.write_text("fake-key")
    lease = session.with_suffix(".session.lock")
    monkeypatch.setenv("TGVAULT_API_ID", "1")
    monkeypatch.setenv("TGVAULT_API_HASH", "fake")

    class Client:
        async def connect(self):
            pass

        async def disconnect(self):
            pass

        async def get_me(self):
            return SimpleNamespace(id=1)

        async def iter_dialogs(self):
            for dialog in ():
                yield dialog

    monkeypatch.setattr(telethon_io, "TelegramClient", lambda *args, **kwargs: Client())
    monkeypatch.setattr(telethon_io, "StringSession", str)
    client, _ = served_vault()
    monkeypatch.setattr(telethon_io.TelethonTransport, "from_session_file", ORIGINAL_TRANSPORT_FACTORY)
    holder = await asyncio.create_subprocess_exec(
        sys.executable, "-c",
        "import fcntl, sys; lease = open(sys.argv[1], 'a'); "
        "fcntl.flock(lease, fcntl.LOCK_EX); print('ready', flush=True); sys.stdin.read()",
        str(lease), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert await asyncio.wait_for(holder.stdout.readline(), 5) == b"ready\n"
        app = client._transport.app
        async with app.router.lifespan_context(app), client:
            refresh = await client.post("/api/dialogs/refresh")
            assert refresh.status_code == 409
            assert "בתוכנה אחרת או במופע אחר" in refresh.json()["detail"]
            assert (await client.get("/api/state")).status_code == 200

            holder.stdin.close()
            await asyncio.wait_for(holder.wait(), 5)
            assert (await client.post("/api/dialogs/refresh")).status_code == 200
            with lease.open("a") as probe:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)

        with lease.open("a") as probe:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        if holder.returncode is None:
            holder.kill()
            await holder.wait()
