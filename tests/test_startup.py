"""Unattended, restart-free `tgvault serve` startup: env-file loading and
session auto-resolution, so a second restart needs no flags re-entered."""
from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

import httpx
import pytest

from test_login import FakeLoginClient
from test_unlock_api import FakeMessage, FakeTransport
from tgvault import api, chunker, cli, dialogs, limits, login, store, telethon_io


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ("TGVAULT_SESSION", "TGVAULT_PASSPHRASE_ENV", "TGVAULT_TOKEN"):
        monkeypatch.delenv(key, raising=False)


def test_load_env_file_sets_unset_vars_but_not_already_set_ones(tmp_path, monkeypatch):
    env_path = tmp_path / "telegram.env"
    env_path.write_text("TGVAULT_SESSION=alice\nTGVAULT_TOKEN=filetoken\n# a comment\n")
    monkeypatch.setenv("TGVAULT_TOKEN", "shell-wins")

    cli._load_env_file(env_path)

    assert __import__("os").environ["TGVAULT_SESSION"] == "alice"
    assert __import__("os").environ["TGVAULT_TOKEN"] == "shell-wins"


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
    monkeypatch.setattr(dialogs.DialogsCache, "start", lambda self: None)
    monkeypatch.setattr(telethon_io, "TelethonLoginClient", FakeLoginClient)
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

    def from_session_file(path, *, channel, chat):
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


SCAN = {"source_chat": 200, "target_channel": 2, "min_id": 1, "max_id": 3}


async def assert_archive_flow(client, session_name):
    preview = await client.post("/api/range/preview", json=SCAN)
    assert preview.status_code == 200, preview.text
    assert preview.json()["out_true"] == {"count": 3, "bytes": 3 * (len(session_name) + 1)}
    demo = await client.post("/api/demo", json=SCAN)
    assert demo.status_code == 200, demo.text
    assert demo.json()["passed"] is True
    start = await client.post("/api/job/start", json=SCAN)
    assert start.status_code == 200, start.text
    async with asyncio.timeout(5):
        while True:
            job = (await client.get("/api/state")).json()["job"]
            if job["status"] != "running":
                assert job["status"] == "done", job
                break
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
        assert [a["id"] for a in (await client.get("/api/accounts")).json()["accounts"]] == ["alice"]
    assert used_sessions == ["alice"] * 4


async def test_serve_picks_up_changes_to_saved_session_selection(served_vault):
    login.SESSIONS_DIR.mkdir()
    for name in ("alice", "bob"):
        (login.SESSIONS_DIR / f"{name}.session").write_text("fake-session")
    env_file = Path(cli.ENV_FILE_NAME)
    env_file.write_text("TGVAULT_SESSION=alice\n")
    client, used_sessions = served_vault()
    async with client:
        assert (await client.post("/api/range/preview", json=SCAN)).status_code == 200
        env_file.write_text("TGVAULT_SESSION=bob\n")
        await assert_archive_flow(client, "bob")
        assert [a["id"] for a in (await client.get("/api/accounts")).json()["accounts"]] == ["bob"]

        (login.SESSIONS_DIR / "bob.session").unlink()
        assert (await client.get("/api/init/status")).json()["has_session"] is False
        start = await client.post("/api/job/start", json=SCAN)
        assert start.status_code == 409
        assert "יש להתחבר לטלגרם" in start.json()["detail"]
        assert (await client.get("/api/state")).json()["job"]["status"] == "done"
    assert used_sessions == ["alice"] + ["bob"] * 4


@pytest.mark.parametrize("endpoint", ["/api/range/preview", "/api/demo", "/api/job/start"])
async def test_serve_explains_missing_session_in_hebrew(served_vault, endpoint):
    client, used_sessions = served_vault()
    async with client:
        response = await client.post(endpoint, json=SCAN)
        assert response.status_code == 409
        assert "יש להתחבר לטלגרם" in response.json()["detail"]
        assert (await client.get("/api/state")).json()["job"] is None
    assert used_sessions == []
