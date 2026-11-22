"""Unattended, restart-free `tgvault serve` startup: env-file loading and
session auto-resolution, so a second restart needs no flags re-entered."""
from __future__ import annotations

import argparse
from pathlib import Path

import pytest

from tgvault import cli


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
