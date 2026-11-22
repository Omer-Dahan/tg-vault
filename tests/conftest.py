import os
import tempfile

import pytest

from tgvault import dialogs, login


@pytest.fixture(scope="session", autouse=True)
def test_temp_root():
    # The runner can inherit TMPDIR inside the user's home.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="tgvault-tests-") as root:
        with pytest.MonkeyPatch.context() as patch:
            for key in ("TMPDIR", "TEMP", "TMP", "PYTEST_DEBUG_TEMPROOT"):
                patch.setenv(key, root)
            patch.setattr(tempfile, "tempdir", root)
            yield


@pytest.fixture(autouse=True)
def isolate_vault_state(test_temp_root, tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.chdir(tmp_path)

    # These paths are computed at import time, before HOME is redirected.
    monkeypatch.setattr(dialogs, "DEFAULT_STORAGE_PATH", home / ".tgvault" / "dialogs.json")
    monkeypatch.setattr(login, "SESSIONS_DIR", home / ".tgvault" / "sessions")
    for key in (
        "TGVAULT_API_ID", "TGVAULT_API_HASH", "TGVAULT_SESSION",
        "TGVAULT_TOKEN", "TGVAULT_PASSPHRASE_ENV",
    ):
        # Record even absent keys so loading telegram.env is undone at teardown.
        monkeypatch.setenv(key, "")
        del os.environ[key]
