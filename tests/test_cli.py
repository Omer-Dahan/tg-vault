import os
import subprocess
import sys

import pytest

from tgvault import api, chunker, cli, limits, manifest, store

MASTER_KEY_ENV = "TGVAULT_TEST_PASSPHRASE"
SOURCE_CHAT = 100
TARGET_CHANNEL = 1
INDEX_CHANNEL = 2


class FakeMessage:
    def __init__(self, id, *, out, data=b"", document=True, sender_id=None,
                 filename=None, file_size=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.video = document
        self.filename = filename or f"m{id}.bin"
        self.data = data
        self.file_size = file_size if file_size is not None else len(data)


class FakeTransport:
    def __init__(self, messages: list[FakeMessage]):
        self._messages = {m.id: m for m in messages}
        self.index_uploads = []
        self._next_upload_id = 1000
        self.sent_payloads: list[bytes] = []
        self.downloaded_ids: list[int] = []

    async def send_file(self, data: bytes, filename: str, caption: str, *, channel=None) -> int:
        if channel is not None:
            self.index_uploads.append((channel, data))
            return len(self.index_uploads)
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        self.downloaded_ids.append(message_id)
        return self._messages[message_id].data

    async def iter_messages(self, chat: int, min_id=None, max_id=None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


def test_help_lists_all_six_commands():
    result = subprocess.run(
        [sys.executable, "-m", "tgvault", "--help"],
        capture_output=True, text=True, cwd=os.path.join(os.path.dirname(__file__), ".."),
    )
    assert result.returncode == 0
    for command in ("init", "scan", "archive", "manifest", "status"):
        assert command in result.stdout


@pytest.fixture()
def db_path(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    return str(tmp_path / "index.db")


@pytest.fixture()
def passphrase_env(monkeypatch):
    monkeypatch.setenv(MASTER_KEY_ENV, "correct horse battery staple")
    return MASTER_KEY_ENV


@pytest.mark.parametrize("message_cap", [1, 2, 3])
def test_init_then_archive_through_cli_fake_transport(
    db_path, passphrase_env, monkeypatch, capsys, message_cap,
):
    rc = cli.main([
        "init", "--db", db_path,
        "--target-channel", str(TARGET_CHANNEL),
        "--index-channel", str(INDEX_CHANNEL),
        "--passphrase-env", passphrase_env,
    ])
    assert rc == 0

    conn = store.connect(db_path)
    chunk_size = store.pinned_chunk_size(conn)
    limits.Settings(
        window_enabled=False, delay_min_s=0, delay_max_s=0, messages_per_day=message_cap,
    ).save(conn)
    messages = [
        FakeMessage(1, out=True, data=os.urandom(chunk_size), sender_id=42),
        FakeMessage(2, out=False, data=os.urandom(chunk_size), sender_id=7),
        FakeMessage(3, out=True, data=os.urandom(chunk_size), sender_id=42),
    ]
    transport = FakeTransport(messages)
    monkeypatch.setattr(cli, "build_transport", lambda args: transport)

    rc = cli.main([
        "archive", "--db", db_path,
        "--source-chat", str(SOURCE_CHAT),
        "--min-id", "1", "--max-id", "3",
        "--passphrase-env", passphrase_env,
    ])
    assert rc == 0

    files = conn.execute("SELECT source_msg_id FROM files ORDER BY source_msg_id").fetchall()
    assert [f["source_msg_id"] for f in files] == ([1] if message_cap == 1 else [1, 3])
    if message_cap < 3:
        assert transport.index_uploads == []
        assert "מכסת ההודעות" in capsys.readouterr().out
        assert limits.usage_today(conn) == (sum(map(len, transport.sent_payloads)), message_cap)
        return

    [(channel, snapshot)] = transport.index_uploads
    assert channel == INDEX_CHANNEL
    mirrored, _ = manifest.open_manifest(snapshot, "correct horse battery staple")
    assert mirrored["kdf"]["check"] == store.meta_get(conn, "kdf_check")
    assert len(mirrored["files"]) == 2
    assert limits.usage_today(conn) == (sum(map(len, transport.sent_payloads)) + len(snapshot), 3)
    assert 2 not in transport.downloaded_ids

    capsys.readouterr()
    rc = cli.main(["status", "--db", db_path])
    out = capsys.readouterr().out
    assert rc == 0
    assert "status=done" in out

    rc = cli.main(["manifest", "--db", db_path])
    out = capsys.readouterr().out
    assert rc == 0
    assert '"version":1' in out


def test_scan_breakdown_separates_out_true_from_out_false(monkeypatch, capsys):
    messages = [
        FakeMessage(1, out=True, data=b"a" * 10, sender_id=42),
        FakeMessage(2, out=False, data=b"b" * 100, sender_id=7),
        FakeMessage(3, out=True, data=b"c" * 20, sender_id=42),
        FakeMessage(4, out=False, data=b"d" * 5, sender_id=7),
    ]
    transport = FakeTransport(messages)
    monkeypatch.setattr(cli, "build_transport", lambda args: transport)

    rc = cli.main(["scan", "--source-chat", str(SOURCE_CHAT)])
    out = capsys.readouterr().out
    assert rc == 0

    lines = {line.split(":")[0]: line for line in out.splitlines()}
    assert "2 messages, 30 bytes" in lines["out=True"]
    assert "2 messages, 105 bytes" in lines["out=False"]


def test_scan_expect_count_mismatch_warns(monkeypatch, capsys):
    messages = [FakeMessage(1, out=True, data=b"a" * 10, sender_id=42)]
    transport = FakeTransport(messages)
    monkeypatch.setattr(cli, "build_transport", lambda args: transport)

    rc = cli.main(["scan", "--source-chat", str(SOURCE_CHAT), "--expect-count", "5"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "warning" in out


@pytest.mark.parametrize("command", ["archive", "serve", "restore", "verify"])
@pytest.mark.parametrize("legacy", [False, True])
def test_cli_rejects_unverified_passphrase(
    command, legacy, db_path, passphrase_env, tmp_path, monkeypatch, capsys,
):
    assert cli.main([
        "init", "--db", db_path, "--target-channel", str(TARGET_CHANNEL),
        "--index-channel", str(INDEX_CHANNEL), "--passphrase-env", passphrase_env,
    ]) == 0
    conn = store.connect(db_path)
    if legacy:
        with conn:
            conn.execute("DELETE FROM meta WHERE key = 'kdf_check'")
    else:
        monkeypatch.setenv(passphrase_env, "wrong horse battery staple")

    snapshot = tmp_path / "manifest.json"
    out = tmp_path / "restored"
    assert cli.main(["manifest", "--db", db_path, "--out", str(snapshot)]) == 0

    def unexpected_work(*args, **kwargs):
        pytest.fail("The command reached archive data or started the server")

    monkeypatch.setattr(cli, "build_transport", unexpected_work)
    monkeypatch.setattr(api, "serve", unexpected_work)

    options = {
        "archive": ["--db", db_path, "--source-chat", str(SOURCE_CHAT),
                    "--min-id", "1", "--max-id", "1"],
        "serve": ["--db", db_path],
        "restore": ["--manifest", str(snapshot), "--out", str(out)],
        "verify": ["--manifest", str(snapshot)],
    }
    assert cli.main([command, *options[command], "--passphrase-env", passphrase_env]) == 1
    assert ("גרסה קודמת" if legacy else "סיסמה שגויה") in capsys.readouterr().err
    assert not out.exists()
    assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0


def test_cli_init_cannot_replace_existing_vault(db_path, passphrase_env, monkeypatch, capsys):
    args = [
        "init", "--db", db_path, "--target-channel", str(TARGET_CHANNEL),
        "--index-channel", str(INDEX_CHANNEL), "--passphrase-env", passphrase_env,
    ]
    assert cli.main(args) == 0
    conn = store.connect(db_path)
    before = list(map(tuple, conn.execute("SELECT key, value FROM meta ORDER BY key")))
    monkeypatch.setenv(passphrase_env, "wrong horse battery staple")
    assert cli.main(args) == 1
    assert "כבר מאותחלת" in capsys.readouterr().err
    assert list(map(tuple, conn.execute("SELECT key, value FROM meta ORDER BY key"))) == before
