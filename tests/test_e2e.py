"""
test_e2e.py — end-to-end: archive 3 files under one session, restore them
with a different session (no shared local index DB, no shared account),
and confirm every restored file's sha256 matches the original.
"""
import asyncio
import hashlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgvault import archive, chunker, crypto, manifest as manifest_mod, restore, store, limits

SOURCE_CHAT = 100
TARGET_CHANNEL = -1001111111111
KDF_SALT = b"\x42" * 16
KDF_T, KDF_M, KDF_P = 3, 65536, 4
PASSPHRASE = "correct horse battery staple"


class FakeMessage:
    def __init__(self, id, *, out, data, filename=None):
        self.id = id
        self.out = out
        self.sender_id = None
        self.document = True
        self.video = True
        self.filename = filename or f"m{id}.bin"
        self.data = data


class FakeTransport:
    """Shared in-memory "Telegram": both the archiving and the restoring
    session talk to the same store of uploaded messages, exactly as two
    different real accounts would both be able to read the same channel."""

    def __init__(self, messages=()):
        self._messages = {m.id: m for m in messages}
        self._uploads: dict[int, bytes] = {}
        self._next_upload_id = 5000

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self._uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        if message_id in self._uploads:
            return self._uploads[message_id]
        return self._messages[message_id].data

    async def iter_messages(self, chat: int, min_id=None, max_id=None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


@pytest.mark.asyncio
async def test_archive_then_restore_with_different_session_matches_sha256(conn, tmp_path):
    chunk_size = store.pinned_chunk_size(conn)
    files_data = {
        1: os.urandom(chunk_size + 100),
        2: os.urandom(50),
        3: os.urandom(chunk_size * 2 + 7),
    }
    messages = [
        FakeMessage(mid, out=True, data=data, filename=f"file{mid}.bin")
        for mid, data in files_data.items()
    ]

    # "Session A": archives under its own account into the shared channel.
    archiving_transport = FakeTransport(messages)
    master_key = crypto.derive_master_key(PASSPHRASE, KDF_SALT, KDF_T, KDF_M, KDF_P)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    await archive.run_job(
        conn, archiving_transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=master_key, min_id=1, max_id=3,
    )

    manifest = manifest_mod.build_manifest(
        conn, kdf_salt=KDF_SALT, kdf_t=KDF_T, kdf_m=KDF_M, kdf_p=KDF_P,
        chunk_size=chunk_size, frame_size=crypto.FRAME_SIZE, target_channel=TARGET_CHANNEL,
    )
    manifest = manifest_mod.parse_manifest(manifest_mod.serialize_manifest(manifest))

    # "Session B": a completely different session, with no local index DB,
    # no knowledge of the source chat, and no access to `conn` — only the
    # manifest and read access to the chunks' channel.
    restoring_transport = FakeTransport()
    restoring_transport._uploads = archiving_transport._uploads
    restored_master_key = crypto.derive_master_key(
        PASSPHRASE, manifest_mod.kdf_salt_bytes(manifest),
        manifest["kdf"]["t"], manifest["kdf"]["m"], manifest["kdf"]["p"],
    )

    checked = await restore.verify(manifest, restoring_transport, restored_master_key, sample_size=100)
    assert checked > 0

    dest_dir = tmp_path / "restored"
    restored_paths = await restore.restore(manifest, restoring_transport, restored_master_key, dest_dir)

    assert len(restored_paths) == 3
    for file_entry, path in zip(manifest["files"], restored_paths):
        assert path.name in {"1", "2", "3"}
        assert not path.name.endswith(".part")
        restored_bytes = path.read_bytes()
        assert hashlib.sha256(restored_bytes).hexdigest() == file_entry["sha256"]
        original = list(files_data.values())[int(path.name) - 1]
        assert hashlib.sha256(restored_bytes).hexdigest() == hashlib.sha256(original).hexdigest()


@pytest.mark.asyncio
async def test_archive_publishes_checkpoint_and_final_snapshot_for_fresh_restore(
    conn, tmp_path, monkeypatch, capsys,
):
    from tgvault import cli, telethon_io

    index_channel = -1002222222222
    key = store.initialize_vault(
        conn, passphrase=PASSPHRASE, target_channel=TARGET_CHANNEL, index_channel=index_channel,
    )

    originals = {i: os.urandom(4096) for i in range(1, 52)}
    source = [
        SimpleNamespace(id=i, out=True, document=True, video=True, file=SimpleNamespace(name=f"{i}.bin"))
        for i in originals
    ]
    channels = {SOURCE_CHAT: {}, TARGET_CHANNEL: {}, index_channel: {}}

    class TelegramClient:
        def __init__(self, *, writer):
            self.writer = writer
            self.connections = 0
            self.disconnections = 0

        async def connect(self):
            self.connections += 1

        async def disconnect(self):
            self.disconnections += 1

        async def get_input_entity(self, chat):
            return chat

        async def get_dialogs(self, limit):
            return []

        async def send_file(self, channel, payload, *, caption, force_document):
            assert self.writer and force_document
            messages = channels[channel]
            message = SimpleNamespace(
                id=len(messages) + 1, document=True, raw_text=caption,
                file=SimpleNamespace(name=payload.name),
            )
            messages[message.id] = (message, payload.read())
            return message

        async def get_messages(self, channel, *, ids):
            if channel == SOURCE_CHAT:
                assert self.writer
                if ids == 51:
                    assert len(channels[index_channel]) == 1
                return originals[ids]
            return channels[channel][ids][1]

        async def download_media(self, message, *, file):
            if file is bytes:
                return message
            Path(file).write_bytes(message)  # source media streams to disk
            return file

        async def iter_messages(self, chat, **kwargs):
            if chat == SOURCE_CHAT:
                assert self.writer
                for message in source:
                    yield message
            else:
                for message, _ in reversed(list(channels[chat].values())):
                    yield message

    writer = telethon_io.TelethonTransport(
        TelegramClient(writer=True), channel=TARGET_CHANNEL, chat=SOURCE_CHAT,
    )
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, writer, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=key, min_id=1, max_id=51,
    )
    assert result["status"] == "done"
    snapshots = [payload for _, payload in channels[index_channel].values()]
    assert [len(manifest_mod.open_manifest(payload, PASSPHRASE)[0]["files"]) for payload in snapshots] == [50, 51]
    assert len(snapshots[-1]) < sum(map(len, originals.values())) / 10

    # The restore process has a different account and an empty working directory.
    index_writer = telethon_io.TelethonTransport(TelegramClient(writer=True), channel=index_channel)
    await index_writer.send_file(b"unrelated", "notes.txt", "notes")
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    monkeypatch.chdir(fresh)
    transport_channels = []
    readers = []

    def reader_transport(args):
        transport_channels.append(args.channel)
        client = TelegramClient(writer=False)
        readers.append(client)
        return telethon_io.TelethonTransport(client, channel=args.channel)

    monkeypatch.setattr(cli, "build_transport", reader_transport)
    restore_args = [
        "restore", "--index-channel", str(index_channel), "--session", "reader",
        "--out", "restored", "--passphrase-env", "TEST_VAULT_PASSPHRASE",
    ]
    monkeypatch.setenv("TEST_VAULT_PASSPHRASE", "wrong archive passphrase")
    assert await asyncio.to_thread(cli.main, restore_args) == 1
    assert "סיסמה שגויה" in capsys.readouterr().err
    assert transport_channels == [index_channel]
    assert not (fresh / "restored").exists()

    monkeypatch.setenv("TEST_VAULT_PASSPHRASE", PASSPHRASE)
    status = await asyncio.to_thread(cli.main, restore_args)
    assert status == 0
    assert transport_channels == [index_channel, index_channel]
    assert [(client.connections, client.disconnections) for client in readers] == [(1, 1), (1, 1)]
    assert not (fresh / "tgvault.db").exists()
    assert {path.name: hashlib.sha256(path.read_bytes()).digest()
            for path in (fresh / "restored").iterdir()} == {
                str(n): hashlib.sha256(originals[i]).digest()
                for n, i in enumerate(sorted(originals), start=1)
            }
