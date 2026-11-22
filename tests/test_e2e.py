"""
test_e2e.py — end-to-end: archive 3 files under one session, restore them
with a different session (no shared local index DB, no shared account),
and confirm every restored file's sha256 matches the original.
"""
import hashlib
import os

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
        assert path.name == file_entry["name"]
        assert not path.name.endswith(".part")
        restored_bytes = path.read_bytes()
        assert hashlib.sha256(restored_bytes).hexdigest() == file_entry["sha256"]
        original = files_data[int(file_entry["name"].removeprefix("file").removesuffix(".bin"))]
        assert hashlib.sha256(restored_bytes).hexdigest() == hashlib.sha256(original).hexdigest()
