"""The archive keeps no original filenames: not uploaded, logged, indexed, sealed or restored."""
import hashlib
import json
import logging
import os
from types import SimpleNamespace

import pytest

from tgvault import archive, chunker, crypto, limits, manifest as manifest_mod, restore, store

from test_e2e import (KDF_M, KDF_P, KDF_SALT, KDF_T, PASSPHRASE, SOURCE_CHAT, TARGET_CHANNEL,
                      FakeMessage, FakeTransport)

SECRETS = ["Quarterly-Report-SECRET", "holiday_beach_PRIVATE", "tax_return_CONFIDENTIAL"]


class NamedTransport(FakeTransport):
    """Records the filename of every uploaded document."""

    def __init__(self, messages=()):
        super().__init__(messages)
        self.upload_names: list[str] = []

    async def send_file(self, data, filename, caption, **kwargs):
        self.upload_names.append(filename)
        return await super().send_file(data, filename, caption)


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


async def archive_named_chat(conn, caplog):
    data = {1: os.urandom(9000), 2: os.urandom(40), 3: os.urandom(4096)}
    messages = []
    for (mid, payload), secret in zip(data.items(), SECRETS):
        message = FakeMessage(mid, out=True, data=payload, filename=f"{secret}.pdf")
        message.file = SimpleNamespace(name=f"{secret}.pdf", ext=".pdf", size=len(payload))
        messages.append(message)
    transport = NamedTransport(messages)
    key = crypto.derive_master_key(PASSPHRASE, KDF_SALT, KDF_T, KDF_M, KDF_P)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    texts: list[str] = []
    with caplog.at_level(logging.DEBUG):
        await archive.run_job(conn, transport, job_id=job, source_chat=SOURCE_CHAT,
                              target_channel=TARGET_CHANNEL, master_key=key, min_id=1, max_id=3)
    return data, transport, key, texts


def test_uploads_carry_no_source_name(conn, caplog):
    import asyncio
    _data, transport, _key, _texts = asyncio.run(archive_named_chat(conn, caplog))
    assert transport.upload_names
    assert not [n for n in transport.upload_names for s in SECRETS if s.lower() in n.lower()]


def test_index_and_manifest_carry_no_source_name(conn, caplog):
    import asyncio
    _data, _transport, key, _texts = asyncio.run(archive_named_chat(conn, caplog))
    rows = [dict(r) for r in conn.execute("SELECT * FROM files")]
    assert sorted(r["name"] for r in rows) == ["1", "2", "3"]
    assert not [v for r in rows for v in r.values() if any(s in str(v) for s in SECRETS)]
    built = manifest_mod.build_manifest(conn, kdf_salt=KDF_SALT, kdf_t=KDF_T, kdf_m=KDF_M,
                                         kdf_p=KDF_P, chunk_size=store.pinned_chunk_size(conn), frame_size=crypto.FRAME_SIZE,
                                         target_channel=TARGET_CHANNEL)
    sealed = manifest_mod.seal_manifest(built, key)
    opened, _ = manifest_mod.open_manifest(sealed, PASSPHRASE)
    flat = json.dumps(opened)
    assert not any(s in flat for s in SECRETS)
    assert all(set(f) <= {"name", "size", "sha256", "source_msg_id", "chunks"} for f in opened["files"])


def test_operation_log_has_no_source_name(conn, caplog):
    import asyncio
    _data, _transport, _key, texts = asyncio.run(archive_named_chat(conn, caplog))
    assert not any(s in caplog.text for s in SECRETS)
    assert not any(s in t for s in SECRETS for t in texts)


def test_restore_writes_plain_numbers_with_matching_hashes(conn, tmp_path, caplog):
    import asyncio

    async def go():
        data, transport, key, _ = await archive_named_chat(conn, caplog)
        built = manifest_mod.build_manifest(conn, kdf_salt=KDF_SALT, kdf_t=KDF_T, kdf_m=KDF_M,
                                             kdf_p=KDF_P, chunk_size=store.pinned_chunk_size(conn), frame_size=crypto.FRAME_SIZE,
                                             target_channel=TARGET_CHANNEL)
        return data, await restore.restore(built, transport, key, tmp_path / "out")

    data, paths = asyncio.run(go())
    assert sorted(p.name for p in paths) == ["1", "2", "3"]
    for number, original in enumerate(data.values(), start=1):
        restored = (tmp_path / "out" / str(number)).read_bytes()
        assert hashlib.sha256(restored).hexdigest() == hashlib.sha256(original).hexdigest()
