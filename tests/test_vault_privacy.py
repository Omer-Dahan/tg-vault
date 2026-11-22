"""What Telegram can read: sealed manifests, opaque chunk names, strong
passphrases, raised KDF params, and the upgrade path for an older vault."""
import base64
import hashlib
import os
import sqlite3
from types import SimpleNamespace

import httpx
import pytest

from tgvault import chunker, cli, crypto, limits, manifest, restore, store, upgrade
from tgvault.api import create_app

PASSPHRASE = "correct horse battery staple"
TARGET = -1001000000001
INDEX = -1001000000002
TOKEN = "t" * 32


class Channels:
    """In-memory Telegram: every channel keeps (message, bytes) by id."""

    def __init__(self):
        self.channels = {TARGET: {}, INDEX: {}}
        self.next_id = 1
        self.fail_delete = 0

    async def send_file(self, data, filename, caption, *, channel=None):
        channel = TARGET if channel is None else channel
        message = SimpleNamespace(id=self.next_id, raw_text=caption, document=True,
                                  file=SimpleNamespace(name=filename, size=len(data)))
        self.channels[channel][message.id] = (message, data)
        self.next_id += 1
        return message.id

    async def download_media(self, message_id):
        # Ids are unique across channels here, like a transport bound to the right one.
        [data] = [c[message_id][1] for c in self.channels.values() if message_id in c]
        return data

    async def iter_messages(self, chat, search=None, **kwargs):
        for message, _ in reversed(list(self.channels[chat].values())):
            if search is None or search in message.raw_text:
                yield message

    async def delete_messages(self, ids, *, channel):
        if self.fail_delete:
            self.fail_delete -= 1
            raise ConnectionError("dropped")
        for message_id in ids:
            del self.channels[channel][message_id]

    def visible(self, channel):
        """Everything a channel member sees without the passphrase."""
        return [(m.file.name, m.raw_text, data) for m, data in self.channels[channel].values()]


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def _files(tmp_path, n=3):
    out = []
    for i in range(n):
        path = tmp_path / f"holiday-{i}.mp4"
        path.write_bytes(os.urandom(4096 * 2 + i))
        out.append(path)
    return out


async def _archive(conn, tg, key, paths):
    for path in paths:
        await store.store_file(conn, tg, path, key, channel_id=TARGET)
    publisher = manifest.ManifestPublisher(conn, tg, TARGET, limits.Settings.load(conn), key)
    await publisher.publish(final=True)


def _secrets(conn, paths):
    """Strings that would reveal the vault's contents if they appeared on Telegram."""
    rows = conn.execute("SELECT chunk_hash FROM chunk_store").fetchall()
    values = [r["chunk_hash"] for r in rows]
    values += [p.name for p in paths]
    values += [hashlib.sha256(p.read_bytes()).hexdigest() for p in paths]
    values.append(str(TARGET))
    return values


def _assert_reveals_nothing(tg, conn, paths):
    for channel in (TARGET, INDEX):
        for name, caption, data in tg.visible(channel):
            for secret in _secrets(conn, paths):
                assert secret not in name and secret not in caption
                if channel == INDEX:
                    assert secret.encode() not in data


# ── encrypted manifest round-trip ─────────────────────────────────────────────
@pytest.mark.asyncio
async def test_sealed_manifest_round_trips_and_hides_the_tree(conn, tmp_path):
    key = store.initialize_vault(conn, passphrase=PASSPHRASE, target_channel=TARGET, index_channel=INDEX)
    tg = Channels()
    paths = _files(tmp_path)
    await _archive(conn, tg, key, paths)

    [(name, caption, sealed)] = tg.visible(INDEX)
    assert (name, caption) == (manifest.MANIFEST_FILENAME, manifest.MANIFEST_CAPTION)
    assert manifest.is_sealed(sealed)
    _assert_reveals_nothing(tg, conn, paths)

    opened, opened_key = manifest.open_manifest(
        await manifest.fetch_latest_manifest(tg, INDEX), PASSPHRASE,
    )
    params = store.kdf_params(conn)
    built = manifest.build_manifest(
        conn, kdf_salt=params[0], kdf_t=params[1], kdf_m=params[2], kdf_p=params[3],
        chunk_size=store.pinned_chunk_size(conn), frame_size=crypto.FRAME_SIZE, target_channel=TARGET,
    )
    assert opened == built and opened_key == key
    assert manifest.seal_manifest(built, key) == sealed  # byte-stable

    with pytest.raises(crypto.PassphraseError):
        manifest.open_manifest(sealed, "wrong horse battery staple")

    tampered = bytearray(sealed)
    tampered[-5] ^= 1
    with pytest.raises((crypto.PassphraseError, manifest.ManifestError)):
        manifest.open_manifest(bytes(tampered), PASSPHRASE)

    restored = await restore.restore(opened, tg, opened_key, tmp_path / "out")
    assert sorted(p.read_bytes() for p in restored) == sorted(p.read_bytes() for p in paths)


# ── the revealing caption ─────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_chunk_messages_carry_a_keyed_tag_not_the_plaintext_hash(conn, tmp_path):
    key = store.initialize_vault(conn, passphrase=PASSPHRASE, target_channel=TARGET, index_channel=INDEX)
    tg = Channels()
    [path] = _files(tmp_path, 1)
    await store.store_file(conn, tg, path, key, channel_id=TARGET)

    rows = conn.execute("SELECT chunk_hash, message_id, opaque FROM chunk_store").fetchall()
    assert rows and all(r["opaque"] == 1 for r in rows)
    for row in rows:
        message, _ = tg.channels[TARGET][row["message_id"]]
        tag = crypto.chunk_tag(key, row["chunk_hash"])
        assert message.raw_text == tag and message.file.name == f"{tag}.bin"
        assert row["chunk_hash"] not in message.raw_text + message.file.name
    _assert_reveals_nothing(tg, conn, [path])

    # A different passphrase names the same plaintext differently.
    other = crypto.derive_master_key("another long passphrase", b"\0" * 16, 1, 8, 1)
    assert crypto.chunk_tag(other, rows[0]["chunk_hash"]) != crypto.chunk_tag(key, rows[0]["chunk_hash"])


@pytest.mark.asyncio
async def test_interrupted_upload_from_an_older_version_is_recovered_by_its_hash_caption(conn, tmp_path):
    key = store.initialize_vault(conn, passphrase=PASSPHRASE, target_channel=TARGET, index_channel=INDEX)
    tg = Channels()
    path = tmp_path / "one.bin"
    path.write_bytes(os.urandom(100))
    chunk_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    payload = crypto.encrypt_chunk(path.read_bytes(), key)
    orphan = await tg.send_file(payload, f"{chunk_hash}.bin", chunk_hash)
    with conn:
        conn.execute("INSERT INTO pending_uploads VALUES (?, ?, 0)", (chunk_hash, TARGET))

    await store.store_file(conn, tg, path, key, channel_id=TARGET)
    row = conn.execute("SELECT message_id, opaque FROM chunk_store").fetchone()
    assert (row["message_id"], row["opaque"]) == (orphan, 0)
    assert len(tg.channels[TARGET]) == 1
    assert store.upgrade_needed(conn) == ["chunk_names"]


# ── the passphrase refusal ────────────────────────────────────────────────────
@pytest.mark.parametrize("weak", [
    "short phrase", "aaaaaaaaaaaaaaaaaaaa", "abababababababababab", "MyPassword2024!!",
    "qwertyuiop1234567", "123456123456123456",
])
def test_weak_passphrase_is_refused_and_nothing_is_written(conn, weak):
    with pytest.raises(crypto.WeakPassphrase):
        store.initialize_vault(conn, passphrase=weak, target_channel=TARGET, index_channel=INDEX)
    assert conn.execute("SELECT COUNT(*) FROM meta WHERE key LIKE 'kdf%'").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_api_init_refuses_a_weak_passphrase(conn):
    app = create_app(conn=conn, token=TOKEN, dialogs_provider=lambda: [], transport_factory=None,
                     master_key=None, approve=True)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post("/api/init", headers={"Authorization": f"Bearer {TOKEN}"}, json={
            "passphrase": "my password is long enough", "target_channel": TARGET, "index_channel": INDEX,
        })
    assert resp.status_code == 400
    assert "נפוץ" in resp.json()["detail"]
    assert store.meta_get(conn, "kdf_salt") is None


def test_new_vault_uses_the_raised_kdf_params(conn):
    store.initialize_vault(conn, passphrase=PASSPHRASE, target_channel=TARGET, index_channel=INDEX)
    _, t, m, p = store.kdf_params(conn)
    assert (t, m, p) == (crypto.DEFAULT_KDF_T, crypto.DEFAULT_KDF_M, crypto.DEFAULT_KDF_P)
    assert m >= 4 * crypto.LEGACY_KDF_M and t > crypto.LEGACY_KDF_T
    assert store.upgrade_needed(conn) == []


# ── the old-vault path ────────────────────────────────────────────────────────
async def _legacy_vault(conn, tmp_path, passphrase=PASSPHRASE):
    """A vault exactly as an older version left it."""
    salt = os.urandom(16)
    key = crypto.derive_master_key(passphrase, salt, crypto.LEGACY_KDF_T, crypto.LEGACY_KDF_M,
                                   crypto.LEGACY_KDF_P)
    with conn:
        conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", (
            ("kdf_salt", base64.b64encode(salt).decode()), ("kdf_t", str(crypto.LEGACY_KDF_T)),
            ("kdf_m", str(crypto.LEGACY_KDF_M)), ("kdf_p", str(crypto.LEGACY_KDF_P)),
            ("target_channel", str(TARGET)), ("index_channel", str(INDEX)),
            ("kdf_check", crypto.passphrase_verifier(key)),
        ))
    tg = Channels()
    paths = _files(tmp_path)
    for path in paths:
        await store.store_file(conn, tg, path, key, channel_id=TARGET)
    with conn:
        conn.execute("UPDATE chunk_store SET opaque = 0")
    for row in conn.execute("SELECT chunk_hash, message_id FROM chunk_store"):
        message, _ = tg.channels[TARGET][row["message_id"]]
        message.raw_text, message.file.name = row["chunk_hash"], f"{row['chunk_hash']}.bin"
    built = manifest.build_manifest(
        conn, kdf_salt=salt, kdf_t=crypto.LEGACY_KDF_T, kdf_m=crypto.LEGACY_KDF_M,
        kdf_p=crypto.LEGACY_KDF_P, chunk_size=store.pinned_chunk_size(conn),
        frame_size=crypto.FRAME_SIZE, target_channel=TARGET,
    )
    await tg.send_file(manifest.serialize_manifest(built), manifest.LEGACY_MANIFEST_FILENAME,
                       manifest.MANIFEST_CAPTION, channel=INDEX)
    return tg, key, paths


@pytest.mark.asyncio
async def test_older_vault_keeps_working_then_upgrades_in_place(conn, tmp_path):
    tg, key, paths = await _legacy_vault(conn, tmp_path)

    # Still unlocks and restores exactly as before, from its plaintext manifest.
    assert store.unlock(conn, PASSPHRASE) == key
    legacy, legacy_key = manifest.open_manifest(await manifest.fetch_latest_manifest(tg, INDEX), PASSPHRASE)
    assert legacy_key == key and len(legacy["files"]) == 3
    assert store.upgrade_needed(conn) == ["kdf", "chunk_names", "index_channel"]

    # A kill between swapping a chunk and deleting its old message is resumed.
    tg.fail_delete = 1
    with pytest.raises(ConnectionError):
        await upgrade.upgrade_vault(conn, tg, key, PASSPHRASE)
    result = await upgrade.upgrade_vault(conn, tg, key, PASSPHRASE)
    assert result["legacy_manifests"] == 1

    assert store.upgrade_needed(conn) == []
    assert store.kdf_params(conn)[1:] == (crypto.DEFAULT_KDF_T, crypto.DEFAULT_KDF_M, crypto.DEFAULT_KDF_P)
    assert store.unlock(conn, PASSPHRASE) == key  # same master key, wrapped under the raised KDF
    n_chunks = conn.execute("SELECT COUNT(*) FROM chunk_store").fetchone()[0]
    assert len(tg.channels[TARGET]) == n_chunks  # no leftover hash-named copies
    _assert_reveals_nothing(tg, conn, paths)

    sealed = await manifest.fetch_latest_manifest(tg, INDEX)
    assert manifest.is_sealed(sealed)
    opened, opened_key = manifest.open_manifest(sealed, PASSPHRASE)
    assert opened_key == key and "wrapped" in opened["kdf"]
    restored = await restore.restore(opened, tg, opened_key, tmp_path / "out")
    assert sorted(p.read_bytes() for p in restored) == sorted(p.read_bytes() for p in paths)


@pytest.mark.asyncio
async def test_upgrade_sets_a_new_passphrase_and_refuses_a_weak_one(conn, tmp_path):
    tg, key, _ = await _legacy_vault(conn, tmp_path, passphrase="hunter2hunter2")
    before = tg.visible(TARGET)
    with pytest.raises(crypto.WeakPassphrase):
        await upgrade.upgrade_vault(conn, tg, key, "hunter2hunter2")
    assert tg.visible(TARGET) == before and store.upgrade_needed(conn)

    await upgrade.upgrade_vault(conn, tg, key, PASSPHRASE)
    assert store.unlock(conn, PASSPHRASE) == key
    with pytest.raises(crypto.PassphraseError):
        store.unlock(conn, "hunter2hunter2")
    assert manifest.open_manifest(await manifest.fetch_latest_manifest(tg, INDEX), PASSPHRASE)[1] == key


def test_cli_upgrade_refuses_a_weak_passphrase_before_connecting(tmp_path, monkeypatch, capsys):
    db = tmp_path / "old.db"
    conn = store.connect(db)
    salt = b"\1" * 16
    weak_key = crypto.derive_master_key("hunter2hunter2", salt, crypto.LEGACY_KDF_T,
                                        crypto.LEGACY_KDF_M, crypto.LEGACY_KDF_P)
    for k, v in (("kdf_salt", base64.b64encode(salt).decode()), ("kdf_t", "3"), ("kdf_m", "65536"),
                 ("kdf_p", "4"), ("kdf_check", crypto.passphrase_verifier(weak_key)),
                 ("target_channel", str(TARGET)), ("index_channel", str(INDEX))):
        store.meta_set(conn, k, v)
    monkeypatch.setenv("OLD_PASS", "hunter2hunter2")
    monkeypatch.setattr(cli, "build_transport", lambda args: pytest.fail("connected"))

    assert cli.main(["upgrade", "--db", str(db), "--passphrase-env", "OLD_PASS"]) == 1
    assert "15" in capsys.readouterr().err
    assert isinstance(conn, sqlite3.Connection) and store.meta_get(conn, "kdf_t") == "3"
