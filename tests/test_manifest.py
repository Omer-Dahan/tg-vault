import os

import pytest

from tgvault import chunker, limits, manifest, store

MASTER_KEY = b"\x24" * 32
KDF_SALT = b"\x01" * 16
KDF_T, KDF_M, KDF_P = 3, 65536, 4


class FakeTransport:
    """In-memory stand-in for Telethon: no network, ever."""

    def __init__(self):
        self.messages: dict[int, bytes] = {}
        self._next_id = 1
        self.sent: list[tuple[bytes, str, str]] = []

    async def send_file(self, data: bytes, filename: str, caption: str, *, channel: int | None = None) -> int:
        message_id = self._next_id
        self._next_id += 1
        self.messages[message_id] = data
        self.sent.append((data, filename, caption))
        return message_id

    async def download_media(self, message_id: int) -> bytes:
        return self.messages[message_id]

    async def iter_messages(self, chat: int, **kwargs):
        return
        yield  # pragma: no cover - makes this an async generator


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 16)
    return store.connect(tmp_path / "index.db")


def _write(tmp_path, name: str, data: bytes):
    path = tmp_path / name
    path.write_bytes(data)
    return path


def _build(conn, target_channel=-1001234567890):
    return manifest.build_manifest(
        conn,
        kdf_salt=KDF_SALT,
        kdf_t=KDF_T,
        kdf_m=KDF_M,
        kdf_p=KDF_P,
        chunk_size=store.pinned_chunk_size(conn),
        frame_size=262144,
        target_channel=target_channel,
    )


@pytest.mark.asyncio
async def test_round_trip_build_parse_restores_same_tree(conn, tmp_path):
    transport = FakeTransport()
    chunk_size = store.pinned_chunk_size(conn)
    for i in range(3):
        path = _write(tmp_path, f"f{i}.bin", os.urandom(chunk_size + i))
        await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1,
                                source_chat=100, source_msg_id=i)

    built = _build(conn)
    parsed = manifest.parse_manifest(manifest.serialize_manifest(built))

    assert parsed == built
    assert len(parsed["files"]) == 3
    assert manifest.kdf_salt_bytes(parsed) == KDF_SALT
    for file_entry in parsed["files"]:
        assert file_entry["chunks"], "every file keeps its chunk list"
        for chunk_entry in file_entry["chunks"]:
            assert set(chunk_entry) == {"idx", "message_id", "hash", "size"}


@pytest.mark.asyncio
async def test_manifest_written_at_50_file_intervals_is_byte_stable(conn, tmp_path):
    transport = FakeTransport()
    chunk_size = store.pinned_chunk_size(conn)

    limits.Settings(window_enabled=False).save(conn)
    first_mirrored_bytes = None
    for i in range(50):
        path = _write(tmp_path, f"f{i}.bin", os.urandom(chunk_size))
        await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)
        built = _build(conn)
        mirrored_id = await manifest.mirror_manifest_if_due(conn, transport, index_channel=-1,
                                                              manifest=built, master_key=MASTER_KEY)
        if i == 49:
            assert mirrored_id is not None
            first_mirrored_bytes = transport.messages[mirrored_id]

    assert first_mirrored_bytes is not None
    assert limits.usage_today(conn) == (len(first_mirrored_bytes), 1)

    # Rebuilding from the same (unchanged) DB state must serialize to the
    # exact same bytes: the mirror is byte-stable, not just equal-ish.
    rebuilt = _build(conn)
    assert manifest.seal_manifest(rebuilt, MASTER_KEY) == first_mirrored_bytes

    # One more file: not yet due for another mirror at 51.
    path = _write(tmp_path, "f50.bin", os.urandom(chunk_size))
    await store.store_file(conn, transport, path, MASTER_KEY, channel_id=1)
    built_51 = _build(conn)
    not_due = await manifest.mirror_manifest_if_due(conn, transport, index_channel=-1,
                                                      manifest=built_51, master_key=MASTER_KEY)
    assert not_due is None

    # The 50-file snapshot already mirrored stays byte-identical even though
    # the DB (and a freshly built manifest) has moved on to 51 files.
    assert transport.messages[mirrored_id] == first_mirrored_bytes


def test_corrupt_manifest_raises_typed_error():
    with pytest.raises(manifest.ManifestError):
        manifest.parse_manifest(b"not json at all")

    with pytest.raises(manifest.ManifestError):
        manifest.parse_manifest(b'{"version": 2, "kdf": {}, "files": []}')

    with pytest.raises(manifest.ManifestError):
        manifest.parse_manifest(b'{"version": 1, "files": []}')  # missing kdf

    valid_but_truncated = (
        b'{"version":1,"kdf":{"algo":"argon2id","salt":"AQ==","t":3,"m":65536,"p":4},'
        b'"chunk_size":16,"frame_size":262144,"target_channel":-1,'
        b'"files":[{"name":"a","size":1}]}'  # file entry missing sha256/chunks
    )
    with pytest.raises(manifest.ManifestError):
        manifest.parse_manifest(valid_but_truncated)
