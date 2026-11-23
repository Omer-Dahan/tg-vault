"""
store.py — SQLite index and content-addressed chunk store.

Schema and `pinned_chunk_size()` ported from InfiDrive's `db.py` pattern, scoped
down to tgvault's single passphrase-keyed archive (no owner_id: one archive, one
master key, chunks dedup across the whole channel instead of per user).

Upload goes through a `Transport` so tests never touch the network: a fake
implementation in tests stands in for a real Telethon-backed one.
"""
from __future__ import annotations

import base64
import hashlib
import os
import sqlite3
import time
import uuid
from pathlib import Path
from typing import AsyncIterator, Callable, Protocol

from . import chunker, crypto, limits

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    size            INTEGER NOT NULL,
    sha256          TEXT NOT NULL,
    n_chunks        INTEGER NOT NULL,
    source_chat     INTEGER,
    source_msg_id   INTEGER,
    created_at      INTEGER NOT NULL,
    original_date   INTEGER,
    media_kind      TEXT,
    duration        REAL,
    width           INTEGER,
    height          INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_files_sha256 ON files(sha256);

CREATE TABLE IF NOT EXISTS chunks (
    file_id     TEXT NOT NULL,
    idx         INTEGER NOT NULL,
    message_id  INTEGER NOT NULL,
    chunk_hash  TEXT NOT NULL,
    size        INTEGER NOT NULL,
    channel_id  INTEGER NOT NULL,
    PRIMARY KEY (file_id, idx)
);

CREATE TABLE IF NOT EXISTS chunk_store (
    chunk_hash  TEXT NOT NULL,
    channel_id  INTEGER NOT NULL,
    message_id  INTEGER NOT NULL,
    size        INTEGER NOT NULL,
    refcount    INTEGER NOT NULL DEFAULT 0,
    -- 1 once the stored message is named by its keyed tag; 0 for messages
    -- named and captioned by the plaintext hash, as older versions sent them.
    opaque      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (chunk_hash, channel_id)
);

-- Written before a chunk is sent and cleared once its message id is indexed.
-- A row that survives a restart means the send may have reached Telegram
-- without being recorded, so the channel is searched before sending again.
CREATE TABLE IF NOT EXISTS pending_uploads (
    chunk_hash  TEXT NOT NULL,
    channel_id  INTEGER NOT NULL,
    started_at  INTEGER NOT NULL,
    PRIMARY KEY (chunk_hash, channel_id)
);

CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    source_chat     INTEGER,
    target_channel  INTEGER,
    status          TEXT NOT NULL,
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS api_jobs (
    job_id          TEXT PRIMARY KEY REFERENCES jobs(id),
    min_id          INTEGER NOT NULL,
    max_id          INTEGER NOT NULL,
    sender_id       INTEGER,
    trial           INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS job_ranges (
    job_id      TEXT NOT NULL,
    start_id    INTEGER NOT NULL,
    end_id      INTEGER NOT NULL,
    status      TEXT NOT NULL,
    claimed_by  TEXT,
    updated_at  INTEGER NOT NULL,
    walked_end  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, start_id)
);

-- Telegram's own identity of a source file (document or photo id) with its
-- announced size, so a re-sent copy is recognised before any byte is fetched.
CREATE TABLE IF NOT EXISTS source_identities (
    identity    TEXT NOT NULL,
    size        INTEGER NOT NULL,
    file_id     TEXT NOT NULL,
    PRIMARY KEY (identity, size)
);

CREATE TABLE IF NOT EXISTS archive_ops (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind        TEXT NOT NULL,
    payload     TEXT NOT NULL,
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key     TEXT PRIMARY KEY,
    value   TEXT
);
"""


# Source facts added after the first release; older databases get them as NULL.
FILE_FACT_COLUMNS = (
    ("original_date", "INTEGER"), ("media_kind", "TEXT"), ("duration", "REAL"),
    ("width", "INTEGER"), ("height", "INTEGER"),
)


def _add_missing_file_columns(conn: sqlite3.Connection) -> None:
    have = {row["name"] for row in conn.execute("PRAGMA table_info(files)")}
    for column, kind in FILE_FACT_COLUMNS:
        if column not in have:
            conn.execute(f"ALTER TABLE files ADD COLUMN {column} {kind}")


def next_file_number(conn: sqlite3.Connection) -> int:
    """The next plain ascending number a stored file is named by."""
    row = conn.execute("SELECT MAX(CAST(name AS INTEGER)) FROM files").fetchone()
    return (row[0] or 0) + 1


def _renumber_legacy_names(conn: sqlite3.Connection) -> None:
    """Replace any source filename an older vault kept with a plain number."""
    rows = conn.execute("SELECT id, name FROM files ORDER BY created_at, id").fetchall()
    if all(str(r["name"]).isdigit() for r in rows):
        return
    taken = {int(r["name"]) for r in rows if str(r["name"]).isdigit()}
    number = max(taken, default=0)
    for r in rows:
        if not str(r["name"]).isdigit():
            number += 1
            conn.execute("UPDATE files SET name = ? WHERE id = ?", (str(number), r["id"]))
    conn.commit()


def _add_missing_chunk_columns(conn: sqlite3.Connection) -> None:
    have = {row["name"] for row in conn.execute("PRAGMA table_info(chunk_store)")}
    if "opaque" not in have:
        # Every row an older version wrote is named by its plaintext hash.
        conn.execute("ALTER TABLE chunk_store ADD COLUMN opaque INTEGER NOT NULL DEFAULT 0")


def connect(db_path: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    _add_missing_file_columns(conn)
    _add_missing_chunk_columns(conn)
    if "trial" not in {row["name"] for row in conn.execute("PRAGMA table_info(api_jobs)")}:
        conn.execute("ALTER TABLE api_jobs ADD COLUMN trial INTEGER NOT NULL DEFAULT 0")
    if "walked_end" not in {row["name"] for row in conn.execute("PRAGMA table_info(job_ranges)")}:
        conn.execute("ALTER TABLE job_ranges ADD COLUMN walked_end INTEGER NOT NULL DEFAULT 0")
    _renumber_legacy_names(conn)
    conn.commit()

    limits.ensure_schema(conn)
    return conn


def meta_get(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def meta_set(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )
    conn.commit()


class VaultAlreadyInitialized(ValueError):
    """The vault's key metadata already exists."""


# Format 2: sealed manifests and opaque chunk names. A vault without this mark
# was created by an older version and may still hold revealing messages.
VAULT_FORMAT = "2"


def initialize_vault(conn: sqlite3.Connection, *, passphrase: str,
                     target_channel: int, index_channel: int) -> bytes:
    crypto.check_passphrase_strength(passphrase)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        if meta_get(conn, "kdf_salt") is not None:
            raise VaultAlreadyInitialized("הכספת כבר מאותחלת")
        salt = os.urandom(16)
        key = crypto.derive_master_key(passphrase, salt)
        conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", (
            ("kdf_salt", base64.b64encode(salt).decode("ascii")),
            ("kdf_t", str(crypto.DEFAULT_KDF_T)),
            ("kdf_m", str(crypto.DEFAULT_KDF_M)),
            ("kdf_p", str(crypto.DEFAULT_KDF_P)),
            ("target_channel", str(target_channel)),
            ("index_channel", str(index_channel)),
            ("kdf_check", crypto.passphrase_verifier(key)),
            ("vault_format", VAULT_FORMAT),
        ))
    return key


def kdf_params(conn: sqlite3.Connection) -> tuple[bytes, int, int, int] | None:
    """The vault's stored salt and argon2 params, or None before init."""
    salt_b64 = meta_get(conn, "kdf_salt")
    if salt_b64 is None:
        return None
    return (
        base64.b64decode(salt_b64),
        int(meta_get(conn, "kdf_t") or crypto.LEGACY_KDF_T),
        int(meta_get(conn, "kdf_m") or crypto.LEGACY_KDF_M),
        int(meta_get(conn, "kdf_p") or crypto.LEGACY_KDF_P),
    )


def unlock(conn: sqlite3.Connection, passphrase: str) -> bytes:
    """The vault's master key, from its own stored params (old vaults included)."""
    params = kdf_params(conn)
    if params is None:
        raise crypto.PassphraseError("הכספת אינה מאותחלת")
    return crypto.unlock_key(passphrase, *params, meta_get(conn, "kdf_check"),
                             meta_get(conn, "kdf_wrapped"))


def kdf_is_current(conn: sqlite3.Connection) -> bool:
    params = kdf_params(conn)
    wanted = (crypto.DEFAULT_KDF_T, crypto.DEFAULT_KDF_M, crypto.DEFAULT_KDF_P)
    return params is not None and all(have >= want for have, want in zip(params[1:], wanted))


def upgrade_kdf(conn: sqlite3.Connection, master_key: bytes, passphrase: str) -> None:
    """Move the passphrase onto the current KDF params without touching chunks.

    The master key stays (every stored chunk is keyed off it); a fresh salt
    and the raised params derive a key that wraps it. `passphrase` may be a
    new one, which is how a vault with a weak passphrase gets a strong one.
    """
    crypto.check_passphrase_strength(passphrase)
    salt = os.urandom(16)
    kek = crypto.derive_master_key(passphrase, salt)
    with conn:
        conn.executemany(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (
                ("kdf_salt", base64.b64encode(salt).decode("ascii")),
                ("kdf_t", str(crypto.DEFAULT_KDF_T)),
                ("kdf_m", str(crypto.DEFAULT_KDF_M)),
                ("kdf_p", str(crypto.DEFAULT_KDF_P)),
                ("kdf_check", crypto.passphrase_verifier(kek)),
                ("kdf_wrapped", crypto.wrap_key(kek, master_key)),
            ),
        )


def upgrade_needed(conn: sqlite3.Connection) -> list[str]:
    """What still reveals or weakens an older vault; empty when it is current."""
    if meta_get(conn, "kdf_salt") is None:
        return []
    reasons = []
    if not kdf_is_current(conn):
        reasons.append("kdf")
    if conn.execute("SELECT 1 FROM chunk_store WHERE opaque = 0 LIMIT 1").fetchone():
        reasons.append("chunk_names")
    if meta_get(conn, "vault_format") != VAULT_FORMAT:
        reasons.append("index_channel")
    return reasons


def pinned_chunk_size(conn: sqlite3.Connection) -> int:
    """The chunk size to use for this store, pinned in `meta` on first use.

    chunk_size is a permanent storage-format constant, not a tuning knob: the
    dedup index is keyed by the sha256 of each fixed-size chunk, so re-chunking
    the same bytes at a different boundary forks the dedup space. The first
    call pins `chunker.CHUNK_SIZE`; every later call reuses that pinned value,
    even if `chunker.CHUNK_SIZE` changes afterwards.
    """
    stored = meta_get(conn, "chunk_size")
    if stored is None:
        meta_set(conn, "chunk_size", str(chunker.CHUNK_SIZE))
        return chunker.CHUNK_SIZE
    return int(stored)


async def disconnect_transport(transport) -> None:
    disconnect = getattr(transport, "disconnect", None)
    if disconnect is not None:
        await disconnect()


class Transport(Protocol):
    """What the store needs from Telegram. Tests implement a fake so no call
    ever touches the network; a real implementation wraps a Telethon client."""

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        """Upload `data` as a document; return its stable message_id."""
        ...

    async def download_media(self, message_id: int) -> bytes:
        """Download a previously-sent document's bytes by message_id."""
        ...

    def iter_messages(self, chat: int, **kwargs) -> AsyncIterator:
        """Iterate messages in `chat` (used by scan/archive, not by the store)."""
        ...


async def find_orphan_upload(transport, channel_id: int, caption: str,
                             payload_size: int) -> int | None:
    """Message id of a chunk that reached the channel but was never indexed.

    A kill or a dropped connection between Telegram accepting the upload and
    the local index recording it leaves exactly this orphan. The chunk's keyed
    tag is its caption, so a caption search finds it without downloading anything.
    """
    iter_messages = getattr(transport, "iter_messages", None)
    if iter_messages is None:
        return None
    async for message in iter_messages(channel_id, search=caption, limit=20):
        if getattr(message, "raw_text", None) != caption:
            continue
        if getattr(message, "document", None) is None:
            continue
        size = getattr(getattr(message, "file", None), "size", None)
        if isinstance(size, int) and size != payload_size:
            continue
        return int(message.id)
    return None


async def store_file(conn: sqlite3.Connection, transport: Transport, path: str | Path,
                      master_key: bytes, channel_id: int, *,
                      source_chat: int | None = None, source_msg_id: int | None = None,
                      facts: dict | None = None,
                      settings: limits.Settings | None = None,
                      on_stored: Callable[[str], None] | None = None,
                      on_progress: Callable[[int, int, int], None] | None = None) -> dict:
    """Chunk, encrypt, dedup-upload and index one file. Returns the `files` row.

    Each chunk is resolved against `chunk_store` (by its own transaction) before
    the next one starts, so an already-uploaded chunk is never re-sent even if a
    later chunk fails. The `files`/`chunks` rows and the refcount bump for every
    chunk used are written together in ONE final transaction, so a crash or
    cancellation partway through leaves no `files` row and no refcount bump —
    only the (reusable, correctly deduped) chunk bytes already uploaded.
    `facts` carries what the source message said about the file (original_date,
    media_kind, duration, width, height); any key may be absent.
    on_stored can write a source checkpoint in the same transaction as the index.
    on_progress(chunks_done, chunks_total, bytes_done) fires after each chunk is
    resolved, whether it was uploaded or reused.
    """
    path = Path(path)
    chunk_size = pinned_chunk_size(conn)
    file_hash = chunker.file_sha256(path, chunk_size)

    existing = conn.execute("SELECT * FROM files WHERE sha256 = ?", (file_hash,)).fetchone()
    if existing is not None:
        if on_stored is not None:
            with conn:
                on_stored(existing["id"])
        return dict(existing)

    if settings is not None:
        missing: dict[str, int] = {}
        for plain_chunk in chunker.iter_chunks(path, chunk_size):
            chunk_hash = hashlib.sha256(plain_chunk).hexdigest()
            if chunk_hash not in missing and conn.execute(
                "SELECT 1 FROM chunk_store WHERE chunk_hash = ? AND channel_id = ?",
                (chunk_hash, channel_id),
            ).fetchone() is None:
                missing[chunk_hash] = crypto.encrypted_size(len(plain_chunk))
        limits.check_quota(conn, settings, nbytes=sum(missing.values()), messages=len(missing))

    resolved: list[tuple[str, int, int]] = []  # (chunk_hash, message_id, size)
    total_chunks = -(-path.stat().st_size // chunk_size)
    bytes_done = 0
    for plain_chunk in chunker.iter_chunks(path, chunk_size):
        chunk_hash = hashlib.sha256(plain_chunk).hexdigest()
        row = conn.execute(
            "SELECT message_id FROM chunk_store WHERE chunk_hash = ? AND channel_id = ?",
            (chunk_hash, channel_id),
        ).fetchone()
        if row is not None:
            message_id = int(row["message_id"])
        else:
            payload = crypto.encrypt_chunk(plain_chunk, master_key)
            if settings is not None:
                limits.check_window(conn, settings)
                limits.check_quota(conn, settings, nbytes=len(payload), messages=1)
            interrupted = conn.execute(
                "SELECT 1 FROM pending_uploads WHERE chunk_hash = ? AND channel_id = ?",
                (chunk_hash, channel_id),
            ).fetchone() is not None
            if not interrupted:
                with conn:
                    conn.execute(
                        "INSERT INTO pending_uploads (chunk_hash, channel_id, started_at) "
                        "VALUES (?, ?, ?)", (chunk_hash, channel_id, int(time.time())),
                    )
            tag = crypto.chunk_tag(master_key, chunk_hash)
            opaque = 1
            recovered = (await find_orphan_upload(transport, channel_id, tag, len(payload))
                         if interrupted else None)
            if recovered is None and interrupted:
                # Left pending by a version that captioned chunks with their hash.
                recovered = await find_orphan_upload(transport, channel_id, chunk_hash, len(payload))
                opaque = 0 if recovered is not None else 1
            if recovered is not None:
                message_id = recovered
            else:
                message_id = await transport.send_file(payload, f"{tag}.bin", tag)
            with conn:
                conn.execute(
                    "DELETE FROM pending_uploads WHERE chunk_hash = ? AND channel_id = ?",
                    (chunk_hash, channel_id),
                )
                conn.execute(
                    "INSERT INTO chunk_store (chunk_hash, channel_id, message_id, size, refcount, opaque) "
                    "VALUES (?, ?, ?, ?, 0, ?)",
                    (chunk_hash, channel_id, message_id, len(plain_chunk), opaque),
                )
                if settings is not None:
                    limits.charge(conn, nbytes=len(payload))
        resolved.append((chunk_hash, message_id, len(plain_chunk)))
        bytes_done += len(plain_chunk)
        if on_progress is not None:
            on_progress(len(resolved), total_chunks, bytes_done)

    file_id = str(uuid.uuid4())
    now = int(time.time())
    facts = facts or {}
    try:
        conn.execute(
            "INSERT INTO files (id, name, size, sha256, n_chunks, source_chat, source_msg_id, created_at, "
            "original_date, media_kind, duration, width, height) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (file_id, str(next_file_number(conn)), path.stat().st_size, file_hash, len(resolved),
             source_chat, source_msg_id, now,
             *(facts.get(column) for column, _ in FILE_FACT_COLUMNS)),
        )
        for idx, (chunk_hash, message_id, size) in enumerate(resolved):
            conn.execute(
                "INSERT INTO chunks (file_id, idx, message_id, chunk_hash, size, channel_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (file_id, idx, message_id, chunk_hash, size, channel_id),
            )
            conn.execute(
                "UPDATE chunk_store SET refcount = refcount + 1 "
                "WHERE chunk_hash = ? AND channel_id = ?",
                (chunk_hash, channel_id),
            )
        if on_stored is not None:
            on_stored(file_id)
        conn.commit()
    except BaseException:
        # Also Ctrl-C and task cancellation: never leave a half-written file
        # transaction open for a later commit on this connection to finish.
        conn.rollback()
        raise

    return dict(conn.execute("SELECT * FROM files WHERE id = ?", (file_id,)).fetchone())
