"""
catalog.py - list the archived media and serve cached thumbnails.

The listing reads only the `files` index, so it never touches Telegram. A
thumbnail is the small preview Telegram already keeps on the *source* message;
it is fetched through the transport, encrypted in the cache directory and
decrypted in memory when served. The original media is never downloaded here.
"""
from __future__ import annotations

import hmac
import os
import re
import sqlite3
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

DEFAULT_LIMIT = 50
MAX_LIMIT = 200
NO_THUMBNAIL_SUFFIX = ".none"
ENCRYPTED_THUMBNAIL_SUFFIX = ".enc"
_NONCE_SIZE = 12
_FILE_ID = re.compile(r"^[0-9a-fA-F-]{36}$")


_KIND_MIME = {"photo": "image/jpeg", "video": "video/mp4", "audio": "audio/mpeg",
              "voice": "audio/ogg"}


def kind_of(row: sqlite3.Row) -> str:
    """The stored media kind; rows archived before it was recorded count as plain documents."""
    return row["media_kind"] or "document"


def media_type(row: sqlite3.Row) -> str:
    """A content type from the media kind alone: no file name is kept to guess from."""
    return _KIND_MIME.get(kind_of(row), "application/octet-stream")


def _row(row: sqlite3.Row, cache_dir: Path | None) -> dict[str, Any]:
    can_preview = row["source_chat"] is not None and row["source_msg_id"] is not None
    no_preview = cache_dir is not None and (cache_dir / f"{row['id']}{NO_THUMBNAIL_SUFFIX}").exists()
    return {
        "id": row["id"],
        "name": row["name"],
        "size": row["size"],
        "type": media_type(row),
        "kind": kind_of(row),
        "archived_at": row["created_at"],
        "original_date": row["original_date"],
        "duration": row["duration"],
        "width": row["width"],
        "height": row["height"],
        "source_chat": row["source_chat"],
        "source_msg_id": row["source_msg_id"],
        "thumbnail": f"/api/files/{row['id']}/thumbnail" if can_preview and not no_preview else None,
    }


def list_files(conn: sqlite3.Connection, *, offset: int = 0, limit: int = DEFAULT_LIMIT,
               cache_dir: Path | None = None) -> dict[str, Any]:
    """One page of archived files, newest first, plus the total for paging."""
    limit = max(1, min(limit, MAX_LIMIT))
    offset = max(0, offset)
    total = conn.execute("SELECT COUNT(*) FROM files").fetchone()[0]
    rows = conn.execute(
        "SELECT * FROM files ORDER BY created_at DESC, CAST(name AS INTEGER) DESC LIMIT ? OFFSET ?", (limit, offset),
    ).fetchall()
    return {
        "total": total,
        "offset": offset,
        "limit": limit,
        "next_offset": offset + len(rows) if offset + len(rows) < total else None,
        "files": [_row(row, cache_dir) for row in rows],
    }


def thumbnail_path(cache_dir: Path, file_id: str) -> Path:
    if not _FILE_ID.match(file_id):
        raise ValueError("bad file id")
    return cache_dir / f"{file_id}.jpg"


async def get_thumbnail(conn: sqlite3.Connection, transport_factory, cache_dir: Path,
                        file_id: str, master_key: bytes | None) -> bytes | None:
    """Read a cached thumbnail or fetch and encrypt it with the unlocked vault key."""
    legacy = thumbnail_path(cache_dir, file_id)
    if legacy.is_file():
        return legacy.read_bytes()
    if master_key is None:
        return None
    cipher = AESGCM(hmac.digest(master_key, b"tgvault.thumbnail.v1", "sha256"))
    aad = file_id.encode("ascii")
    path = legacy.with_suffix(ENCRYPTED_THUMBNAIL_SUFFIX)
    if path.is_file():
        sealed = path.read_bytes()
        return cipher.decrypt(sealed[:_NONCE_SIZE], sealed[_NONCE_SIZE:], aad)
    if (cache_dir / f"{file_id}{NO_THUMBNAIL_SUFFIX}").exists():
        return None
    row = conn.execute(
        "SELECT source_chat, source_msg_id FROM files WHERE id = ?", (file_id,),
    ).fetchone()
    if row is None or row["source_chat"] is None or row["source_msg_id"] is None:
        return None
    transport = transport_factory(chat=row["source_chat"])
    try:
        data = await transport.download_thumbnail(row["source_msg_id"])
    finally:
        disconnect = getattr(transport, "disconnect", None)
        if disconnect is not None:
            await disconnect()
    cache_dir.mkdir(parents=True, exist_ok=True)
    if not data:
        (cache_dir / f"{file_id}{NO_THUMBNAIL_SUFFIX}").touch()
        return None
    tmp = path.with_suffix(".tmp")
    nonce = os.urandom(_NONCE_SIZE)
    tmp.write_bytes(nonce + cipher.encrypt(nonce, data, aad))
    tmp.replace(path)
    return data
