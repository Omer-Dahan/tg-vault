"""
catalog.py - list the archived media and serve cached thumbnails.

The listing reads only the `files` index, so it never touches Telegram. A
thumbnail is the small preview Telegram already keeps on the *source* message;
it is fetched once through the transport, written to the cache directory and
served from disk afterwards. The original media is never downloaded here.
"""
from __future__ import annotations

import mimetypes
import re
import sqlite3
from pathlib import Path
from typing import Any

DEFAULT_LIMIT = 50
MAX_LIMIT = 200
NO_THUMBNAIL_SUFFIX = ".none"
_FILE_ID = re.compile(r"^[0-9a-fA-F-]{36}$")


def media_type(name: str) -> str:
    guessed, _ = mimetypes.guess_type(name)
    return guessed or "application/octet-stream"


_MIME_KIND = (("image/", "photo"), ("video/", "video"), ("audio/", "audio"))


def kind_of(row: sqlite3.Row) -> str:
    """The stored media kind; rows archived before it was recorded fall back to the file type."""
    if row["media_kind"]:
        return row["media_kind"]
    mime = media_type(row["name"])
    return next((kind for prefix, kind in _MIME_KIND if mime.startswith(prefix)), "document")


def _row(row: sqlite3.Row, cache_dir: Path | None) -> dict[str, Any]:
    can_preview = row["source_chat"] is not None and row["source_msg_id"] is not None
    no_preview = cache_dir is not None and (cache_dir / f"{row['id']}{NO_THUMBNAIL_SUFFIX}").exists()
    return {
        "id": row["id"],
        "name": row["name"],
        "size": row["size"],
        "type": media_type(row["name"]),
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
        "SELECT * FROM files ORDER BY created_at DESC, id LIMIT ? OFFSET ?", (limit, offset),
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
                        file_id: str) -> bytes | None:
    """Cached thumbnail bytes, fetched from the source message on first use.

    Returns None when the file is unknown or its source message has no preview.
    """
    path = thumbnail_path(cache_dir, file_id)
    if path.is_file():
        return path.read_bytes()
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
    tmp.write_bytes(data)
    tmp.replace(path)
    return data
