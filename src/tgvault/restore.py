"""
restore.py — restore files from a manifest, and verify an archive's health,
using any account that merely belongs to the channels (no local index DB,
no uploading account required).

Restore needs nothing but the manifest and read access to the chunks'
channel: each file's chunks are downloaded in order, decrypted with the
passphrase-derived master key, concatenated, and written out via a `.part`
temp file that is renamed into place only once the whole file's sha256
matches the manifest — so a killed restore never leaves a half-written file
at the final name.

Verify re-downloads a sample of chunks (rather than the whole archive) and
checks that each still decrypts and hashes correctly, as a cheap health
check that doesn't require pulling every byte back down.
"""
from __future__ import annotations

import hashlib
import random
import tempfile
from pathlib import Path
from typing import Any

from . import crypto
from .limits import Blocked
from .login import SessionBusy, SessionExpired


class RestoreError(Exception):
    """Raised when a restored file's bytes don't match the manifest."""


class VerifyError(Exception):
    """Raised when a sampled chunk fails to decrypt or doesn't hash correctly."""


async def _download_chunk_plaintext(transport: Any, master_key: bytes, chunk: dict, *,
                                    download=None) -> bytes:
    content_hash = bytes.fromhex(chunk["hash"])
    stored = await (download or transport.download_media)(chunk["message_id"])
    return crypto.decrypt_chunk(stored, master_key, content_hash)


async def restore_file(transport: Any, master_key: bytes, file_entry: dict,
                        dest_dir: str | Path) -> Path:
    """Restore one manifest file entry into `dest_dir`.

    Writes to a temporary `.part` file first, then renames to `<name>` only after the
    reassembled plaintext's sha256 matches the manifest's recorded hash.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    name = file_entry["name"]
    if (not isinstance(name, str) or name in ("", ".", "..")
            or "/" in name or "\\" in name or "\x00" in name):
        raise RestoreError(f"invalid filename in manifest: {name!r}")
    final_path = dest_dir / name

    hasher = hashlib.sha256()
    part = tempfile.NamedTemporaryFile(dir=dest_dir, suffix=".part", delete=False)
    part_path = Path(part.name)
    try:
        with part:
            for chunk in sorted(file_entry["chunks"], key=lambda c: c["idx"]):
                plaintext = await _download_chunk_plaintext(transport, master_key, chunk)
                hasher.update(plaintext)
                part.write(plaintext)
        if hasher.hexdigest() != file_entry["sha256"]:
            raise RestoreError(
                f"restored {name!r} hash mismatch: "
                f"expected {file_entry['sha256']}, got {hasher.hexdigest()}"
            )
        part_path.rename(final_path)
    finally:
        part_path.unlink(missing_ok=True)
    return final_path


async def restore(manifest: dict, transport: Any, master_key: bytes,
                   dest_dir: str | Path) -> list[Path]:
    """Restore every file in `manifest` into `dest_dir`. Returns the restored paths.

    Only needs channel membership on `transport` — no local index DB and no
    particular uploading account, so this works from any account after the
    one that archived the data is banned or unavailable.
    """
    paths = []
    for file_entry in manifest["files"]:
        paths.append(await restore_file(transport, master_key, file_entry, dest_dir))
    return paths


def _sample_chunks(manifest: dict, sample_size: int, rng: random.Random) -> list[dict]:
    all_chunks = [chunk for file_entry in manifest["files"] for chunk in file_entry["chunks"]]
    if sample_size >= len(all_chunks):
        return all_chunks
    return rng.sample(all_chunks, sample_size)


async def verify(manifest: dict, transport: Any, master_key: bytes, *,
                  sample_size: int = 10, rng: random.Random | None = None) -> int:
    """Re-download a sample of up to `sample_size` chunks and confirm each
    still decrypts under `master_key` and hashes to its recorded content hash.

    Raises `VerifyError` on the first chunk that fails either check. Returns
    the number of chunks actually sampled and checked.
    """
    rng = rng or random.Random()
    sampled = _sample_chunks(manifest, sample_size, rng)
    for chunk in sampled:
        try:
            plaintext = await _download_chunk_plaintext(transport, master_key, chunk)
        except (Blocked, SessionBusy, SessionExpired):
            raise
        except Exception as exc:
            raise VerifyError(f"chunk message_id={chunk['message_id']} failed to decrypt: {exc}") from exc
        if hashlib.sha256(plaintext).hexdigest() != chunk["hash"]:
            raise VerifyError(f"chunk message_id={chunk['message_id']} content hash mismatch")
    return len(sampled)
