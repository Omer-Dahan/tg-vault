"""
manifest.py — the manifest format and its mirror to the index channel.

A manifest is the self-contained, restorable record of an archive: the KDF
params needed to re-derive the master key from a passphrase, and every file's
chunk list. The SQLite index (`store.py`) is a fast local cache of exactly
this data; the manifest alone is enough to run `restore`.

Salt and the argon2 params are never module constants here — they come from
whoever drives the archive (the CLI / config), because they are generated
fresh per archive and must be stored, not assumed.

What goes to the index channel is a sealed envelope (format 2): only the KDF
salt and params are in the clear, because a reader needs them to turn the
passphrase into a key. Names, sizes, hashes, chunk message ids and the storage
channel are AES-256-GCM encrypted under a key derived from the master key.
A plaintext format-1 manifest (what older versions published, and what
`tgvault manifest` exports locally) still opens.
"""
from __future__ import annotations

import base64
import hashlib
import json
import hmac
import sqlite3

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from . import crypto, limits, store


class ManifestError(ValueError):
    """Raised when manifest bytes do not parse into a valid tgvault manifest."""


def build_manifest(conn: sqlite3.Connection, *, kdf_salt: bytes, kdf_t: int, kdf_m: int,
                    kdf_p: int, chunk_size: int, frame_size: int, target_channel: int) -> dict:
    """Build the manifest dict from the index DB's current `files`/`chunks` rows.

    File order is the file number, so the same DB state always builds the
    same manifest — required for the written-every-50-files mirror to be
    byte-stable rather than reordering files on every write.
    """
    manifest: dict = {
        "version": 1,
        "kdf": {
            "algo": "argon2id",
            "salt": base64.b64encode(kdf_salt).decode("ascii"),
            "t": kdf_t,
            "m": kdf_m,
            "p": kdf_p,
        },
        "chunk_size": chunk_size,
        "frame_size": frame_size,
        "target_channel": target_channel,
        "files": [],
    }

    verifier = store.meta_get(conn, "kdf_check")
    if verifier is not None:
        manifest["kdf"]["check"] = verifier
    wrapped = store.meta_get(conn, "kdf_wrapped")
    if wrapped is not None:
        manifest["kdf"]["wrapped"] = wrapped

    files = conn.execute(
        "SELECT * FROM files ORDER BY CAST(name AS INTEGER)"
    ).fetchall()
    for file_row in files:
        chunk_rows = conn.execute(
            "SELECT idx, message_id, chunk_hash, size FROM chunks "
            "WHERE file_id = ? ORDER BY idx",
            (file_row["id"],),
        ).fetchall()
        manifest["files"].append({
            "name": file_row["name"],
            "size": file_row["size"],
            "sha256": file_row["sha256"],
            "source_msg_id": file_row["source_msg_id"],
            "chunks": [
                {
                    "idx": c["idx"],
                    "message_id": c["message_id"],
                    "hash": c["chunk_hash"],
                    "size": c["size"],
                }
                for c in chunk_rows
            ],
        })

    return manifest


def serialize_manifest(manifest: dict) -> bytes:
    """Deterministic bytes for a manifest dict: stable key order (as built,
    never alphabetically sorted) and no incidental whitespace, so the same
    manifest state always serializes to the same bytes."""
    return json.dumps(manifest, sort_keys=False, separators=(",", ":"),
                       ensure_ascii=True).encode("utf-8")


def parse_manifest(data: bytes | str) -> dict:
    """Inverse of `serialize_manifest` (and of any equivalently-shaped JSON).

    Raises `ManifestError` on anything that isn't a well-formed tgvault
    manifest: invalid JSON, missing/malformed required fields, or an
    unsupported version.
    """
    try:
        manifest = json.loads(data)
    except (ValueError, TypeError) as exc:
        raise ManifestError(f"manifest is not valid JSON: {exc}") from exc

    if not isinstance(manifest, dict):
        raise ManifestError("manifest root must be a JSON object")

    if manifest.get("version") != 1:
        raise ManifestError(f"unsupported manifest version {manifest.get('version')!r}")

    kdf = manifest.get("kdf")
    if not isinstance(kdf, dict) or kdf.get("algo") != "argon2id":
        raise ManifestError("manifest.kdf is missing or not argon2id")
    try:
        base64.b64decode(kdf["salt"], validate=True)
    except Exception as exc:
        raise ManifestError(f"manifest.kdf.salt is not valid base64: {exc}") from exc
    for key in ("t", "m", "p"):
        if not isinstance(kdf.get(key), int):
            raise ManifestError(f"manifest.kdf.{key} must be an integer")

    for key in ("chunk_size", "frame_size", "target_channel"):
        if not isinstance(manifest.get(key), int):
            raise ManifestError(f"manifest.{key} must be an integer")

    files = manifest.get("files")
    if not isinstance(files, list):
        raise ManifestError("manifest.files must be a list")
    for file_entry in files:
        if not isinstance(file_entry, dict):
            raise ManifestError("manifest.files entries must be objects")
        for key in ("name", "size", "sha256", "chunks"):
            if key not in file_entry:
                raise ManifestError(f"manifest.files entry missing {key!r}")
        if not isinstance(file_entry["chunks"], list):
            raise ManifestError("file entry's chunks must be a list")
        for chunk_entry in file_entry["chunks"]:
            if not isinstance(chunk_entry, dict):
                raise ManifestError("chunk entries must be objects")
            for key in ("idx", "message_id", "hash", "size"):
                if key not in chunk_entry:
                    raise ManifestError(f"chunk entry missing {key!r}")

    return manifest


def kdf_salt_bytes(manifest: dict) -> bytes:
    """Decode `manifest["kdf"]["salt"]` back to raw bytes."""
    return base64.b64decode(manifest["kdf"]["salt"])


SEALED_FORMAT = "tgvault-sealed"
SEALED_VERSION = 2
# The clear part of an envelope: what a reader needs to derive the key.
_CLEAR_KDF_KEYS = ("algo", "salt", "t", "m", "p", "wrapped")


def _clear_header(kdf: dict) -> dict:
    return {"format": SEALED_FORMAT, "version": SEALED_VERSION,
            "kdf": {k: kdf[k] for k in _CLEAR_KDF_KEYS if k in kdf}}


def seal_manifest(manifest: dict, master_key: bytes) -> bytes:
    """The bytes published to the index channel for `manifest`.

    The nonce is derived from the plaintext, so the same manifest state seals
    to the same bytes (the mirror stays byte-stable and unchanged snapshots are
    not re-sent) and two different states never share a nonce.
    """
    header = _clear_header(manifest["kdf"])
    aad = serialize_manifest(header)
    body = serialize_manifest(manifest)
    key = crypto.manifest_key(master_key)
    nonce = hmac.digest(key, b"nonce" + body, "sha256")[: crypto.NONCE_LEN]
    sealed = AESGCM(key).encrypt(nonce, body, aad)
    return serialize_manifest({
        **header,
        "nonce": base64.b64encode(nonce).decode("ascii"),
        "body": base64.b64encode(sealed).decode("ascii"),
    })


def is_sealed(data: bytes | str) -> bool:
    try:
        doc = json.loads(data)
    except (ValueError, TypeError):
        return False
    return isinstance(doc, dict) and doc.get("format") == SEALED_FORMAT


def open_manifest(data: bytes | str, passphrase: str) -> tuple[dict, bytes]:
    """Manifest dict and master key from published or exported manifest bytes.

    Opens a sealed envelope, and also a plaintext format-1 manifest from an
    older vault or a local export, so an older vault keeps restoring.
    Raises `crypto.PassphraseError` for a wrong passphrase.
    """
    if not is_sealed(data):
        manifest = parse_manifest(data)
        kdf = manifest["kdf"]
        key = crypto.unlock_key(passphrase, kdf_salt_bytes(manifest), kdf["t"], kdf["m"], kdf["p"],
                                kdf.get("check"), kdf.get("wrapped"))
        return manifest, key

    doc = json.loads(data)
    if doc.get("version") != SEALED_VERSION:
        raise ManifestError(f"unsupported sealed manifest version {doc.get('version')!r}")
    kdf = doc.get("kdf")
    if not isinstance(kdf, dict) or kdf.get("algo") != "argon2id" or not all(
        isinstance(kdf.get(k), int) for k in ("t", "m", "p")
    ):
        raise ManifestError("sealed manifest kdf is missing or malformed")
    try:
        salt = base64.b64decode(kdf["salt"], validate=True)
        nonce = base64.b64decode(doc["nonce"], validate=True)
        sealed = base64.b64decode(doc["body"], validate=True)
    except (KeyError, TypeError, ValueError) as exc:
        raise ManifestError(f"sealed manifest is malformed: {exc}") from exc

    key = crypto.derive_master_key(passphrase, salt, kdf["t"], kdf["m"], kdf["p"])
    if "wrapped" in kdf:
        key = crypto.unwrap_key(key, kdf["wrapped"])
    try:
        body = AESGCM(crypto.manifest_key(key)).decrypt(
            nonce, sealed, serialize_manifest(_clear_header(kdf)),
        )
    except InvalidTag as exc:
        raise crypto.PassphraseError("סיסמה שגויה") from exc
    return parse_manifest(body), key


# Mirror cadence: the manifest is re-written to the index channel every
# `MIRROR_INTERVAL` archived files, so a lost local DB never loses more than
# that many files' worth of restorability.
MIRROR_INTERVAL = 50


def due_for_mirror(file_count: int, interval: int = MIRROR_INTERVAL) -> bool:
    """Whether the manifest should be mirrored after archiving `file_count`
    files total (1-indexed count of files currently in the index)."""
    return file_count > 0 and file_count % interval == 0


MANIFEST_FILENAME = "manifest.bin"
# What older versions named the plaintext manifests they published.
LEGACY_MANIFEST_FILENAME = "manifest.json"
MANIFEST_CAPTION = "tgvault-manifest"


async def _send_manifest(conn, transport, index_channel: int, payload: bytes,
                         settings: limits.Settings) -> int:
    limits.check_window(conn, settings)
    limits.check_quota(conn, settings, nbytes=len(payload), messages=1, may_grant=False)
    message_id = await transport.send_file(
        payload, MANIFEST_FILENAME, MANIFEST_CAPTION, channel=index_channel,
    )
    limits.charge(conn, nbytes=len(payload))
    return message_id


async def mirror_manifest_if_due(conn: sqlite3.Connection, transport, index_channel: int,
                                  manifest: dict, master_key: bytes) -> int | None:
    """Mirror `manifest` to the index channel iff the current file count has
    just crossed a `MIRROR_INTERVAL` boundary. Returns the message_id, or
    None if this call did not mirror."""
    file_count = conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"]
    if not due_for_mirror(file_count):
        return None
    async with limits.upload_lock(conn):
        return await _send_manifest(
            conn, transport, index_channel, seal_manifest(manifest, master_key),
            limits.Settings.load(conn),
        )


class ManifestPublisher:
    """Publish cumulative snapshots of committed files during an archive run."""

    def __init__(self, conn: sqlite3.Connection, transport, target_channel: int,
                 settings: limits.Settings, master_key: bytes) -> None:
        self.conn = conn
        self.master_key = master_key
        self.transport = transport
        self.settings = settings
        self.target_channel = target_channel
        self.index_channel = store.meta_get(conn, "index_channel")
        self.last_count = None
        if self.index_channel is not None:
            configured_target = store.meta_get(conn, "target_channel")
            if configured_target is not None and target_channel != int(configured_target):
                raise ManifestError("archive target does not match the configured vault channel")

    async def publish(self, *, final: bool = False) -> None:
        if self.index_channel is None:
            return
        if not final:
            count = self.conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"]
            if count == self.last_count or not due_for_mirror(count):
                return
        async with limits.upload_lock(self.conn):
            count = self.conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"]
            if count == 0 or (not final and count == self.last_count):
                return
            params = store.kdf_params(self.conn)
            if params is None:
                raise ManifestError("vault is missing its KDF salt")
            salt, kdf_t, kdf_m, kdf_p = params
            manifest = build_manifest(
                self.conn, kdf_salt=salt, kdf_t=kdf_t, kdf_m=kdf_m, kdf_p=kdf_p,
                chunk_size=store.pinned_chunk_size(self.conn), frame_size=crypto.FRAME_SIZE,
                target_channel=self.target_channel,
            )
            payload = seal_manifest(manifest, self.master_key)
            digest = hashlib.sha256(payload).hexdigest()
            mirror_key = f"manifest_digest:{self.index_channel}"
            if store.meta_get(self.conn, mirror_key) != digest:
                await _send_manifest(
                    self.conn, self.transport, int(self.index_channel), payload, self.settings,
                )
                store.meta_set(self.conn, mirror_key, digest)
            self.last_count = count


def _is_manifest_message(message, names=(MANIFEST_FILENAME, LEGACY_MANIFEST_FILENAME)) -> bool:
    return (getattr(message, "raw_text", None) == MANIFEST_CAPTION
            and bool(getattr(message, "document", None))
            and getattr(getattr(message, "file", None), "name", None) in names)


async def fetch_latest_manifest(transport, index_channel: int) -> bytes:
    """Bytes of the newest manifest in the index channel, sealed or legacy;
    open them with `open_manifest`."""
    # Ignore ordinary channel traffic. Newest first, whatever the transport's default.
    async for message in transport.iter_messages(index_channel, reverse=False):
        if _is_manifest_message(message):
            return await transport.download_media(message.id)
    raise ManifestError(f"no tgvault manifest found in index channel {index_channel}")


async def delete_legacy_manifests(transport, index_channel: int) -> int:
    """Delete the plaintext manifests older versions published to the index
    channel. Their file names, sizes and hashes stay readable for as long as
    those messages exist, whatever is published after them."""
    ids = [message.id async for message in transport.iter_messages(index_channel, reverse=False)
           if _is_manifest_message(message, (LEGACY_MANIFEST_FILENAME,))]
    if ids:
        await transport.delete_messages(ids, channel=index_channel)
    return len(ids)
