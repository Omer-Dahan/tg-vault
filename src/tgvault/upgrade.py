"""
upgrade.py - move a vault created by an older version onto the current format.

Older versions left three things behind that the current format does not:

* argon2id at 64 MiB / 3 passes. The master key cannot change (every stored
  chunk is keyed off it), so the upgrade wraps it under a key derived with the
  current, raised params and a fresh salt. A new passphrase can be set here.
* chunk messages named and captioned by the plaintext sha256 of the chunk,
  which lets anyone holding a copy of a file confirm it is in the vault.
  Telegram cannot rename a stored document, so each one is downloaded, checked
  to still decrypt, sent again under its keyed tag, and the old message deleted.
* plaintext manifests in the index channel. A sealed one is published and the
  plaintext ones are deleted.

Every step is safe to interrupt and rerun: a chunk swap commits before its old
message is deleted, and deletions that did not happen are retried first.
"""
from __future__ import annotations

import sqlite3
from typing import Callable

from . import crypto, limits, manifest as manifest_mod, store

_DELETE_PREFIX = "upgrade_delete:"


class UpgradeError(ValueError):
    """The vault cannot be upgraded as it stands."""


async def _delete_leftovers(conn: sqlite3.Connection, transport, channel: int) -> None:
    prefix = f"{_DELETE_PREFIX}{channel}:"
    rows = conn.execute(
        "SELECT key FROM meta WHERE key LIKE ? ORDER BY key", (prefix + "%",),
    ).fetchall()
    if not rows:
        return
    await transport.delete_messages([int(r["key"][len(prefix):]) for r in rows], channel=channel)
    with conn:
        conn.executemany("DELETE FROM meta WHERE key = ?", [(r["key"],) for r in rows])


async def _rename_chunk(conn: sqlite3.Connection, transport, master_key: bytes, row,
                        settings: limits.Settings) -> None:
    chunk_hash, channel, old_id = row["chunk_hash"], int(row["channel_id"]), int(row["message_id"])
    payload = await transport.download_media(old_id)
    # Never re-publish a chunk that no longer decrypts to its own hash.
    plain = crypto.decrypt_chunk(payload, master_key, bytes.fromhex(chunk_hash))
    if len(plain) != row["size"]:
        raise UpgradeError(f"chunk {old_id} has the wrong size")
    tag = crypto.chunk_tag(master_key, chunk_hash)

    interrupted = conn.execute(
        "SELECT 1 FROM pending_uploads WHERE chunk_hash = ? AND channel_id = ?", (chunk_hash, channel),
    ).fetchone() is not None
    new_id = (await store.find_orphan_upload(transport, channel, tag, len(payload))
              if interrupted else None)
    if new_id is None:
        async with limits.upload_lock(conn):
            limits.check_window(conn, settings)
            limits.check_quota(conn, settings, nbytes=len(payload), messages=1, may_grant=False)
            if not interrupted:
                with conn:
                    conn.execute(
                        "INSERT INTO pending_uploads (chunk_hash, channel_id, started_at) "
                        "VALUES (?, ?, strftime('%s','now'))", (chunk_hash, channel),
                    )
            new_id = await transport.send_file(payload, f"{tag}.bin", tag)
            limits.charge(conn, nbytes=len(payload))

    delete_key = f"{_DELETE_PREFIX}{channel}:{old_id}"
    with conn:
        conn.execute(
            "UPDATE chunk_store SET message_id = ?, opaque = 1 WHERE chunk_hash = ? AND channel_id = ?",
            (new_id, chunk_hash, channel),
        )
        conn.execute(
            "UPDATE chunks SET message_id = ? WHERE chunk_hash = ? AND channel_id = ?",
            (new_id, chunk_hash, channel),
        )
        conn.execute(
            "DELETE FROM pending_uploads WHERE chunk_hash = ? AND channel_id = ?", (chunk_hash, channel),
        )
        conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, '1')", (delete_key,))
    await transport.delete_messages([old_id], channel=channel)
    with conn:
        conn.execute("DELETE FROM meta WHERE key = ?", (delete_key,))


async def upgrade_vault(conn: sqlite3.Connection, transport, master_key: bytes, passphrase: str, *,
                        settings: limits.Settings | None = None,
                        log: Callable[[str], None] = lambda _: None) -> dict[str, int]:
    """Bring an older vault to the current format; see the module docstring.

    `master_key` comes from unlocking with the current passphrase; `passphrase`
    is the one to keep (the current one, or a new one). It must pass the
    strength check, so a weak one is refused before anything is touched.
    """
    crypto.check_passphrase_strength(passphrase)
    target = store.meta_get(conn, "target_channel")
    index_channel = store.meta_get(conn, "index_channel")
    if target is None or index_channel is None:
        raise UpgradeError("vault has no configured channels")
    target, index_channel = int(target), int(index_channel)
    settings = settings or limits.Settings.load(conn)
    result = {"kdf": 0, "chunks": 0, "legacy_manifests": 0}

    try:
        same_passphrase = store.unlock(conn, passphrase) == master_key
    except crypto.PassphraseError:
        same_passphrase = False
    if not same_passphrase or not store.kdf_is_current(conn):
        store.upgrade_kdf(conn, master_key, passphrase)
        result["kdf"] = 1
        log("argon2id raised to the current parameters")

    await _delete_leftovers(conn, transport, target)
    rows = conn.execute(
        "SELECT chunk_hash, channel_id, message_id, size FROM chunk_store "
        "WHERE opaque = 0 AND channel_id = ? ORDER BY rowid", (target,),
    ).fetchall()
    for n, row in enumerate(rows, 1):
        await _rename_chunk(conn, transport, master_key, row, settings)
        result["chunks"] += 1
        log(f"chunk {n}/{len(rows)} renamed")

    publisher = manifest_mod.ManifestPublisher(conn, transport, target, settings, master_key)
    await publisher.publish(final=True)
    result["legacy_manifests"] = await manifest_mod.delete_legacy_manifests(transport, index_channel)
    if result["legacy_manifests"]:
        log(f"deleted {result['legacy_manifests']} plaintext manifest(s) from the index channel")
    if conn.execute("SELECT 1 FROM chunk_store WHERE opaque = 0 LIMIT 1").fetchone() is None:
        store.meta_set(conn, "vault_format", store.VAULT_FORMAT)
    return result
