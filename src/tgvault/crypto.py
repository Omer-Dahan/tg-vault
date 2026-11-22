"""
crypto.py — passphrase-keyed, framed authenticated encryption for stored chunks.

Ported from InfiDrive's `crypto.py` with the one deliberate change the tgvault
spec calls for: InfiDrive keys each chunk off (owner_id, content_hash), which
ties an archive to the uploading account. tgvault must restore from a
*different* account after a ban, so the key comes from a passphrase instead:

    master_key   = argon2id(passphrase, salt, t, m, p)
    per_chunk_key = HKDF-SHA256(master_key, salt=b"tgvault-chunk-v1",
                                 info=sha256(plaintext))

Salt and the argon2 parameters are not code constants — they live in the
manifest, generated fresh per archive.

A chunk is stored as a fixed HEADER followed by independent AES-256-GCM
FRAMES (FRAME_SIZE plaintext bytes each), exactly like InfiDrive: per-frame
nonces let a byte-range read decrypt only the frames it needs.

WIRE FORMAT (permanent — never change FRAME_SIZE for already-stored data):
    HEADER = b"TGVc" | version(1B=1) | frame_size(4B big-endian)           # 9 bytes
    frame i = AES256GCM(key, nonce=i, aad=content_hash).encrypt(P_i)        # ct||tag(16B)
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import math
import os

from cryptography.exceptions import InvalidTag

from argon2.low_level import Type, hash_secret_raw
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives import hashes

MAGIC = b"TGVc"
VERSION = 1
HEADER_LEN = len(MAGIC) + 1 + 4   # magic + version + frame_size = 9
TAG_LEN = 16
NONCE_LEN = 12

# Permanent storage-format constant: the plaintext size of each GCM frame.
# Changing it would fork the ciphertext layout of every existing chunk.
FRAME_SIZE = 256 * 1024

# New vaults: argon2id at 256 MiB, 4 passes. Raising these only affects vaults
# created (or upgraded) afterwards, because every vault stores its own params.
DEFAULT_KDF_T, DEFAULT_KDF_M, DEFAULT_KDF_P = 4, 262144, 4
# What vaults created before the raise were given. Only a fallback for a
# database that somehow lacks its stored params; never used for new vaults.
LEGACY_KDF_T, LEGACY_KDF_M, LEGACY_KDF_P = 3, 65536, 4

MIN_PASSPHRASE_LEN = 15
MIN_PASSPHRASE_DISTINCT = 8
_COMMON_FRAGMENTS = ("password", "qwerty", "123456", "letmein", "iloveyou", "abcdef")

_HKDF_SALT = b"tgvault-chunk-v1"
_MASTER_KEY_LEN = 32


# ── key derivation ───────────────────────────────────────────────────────────
def derive_master_key(passphrase: str, salt: bytes, t: int = DEFAULT_KDF_T,
                       m: int = DEFAULT_KDF_M, p: int = DEFAULT_KDF_P) -> bytes:
    """32-byte master key from a passphrase via argon2id.

    `salt`, `t` (time cost), `m` (memory cost in KiB) and `p` (parallelism)
    must be stored in the manifest alongside the archive — they are not
    recoverable from the key alone.
    """
    return hash_secret_raw(
        secret=passphrase.encode("utf-8"),
        salt=salt,
        time_cost=t,
        memory_cost=m,
        parallelism=p,
        hash_len=_MASTER_KEY_LEN,
        type=Type.ID,
    )


class PassphraseError(ValueError):
    """A passphrase cannot be verified against the vault metadata."""


class MissingVerifier(PassphraseError):
    """The vault predates passphrase verification."""


class WeakPassphrase(PassphraseError):
    """A new passphrase is too easy to guess to protect a vault."""


def check_passphrase_strength(passphrase: str) -> None:
    """Refuse a passphrase an offline guesser could plausibly reach.

    The KDF only multiplies the cost of each guess; it cannot save a short or
    patterned passphrase. Long, varied phrases pass ("correct horse battery
    staple"); short words, repeats and keyboard runs do not.
    """
    if len(passphrase) < MIN_PASSPHRASE_LEN:
        raise WeakPassphrase(f"הסיסמה חייבת להיות לפחות {MIN_PASSPHRASE_LEN} תווים")
    if len(set(passphrase)) < MIN_PASSPHRASE_DISTINCT:
        raise WeakPassphrase(f"הסיסמה חייבת לכלול לפחות {MIN_PASSPHRASE_DISTINCT} תווים שונים")
    if max(passphrase.count(c) for c in set(passphrase)) * 3 > len(passphrase):
        raise WeakPassphrase("תו אחד חוזר בסיסמה יותר מדי פעמים")
    lowered = passphrase.lower()
    if any(fragment in lowered for fragment in _COMMON_FRAGMENTS):
        raise WeakPassphrase("הסיסמה מכילה רצף נפוץ שקל לנחש")


_WRAP_AAD = b"tgvault-wrapped-key-v1"


def wrap_key(kek: bytes, master_key: bytes) -> str:
    """Seal `master_key` under a passphrase-derived key.

    Upgrading an old vault keeps its master key (every stored chunk is keyed
    off it) but moves the passphrase onto stronger KDF params by wrapping.
    """
    nonce = os.urandom(NONCE_LEN)
    return base64.b64encode(nonce + AESGCM(kek).encrypt(nonce, master_key, _WRAP_AAD)).decode("ascii")


def unwrap_key(kek: bytes, wrapped: str) -> bytes:
    try:
        raw = base64.b64decode(wrapped, validate=True)
        return AESGCM(kek).decrypt(raw[:NONCE_LEN], raw[NONCE_LEN:], _WRAP_AAD)
    except (InvalidTag, ValueError) as exc:
        raise PassphraseError("סיסמה שגויה") from exc


def passphrase_verifier(master_key: bytes) -> str:
    # Preserve the verifier already written by web-created vaults.
    return base64.b64encode(hmac.digest(master_key, b"tgvault", "sha256")).decode("ascii")


def unlock_key(passphrase: str, salt: bytes, t: int, m: int, p: int,
               verifier: str | None, wrapped: str | None = None) -> bytes:
    if verifier is None:
        raise MissingVerifier(
            "בנתוני הכספת מגרסה קודמת חסר מאמת סיסמה. אם יש אינדקס מקומי עם מאמת, "
            "יש לייצא ממנו מניפסט חדש. אחרת, יש לשמור את האינדקס והארכיון הקיימים, "
            "לשחזר את הקבצים בגרסה הקודמת עם הסיסמה המקורית ולארכב אותם בכספת חדשה."
        )
    key = derive_master_key(passphrase, salt, t, m, p)
    if not isinstance(verifier, str) or not verifier.isascii() or not hmac.compare_digest(
        passphrase_verifier(key), verifier,
    ):
        raise PassphraseError("סיסמה שגויה")
    return unwrap_key(key, wrapped) if wrapped is not None else key


def chunk_tag(master_key: bytes, chunk_hash: str) -> str:
    """Opaque, per-vault name for a stored chunk message.

    Deterministic so an interrupted upload can still be found by caption
    search, but keyed so it says nothing about the chunk's plaintext: without
    the passphrase it cannot be linked to a known file's hash.
    """
    tag_key = HKDF(algorithm=hashes.SHA256(), length=32, salt=_HKDF_SALT,
                   info=b"tgvault-chunk-tag-v1").derive(master_key)
    return hmac.digest(tag_key, bytes.fromhex(chunk_hash), "sha256").hex()[:32]


def manifest_key(master_key: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=b"tgvault-manifest-v2",
                info=b"manifest").derive(master_key)


def derive_chunk_key(master_key: bytes, content_hash: bytes) -> bytes:
    """32-byte AES-256 key for one chunk, derived from the master key and the
    chunk's plaintext sha256 digest. Content-addressed: the same plaintext
    always derives the same chunk key under a given passphrase, regardless of
    which account uploaded or downloads it.
    """
    hkdf = HKDF(algorithm=hashes.SHA256(), length=32, salt=_HKDF_SALT, info=content_hash)
    return hkdf.derive(master_key)


def _nonce(i: int) -> bytes:
    return i.to_bytes(NONCE_LEN, "big")


# ── layout helpers ────────────────────────────────────────────────────────────
def n_frames(plain_size: int, frame_size: int = FRAME_SIZE) -> int:
    return math.ceil(plain_size / frame_size) if plain_size > 0 else 0


def encrypted_size(plain_size: int, frame_size: int = FRAME_SIZE) -> int:
    """Size of the stored ciphertext message for a plaintext of `plain_size`."""
    return HEADER_LEN + plain_size + n_frames(plain_size, frame_size) * TAG_LEN


def header(frame_size: int = FRAME_SIZE) -> bytes:
    return MAGIC + bytes([VERSION]) + frame_size.to_bytes(4, "big")


def is_encrypted_header(prefix: bytes) -> bool:
    return prefix[: len(MAGIC)] == MAGIC


def parse_frame_size(prefix: bytes) -> int:
    if not is_encrypted_header(prefix):
        raise ValueError("not a tgvault encrypted chunk")
    ver = prefix[len(MAGIC)]
    if ver != VERSION:
        raise ValueError(f"unsupported chunk encryption version {ver}")
    return int.from_bytes(prefix[len(MAGIC) + 1: len(MAGIC) + 5], "big")


# ── encrypt / decrypt ─────────────────────────────────────────────────────────
def encrypt_chunk(plaintext: bytes, master_key: bytes, frame_size: int = FRAME_SIZE) -> bytes:
    """Full stored message (HEADER + framed ciphertext) for a chunk's plaintext."""
    content_hash = hashlib.sha256(plaintext).digest()
    key = derive_chunk_key(master_key, content_hash)
    aead = AESGCM(key)
    out = bytearray(header(frame_size))
    for i in range(n_frames(len(plaintext), frame_size)):
        out.extend(aead.encrypt(_nonce(i), plaintext[i * frame_size:(i + 1) * frame_size], content_hash))
    return bytes(out)


def chunk_aead(master_key: bytes, content_hash: bytes) -> AESGCM:
    """The AEAD for one chunk; reuse it across that chunk's frames."""
    return AESGCM(derive_chunk_key(master_key, content_hash))


def decrypt_frame(aead: AESGCM, content_hash: bytes, index: int, frame_ct: bytes) -> bytes:
    """Decrypt frame `index` of a chunk on its own (what a byte-range read needs)."""
    return aead.decrypt(_nonce(index), frame_ct, content_hash)


def decrypt_chunk(stored: bytes, master_key: bytes, content_hash: bytes) -> bytes:
    """Inverse of `encrypt_chunk`. `content_hash` is the plaintext's sha256
    digest, already known from the chunk's content-addressed identity.

    Raises cryptography.exceptions.InvalidTag on tamper or wrong key/passphrase.
    """
    frame_size = parse_frame_size(stored)
    key = derive_chunk_key(master_key, content_hash)
    aead = AESGCM(key)
    body = stored[HEADER_LEN:]
    stride = frame_size + TAG_LEN
    out = bytearray()
    i = 0
    offset = 0
    while offset < len(body):
        frame_ct = body[offset: offset + stride]
        out.extend(aead.decrypt(_nonce(i), frame_ct, content_hash))
        offset += stride
        i += 1
    return bytes(out)
