import os

import pytest
from cryptography.exceptions import InvalidTag

from tgvault import crypto

# Cheap argon2 params for test speed; production params live in the manifest.
_T, _M, _P = 1, 8, 1


def _master_key(passphrase: str, salt: bytes) -> bytes:
    return crypto.derive_master_key(passphrase, salt, t=_T, m=_M, p=_P)


@pytest.mark.parametrize("size", [0, 1, 262143, 262144, 262145, 67108864])
def test_roundtrip(size):
    plaintext = os.urandom(size)
    salt = os.urandom(16)
    key = _master_key("correct horse battery staple", salt)

    stored = crypto.encrypt_chunk(plaintext, key)
    content_hash = __import__("hashlib").sha256(plaintext).digest()
    restored = crypto.decrypt_chunk(stored, key, content_hash)

    assert restored == plaintext
    assert len(stored) == crypto.encrypted_size(size)
    assert crypto.n_frames(size) == crypto.n_frames(len(restored))


def test_wrong_passphrase_raises_invalid_tag():
    plaintext = b"super secret media bytes"
    salt = os.urandom(16)
    right_key = _master_key("correct horse battery staple", salt)
    wrong_key = _master_key("incorrect horse", salt)

    stored = crypto.encrypt_chunk(plaintext, right_key)
    content_hash = __import__("hashlib").sha256(plaintext).digest()

    with pytest.raises(InvalidTag):
        crypto.decrypt_chunk(stored, wrong_key, content_hash)


def test_same_plaintext_different_passphrases_differ():
    plaintext = b"identical content across two archives"
    salt = os.urandom(16)
    key_a = _master_key("passphrase-a", salt)
    key_b = _master_key("passphrase-b", salt)

    ct_a = crypto.encrypt_chunk(plaintext, key_a)
    ct_b = crypto.encrypt_chunk(plaintext, key_b)

    assert ct_a != ct_b


def test_frame_count_and_length_match_encrypted_size():
    plaintext = os.urandom(600_000)
    salt = os.urandom(16)
    key = _master_key("another passphrase", salt)

    stored = crypto.encrypt_chunk(plaintext, key)

    expected_frames = crypto.n_frames(len(plaintext))
    assert expected_frames == 3  # 600_000 / 262_144 -> 3 frames
    assert len(stored) == crypto.encrypted_size(len(plaintext))
    assert crypto.parse_frame_size(stored) == crypto.FRAME_SIZE
