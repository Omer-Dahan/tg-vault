"""The scratch path must hold the bytes after a real-transport download, for every media kind."""
import hashlib

import pytest

from tgvault import archive
from tgvault.telethon_io import TelethonTransport

class LiveLikeClient:
    """Telethon accepts a writable file object for media of every kind."""

    def __init__(self, payloads):
        self.payloads = payloads

    async def get_messages(self, peer, ids):
        class M:
            file = None
            document = None
        m = M()
        m.id = ids
        return m

    async def download_media(self, message, file):
        file.write(self.payloads[message.id])
        return file


@pytest.mark.parametrize("kind", ["document", "photo", "video"])
async def test_download_leaves_bytes_on_scratch_path(tmp_path, kind):
    data = kind.encode() * 5000
    transport = object.__new__(TelethonTransport)
    transport._chat = 1
    transport._partials, transport._charged = {}, {}
    transport._client = LiveLikeClient({7: data})

    async def noop(*a, **k):
        return None

    class Guard:
        async def __aenter__(self): return None
        async def __aexit__(self, *a): return False

    transport.connect = noop
    transport._resolve_peer = noop
    transport._session_guard = lambda: Guard()
    orig = transport._client.get_messages

    async def get(peer, ids):
        m = await orig(peer, ids)
        m.kind = kind
        return m
    transport._client.get_messages = get

    with archive._source_scratch() as path:
        size = await archive.download_source(transport, 7, path)
        assert size == len(data)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == hashlib.sha256(data).hexdigest()
    assert not path.exists()
    assert list(tmp_path.iterdir()) == [tmp_path / "home"]
