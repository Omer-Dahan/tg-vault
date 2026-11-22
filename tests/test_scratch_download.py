"""The scratch path must hold the bytes after a real-transport download, for every media kind."""
import hashlib
from pathlib import Path

import pytest

from tgvault import archive
from tgvault.telethon_io import TelethonTransport

EXT = {"document": "", "photo": ".jpg", "video": ".mp4"}


class LiveLikeClient:
    """Like Telethon: a name without an extension gets the media's extension appended."""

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
        out = Path(file)
        if not out.suffix:
            out = out.with_name(out.name + EXT[message.kind])
        out.write_bytes(self.payloads[message.id])
        return str(out)


@pytest.mark.parametrize("kind", ["document", "photo", "video"])
async def test_download_leaves_bytes_on_scratch_path(tmp_path, kind):
    data = kind.encode() * 5000
    transport = object.__new__(TelethonTransport)
    transport._chat = 1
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

    path = tmp_path / "source"
    size = await archive.download_source(transport, 7, path)
    assert size == len(data)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == hashlib.sha256(data).hexdigest()
    assert [p.name for p in tmp_path.glob("source*")] == ["source"]
