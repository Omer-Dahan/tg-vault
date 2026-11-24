import asyncio
import subprocess
import sys
from types import SimpleNamespace

import pytest

from tgvault import telethon_io


class FakeClient:
    def __init__(self, *, unresolved=()):
        self.unresolved = unresolved
        self.connections = 0
        self.disconnections = 0
        self.dialog_lists = 0
        self.resolutions = []

    async def connect(self):
        self.connections += 1

    async def disconnect(self):
        self.disconnections += 1

    async def get_input_entity(self, chat):
        self.resolutions.append(chat)
        if chat in self.unresolved:
            raise ValueError(f"Could not find the input entity for {chat}")
        return f"peer:{chat}"

    async def get_dialogs(self, *, limit):
        assert limit is None
        self.dialog_lists += 1
        return [SimpleNamespace(id=chat, input_entity=f"peer:{chat}") for chat in (1, 2)]

    async def iter_messages(self, peer, **kwargs):
        yield SimpleNamespace(peer=peer)

    async def get_messages(self, peer, *, ids):
        return peer

    async def download_media(self, message, *, file):
        return message

    async def send_file(self, peer, payload, **kwargs):
        assert peer == "peer:2"
        return SimpleNamespace(id=42)


@pytest.mark.asyncio
@pytest.mark.parametrize("unresolved", [(), (1, 2)])
async def test_transport_resolves_peers_once_and_only_lists_dialogs_if_needed(unresolved):
    client = FakeClient(unresolved=unresolved)
    transport = telethon_io.TelethonTransport(client, chat=1, channel=2)

    for _ in range(2):
        [message] = [message async for message in transport.iter_messages(1)]
        assert message.peer == "peer:1"
        assert await transport.download_media(1) == "peer:1"
        assert await transport.send_file(b"data", "file.bin", "caption") == 42
        assert await transport.download_storage_media(42) == "peer:2"
    await transport.disconnect()

    assert client.connections == client.disconnections == 1
    assert client.dialog_lists == bool(unresolved)
    assert client.resolutions == ([1] if unresolved else [1, 2])


@pytest.mark.asyncio
async def test_missing_peers_do_not_trigger_another_dialog_listing():
    client = FakeClient(unresolved=(10, 11))
    transport = telethon_io.TelethonTransport(client)
    for chat in (10, 11):
        with pytest.raises(ValueError, match="Could not find the input entity"):
            [message async for message in transport.iter_messages(chat)]
    await transport.disconnect()
    assert client.dialog_lists == 1


@pytest.mark.asyncio
async def test_cli_cannot_connect_while_another_process_holds_the_session(tmp_path, monkeypatch):
    session = tmp_path / "alice.session"
    session.write_text("fake-key")
    monkeypatch.setenv("TGVAULT_API_ID", "1")
    monkeypatch.setenv("TGVAULT_API_HASH", "fake")
    monkeypatch.setattr(telethon_io, "StringSession", str)
    monkeypatch.setattr(telethon_io, "TelegramClient", lambda *args, **kwargs: FakeClient())
    owner = telethon_io.SavedSessionClient(str(session))
    child = """
import sys
from pathlib import Path
from tgvault import cli, limits, login, telethon_io

limits._DEFAULTS["window_enabled"] = False

class Client:
    async def connect(self):
        print("connected")

    async def get_input_entity(self, chat):
        return chat

    async def get_dialogs(self, **kwargs):
        return []

    async def iter_messages(self, chat, **kwargs):
        for message in ():
            yield message

    async def disconnect(self):
        print("disconnected")

login.SESSIONS_DIR = Path(sys.argv[1])
telethon_io.StringSession = str
telethon_io.TelegramClient = lambda *args, **kwargs: Client()
sys.exit(cli.main(["scan", "--session", "alice", "--source-chat", "1",
                   "--db", str(login.SESSIONS_DIR / "index.db")]))
"""
    command = [sys.executable, "-c", child, str(tmp_path)]
    await owner.connect()
    try:
        denied = await asyncio.to_thread(subprocess.run, command, capture_output=True, text=True, timeout=10)
        assert denied.returncode == 1
        assert "חיבור הטלגרם כבר בשימוש" in denied.stderr
        assert not denied.stdout
    finally:
        await owner.disconnect()

    allowed = await asyncio.to_thread(subprocess.run, command, capture_output=True, text=True, timeout=10)
    assert allowed.returncode == 0, allowed.stderr
    assert allowed.stdout.splitlines()[:2] == ["connected", "disconnected"]
