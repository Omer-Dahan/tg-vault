"""Verifies the real Telethon-backed transport's mapping behavior:

- `download_media` targets the bound *source chat*, not the storage channel,
  when one is bound (the archive/scan path); it falls back to the storage
  channel when no chat is bound (the restore/verify path).
- `iter_messages` exposes a `.filename` populated from Telethon's own `.file`
  object, since a Telethon `Message` has no native `.filename` attribute.

No network access: the underlying `TelegramClient` is a stand-in that records
calls and returns canned messages.
"""
import struct

import pytest

from tgvault import telethon_io

SOURCE_CHAT = 100
STORAGE_CHANNEL = 1


class FakeFile:
    def __init__(self, name):
        self.name = name


class FakeMessage:
    def __init__(self, id, *, file=None):
        self.id = id
        self.file = file


class FakeClient:
    def __init__(self, messages_by_chat):
        self._messages_by_chat = messages_by_chat
        self.get_messages_calls = []
        self.iter_messages_calls = []

    async def connect(self) -> None:
        pass

    async def get_input_entity(self, chat):
        return chat

    async def get_messages(self, chat, ids):
        self.get_messages_calls.append((chat, ids))
        for message in self._messages_by_chat.get(chat, []):
            if message.id == ids:
                return message
        return None

    async def download_media(self, message, file):
        return b"payload-for-" + str(message.id).encode("ascii")

    async def iter_messages(self, chat, min_id=0, max_id=0, **kwargs):
        self.iter_messages_calls.append(chat)
        self.iter_kwargs = kwargs
        struct.pack("<i", max_id)  # Telethon sends this bound as a signed offset.
        for message in self._messages_by_chat.get(chat, []):
            if message.id > min_id and (not max_id or message.id < max_id):
                yield message


@pytest.mark.asyncio
async def test_download_media_binds_to_the_bound_source_chat():
    message = FakeMessage(42, file=FakeFile("report.pdf"))
    client = FakeClient({SOURCE_CHAT: [message], STORAGE_CHANNEL: []})
    transport = telethon_io.TelethonTransport(client, channel=STORAGE_CHANNEL, chat=SOURCE_CHAT)

    data = await transport.download_media(42)

    assert client.get_messages_calls == [(SOURCE_CHAT, 42)]
    assert data == b"payload-for-42"


@pytest.mark.asyncio
async def test_download_media_falls_back_to_the_storage_channel_when_no_chat_is_bound():
    message = FakeMessage(7, file=FakeFile("chunk.bin"))
    client = FakeClient({STORAGE_CHANNEL: [message]})
    transport = telethon_io.TelethonTransport(client, channel=STORAGE_CHANNEL)

    data = await transport.download_media(7)

    assert client.get_messages_calls == [(STORAGE_CHANNEL, 7)]
    assert data == b"payload-for-7"


@pytest.mark.asyncio
async def test_iter_messages_takes_the_filename_from_telethons_file_object():
    message = FakeMessage(1, file=FakeFile("vacation.jpg"))
    client = FakeClient({SOURCE_CHAT: [message]})
    transport = telethon_io.TelethonTransport(client, chat=SOURCE_CHAT)

    [seen] = [m async for m in transport.iter_messages(SOURCE_CHAT)]

    assert seen.filename == "vacation.jpg"


@pytest.mark.asyncio
async def test_iter_messages_filename_is_none_without_a_file():
    message = FakeMessage(2, file=None)
    client = FakeClient({SOURCE_CHAT: [message]})
    transport = telethon_io.TelethonTransport(client, chat=SOURCE_CHAT)

    [seen] = [m async for m in transport.iter_messages(SOURCE_CHAT)]

    assert seen.filename is None


@pytest.mark.asyncio
@pytest.mark.parametrize("last_id", [200, 2**31 - 1])
async def test_iter_messages_includes_the_last_id(last_id):
    edge = FakeMessage(last_id, file=FakeFile("edge.bin"))
    client = FakeClient({SOURCE_CHAT: [FakeMessage(last_id - 1), edge]})
    transport = telethon_io.TelethonTransport(client, chat=SOURCE_CHAT)

    seen = [m async for m in transport.iter_messages(SOURCE_CHAT, min_id=last_id, max_id=last_id)]

    assert seen == [edge]
    assert seen[0].filename == "edge.bin"
    assert client.iter_messages_calls == [SOURCE_CHAT]


@pytest.mark.asyncio
async def test_iter_messages_asks_telegram_for_oldest_first():
    client = FakeClient({SOURCE_CHAT: [FakeMessage(5)]})
    transport = telethon_io.TelethonTransport(client, chat=SOURCE_CHAT)

    [m async for m in transport.iter_messages(SOURCE_CHAT, min_id=1, max_id=10)]

    assert client.iter_kwargs["reverse"] is True
