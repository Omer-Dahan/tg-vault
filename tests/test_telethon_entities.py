"""Verifies TelethonTransport warms the entity cache on a fresh session.

A `StringSession` carries the auth key but no entity cache, so a bare
numeric chat/user id can't be resolved into an `InputPeer` until the
dialog list has been walked at least once. `connect()` must do that
warm-up, and any method that still hits the "no input entity" error
must reload the cache and retry exactly once.
"""
import os

import pytest

os.environ.setdefault("TGVAULT_API_ID", "12345")
os.environ.setdefault("TGVAULT_API_HASH", "deadbeef")

from tgvault import telethon_io

CHAT = 8577981702
CHANNEL = 1


class FakeMessage:
    def __init__(self, id):
        self.id = id
        self.file = None


class FakeClient:
    def __init__(self, *, fail_iter_messages_once=False, fail_get_messages_once=False,
                 fail_send_file_once=False):
        self.get_dialogs_calls = 0
        self.iter_messages_calls = 0
        self.get_messages_calls = 0
        self.send_file_calls = 0
        self._fail_iter_messages_once = fail_iter_messages_once
        self._fail_get_messages_once = fail_get_messages_once
        self._fail_send_file_once = fail_send_file_once

    async def connect(self) -> None:
        pass

    async def get_dialogs(self, limit=None):
        self.get_dialogs_calls += 1

    async def iter_messages(self, chat, min_id=0, max_id=0, **kwargs):
        self.iter_messages_calls += 1
        if self._fail_iter_messages_once and self.iter_messages_calls == 1:
            raise ValueError(f"Could not find the input entity for PeerUser(user_id={chat})")
        yield FakeMessage(1)

    async def get_messages(self, chat, ids):
        self.get_messages_calls += 1
        if self._fail_get_messages_once and self.get_messages_calls == 1:
            raise ValueError(f"Could not find the input entity for PeerUser(user_id={chat})")
        return FakeMessage(ids)

    async def download_media(self, message, file):
        return b"payload"

    async def send_file(self, channel, buf, caption, force_document):
        self.send_file_calls += 1
        if self._fail_send_file_once and self.send_file_calls == 1:
            raise ValueError(f"Could not find the input entity for PeerUser(user_id={channel})")
        return FakeMessage(99)


@pytest.mark.asyncio
async def test_connect_warms_entity_cache_once_before_first_iter_messages():
    client = FakeClient()
    transport = telethon_io.TelethonTransport(client, channel=CHANNEL, chat=CHAT)

    [m async for m in transport.iter_messages(CHAT)]
    assert client.get_dialogs_calls == 1

    [m async for m in transport.iter_messages(CHAT)]
    assert client.get_dialogs_calls == 1


@pytest.mark.asyncio
async def test_iter_messages_retries_once_after_entity_error():
    client = FakeClient(fail_iter_messages_once=True)
    transport = telethon_io.TelethonTransport(client, channel=CHANNEL, chat=CHAT)

    messages = [m async for m in transport.iter_messages(CHAT)]

    assert len(messages) == 1
    assert client.get_dialogs_calls == 2


@pytest.mark.asyncio
async def test_download_media_retries_once_after_entity_error():
    client = FakeClient(fail_get_messages_once=True)
    transport = telethon_io.TelethonTransport(client, channel=CHANNEL, chat=CHAT)

    data = await transport.download_media(1)

    assert data == b"payload"
    assert client.get_dialogs_calls == 2


@pytest.mark.asyncio
async def test_send_file_triggers_warm_up():
    client = FakeClient()
    transport = telethon_io.TelethonTransport(client, channel=CHANNEL)

    await transport.send_file(b"data", "file.bin", "caption")

    assert client.get_dialogs_calls == 1


@pytest.mark.asyncio
async def test_non_entity_value_error_is_not_retried():
    class RaisingClient(FakeClient):
        async def iter_messages(self, chat, min_id=0, max_id=0, **kwargs):
            self.iter_messages_calls += 1
            raise ValueError("some other problem")
            yield  # pragma: no cover - never reached

    client = RaisingClient()
    transport = telethon_io.TelethonTransport(client, channel=CHANNEL, chat=CHAT)

    with pytest.raises(ValueError, match="some other problem"):
        [m async for m in transport.iter_messages(CHAT)]

    assert client.iter_messages_calls == 1
    assert client.get_dialogs_calls == 1
