import asyncio
from collections import deque
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import errors, functions
from telethon.client import users
from telethon.sessions import StringSession

from tgvault import archive, limits, store, telethon_io
from tgvault.api import JobManager


class Sender:
    """Feed real Telethon RPC handling without opening a connection."""

    def __init__(self, outcomes):
        self.outcomes = deque(outcomes)
        self.requests = []

    async def send(self, request, *, ordered=False):
        self.requests.append(request)
        outcome = self.outcomes.popleft()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def wait(seconds):
    return errors.FloodWaitError(request=None, capture=seconds)


@pytest.fixture
def sleep(monkeypatch):
    now = 0

    async def advance(seconds):
        nonlocal now
        now += seconds

    mock = AsyncMock(side_effect=advance)
    monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: now))
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=mock))
    return mock


@pytest.mark.asyncio
async def test_telethon_retries_two_waits_on_the_same_rpc(sleep):
    client = telethon_io.TelegramClient(
        StringSession(), 12345, "deadbeef", settings=limits.Settings(delay_min_s=0, delay_max_s=0),
    )
    request = functions.help.GetConfigRequest()
    reply = object()
    sender = Sender([wait(2), wait(3), reply])

    assert client.flood_sleep_threshold == 0
    assert await client._call(sender, request) is reply
    assert sender.requests == [request, request, request]
    assert [call.args for call in sleep.await_args_list] == [(2,), (3,)]
    assert client.flood_policy.wait_seconds == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("outcomes, expected_wait", [
    ([wait(301)], 0),
    ([wait(200), wait(101)], 200),
    ([errors.PeerFloodError(request=None)], 0),
])
async def test_listing_blocks_job_and_retains_its_checkpoint(tmp_path, sleep, outcomes, expected_wait):
    with store.connect(tmp_path / "vault.db") as conn:
        settings = limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0)
        settings.save(conn)
        sender = Sender([*outcomes, []])

        def factory(*, chat):
            client = telethon_io.TelegramClient(StringSession(), 12345, "deadbeef", settings=settings)
            client.flood_sleep_threshold = 0
            client.connect = AsyncMock()
            client.get_input_entity = AsyncMock(side_effect=lambda chat: chat)

            async def iter_messages(*args, **kwargs):
                for message in await client._call(sender, functions.help.GetConfigRequest()):
                    yield message

            client.iter_messages = iter_messages
            return telethon_io.TelethonTransport(client, chat=chat)

        manager = JobManager(conn, transport_factory=factory, master_key=b"x" * 32)
        started = manager.start(source_chat=4, target_channel=5, min_id=1, max_id=1)["job"]
        await manager._task
        blocked = manager.snapshot()["job"]
        assert blocked["status"] == "blocked"
        assert blocked["done_ranges"] == 0
        assert "טלגרם" in blocked["error"]
        assert blocked["flood_wait_seconds"] == expected_wait
        assert sum(call.args[0] for call in sleep.await_args_list) == expected_wait
        assert conn.execute("SELECT status FROM jobs").fetchone()["status"] == "blocked"

        assert manager.resume()["job"]["id"] == started["id"]
        await manager._task
        done = manager.snapshot()["job"]
        assert done["status"] == "done"
        assert done["done_ranges"] == 1
        assert done["flood_wait_seconds"] == expected_wait


@pytest.mark.asyncio
async def test_cli_archive_blocks_when_final_manifest_is_flooded(tmp_path, monkeypatch):
    async def publish(self, *, final=False):
        if final:
            raise limits.Blocked("טלגרם הגבילה את הפעילות")

    monkeypatch.setattr(archive.ManifestPublisher, "publish", publish)
    with store.connect(tmp_path / "vault.db") as conn:
        job_id = archive.create_job(conn, source_chat=4, target_channel=5)

        class Transport:
            async def iter_messages(self, *args, **kwargs):
                for message in []:
                    yield message

        result = await archive.run_job(
            conn, Transport(), job_id=job_id, source_chat=4, target_channel=5,
            master_key=b"x" * 32, min_id=1, max_id=1,
            settings=limits.Settings(window_enabled=False),
        )
        assert result == {"job_id": job_id, "status": "blocked", "reason": "טלגרם הגבילה את הפעילות", "skipped_archived": 0}
        assert conn.execute("SELECT status FROM jobs").fetchone()["status"] == "blocked"


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["send_file", "download_media"])
async def test_file_transfer_retries_only_the_failed_rpc(method, sleep):
    client = telethon_io.TelegramClient(
        StringSession(), 12345, "deadbeef", settings=limits.Settings(delay_min_s=0, delay_max_s=0),
    )
    client.flood_sleep_threshold = 0
    client.connect = AsyncMock()
    client.get_input_entity = AsyncMock(side_effect=lambda chat: chat)
    client.get_messages = AsyncMock(return_value=object())
    result = SimpleNamespace(id=77) if method == "send_file" else b"payload"
    sender = Sender([None, wait(2), result])
    first = functions.help.GetConfigRequest()
    second = functions.help.GetNearestDcRequest()

    async def transfer(*args, **kwargs):
        await client._call(sender, first)
        return await client._call(sender, second)

    setattr(client, method, transfer)
    transport = telethon_io.TelethonTransport(client, channel=5)
    if method == "send_file":
        assert await transport.send_file(b"payload", "file.bin", "") == 77
    else:
        assert await transport.download_media(77) == b"payload"
    assert sender.requests == [first, second, second]
    assert transport.flood_wait_seconds == 2
    sleep.assert_awaited_once_with(2)


async def test_dispatch_paces_direct_primary_send_and_rpc_retry(sleep, monkeypatch):
    sender = Sender([object(), wait(2), object()])

    def send(_sender, request, *, ordered=False):
        return sender.send(request, ordered=ordered)

    monkeypatch.setattr(telethon_io.MTProtoSender, "send", send)
    client = telethon_io.TelegramClient(
        StringSession(), 12345, "deadbeef", settings=limits.Settings(delay_min_s=4, delay_max_s=4),
    )
    request = functions.help.GetConfigRequest()

    await client._sender.send(request)  # Layer negotiation bypasses _call.
    await client._call(client._sender, request)

    assert sender.requests == [request, request, request]
    assert [call.args for call in sleep.await_args_list] == [(4,), (4,), (2,), (4,)]
    assert client.flood_policy.wait_seconds == 2


async def test_exported_sender_paces_authorization_import(sleep, monkeypatch):
    auth = SimpleNamespace(id=1, bytes=b"auth")
    primary = Sender([auth])
    exported = Sender([None, b"file"])
    exported.connect = AsyncMock()

    def send(_sender, request, *, ordered=False):
        return primary.send(request, ordered=ordered)

    monkeypatch.setattr(telethon_io.MTProtoSender, "send", send)
    client = telethon_io.TelegramClient(
        StringSession(), 12345, "deadbeef", settings=limits.Settings(delay_min_s=4, delay_max_s=4),
    )
    monkeypatch.setattr(telethon_io, "MTProtoSender", lambda *args, **kwargs: exported)
    client._get_dc = AsyncMock(return_value=SimpleNamespace(ip_address="127.0.0.1", port=443, id=2))

    sender = await client._create_exported_sender(2)
    assert await client._call(sender, functions.help.GetConfigRequest()) == b"file"

    assert isinstance(primary.requests[0], functions.auth.ExportAuthorizationRequest)
    assert isinstance(exported.requests[0].query.query, functions.auth.ImportAuthorizationRequest)
    assert [call.args for call in sleep.await_args_list] == [(4,), (4,), (4,)]



async def test_ignored_ping_is_sent_and_unanswered_reply_is_cancelled(monkeypatch):
    monkeypatch.setattr(telethon_io, "RPC_TIMEOUT_SECONDS", 0.02)
    pending = asyncio.get_running_loop().create_future()
    sent = asyncio.Event()

    def send(request, *, ordered=False):
        sent.set()
        return pending

    policy = limits.FloodPolicy(limits.Settings(delay_min_s=0, delay_max_s=0))
    sender = telethon_io._PacedSender(send, policy)
    ping = sender.send(functions.PingRequest(1))

    # Telethon keepalive calls send without awaiting the return value.
    await asyncio.wait_for(sent.wait(), 1)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(asyncio.shield(ping), 1)
    assert pending.cancelled()


async def test_session_pool_rejects_another_loop_before_waiting_for_its_lock(tmp_path):
    pool = telethon_io.SavedSessionPool()
    await pool.close()  # Bind the pool to this loop.

    def connect_from_thread():
        with pytest.raises(RuntimeError, match="לולאת אירועים אחרת"):
            asyncio.run(pool.connect(tmp_path / "account.session", None))

    async with pool._lock:
        await asyncio.wait_for(asyncio.to_thread(connect_from_thread), 1)


@pytest.mark.asyncio
async def test_multi_part_transfer_paces_only_message_level_requests():
    from telethon import types

    paced = []
    sent = []
    policy = limits.FloodPolicy(limits.Settings(delay_min_s=0, delay_max_s=0))
    real_pace = policy.pace

    async def counting_pace():
        paced.append(1)
        await real_pace()

    policy.pace = counting_pace

    def send(request, *, ordered=False):
        sent.append(request)

        def reply():
            future = asyncio.get_running_loop().create_future()
            future.set_result(True)
            return future

        return [reply() for _ in request] if isinstance(request, list) else reply()

    sender = telethon_io._PacedSender(send, policy)
    location = types.InputDocumentFileLocation(id=1, access_hash=1, file_reference=b"", thumb_size="")
    parts = [functions.upload.SaveBigFilePartRequest(file_id=1, file_part=i, file_total_parts=20, bytes=b"x")
             for i in range(20)]
    parts += [functions.upload.GetFileRequest(location=location, offset=i * 4096, limit=4096) for i in range(20)]
    for part in parts:
        await sender.send(part)
    assert paced == []

    await sender.send(functions.messages.SendMessageRequest(peer=types.InputPeerSelf(), message="done"))
    for reply in sender.send(parts[:3]):  # an all-parts batch is not paced either
        await reply
    assert len(paced) == 1
    assert len(sent) == len(parts) + 1 + 1


def _quiet_client():
    return telethon_io.TelegramClient(
        StringSession(), 12345, "deadbeef", settings=limits.Settings(delay_min_s=0, delay_max_s=0),
    )


@pytest.mark.asyncio
async def test_client_needing_a_large_update_difference_still_connects(monkeypatch):
    client = _quiet_client()
    calls = []

    async def call(request, *args, **kwargs):
        calls.append(request)
        raise AssertionError(f"connect must not ask Telegram for updates: {type(request).__name__}")

    async def fake_connect(self):
        # Telethon's connect() ends by logging in the cached user, which used to
        # fetch the whole missed-update backlog.
        user = SimpleNamespace(id=7, bot=False, access_hash=9)
        await self._on_login(user)
        await self._update_loop()

    monkeypatch.setattr(type(client), "__call__", lambda self, *a, **k: call(*a, **k))
    monkeypatch.setattr(telethon_io.BaseTelegramClient, "connect", fake_connect)

    await client.connect()

    assert calls == []
    assert client._authorized is True


@pytest.mark.asyncio
async def test_slow_handshake_is_logged_and_timeout_names_the_handshake(monkeypatch, caplog):
    client = _quiet_client()

    async def fake_connect(self):
        return None

    monkeypatch.setattr(telethon_io.BaseTelegramClient, "connect", fake_connect)
    monkeypatch.setattr(telethon_io, "SLOW_CONNECT_SECONDS", 0)
    with caplog.at_level("WARNING", logger="tgvault.ops"):
        await client.connect()
    assert "handshake was slow" in caplog.text

    async def hang(self):
        await asyncio.sleep(10)

    monkeypatch.setattr(telethon_io.BaseTelegramClient, "connect", hang)
    monkeypatch.setattr(telethon_io, "CONNECT_TIMEOUT_SECONDS", 0.01)
    with pytest.raises(TimeoutError, match="handshake did not finish"):
        await client.connect()
