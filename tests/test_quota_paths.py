"""The quota and the flood wait must end a run in waiting or blocked, whatever order the
socket, the cleanup and the policy fail in."""
import asyncio
import contextlib
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon.errors import InvalidBufferError
from telethon.sessions import StringSession

from tgvault import limits, telethon_io
from tgvault.api import JobManager
from test_reconnect import (
    DROP, MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, FlakyTransport, conn, documents,  # noqa: F401
)

DEADLINE = 10.0


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", ["cause", "plain"])
async def test_a_quota_cut_with_a_failing_disconnect_still_waits(conn, cut):
    transport = FlakyTransport(documents())
    quota = limits.QuotaExceeded("quota spent", day=date.today())

    async def cut_socket(message_id, path):
        conn.execute("INSERT OR IGNORE INTO quota_wait VALUES (?, ?)",
                     (quota.day.isoformat(), "quota spent"))
        conn.commit()
        if cut == "cause":
            raise ConnectionError("quota") from quota
        raise ConnectionError(DROP)

    async def failing_disconnect():
        transport.disconnects += 1
        raise OSError("socket already gone")

    transport.download_media_to = cut_socket
    transport.disconnect = failing_disconnect
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=4)
    seen = set()
    for _ in range(300):
        await asyncio.sleep(0.01)
        job = manager.snapshot()["job"]
        seen.add(job["status"])
        if job["status"] == "waiting" and job.get("resume_at"):
            break
    job = manager.snapshot()["job"]
    assert job["status"] == "waiting" and job["resume_at"]  # (a)
    assert job["wait_reason"]
    assert transport.disconnects >= 1
    assert "error" not in seen  # (c)
    manager.stop()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(manager._task, DEADLINE)


def make_client(settings):
    client = telethon_io.TelegramClient(StringSession(), 12345, "deadbeef", settings=settings)
    client.flood_sleep_threshold = 0
    return client


def flood_429():
    return InvalidBufferError((-429).to_bytes(4, "little", signed=True))


@pytest.fixture
def slept(monkeypatch):
    mock = AsyncMock()
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=mock))
    return mock


@pytest.mark.asyncio
async def test_a_429_reconnects_before_the_retry(slept):
    client = make_client(limits.Settings(delay_min_s=0, delay_max_s=0))
    state = {"alive": True, "reconnects": 0}

    async def reconnect():
        client._sender_dropped = False
        state["alive"] = True
        state["reconnects"] += 1

    client._reconnect_sender = reconnect

    async def operation():
        if not state["alive"]:
            raise ConnectionError(DROP)
        if state["reconnects"] == 0:
            state["alive"] = False  # Telethon drops the sender, then hands over the 429
            raise flood_429()
        return "ok"

    assert await client._with_flood_policy(operation) == "ok"
    assert state["reconnects"] == 1  # (b) a fresh connection, not a dead sender
    assert client.flood_policy.wait_seconds == telethon_io.TRANSPORT_FLOOD_SECONDS


@pytest.mark.asyncio
async def test_the_flood_budget_survives_a_connection_error_between_attempts(slept):
    settings = limits.Settings(delay_min_s=0, delay_max_s=0, flood_wait_max_s=300)
    client = make_client(settings)
    steps = iter([limits.FloodWait(200), ConnectionError(DROP), limits.FloodWait(150)])

    async def operation():
        raise next(steps)

    policy = client.flood_policy
    with pytest.raises(ConnectionError):  # the caller's reconnect policy would retry here
        await policy.call(operation)
    with pytest.raises(limits.FloodScheduled):  # 200 + 150 > 300: one budget, not a restart; it is scheduled, not blocked
        await policy.call(operation)
    assert policy.wait_seconds == 200


@pytest.mark.asyncio
async def test_a_flood_that_exceeds_the_budget_ends_blocked_not_error(conn):
    transport = FlakyTransport(documents())

    async def flooded(message_id, path):
        raise limits.Blocked("flood wait over the ceiling")

    transport.download_media_to = flooded
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=4)
    await asyncio.wait_for(manager._task, DEADLINE)
    job = manager.snapshot()["job"]
    assert job["status"] == "blocked" and job["error"]  # (c)
