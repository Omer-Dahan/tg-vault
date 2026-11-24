"""A flood wait above the cap is a scheduled wait; only PeerFlood stays blocked."""
import asyncio
from collections import deque
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telethon import errors, functions
from telethon.client import users
from telethon.sessions import StringSession

from tgvault import limits, store, telethon_io
from tgvault.api import JobManager
from test_api import ArchiveClock
from test_telegram_flood import Sender, wait

MASTER_KEY = b"x" * 32


def build(conn, outcomes, clock, monkeypatch):
    settings = limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00",
                               delay_min_s=0, delay_max_s=0, flood_wait_max_s=300)
    settings.save(conn)
    sender = Sender(outcomes)
    # Telethon remembers a flood-waited request by wall time; let it follow the test clock.
    monkeypatch.setattr(users, "time", SimpleNamespace(time=lambda: clock().timestamp()))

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

    manager = JobManager(conn, transport_factory=factory, master_key=MASTER_KEY, wall_clock=clock)
    monkeypatch.setattr(manager, "_sleep_for_limit", clock.wait)
    return manager, sender


@pytest.mark.asyncio
async def test_long_flood_wait_is_scheduled_and_resumes_by_itself(tmp_path, monkeypatch):
    start = datetime(2026, 1, 5, 2, 0)
    clock = ArchiveClock(start)
    with store.connect(tmp_path / "vault.db") as conn:
        manager, sender = build(conn, [wait(900), []], clock, monkeypatch)
        manager.start(source_chat=4, target_channel=5, min_id=1, max_id=1)
        await asyncio.wait_for(clock.waiting.wait(), 3)

        job = manager.snapshot()["job"]  # (a) waiting, with the time it resumes
        assert job["status"] == "waiting"
        assert datetime.fromisoformat(job["resume_at"]).replace(tzinfo=None) == start + timedelta(seconds=900)
        assert "900" in job["wait_reason"]
        assert conn.execute("SELECT status FROM jobs").fetchone()["status"] == "waiting"

        sent = len(sender.requests)  # (c) resume before resume_at sends nothing
        with pytest.raises(Exception):
            manager.resume()
        await asyncio.sleep(0)
        assert len(sender.requests) == sent
        assert manager.snapshot()["job"]["status"] == "waiting"

        clock.advance(start + timedelta(seconds=901))  # (b) the clock reaches it
        await asyncio.wait_for(manager._task, 3)
        done = manager.snapshot()["job"]
        assert done["status"] == "done"
        assert len(sender.requests) == sent + 1


@pytest.mark.asyncio
async def test_peer_flood_still_blocks(tmp_path, monkeypatch):
    clock = ArchiveClock(datetime(2026, 1, 5, 2, 0))
    with store.connect(tmp_path / "vault.db") as conn:
        manager, _ = build(conn, [errors.PeerFloodError(request=None)], clock, monkeypatch)
        manager.start(source_chat=4, target_channel=5, min_id=1, max_id=1)
        await asyncio.wait_for(manager._task, 3)
        job = manager.snapshot()["job"]
        assert job["status"] == "blocked"
        assert job["resume_at"] is None
