"""A closed run window stops every Telegram request, not only new downloads."""
import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta

import pytest

from tgvault import archive, dialogs, limits, store
from tgvault.api import create_app
from test_api import (
    ArchiveClock, FakeMessage, FakeTransport, MASTER_KEY, SOURCE_CHAT, TOKEN,
    auth_headers, client_factory, conn, current_job,
)
from test_quota_silence import CHANNEL, SOURCE_BYTES, Telegram, watch_events

PAYLOAD = bytes(range(256)) * 40


@pytest.mark.asyncio
async def test_closed_window_keeps_every_path_silent_for_an_hour(
    conn, client_factory, monkeypatch, tmp_path, caplog,
):
    caplog.set_level("INFO", logger="tgvault.ops")
    start = datetime(2026, 1, 5, 12, 0)
    clock = ArchiveClock(start)
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00",
                    delay_min_s=0, delay_max_s=0).save(conn)
    telegram = Telegram(monkeypatch, tmp_path, conn)
    cache = dialogs.DialogsCache(telegram.transport, storage_path=tmp_path / "dialogs.json")

    @asynccontextmanager
    async def telegram_lifespan():
        try:
            async with cache.lifespan():
                yield
        finally:
            await telegram.pool.close()

    app = create_app(
        conn=conn, token=TOKEN, approve=True, master_key=MASTER_KEY, wall_clock=clock,
        transport_factory=telegram.transport, dialogs_provider=cache.provider,
        dialogs_refresh=cache.refresh, telegram_lifespan=telegram_lifespan,
        thumbnail_dir=tmp_path / "thumbs",
    )
    manager = app.state.manager
    monkeypatch.setattr(manager, "_sleep_for_limit", clock.wait)
    scan = {"source_chat": SOURCE_CHAT, "min_id": 1, "max_id": 1}
    async with app.router.lifespan_context(app), client_factory(app) as client, watch_events(app) as sse:
        telegram.calls.clear()
        response = await client.post("/api/job/start", headers=auth_headers(),
                                     json={**scan, "target_channel": CHANNEL})
        assert response.status_code == 200
        await asyncio.wait_for(clock.waiting.wait(), 3)
        job = await current_job(client)
        assert job["status"] == "waiting"
        assert job["resume_at"].startswith("2026-01-06T01:00")
        for minute in range(0, 61, 5):
            clock.now = start + timedelta(minutes=minute)
            for path in ("/api/state", "/api/files", "/api/dialogs", "/api/manifest-destinations", "/api/usage"):
                assert (await client.get(path, headers=auth_headers())).status_code == 200
            for path, body in (("/api/range/preview", scan), ("/api/dialogs/refresh", None)):
                assert (await client.post(path, headers=auth_headers(), json=body)).status_code == 429
            await cache._quiet_refresh()
            thumb = await client.get("/api/files/00000000-0000-0000-0000-000000000001/thumbnail",
                                     headers=auth_headers())
            assert thumb.status_code == 404
            assert not sse.done()
            assert (await current_job(client))["status"] == "waiting"
            assert telegram.calls == []
        assert "telegram." not in caplog.text

        clock.advance(datetime(2026, 1, 6, 1, 0))
        await asyncio.wait_for(manager._task, 3)
        assert (await current_job(client))["status"] == "done"
        assert ("send_file", CHANNEL) in telegram.calls


class ClosingTransport(FakeTransport):
    """Every wire request passes the same gate the real transport applies."""

    def __init__(self, messages, conn, clock):
        super().__init__(messages)
        self.conn, self.clock = conn, clock
        self.requests = 0
        self.close_after = None  # requests allowed before the clock moves past the close

    def _request(self):
        limits.require_traffic(self.conn)
        self.requests += 1
        if self.close_after is not None and self.requests >= self.close_after:
            self.clock.now = datetime(2026, 1, 5, 8, 0, 1)

    async def iter_messages(self, *args, **kwargs):
        self._request()
        async for message in super().iter_messages(*args, **kwargs):
            yield message

    async def download_media(self, message_id):
        if message_id in self.uploads:
            return self.uploads[message_id]
        for _part in range(4):
            self._request()
        return self._messages[message_id].data

    async def send_file(self, data, filename, caption, *, channel=None):
        self._request()
        return await super().send_file(data, filename, caption)


@pytest.mark.asyncio
async def test_boundary_mid_transfer_waits_archives_nothing_then_continues(conn, monkeypatch):
    clock = ArchiveClock(datetime(2026, 1, 5, 7, 59, 0))
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    settings = limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00",
                               delay_min_s=0, delay_max_s=0)
    settings.save(conn)
    transport = ClosingTransport([FakeMessage(1, data=PAYLOAD)], conn, clock)
    transport.close_after = 3  # the window closes while the download is running
    kwargs = dict(job_id="job", source_chat=SOURCE_CHAT, target_channel=CHANNEL,
                  master_key=MASTER_KEY, min_id=1, max_id=1, settings=settings)
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=CHANNEL, api_range=(1, 1))
    kwargs["job_id"] = job_id

    result = await archive.run_job(conn, transport, **kwargs)
    assert result["status"] == "waiting"
    assert "2026-01-06 01:00" in result["reason"]
    requests = transport.requests
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM processed_messages").fetchone()[0] == 0
    assert transport.uploads == {}

    # Retried or polled while closed: no request leaves.
    for _ in range(3):
        again = await archive.run_job(conn, transport, **kwargs)
        assert again["status"] == "waiting"
    assert transport.requests == requests

    transport.close_after = None
    clock.now = datetime(2026, 1, 6, 1, 0, 0)
    result = await archive.run_job(conn, transport, **kwargs)
    assert result["status"] == "done"
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM processed_messages").fetchone()[0] == 1


@pytest.mark.asyncio
async def test_scan_metadata_and_verification_check_the_window(conn, monkeypatch):
    clock = ArchiveClock(datetime(2026, 1, 5, 12, 0, 0))
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    settings = limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00")
    transport = ClosingTransport([FakeMessage(1, data=PAYLOAD)], conn, clock)
    assert (await archive.backfill_identities(conn, transport, settings=settings))["filled"] == 0
    with pytest.raises(limits.OutsideWindow):
        async for _ in archive._quota_messages(conn, transport, settings, SOURCE_CHAT, 1, 1, None):
            pass
    plan = archive.RunPlan(pending_verification={"id": "x"})
    with pytest.raises(limits.OutsideWindow):
        await archive._verify_pending(conn, transport, settings, MASTER_KEY, plan, None)
    assert transport.requests == 0


class RetimedTransport(ClosingTransport):
    """The hours are changed in storage just before the first request, behind the run's back."""

    def __init__(self, messages, conn, clock, new_start):
        super().__init__(messages, conn, clock)
        self.new_start = new_start
        self.rejected = 0

    def _request(self):
        if self.new_start is not None:
            limits.Settings(window_enabled=True, window_start=self.new_start, window_end="08:00",
                            delay_min_s=0, delay_max_s=0).save(self.conn)
            self.new_start = None
        try:
            super()._request()
        except limits.OutsideWindow:
            self.rejected += 1
            raise


@pytest.mark.asyncio
async def test_changed_hours_while_running_sleep_until_the_real_opening(
    conn, client_factory, monkeypatch,
):
    clock = ArchiveClock(datetime(2026, 1, 5, 5, 0))
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00",
                    delay_min_s=0, delay_max_s=0).save(conn)
    transport = RetimedTransport([FakeMessage(1, data=PAYLOAD)], conn, clock, new_start="06:00")
    app = create_app(conn=conn, token=TOKEN, approve=True, master_key=MASTER_KEY, wall_clock=clock,
                     transport_factory=lambda chat=None: transport)
    manager = app.state.manager
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        await clock.wait(seconds)

    monkeypatch.setattr(manager, "_sleep_for_limit", sleep)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        response = await client.post("/api/job/start", headers=auth_headers(), json={
            "source_chat": SOURCE_CHAT, "min_id": 1, "max_id": 1, "target_channel": CHANNEL})
        assert response.status_code == 200
        await asyncio.wait_for(clock.waiting.wait(), 3)
        await asyncio.sleep(0.05)
        job = await current_job(client)
        assert job["status"] == "waiting"
        assert job["resume_at"].startswith("2026-01-05T06:00")
        # (a) one rejected attempt, one real sleep, no loop
        assert transport.rejected == 1 and transport.requests == 0
        assert len(sleeps) == 1 and sleeps[0] > 0
        # (c) polling while closed sends nothing
        assert (await client.get("/api/state", headers=auth_headers())).status_code == 200
        assert transport.requests == 0

        clock.advance(datetime(2026, 1, 5, 6, 0))  # (d) the window opens
        await asyncio.wait_for(manager._task, 3)
        assert (await current_job(client))["status"] == "done"
        assert transport.requests > 0


@pytest.mark.asyncio
async def test_owner_plays_and_downloads_outside_the_window(
    conn, client_factory, monkeypatch, tmp_path,
):
    clock = ArchiveClock(datetime(2026, 1, 5, 12, 0))
    monkeypatch.setattr(limits, "archive_clock", ContextVar("test_clock", default=clock))
    limits.Settings(window_enabled=False).save(conn)  # archived while the run was allowed
    telegram = Telegram(monkeypatch, tmp_path, conn)
    with archive._source_scratch() as source:
        source.write_bytes(SOURCE_BYTES)
        transport = telegram.transport()
        try:
            row = await store.store_file(conn, transport, source, MASTER_KEY, CHANNEL,
                                         facts={"media_kind": "video"})
        finally:
            await transport.disconnect()
    limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00").save(conn)
    app = create_app(conn=conn, token=TOKEN, master_key=MASTER_KEY, wall_clock=clock,
                     transport_factory=telegram.transport)
    with pytest.raises(limits.OutsideWindow):
        limits.require_traffic(conn)  # the run really is closed
    async with client_factory(app) as client:
        assert (await client.get("/api/files", headers=auth_headers())).status_code == 200
        for action in ("play", "download"):
            ticket = await client.post(f"/api/files/{row['id']}/{action}", headers=auth_headers())
            assert ticket.status_code == 200
            stream = await client.get(ticket.json()["url"])
            assert stream.status_code in (200, 206)
            assert stream.content == SOURCE_BYTES
