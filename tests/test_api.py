import asyncio
import json
import os
from datetime import datetime

import httpx
import pytest

from tgvault import archive, chunker, limits, store
from tgvault.api import create_app

TOKEN = "s3cr3t"
MASTER_KEY = b"\x22" * 32
SOURCE_CHAT = 200
TARGET_CHANNEL = 2


class FakeMessage:
    def __init__(self, id, *, out=True, data=b"", document=True, sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.video = document
        self.filename = filename or f"m{id}.bin"
        self.data = data
        self.file_size = len(data)


class FakeTransport:
    """No network, ever: the same in-memory transport shape used in test_archive.py."""

    def __init__(self, messages):
        self._messages = {m.id: m for m in messages}
        self._next_upload_id = 5000
        self.sent_payloads = []
        self.uploads = {}

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        self.uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        if message_id in self.uploads:
            return self.uploads[message_id]
        await asyncio.sleep(0.05)
        return self._messages[message_id].data

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        for message in self._messages.values():
            if min_id is not None and message.id < min_id:
                continue
            if max_id is not None and message.id > max_id:
                continue
            yield message


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    return store.connect(tmp_path / "index.db")


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn, *, approve=False, transport=None, master_key=MASTER_KEY, wall_clock=None):
    return create_app(
        conn=conn,
        token=TOKEN,
        dialogs_provider=lambda: [{"id": 1, "title": "Saved Messages"}],
        transport_factory=(lambda chat=None: transport) if transport is not None else None,
        master_key=master_key,
        approve=approve,
        wall_clock=wall_clock,
    )


@pytest.fixture()
def client_factory():
    def _make(app):
        transport = httpx.ASGITransport(app=app)
        return httpx.AsyncClient(transport=transport, base_url="http://test")

    return _make


@pytest.mark.asyncio
async def test_state_requires_token(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/state")
        assert resp.status_code == 401

        resp = await client.get("/api/state", headers=auth_headers())
        assert resp.status_code == 200
        body = resp.json()
        assert body == {
            "approve": False, "job": None, "initialized": False, "unlocked": True,
        }


@pytest.mark.asyncio
async def test_accounts_and_dialogs_serialize(conn, client_factory):
    app = make_app(conn)
    async with client_factory(app) as client:
        resp = await client.get("/api/accounts", headers=auth_headers())
        assert resp.status_code == 200
        assert resp.json() == {"accounts": []}

        resp = await client.get("/api/dialogs", headers=auth_headers())
        assert resp.status_code == 200
        assert resp.json() == {"dialogs": [{"id": 1, "title": "Saved Messages"}]}


@pytest.mark.asyncio
async def test_range_preview_separates_out_true_false(conn, client_factory):
    transport = FakeTransport([
        FakeMessage(1, out=True, data=b"x" * 10),
        FakeMessage(2, out=False, data=b"y" * 5),
    ])
    app = make_app(conn, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/range/preview",
            headers=auth_headers(),
            json={"source_chat": SOURCE_CHAT, "min_id": 1, "max_id": 2},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["out_true"] == {"count": 1, "bytes": 10}
        assert body["out_false"] == {"count": 1, "bytes": 5}


@pytest.mark.asyncio
async def test_job_start_rejected_without_approve(conn, client_factory):
    transport = FakeTransport([FakeMessage(1, data=b"z" * 10)])
    app = make_app(conn, approve=False, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/job/start",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 1,
            },
        )
        assert resp.status_code == 403


@pytest.mark.asyncio
async def test_job_start_pause_resume_stop_without_network(conn, client_factory):
    chunk_size = store.pinned_chunk_size(conn)
    transport = FakeTransport([
        FakeMessage(1, data=os.urandom(chunk_size)),
        FakeMessage(2, data=os.urandom(chunk_size)),
    ])
    limits.Settings(window_enabled=False).save(conn)
    app = make_app(conn, approve=True, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/job/start",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 2,
            },
        )
        assert resp.status_code == 200
        job = resp.json()["job"]
        assert job["status"] == "running"
        job_id = job["id"]

        resp = await client.post("/api/job/pause", headers=auth_headers())
        assert resp.status_code == 200
        assert resp.json()["job"]["status"] == "paused"

        resp = await client.post("/api/job/resume", headers=auth_headers())
        assert resp.status_code == 200
        assert resp.json()["job"]["status"] == "running"

        resp = await client.post("/api/job/stop", headers=auth_headers())
        assert resp.status_code == 200
        assert resp.json()["job"]["status"] in ("stopping", "stopped")

        # The job state machine never touched a real network: only our
        # in-memory FakeTransport ever saw a send/download call.
        row = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row["status"] in ("stopping", "stopped")


@pytest.mark.asyncio
async def test_events_sse_emits_at_least_two_frames(conn):
    # httpx's in-process ASGITransport runs the whole ASGI call to
    # completion before handing back a response, so it cannot observe a
    # live, never-ending SSE stream. A real (loopback-only) socket is needed
    # to see frames arrive progressively; this still never touches Telegram
    # or any other real network, just 127.0.0.1.

    import uvicorn

    chunk_size = store.pinned_chunk_size(conn)
    transport = FakeTransport([
        FakeMessage(1, data=os.urandom(chunk_size)),
        FakeMessage(2, data=os.urandom(chunk_size)),
    ])
    limits.Settings(window_enabled=False).save(conn)
    app = make_app(conn, approve=True, transport=transport)
    config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.ensure_future(server.serve())
    try:
        while not server.started:
            await asyncio.sleep(0.01)
        port = server.servers[0].sockets[0].getsockname()[1]

        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            async with client.stream("GET", "/api/events", headers=auth_headers()) as stream:
                assert stream.status_code == 200

                frames: list[str] = []
                buf = ""
                text_iter = stream.aiter_text()

                async def collect_one() -> None:
                    nonlocal buf
                    while "\n\n" not in buf:
                        buf += await text_iter.__anext__()
                    frame, buf = buf.split("\n\n", 1)
                    frames.append(frame)

                await asyncio.wait_for(collect_one(), timeout=5)
                assert len(frames) == 1  # initial snapshot pushed on subscribe

                start_resp = await client.post(
                    "/api/job/start",
                    headers=auth_headers(),
                    json={
                        "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                        "min_id": 1, "max_id": 2,
                    },
                )
                assert start_resp.status_code == 200

                await asyncio.wait_for(collect_one(), timeout=5)
                assert len(frames) == 2  # job state changed to "running"

                for raw in frames:
                    assert raw.startswith("data: ")
                    json.loads(raw[len("data: "):])
    finally:
        server.should_exit = True
        await server_task


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["/api/job/start", "/api/range/preview"])
@pytest.mark.parametrize(("min_id", "max_id", "field"), [
    (2, 1, "ID מרבי"),
    (-1, 1, "ID מזערי"),
    ("oops", 1, "ID מזערי"),
    (True, 1, "ID מזערי"),
    (1, None, "ID מרבי"),
    (1, 2**31, "ID מרבי"),
    (1, 100_001, "ID מרבי"),
])
async def test_invalid_scan_range_is_rejected_before_planning_or_telegram(
    conn, client_factory, monkeypatch, endpoint, min_id, max_id, field,
):
    def unexpected_call(*args, **kwargs):
        pytest.fail("Invalid range reached planning or transport creation")

    monkeypatch.setattr(archive, "ensure_ranges", unexpected_call)
    limits.Settings(window_enabled=False).save(conn)
    app = create_app(
        conn=conn, token=TOKEN, approve=True, master_key=MASTER_KEY,
        transport_factory=unexpected_call,
    )
    body = {"source_chat": SOURCE_CHAT, "min_id": min_id, "max_id": max_id}
    if endpoint != "/api/range/preview":
        body["target_channel"] = TARGET_CHANNEL
    async with client_factory(app) as client:
        response = await client.post(endpoint, headers=auth_headers(), json=body)
        assert response.status_code == 400
        assert field in response.json()["detail"]
        state = await client.get("/api/state", headers=auth_headers())
        assert state.status_code == 200
        assert state.json()["job"] is None
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM job_ranges").fetchone()[0] == 0


class ArchiveClock:
    def __init__(self, now):
        self.now = now
        self.waiting = asyncio.Event()
        self.advanced = asyncio.Event()

    def __call__(self):
        return self.now

    async def wait(self, seconds):
        self.waiting.set()
        await self.advanced.wait()
        self.advanced.clear()

    def advance(self, now):
        self.now = now
        self.advanced.set()


class CountingTransport(FakeTransport):
    def __init__(self, messages):
        super().__init__(messages)
        self.downloads = []

    async def download_media(self, message_id):
        if message_id in self.uploads:
            return self.uploads[message_id]
        self.downloads.append(message_id)
        return self._messages[message_id].data

    async def send_file(self, data, filename, caption, *, channel=None):
        return await super().send_file(data, filename, caption)


async def start_run(client, max_id):
    started = await client.post("/api/job/start", headers=auth_headers(), json={
        "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
        "min_id": 1, "max_id": max_id,
    })
    assert started.status_code == 200
    return started.json()["job"]["id"]


async def current_job(client):
    state = await client.get("/api/state", headers=auth_headers())
    assert state.status_code == 200
    return state.json()["job"]


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["continue", "restart", "stop"])
async def test_quota_waits_for_midnight_without_downloading_again(conn, client_factory, monkeypatch, action):
    size = store.pinned_chunk_size(conn)
    first_file = os.urandom(size + 1)
    transport = CountingTransport([
        FakeMessage(1, data=first_file),
        FakeMessage(2, data=first_file),
        FakeMessage(3, data=b"pending source bytes" + os.urandom(size)),
    ])
    limits.Settings(
        messages_per_day=3, window_enabled=False, delay_min_s=0, delay_max_s=0,
    ).save(conn)
    clock = ArchiveClock(datetime(2026, 1, 5, 23, 59))
    app = make_app(conn, approve=True, transport=transport, wall_clock=clock)
    manager = app.state.manager
    monkeypatch.setattr(manager, "_sleep_for_limit", clock.wait)

    async def assert_finished(client, manager):
        await asyncio.wait_for(manager._task, 3)
        job = await current_job(client)
        assert (job["id"], job["status"], job["resume_at"]) == (job_id, "done", None)
        assert transport.downloads == [1, 2, 3]
        assert [tuple(row) for row in conn.execute(
            "SELECT day, messages FROM usage_daily ORDER BY day"
        )] == [("2026-01-05", 2), ("2026-01-06", 2)]
        assert conn.execute("SELECT COUNT(*) FROM waiting_download_chunks").fetchone()[0] == 0

    async with app.router.lifespan_context(app), client_factory(app) as client:
        job_id = await start_run(client, 3)
        await asyncio.wait_for(clock.waiting.wait(), 3)
        job = await current_job(client)
        assert job["status"] == "waiting" and job["error"] is None
        assert "נותרו 1 הודעות" in job["wait_reason"]
        assert datetime.fromisoformat(job["resume_at"]) == datetime(2026, 1, 6).astimezone()
        assert transport.downloads == [1, 2, 3]
        usage = await client.get("/api/usage", headers=auth_headers())
        assert usage.json()["usage_today"] == {
            "bytes": sum(map(len, transport.sent_payloads)), "messages": 2,
        }
        assert [row["message_id"] for row in conn.execute(
            "SELECT message_id FROM processed_messages ORDER BY message_id"
        )] == [1, 2]
        staged = conn.execute("SELECT ciphertext FROM waiting_download_chunks").fetchone()[0]
        assert b"pending source bytes" not in staged

        if action == "stop":
            response = await client.post("/api/job/stop", headers=auth_headers())
            assert response.status_code == 200
        if action != "restart":
            clock.advance(datetime(2026, 1, 6))
            if action == "continue":
                await assert_finished(client, manager)
                return
            await asyncio.wait_for(manager._task, 3)
            assert (await current_job(client))["status"] == "stopped"
            assert conn.execute("SELECT COUNT(*) FROM waiting_download_chunks").fetchone()[0] == 0

    clock.advance(datetime(2026, 1, 6))
    reopened = store.connect(conn.execute("PRAGMA database_list").fetchone()["file"])
    try:
        app = make_app(reopened, approve=True, transport=transport, wall_clock=clock)
        async with app.router.lifespan_context(app), client_factory(app) as client:
            if action == "stop":
                assert await current_job(client) is None
                assert app.state.manager._task is None
                assert len(transport.sent_payloads) == 2
            else:
                await assert_finished(client, app.state.manager)
    finally:
        reopened.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [False, True])
async def test_window_wait_opens_automatically_unless_stopped(conn, client_factory, monkeypatch, stop):
    clock = ArchiveClock(datetime(2026, 1, 5, 23, 55))
    limits.Settings(window_start="23:00", window_end="23:58", delay_min_s=0, delay_max_s=0).save(conn)

    class WindowTransport(CountingTransport):
        async def send_file(self, data, filename, caption, *, channel=None):
            result = await super().send_file(data, filename, caption, channel=channel)
            if len(self.sent_payloads) == 1:
                clock.now = datetime(2026, 1, 5, 23, 58)
            return result

    transport = WindowTransport([FakeMessage(1, data=b"first"), FakeMessage(2, data=b"second")])
    app = make_app(conn, approve=True, transport=transport, wall_clock=clock)
    manager = app.state.manager
    monkeypatch.setattr(manager, "_sleep_for_limit", clock.wait)
    opening = datetime(2026, 1, 6, 23)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        job_id = await start_run(client, 2)
        await asyncio.wait_for(clock.waiting.wait(), 3)
        job = await current_job(client)
        assert job["status"] == "waiting" and job["error"] is None
        assert datetime.fromisoformat(job["resume_at"]) == opening.astimezone()
        assert transport.downloads == [1]
        if stop:
            response = await client.post("/api/job/stop", headers=auth_headers())
            assert response.status_code == 200
        clock.advance(opening)
        await asyncio.wait_for(manager._task, 3)
        assert (await current_job(client))["status"] == ("stopped" if stop else "done")
        assert transport.downloads == ([1] if stop else [1, 2])

    if stop:
        app = make_app(conn, approve=True, transport=transport, wall_clock=clock)
        async with app.router.lifespan_context(app), client_factory(app) as client:
            assert await current_job(client) is None
            assert app.state.manager._task is None
        assert transport.downloads == [1]
        assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()[0] == "stopped"



async def test_preview_disconnect_cancels_scan_and_closes_before_next_preview(conn, client_factory):
    started = asyncio.Event()
    cancelled = asyncio.Event()
    closed = asyncio.Event()
    allow_close = asyncio.Event()

    class PreviewTransport(FakeTransport):
        async def iter_messages(self, chat, **kwargs):
            if chat == 1:
                started.set()
                try:
                    await asyncio.Future()
                finally:
                    cancelled.set()
            else:
                assert closed.is_set()
                yield FakeMessage(1, data=b"next")

        async def disconnect(self):
            if cancelled.is_set() and not closed.is_set():
                await allow_close.wait()
                closed.set()

    app = make_app(conn, transport=PreviewTransport([]))
    receive = asyncio.Queue()
    await receive.put({
        "type": "http.request",
        "body": json.dumps({"source_chat": 1, "min_id": 1, "max_id": 1}).encode(),
    })

    async def send(message):
        pass

    first = asyncio.create_task(app({
        "type": "http", "method": "POST", "path": "/api/range/preview",
        "headers": [(b"authorization", f"Bearer {TOKEN}".encode()),
                    (b"content-type", b"application/json")],
        "query_string": b"",
    }, receive.get, send))
    try:
        async with asyncio.timeout(2):
            await started.wait()
            await receive.put({"type": "http.disconnect"})
            await cancelled.wait()
            assert not closed.is_set()
            async with client_factory(app) as client:
                second = asyncio.create_task(client.post(
                    "/api/range/preview", headers=auth_headers(),
                    json={"source_chat": 2, "min_id": 1, "max_id": 1},
                ))
                try:
                    await asyncio.sleep(0)
                    assert not second.done()
                    allow_close.set()
                    assert (await second).json()["out_true"] == {"count": 1, "bytes": 4}
                finally:
                    await asyncio.gather(second, return_exceptions=True)
            await first
    finally:
        allow_close.set()
        if not first.done():
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("abandon", [False, True])
async def test_unlock_recovers_interrupted_job_unless_stopped(conn, client_factory, abandon):
    in_flight = asyncio.Event()

    class RestartTransport(CountingTransport):
        def __init__(self):
            super().__init__([
                FakeMessage(id, sender_id=sender, data=f"file {id}".encode())
                for id, sender in [(1, 7), (201, 7), (202, 8), (203, 7)]
            ])
            self.downloads = []
            self.ranges = []
            self.interrupt = True

        async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
            assert chat == SOURCE_CHAT
            self.ranges.append((min_id, max_id))
            async for message in super().iter_messages(chat, min_id, max_id):
                yield message

        async def download_media(self, message_id):
            if self.interrupt and message_id == 203:
                in_flight.set()
                await asyncio.Future()
            if message_id in self.uploads:
                return self.uploads[message_id]
            self.downloads.append(message_id)
            return self._messages[message_id].data

    transport = RestartTransport()
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    db_path = conn.execute("PRAGMA database_list").fetchone()["file"]
    passphrase = "a very long test passphrase"
    key = store.initialize_vault(
        conn, passphrase=passphrase, target_channel=TARGET_CHANNEL, index_channel=300,
    )
    app = make_app(conn, approve=True, transport=transport, master_key=key)
    params = {
        "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
        "min_id": 1, "max_id": 203, "sender_id": 7,
    }
    async with app.router.lifespan_context(app), client_factory(app) as client:
        response = await client.post("/api/job/start", headers=auth_headers(), json=params)
        assert response.status_code == 200
        job_id = response.json()["job"]["id"]
        await asyncio.wait_for(in_flight.wait(), timeout=3)
    assert transport.downloads == [1, 201]  # lowest range first, moving forward
    assert len(transport.sent_payloads) == 2

    transport.interrupt = False
    reopened = store.connect(db_path)
    try:
        app = make_app(reopened, approve=True, transport=transport, master_key=None)
        async with app.router.lifespan_context(app), client_factory(app) as client:
            state = await client.get("/api/state", headers=auth_headers())
            job = state.json()["job"]
            assert job["status"] == "interrupted"
            assert job["id"] == job_id
            assert {key: job[key] for key in params} == params
            assert (job["done_ranges"], job["total_ranges"]) == (1, 2)
            assert reopened.execute(
                "SELECT status, claimed_by FROM job_ranges WHERE job_id = ? AND start_id = 201",
                (job_id,),
            ).fetchone()[:] == ("pending", None)
            assert (await client.post(
                "/api/job/start", headers=auth_headers(), json=params,
            )).status_code == 409

            if abandon:
                response = await client.post("/api/job/stop", headers=auth_headers())
                assert response.json()["job"]["status"] == "stopped"
                assert (await client.post("/api/job/resume", headers=auth_headers())).status_code == 409
                assert transport.downloads == [1, 201]
                assert len(transport.sent_payloads) == 2
            assert app.state.manager._task is None
            unlocked = await client.post("/api/unlock", headers=auth_headers(),
                                         json={"passphrase": passphrase})
            assert unlocked.status_code == 200
            if abandon:
                assert app.state.manager._task is None
            else:
                await asyncio.wait_for(app.state.manager._task, 3)
                job = await current_job(client)
                assert (job["id"], job["status"]) == (job_id, "done")
                scans = [r for r in transport.ranges if r not in {(0, 2), (200, 202)}]  # not backfill reads
                assert scans == [(1, 200), (201, 203), (202, 203)]
                assert transport.downloads == [1, 201, 203]
                assert len(transport.sent_payloads) == 4  # three chunks plus the final manifest
                assert {row["channel_id"] for row in reopened.execute("SELECT channel_id FROM chunks")} == {
                    TARGET_CHANNEL,
                }

        status = reopened.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()[0]
        assert status == ("stopped" if abandon else "done")
        assert make_app(reopened, approve=True, transport=transport).state.manager.snapshot()["job"] is None
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_restart_after_final_manifest_does_not_upload_it_again(conn, client_factory):
    disconnecting = asyncio.Event()

    class ManifestTransport(FakeTransport):
        interrupt = True

        async def send_file(self, data, filename, caption, *, channel=None):
            return await super().send_file(data, filename, caption)

        async def disconnect(self):
            if self.interrupt:
                disconnecting.set()
                await asyncio.Future()

    transport = ManifestTransport([FakeMessage(1, data=b"file")])
    store.meta_set(conn, "index_channel", "300")
    store.meta_set(conn, "kdf_salt", "c2FsdA==")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    app = make_app(conn, approve=True, transport=transport)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        response = await client.post("/api/job/start", headers=auth_headers(), json={
            "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
            "min_id": 1, "max_id": 1,
        })
        assert response.status_code == 200
        await asyncio.wait_for(disconnecting.wait(), timeout=3)
    assert len(transport.sent_payloads) == 2

    transport.interrupt = False
    app = make_app(conn, approve=True, transport=transport)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        await asyncio.wait_for(app.state.manager._task, 3)
        assert (await current_job(client))["status"] == "done"
    assert len(transport.sent_payloads) == 2


class _Media:
    def __init__(self, id):
        self.id = id


class _Sized:
    def __init__(self, size):
        self.size = size


def _identified(msg_id, data, media_id):
    message = FakeMessage(msg_id, data=data, document=False)
    message.video = True
    message.document = _Media(media_id)
    message.file = _Sized(len(data))
    return message


class MetaCountingTransport(CountingTransport):
    def __init__(self, messages):
        super().__init__(messages)
        self.reads = []

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        self.reads.append((min_id, max_id))
        async for m in super().iter_messages(chat, min_id=min_id, max_id=max_id, **kwargs):
            yield m


@pytest.mark.asyncio
async def test_panel_job_backfills_identities_before_scanning(conn, client_factory):
    size = store.pinned_chunk_size(conn)
    old = [_identified(i, os.urandom(size), 100 + i) for i in range(1, 4)]
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    app = make_app(conn, approve=True, transport=CountingTransport(old))
    async with app.router.lifespan_context(app), client_factory(app) as client:
        await start_run(client, 3)
        await asyncio.wait_for(app.state.manager._task, 5)
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 3
    conn.execute("DELETE FROM source_identities")  # index built before identities existed
    conn.commit()

    copy = _identified(10, os.urandom(size), 102)
    new = _identified(11, os.urandom(size), 999)
    transport = MetaCountingTransport(old + [copy, new])
    app = make_app(conn, approve=True, transport=transport)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        await start_run(client, 11)
        await asyncio.wait_for(app.state.manager._task, 5)
    ids = {r[0] for r in conn.execute("SELECT identity FROM source_identities")}
    assert {"document:101", "document:102", "document:103"} <= ids      # (a)
    assert 10 not in transport.downloads                                # (b)
    assert transport.downloads == [11]                                  # (c)

    second = MetaCountingTransport([])
    app = make_app(conn, approve=True, transport=second)
    async with app.router.lifespan_context(app), client_factory(app) as client:
        await start_run(client, 11)
        await asyncio.wait_for(app.state.manager._task, 5)
    assert not any(r == (m - 1, m + 1) for r in second.reads for m in range(1, 12))
