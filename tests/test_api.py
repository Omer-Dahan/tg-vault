import asyncio
import json
import os

import httpx
import pytest

from tgvault import archive, chunker, demo, limits, store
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
        self.filename = filename or f"m{id}.bin"
        self.data = data
        self.file_size = len(data)


class FakeTransport:
    """No network, ever: the same in-memory transport shape used in test_archive.py."""

    def __init__(self, messages):
        self._messages = {m.id: m for m in messages}
        self._next_upload_id = 5000
        self.sent_payloads = []

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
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


def make_app(conn, *, approve=False, transport=None):
    return create_app(
        conn=conn,
        token=TOKEN,
        accounts=[],
        dialogs_provider=lambda: [{"id": 1, "title": "Saved Messages"}],
        transport_factory=(lambda chat=None: transport) if transport is not None else None,
        master_key=MASTER_KEY,
        approve=approve,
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
    demo._mark_demo_passed(conn, SOURCE_CHAT)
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
        assert row["status"] in ("running", "done")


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
    demo._mark_demo_passed(conn, SOURCE_CHAT)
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
@pytest.mark.parametrize("endpoint", ["/api/job/start", "/api/range/preview", "/api/demo"])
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
    demo._mark_demo_passed(conn, SOURCE_CHAT)
    limits.Settings(window_enabled=False).save(conn)
    app = create_app(
        conn=conn, token=TOKEN, accounts=[], approve=True, master_key=MASTER_KEY,
        transport_factory=unexpected_call,
    )
    async with client_factory(app) as client:
        response = await client.post(
            endpoint, headers=auth_headers(),
            json={"source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                  "min_id": min_id, "max_id": max_id},
        )
        assert response.status_code == 400
        assert field in response.json()["detail"]
        state = await client.get("/api/state", headers=auth_headers())
        assert state.status_code == 200
        assert state.json()["job"] is None
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM job_ranges").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_job_uses_same_chunk_quota_as_usage_endpoint(conn, client_factory):
    size = store.pinned_chunk_size(conn)
    first_file = os.urandom(size + 1)
    transport = FakeTransport([
        FakeMessage(1, data=first_file),
        FakeMessage(2, data=first_file),
        FakeMessage(3, data=b"another file"),
    ])
    demo._mark_demo_passed(conn, SOURCE_CHAT)
    limits.Settings(
        messages_per_day=2, window_enabled=False, delay_min_s=0, delay_max_s=0,
    ).save(conn)
    app = make_app(conn, approve=True, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/job/start", headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert resp.status_code == 200
        async with asyncio.timeout(3):
            while True:
                state = await client.get("/api/state", headers=auth_headers())
                job = state.json()["job"]
                if job["status"] != "running":
                    break
                await asyncio.sleep(0.01)
        assert job["status"] == "quota"
        assert "נותרו 0 הודעות" in job["error"]
        usage = await client.get("/api/usage", headers=auth_headers())
        assert usage.json()["usage_today"] == {
            "bytes": sum(map(len, transport.sent_payloads)), "messages": 2,
        }
        assert len(transport.sent_payloads) == 2
        assert [row["message_id"] for row in conn.execute(
            "SELECT message_id FROM processed_messages ORDER BY message_id"
        )] == [1, 2]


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
