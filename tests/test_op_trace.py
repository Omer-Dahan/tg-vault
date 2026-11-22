"""Every Telegram operation leaves a trace, a stalled one fails with a reason,
two runs on one source cannot start, and the log is reachable through the API."""
import asyncio
import logging

import httpx
import pytest

from tgvault import api, chunker, demo, limits, oplog, store, telethon_io
from tgvault.api import create_app
from tgvault.runs import SourceBusy, SourceRuns

TOKEN = "s3cr3t"
SOURCE_CHAT = 200
TARGET_CHANNEL = 2
BODY = {"source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL, "min_id": 1, "max_id": 100}
HEADERS = {"Authorization": f"Bearer {TOKEN}"}


class Message:
    def __init__(self, id):
        self.id = id
        self.out = True
        self.sender_id = None
        self.document = True
        self.filename = f"m{id}.bin"
        self.file_size = 3


class GatedTransport:
    """Downloads wait on `gate` (forever when `stall`), so a run can be held mid-flight."""

    def __init__(self, *, stall=False):
        self.gate = asyncio.Event()
        self.stall = stall
        self.started = asyncio.Event()

    async def iter_messages(self, chat, min_id=None, max_id=None, **kwargs):
        yield Message(1)

    async def download_media(self, message_id):
        self.started.set()
        if self.stall:
            await asyncio.Future()
        await self.gate.wait()
        return b"abc"

    async def send_file(self, data, filename, caption):
        return 5001


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", 4096)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def make_app(conn, transport, **kwargs):
    return create_app(conn=conn, token=TOKEN, dialogs_provider=lambda: [],
                      transport_factory=lambda chat=None: transport,
                      master_key=b"\x22" * 32, approve=True, **kwargs)


def client_for(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def wait_until(predicate, seconds=2.0):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_stalled_job_fails_with_the_step_and_file_and_can_be_restarted(conn, monkeypatch, caplog):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.05)
    caplog.set_level(logging.INFO, logger="tgvault")
    demo._mark_demo_passed(conn, SOURCE_CHAT)
    transport = GatedTransport(stall=True)
    app = make_app(conn, transport)
    async with client_for(app) as client:
        assert (await client.post("/api/job/start", headers=HEADERS, json=BODY)).status_code == 200
        await wait_until(lambda: app.state.manager.snapshot()["job"]["status"] != "running")
        job = (await client.get("/api/state", headers=HEADERS)).json()["job"]

    assert job["status"] == "error"
    assert "הורדת הקובץ מצ׳אט המקור" in job["error"]
    assert '"1.bin"' in job["error"]
    assert "job end" in caplog.text and "status=error" in caplog.text
    assert app.state.manager.runs._active == {}


@pytest.mark.asyncio
async def test_progress_keeps_a_slow_but_alive_job_from_timing_out(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.1)
    demo._mark_demo_passed(conn, SOURCE_CHAT)
    transport = GatedTransport()
    app = make_app(conn, transport)

    async def trickle():
        await transport.started.wait()
        for _ in range(8):
            await asyncio.sleep(0.04)
            app.state.manager.progress.chunk(1, 8, 1)
        transport.gate.set()

    async with client_for(app) as client:
        await client.post("/api/job/start", headers=HEADERS, json=BODY)
        await trickle()
        await wait_until(lambda: app.state.manager.snapshot()["job"]["status"] != "running")
        job = (await client.get("/api/state", headers=HEADERS)).json()["job"]
    assert job["status"] != "error", job["error"]


@pytest.mark.asyncio
async def test_second_demo_on_the_same_source_is_refused_while_one_runs(conn):
    transport = GatedTransport()
    app = make_app(conn, transport)
    async with client_for(app) as client:
        first = asyncio.create_task(client.post("/api/demo", headers=HEADERS, json=BODY))
        await transport.started.wait()
        second = await client.post("/api/demo", headers=HEADERS, json=BODY)
        demo._mark_demo_passed(conn, SOURCE_CHAT)
        job = await client.post("/api/job/start", headers=HEADERS, json=BODY)
        transport.gate.set()
        await first

    assert second.status_code == 409 and second.json()["code"] == "source_busy"
    assert job.status_code == 409 and job.json()["code"] == "source_busy"
    assert app.state.manager.runs._active == {}
    assert app.state.manager.snapshot()["job"] is None


@pytest.mark.asyncio
async def test_demo_is_refused_while_a_job_runs_on_the_same_source(conn):
    demo._mark_demo_passed(conn, SOURCE_CHAT)
    transport = GatedTransport()
    app = make_app(conn, transport)
    async with client_for(app) as client:
        assert (await client.post("/api/job/start", headers=HEADERS, json=BODY)).status_code == 200
        await transport.started.wait()
        refused = await client.post("/api/demo", headers=HEADERS, json=BODY)
        transport.gate.set()
        await wait_until(lambda: app.state.manager.snapshot()["job"]["status"] != "running")

    assert refused.status_code == 409 and refused.json()["code"] == "source_busy"
    assert "גיבוי" in refused.json()["detail"]


def test_source_runs_allow_different_sources_and_release():
    runs = SourceRuns()
    runs.claim(1, "גיבוי")
    runs.claim(2, "הדגמה")
    with pytest.raises(SourceBusy):
        runs.claim(1, "הדגמה")
    runs.release(1)
    runs.claim(1, "הדגמה")


def test_operation_logs_start_ok_and_the_failure_reason(caplog):
    caplog.set_level(logging.INFO, logger="tgvault.ops")
    with oplog.operation("telegram.thing", chat=5):
        pass
    with pytest.raises(RuntimeError):
        with oplog.operation("telegram.thing", chat=5):
            raise RuntimeError("boom")
    text = caplog.text
    assert "telegram.thing start chat=5" in text
    assert "telegram.thing ok in" in text
    assert "telegram.thing failed after" in text and "RuntimeError: boom" in text


class FakeClient:
    def __init__(self, fail=False):
        self.fail = fail

    async def connect(self):
        pass

    async def get_input_entity(self, chat):
        return chat

    async def send_file(self, peer, buf, caption, force_document):
        if self.fail:
            raise TimeoutError()
        return Message(9)


@pytest.mark.asyncio
async def test_telethon_transport_traces_each_call(caplog):
    caplog.set_level(logging.INFO, logger="tgvault.ops")
    ok = telethon_io.TelethonTransport(FakeClient(), channel=1)
    await ok.send_file(b"abc", "a.bin", "cap")
    with pytest.raises(TimeoutError):
        await telethon_io.TelethonTransport(FakeClient(fail=True), channel=1).send_file(b"x", "b.bin", "")
    assert "telegram.connect ok" in caplog.text
    assert "telegram.send_file ok" in caplog.text and "filename=a.bin" in caplog.text
    assert "telegram.send_file failed" in caplog.text and "TimeoutError" in caplog.text


@pytest.mark.asyncio
async def test_log_endpoint_returns_the_file_tail(conn, tmp_path):
    path = oplog.setup_file_log(tmp_path / "tgvault.log")
    handler = next(h for h in logging.getLogger("tgvault").handlers if getattr(h, "baseFilename", "") == str(path))
    try:
        for index in range(5):
            logging.getLogger("tgvault.ops").info("op number %s", index)
        handler.flush()
        app = make_app(conn, GatedTransport(), log_path=path)
        async with client_for(app) as client:
            body = (await client.get("/api/log?lines=2", headers=HEADERS)).json()
            denied = await client.get("/api/log")
        bare = make_app(conn, GatedTransport())
        async with client_for(bare) as client:
            missing = (await client.get("/api/log", headers=HEADERS)).json()
    finally:
        logging.getLogger("tgvault").removeHandler(handler)
        handler.close()

    assert body["available"] and len(body["lines"]) == 2
    assert body["lines"][-1].endswith("op number 4")
    assert denied.status_code == 401
    assert missing == {"available": False, "lines": []}
