import os

import httpx
import pytest

from tgvault import chunker, limits, store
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
    """Shares one message_id space between source messages and uploaded
    chunks, same as a single real Telegram client would."""

    def __init__(self, messages):
        self._messages = {m.id: m for m in messages}
        self._uploads: dict[int, bytes] = {}
        self._next_upload_id = 5000
        self.sent_payloads: list[bytes] = []

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        self._uploads[self._next_upload_id] = data
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
        if message_id in self._uploads:
            return self._uploads[message_id]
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
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def auth_headers():
    return {"Authorization": f"Bearer {TOKEN}"}


def make_app(conn, *, approve=True, transport=None):
    return create_app(
        conn=conn,
        token=TOKEN,
        accounts=[],
        dialogs_provider=lambda: [],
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
async def test_demo_endpoint_runs_three_files_and_reports_results(conn, client_factory):
    chunk_size = store.pinned_chunk_size(conn)
    transport = FakeTransport([
        FakeMessage(1, data=os.urandom(chunk_size), filename="a.bin"),
        FakeMessage(2, data=os.urandom(chunk_size), filename="b.bin"),
        FakeMessage(3, data=os.urandom(chunk_size), filename="c.bin"),
    ])
    app = make_app(conn, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/demo",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["passed"] is True
        assert len(body["files"]) == 3
        assert all(f["sha256_match"] for f in body["files"])
        assert {f["name"] for f in body["files"]} == {"a.bin", "b.bin", "c.bin"}


@pytest.mark.asyncio
async def test_demo_requires_approve(conn, client_factory):
    transport = FakeTransport([FakeMessage(1, data=b"x" * 10)])
    app = make_app(conn, approve=False, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/demo",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 1,
            },
        )
        assert resp.status_code == 403


@pytest.mark.asyncio
async def test_full_job_refused_until_demo_passes_then_allowed(conn, client_factory):
    chunk_size = store.pinned_chunk_size(conn)
    transport = FakeTransport([
        FakeMessage(1, data=os.urandom(chunk_size), filename="a.bin"),
        FakeMessage(2, data=os.urandom(chunk_size), filename="b.bin"),
        FakeMessage(3, data=os.urandom(chunk_size), filename="c.bin"),
    ])
    app = make_app(conn, transport=transport)
    async with client_factory(app) as client:
        resp = await client.post(
            "/api/job/start",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert resp.status_code == 409

        demo_resp = await client.post(
            "/api/demo",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert demo_resp.json()["passed"] is True

        resp = await client.post(
            "/api/job/start",
            headers=auth_headers(),
            json={
                "source_chat": SOURCE_CHAT, "target_channel": TARGET_CHANNEL,
                "min_id": 1, "max_id": 3,
            },
        )
        assert resp.status_code == 200
        assert resp.json()["job"]["status"] == "running"
