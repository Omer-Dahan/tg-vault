import asyncio
import os
import types
from datetime import datetime

import pytest

from tgvault import accounts as accounts_mod
from tgvault import archive, chunker, limits, store
from tgvault.api import JobManager


def _patch_sleep(monkeypatch, fake_sleep):
    """Replace archive.py's own `asyncio` reference with a stub exposing
    just `sleep`, so patching never touches the real asyncio module (which
    other concurrently-running code, e.g. background threads, also uses)."""
    monkeypatch.setattr(archive, "asyncio", types.SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(limits, "asyncio", types.SimpleNamespace(sleep=fake_sleep))

MASTER_KEY = b"\x11" * 32
SOURCE_CHAT = 100
TARGET_CHANNEL = 1


class FakeMessage:
    def __init__(self, id, *, out=True, data=b"", document=True, sender_id=None, filename=None):
        self.id = id
        self.out = out
        self.sender_id = sender_id
        self.document = document
        self.filename = filename or f"m{id}.bin"
        self.data = data


class FakeTransport:
    """In-memory transport: no network, ever. `flood_at` makes `send_file`
    raise a typed flood error on its Nth call (1-indexed), once."""

    def __init__(self, messages, *, flood_at=None, flood_error=None):
        self._messages = {m.id: m for m in messages}
        self._next_upload_id = 1000
        self.send_count = 0
        self.flood_at = flood_at
        self.flood_error = flood_error
        self.sent_payloads: list[bytes] = []

    async def send_file(self, data: bytes, filename: str, caption: str) -> int:
        self.send_count += 1
        if self.flood_at is not None and self.send_count == self.flood_at:
            self.flood_at = None  # only once
            raise self.flood_error
        self._next_upload_id += 1
        self.sent_payloads.append(data)
        return self._next_upload_id

    async def download_media(self, message_id: int) -> bytes:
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


def test_settings_defaults_on_fresh_db(conn):
    settings = limits.Settings.load(conn)
    assert settings == limits.Settings(
        delay_min_s=3.0, delay_max_s=8.0, bytes_per_day=20 * 1024 ** 3,
        messages_per_day=2000, window_enabled=True, window_start="01:00",
        window_end="08:00", flood_wait_max_s=300, on_peer_flood="stop",
    )


def test_settings_save_then_load_roundtrips(conn):
    settings = limits.Settings(
        delay_min_s=1.0, delay_max_s=2.0, bytes_per_day=123, messages_per_day=7,
        window_enabled=False, window_start="02:00", window_end="05:30",
        flood_wait_max_s=60, on_peer_flood="park",
    )
    settings.save(conn)
    loaded = limits.Settings.load(conn)
    assert loaded == settings


def test_settings_load_falls_back_per_missing_key(conn):
    # Only one key ever written; every other key must still fall back.
    store.meta_set(conn, "settings.messages_per_day", "5")
    loaded = limits.Settings.load(conn)
    assert loaded.messages_per_day == 5
    assert loaded.bytes_per_day == limits.Settings().bytes_per_day


def test_usage_today_starts_at_zero_and_charge_accumulates(conn):
    assert limits.usage_today(conn) == (0, 0)
    limits.charge(conn, nbytes=100, messages=1)
    limits.charge(conn, nbytes=50, messages=2)
    assert limits.usage_today(conn) == (150, 3)


def test_usage_daily_table_exists(conn):
    conn.execute("SELECT day, bytes, messages FROM usage_daily")


def test_in_window_handles_wrap_and_non_wrap():
    wrapping = limits.Settings(window_start="01:00", window_end="08:00")
    assert limits.in_window(wrapping, now=datetime(2024, 1, 1, 3, 0)) is True
    assert limits.in_window(wrapping, now=datetime(2024, 1, 1, 12, 0)) is False

    non_wrapping = limits.Settings(window_start="08:00", window_end="20:00")
    assert limits.in_window(non_wrapping, now=datetime(2024, 1, 1, 12, 0)) is True
    assert limits.in_window(non_wrapping, now=datetime(2024, 1, 1, 23, 0)) is False

    disabled = limits.Settings(window_enabled=False)
    assert limits.in_window(disabled, now=datetime(2024, 1, 1, 23, 0)) is True


@pytest.mark.asyncio
async def test_pacing_sleeps_within_bounds_before_each_chunk(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, data=os.urandom(chunk_size * 2))]
    transport = FakeTransport(messages)
    settings = limits.Settings(delay_min_s=3.0, delay_max_s=8.0, window_enabled=False)

    slept: list[float] = []

    async def fake_sleep(seconds):
        assert transport.send_count == len(slept)
        slept.append(seconds)

    _patch_sleep(monkeypatch, fake_sleep)

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=2, settings=settings,
    )

    assert result["status"] == "done"
    assert len(slept) == transport.send_count == 2
    assert limits.usage_today(conn) == (sum(map(len, transport.sent_payloads)), 2)
    for seconds in slept:
        assert 3.0 <= seconds <= 8.0


@pytest.mark.asyncio
async def test_daily_quota_stops_job_and_leaves_range_resumable(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [
        FakeMessage(1, data=os.urandom(chunk_size)),
        FakeMessage(2, data=os.urandom(chunk_size)),
    ]
    transport = FakeTransport(messages)
    settings = limits.Settings(messages_per_day=1, window_enabled=False)
    _patch_sleep(monkeypatch, lambda *_: _noop())

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=2, range_size=2, settings=settings,
    )

    assert result["status"] == "quota"
    assert "מכסת" in result["reason"]
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 1
    statuses = {row["status"] for row in conn.execute(
        "SELECT status FROM job_ranges WHERE job_id = ?", (job_id,)
    )}
    assert statuses == {"claimed"}  # left resumable, not marked done


@pytest.mark.asyncio
async def test_outside_window_stops_job_without_real_sleep(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, data=os.urandom(chunk_size))]
    transport = FakeTransport(messages)
    settings = limits.Settings(window_enabled=True, window_start="01:00", window_end="01:01")

    def boom(*_args, **_kwargs):
        raise AssertionError("must not sleep for hours inside the run")

    _patch_sleep(monkeypatch, boom)
    monkeypatch.setattr(limits, "in_window", lambda *_a, **_k: False)
    monkeypatch.setattr(limits, "next_window_start", lambda *_a, **_k: "2024-01-01 01:00")

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=1, settings=settings,
    )

    assert result["status"] == "waiting"
    assert "2024-01-01 01:00" in result["reason"]
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 0


@pytest.mark.asyncio
async def test_flood_wait_under_max_is_slept_and_retried(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, data=os.urandom(chunk_size + 1))]
    transport = FakeTransport(
        messages, flood_at=2, flood_error=accounts_mod.FloodWait(2),
    )
    settings = limits.Settings(window_enabled=False, flood_wait_max_s=300)

    slept: list[float] = []

    async def fake_sleep(seconds):
        slept.append(seconds)

    _patch_sleep(monkeypatch, fake_sleep)

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=1, settings=settings,
    )

    assert result["status"] == "done"
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 1
    # Each send attempt is paced around the flood wait (2s + 5-10s jitter).
    assert len(slept) == 4
    assert transport.send_count == 3
    assert limits.usage_today(conn) == (sum(map(len, transport.sent_payloads)), 2)
    flood_sleep = slept[2]
    assert 7.0 <= flood_sleep <= 12.0


@pytest.mark.asyncio
async def test_flood_wait_over_max_blocks_job(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, data=os.urandom(chunk_size))]
    transport = FakeTransport(
        messages, flood_at=1, flood_error=accounts_mod.FloodWait(1000),
    )
    settings = limits.Settings(window_enabled=False, flood_wait_max_s=300)
    _patch_sleep(monkeypatch, lambda *_: _noop())

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=1, settings=settings,
    )

    assert result["status"] == "blocked"
    assert conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"] == 0


@pytest.mark.asyncio
async def test_peer_flood_blocks_job(conn, monkeypatch):
    chunk_size = store.pinned_chunk_size(conn)
    messages = [FakeMessage(1, data=os.urandom(chunk_size))]
    transport = FakeTransport(
        messages, flood_at=1, flood_error=accounts_mod.PeerFloodError("peer flood"),
    )
    settings = limits.Settings(window_enabled=False)
    _patch_sleep(monkeypatch, lambda *_: _noop())

    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=1, settings=settings,
    )

    assert result["status"] == "blocked"
    assert "peer flood" in result["reason"]


async def _noop():
    return None


@pytest.mark.asyncio
async def test_job_manager_start_refuses_outside_window_before_network_call(conn, monkeypatch):
    limits.Settings(window_enabled=True, window_start="01:00", window_end="08:00").save(conn)
    monkeypatch.setattr(limits, "in_window", lambda *_a, **_k: False)
    monkeypatch.setattr(limits, "next_window_start", lambda *_a, **_k: "2024-01-01 01:00")

    def never_call(*_args, **_kwargs):
        raise AssertionError("must not touch the transport outside the run window")

    manager = JobManager(conn, transport_factory=never_call, master_key=MASTER_KEY)
    with pytest.raises(Exception) as excinfo:
        manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=1)
    assert "חלון" in str(excinfo.value.detail)


@pytest.mark.asyncio
@pytest.mark.parametrize("messages_cap, bytes_cap, expected", [
    (1, 100_000, "quota"),
    (10, 4097, "quota"),
    (2, 100_000, "done"),
])
async def test_multichunk_admission_and_dedup(conn, messages_cap, bytes_cap, expected):
    chunk = os.urandom(store.pinned_chunk_size(conn))
    data = chunk + b"x"
    transport = FakeTransport([
        FakeMessage(1, data=data),
        FakeMessage(2, data=data),
        FakeMessage(3, data=chunk * 2),
    ])
    settings = limits.Settings(
        messages_per_day=messages_cap, bytes_per_day=bytes_cap,
        window_enabled=False, delay_min_s=0, delay_max_s=0,
    )
    job_id = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
        min_id=1, max_id=3, settings=settings,
    )

    assert result["status"] == expected
    if expected == "quota":
        assert "מכסת" in result["reason"]
        assert transport.send_count == 0
        assert limits.usage_today(conn) == (0, 0)
    else:
        assert transport.send_count == 2
        assert limits.usage_today(conn) == (sum(map(len, transport.sent_payloads)), 2)


@pytest.mark.asyncio
async def test_concurrent_jobs_share_file_admission_budget(conn):
    other_conn = store.connect(conn.execute("PRAGMA database_list").fetchone()["file"])
    size = store.pinned_chunk_size(conn)
    transport = FakeTransport([
        FakeMessage(1, data=os.urandom(size + 1)),
        FakeMessage(2, data=os.urandom(size + 1)),
    ])
    settings = limits.Settings(
        messages_per_day=3, window_enabled=False, delay_min_s=0, delay_max_s=0,
    )

    async def run(db, msg_id):
        job_id = archive.create_job(db, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
        return await archive.run_job(
            db, transport, job_id=job_id, source_chat=SOURCE_CHAT,
            target_channel=TARGET_CHANNEL, master_key=MASTER_KEY,
            min_id=msg_id, max_id=msg_id, settings=settings,
        )

    try:
        first, second = await asyncio.gather(run(conn, 1), run(other_conn, 2))
        assert sorted([first["status"], second["status"]]) == ["done", "quota"]
        assert transport.send_count == 2
        assert limits.usage_today(conn)[1] == limits.usage_today(other_conn)[1] == 2
    finally:
        other_conn.close()
