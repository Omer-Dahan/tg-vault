"""A dropped Telegram connection is not the end of a run: the job reconnects, backs
off, and carries on from its checkpoint, with no file fetched or stored twice."""
import asyncio
import logging
import os

import pytest

from tgvault import api, chunker, limits, store, telethon_io
from tgvault.api import JobManager

MASTER_KEY = b"\x66" * 32
SOURCE_CHAT = 9
TARGET_CHANNEL = 2
CHUNK = 4096
DEADLINE = 10.0
DROP = "Cannot send requests while disconnected"


class Doc:
    def __init__(self, id, data):
        self.id = id
        self.out = True
        self.sender_id = None
        self.document = True
        self.video = True
        self.data = data
        self.file = type("F", (), {"name": f"f{id}.bin", "size": len(data)})()


class FlakyTransport:
    """Fake Telegram that loses its connection like Telethon with auto_reconnect off:
    once dropped, every call raises until the client is disconnected and reconnected."""

    def __init__(self, messages):
        self.messages = {m.id: m for m in messages}
        self.broken = False
        self.disconnects = 0
        self.drop_download_of: int | None = None
        self.drop_send_on: int | None = None
        self.lose_reply = False  # the server keeps the chunk but the reply never arrives
        self.drop_listing_after: int | None = None
        self.download_attempts: list[int] = []
        self.completed_downloads: list[int] = []
        self.sends = 0
        self.uploads: dict[int, bytes] = {}
        self.captions: dict[int, str] = {}
        self._next = 7000

    def _check(self):
        if self.broken:
            raise ConnectionError(DROP)

    def _drop(self):
        self.broken = True
        raise ConnectionError(DROP)

    async def disconnect(self):
        self.disconnects += 1
        self.broken = False

    async def iter_messages(self, chat, min_id=None, max_id=None, search=None, **kwargs):
        self._check()
        if search is not None:
            for mid, caption in self.captions.items():
                if caption == search:
                    yield type("M", (), {"id": mid, "raw_text": caption, "document": True,
                                         "file": type("F", (), {"size": len(self.uploads[mid])})()})()
            return
        for m in self.messages.values():
            if min_id <= m.id <= max_id:
                if self.drop_listing_after is not None and m.id > self.drop_listing_after:
                    self.drop_listing_after = None
                    self._drop()
                yield m

    async def download_media(self, message_id):
        return self.messages[message_id].data

    async def download_media_to(self, message_id, path):
        self._check()
        self.download_attempts.append(message_id)
        if self.drop_download_of == message_id:
            self.drop_download_of = None
            path.write_bytes(self.messages[message_id].data[:10])  # a partial file
            self._drop()
        path.write_bytes(self.messages[message_id].data)
        self.completed_downloads.append(message_id)

    async def download_storage_media(self, message_id):
        return self.uploads[message_id]

    async def send_file(self, data, filename, caption, **kwargs):
        self._check()
        self.sends += 1
        if self.sends == self.drop_send_on:
            self.drop_send_on = None
            if self.lose_reply:
                self._next += 1
                self.uploads[self._next] = data
                self.captions[self._next] = caption
            self._drop()
        self._next += 1
        self.uploads[self._next] = data
        self.captions[self._next] = caption
        return self._next


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setattr(chunker, "CHUNK_SIZE", CHUNK)
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.01)
    conn = store.connect(tmp_path / "index.db")
    limits.Settings(window_enabled=False, delay_min_s=0, delay_max_s=0).save(conn)
    return conn


def documents(count=4):
    return [Doc(i, os.urandom(CHUNK + 10)) for i in range(1, count + 1)]  # two chunks each


def scalar(conn, sql):
    return conn.execute(sql).fetchone()[0]


async def run_to_the_end(conn, transport, count=4):
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=count)
    await asyncio.wait_for(manager._task, DEADLINE)
    return manager


def assert_archived_once(conn, transport, manager, count=4):
    job = manager.snapshot()["job"]
    assert job["status"] == "done" and job["error"] is None  # (a)
    assert conn.execute("SELECT status FROM jobs WHERE id = ?", (job["id"],)).fetchone()[0] == "done"
    # (b) every file, the one in flight included, is in the index exactly once
    assert scalar(conn, "SELECT COUNT(*) FROM files") == count
    assert scalar(conn, "SELECT COUNT(DISTINCT source_msg_id) FROM files") == count
    assert scalar(conn, "SELECT COUNT(*) FROM processed_messages") == count
    assert len(transport.uploads) == 2 * count  # two chunks each, none stored twice
    assert scalar(conn, "SELECT COUNT(*) FROM pending_uploads") == 0
    for row in conn.execute("SELECT chunk_hash, refcount FROM chunk_store"):
        assert row["refcount"] == 1
    # (c) nothing that was already archived is fetched again
    assert transport.completed_downloads == list(range(1, count + 1))
    # (d) the counters are the index's
    done = scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'done'")
    total = scalar(conn, "SELECT COUNT(*) FROM job_ranges")
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'claimed'") == 0
    assert (job["done_ranges"], job["total_ranges"]) == (done, total) == (total, total)


@pytest.mark.asyncio
async def test_a_drop_mid_download_reconnects_and_the_file_lands_once(conn, caplog):
    transport = FlakyTransport(documents())
    transport.drop_download_of = 3
    with caplog.at_level(logging.INFO, logger="tgvault.ops"):
        manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 3, 4]  # only the cut download was repeated
    assert transport.disconnects == 2  # the reconnect, then the end-of-job cleanup
    assert any("transport dropped" in r.getMessage() and DROP in r.getMessage() for r in caplog.records)
    assert not any(r.levelno >= logging.ERROR for r in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize("lose_reply", [False, True])
async def test_a_drop_mid_upload_reconnects_and_the_file_lands_once(conn, lose_reply):
    transport = FlakyTransport(documents())
    transport.drop_send_on = 6  # the second chunk of the third file
    transport.lose_reply = lose_reply
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 4]  # the file in flight was not fetched again
    assert transport.disconnects == 2


@pytest.mark.asyncio
async def test_a_drop_while_listing_resumes_after_the_last_archived_id(conn):
    transport = FlakyTransport(documents())
    transport.drop_listing_after = 2
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.download_attempts == [1, 2, 3, 4]


@pytest.mark.asyncio
async def test_repeated_drops_never_end_the_job(conn):
    transport = FlakyTransport(documents())
    transport.drop_download_of = 2
    transport.drop_send_on = 5
    transport.drop_listing_after = 3
    manager = await run_to_the_end(conn, transport)

    assert_archived_once(conn, transport, manager)
    assert transport.disconnects == 4


@pytest.mark.asyncio
async def test_a_real_failure_still_ends_the_job_as_an_error(conn):
    transport = FlakyTransport(documents())

    async def broken(message_id, path):
        raise ValueError("not a transport problem")

    transport.download_media_to = broken
    manager = await run_to_the_end(conn, transport)
    job = manager.snapshot()["job"]
    assert job["status"] == "error" and "not a transport problem" in job["error"]
    assert scalar(conn, "SELECT COUNT(*) FROM job_ranges WHERE status = 'claimed'") == 0


# --- classification: what is retried, what is not -------------------------------------

from tgvault import archive, login  # noqa: E402
from tgvault.archive import Reconnect, is_transient  # noqa: E402


def test_a_429_is_a_flood_never_a_connection_drop():
    from telethon.errors import InvalidBufferError
    exc = InvalidBufferError((-429).to_bytes(4, "little", signed=True))
    assert getattr(exc, "code", None) == 429
    assert not is_transient(exc)
    other = InvalidBufferError((-404).to_bytes(4, "little", signed=True))
    assert is_transient(other)


@pytest.mark.asyncio
async def test_a_429_reaches_the_flood_policy_not_the_backoff():
    from telethon.errors import InvalidBufferError
    from tgvault import telethon_io
    tg = telethon_io.TelegramClient.__new__(telethon_io.TelegramClient)
    calls = []

    class Policy:
        async def call(self, op):
            calls.append(1)
            try:
                return await op()
            except limits.FloodWait as exc:
                return exc

    tg.flood_policy = Policy()

    async def op():
        raise InvalidBufferError((-429).to_bytes(4, "little", signed=True))

    result = await tg._with_flood_policy(op)
    assert isinstance(result, limits.FloodWait) and calls == [1]


def test_the_delay_is_capped_instead_of_overflowing():
    policy = Reconnect()
    assert policy.delay(1025) == 300.0
    assert policy.delay(10**6) == 300.0
    assert policy.delay(1) == 2.0


@pytest.mark.parametrize("exc", [
    login.SessionExpired(), ValueError("no such peer"), PermissionError(13, "denied"),
    OSError(28, "No space left on device"),
])
def test_fatal_errors_are_not_transient(exc):
    assert not is_transient(exc)


def test_transport_faults_are_transient():
    for exc in (ConnectionError(DROP), TimeoutError(), EOFError(), OSError(101, "unreachable")):
        assert is_transient(exc)


@pytest.mark.asyncio
@pytest.mark.parametrize("exc", [
    login.SessionExpired(), ValueError("no such peer"), OSError(28, "No space left on device"),
])
async def test_fatal_errors_end_the_job_as_an_error(conn, exc):
    transport = FlakyTransport(documents())

    async def broken(message_id, path):
        raise exc

    transport.download_media_to = broken
    manager = await run_to_the_end(conn, transport)
    job = manager.snapshot()["job"]
    assert transport.download_attempts == []
    assert job["status"] in ("error", "session_expired")
    if not isinstance(exc, login.SessionExpired):
        assert job["status"] == "error"


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["cause", "plain"])
async def test_a_quota_cut_at_the_socket_ends_in_waiting_with_a_reset_time(conn, how):
    transport = FlakyTransport(documents())
    quota = limits.QuotaExceeded("quota spent", day=__import__("datetime").date.today())

    async def cut(message_id, path):
        # the guard spends the quota, then the socket is cut
        conn.execute("INSERT OR IGNORE INTO quota_wait VALUES (?, ?)",
                     (quota.day.isoformat(), "quota spent"))
        conn.commit()
        if how == "cause":
            raise ConnectionError("quota") from quota
        raise ConnectionError(DROP)

    transport.download_media_to = cut
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=4)
    for _ in range(300):
        await asyncio.sleep(0.01)
        job = manager.snapshot()["job"]
        if job["status"] == "waiting" and job.get("resume_at"):
            break
    job = manager.snapshot()["job"]
    assert job["status"] == "waiting" and job["resume_at"]
    assert "החיבור לטלגרם נותק" not in (job.get("wait_reason") or "")
    assert transport.disconnects <= 1  # no reconnect storm
    await manager.stop() if asyncio.iscoroutinefunction(manager.stop) else manager.stop()
    with __import__("contextlib").suppress(Exception):
        await asyncio.wait_for(manager._task, DEADLINE)


@pytest.mark.asyncio
async def test_a_drop_inside_the_verification_is_retried_and_the_run_continues(conn):
    transport = FlakyTransport(documents())
    real = transport.download_storage_media
    state = {"dropped": False}

    async def flaky(message_id):
        if not state["dropped"]:
            state["dropped"] = True
            transport.broken = True
            raise ConnectionError(DROP)
        return await real(message_id)

    transport.download_storage_media = flaky
    manager = await run_to_the_end(conn, transport)
    assert state["dropped"]
    assert_archived_once(conn, transport, manager)


# --- pause, stop and the watchdog while the run waits for a dropped connection ---------

async def _until(predicate, tries=500):
    for _ in range(tries):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


def _backing_off_manager(conn, monkeypatch, transport):
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.3)
    transport.drop_download_of = 2
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=4)
    return manager


@pytest.mark.asyncio
async def test_pause_during_backoff_holds_and_stays_paused_after_recovery(conn, monkeypatch):
    transport = FlakyTransport(documents())
    manager = _backing_off_manager(conn, monkeypatch, transport)
    await _until(lambda: manager.snapshot()["job"]["status"] == "waiting")
    snap = manager.pause()  # (a) answers success, not 409
    assert snap["job"]["status"] == "paused"
    await asyncio.sleep(0.8)  # well past the backoff: the retry must still be held
    assert manager.snapshot()["job"]["status"] == "paused"
    assert transport.download_attempts == [1, 2]
    manager.resume()
    await asyncio.wait_for(manager._task, DEADLINE)
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_a_drop_right_after_a_pause_does_not_overwrite_it(conn, monkeypatch):
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.05)
    transport = FlakyTransport(documents())
    manager = JobManager(conn, transport_factory=lambda chat=None: transport, master_key=MASTER_KEY)
    original = transport.download_media_to
    fired = []

    async def pause_then_drop(message_id, path):
        if message_id == 2 and not fired:
            fired.append(1)
            manager.pause()
            transport.broken = True
        return await original(message_id, path)

    transport.download_media_to = pause_then_drop
    manager.start(source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL, min_id=1, max_id=4)
    await _until(lambda: transport.disconnects >= 1)
    await asyncio.sleep(0.3)
    assert manager.snapshot()["job"]["status"] == "paused"
    attempts = list(transport.download_attempts)
    await asyncio.sleep(0.2)
    assert transport.download_attempts == attempts
    manager.resume()
    await asyncio.wait_for(manager._task, DEADLINE)
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_stop_during_backoff_ends_the_job_without_another_call(conn, monkeypatch):
    transport = FlakyTransport(documents())
    manager = _backing_off_manager(conn, monkeypatch, transport)
    await _until(lambda: manager.snapshot()["job"]["status"] == "waiting")
    calls = transport.download_attempts[:]
    manager.stop()
    await asyncio.wait_for(manager._task, DEADLINE)
    assert manager.snapshot()["job"]["status"] == "stopped"
    await asyncio.sleep(0.5)
    assert transport.download_attempts == calls


@pytest.mark.asyncio
async def test_the_watchdog_is_silent_while_backing_off(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.1)
    monkeypatch.setattr(api, "RECONNECT_BASE_SECONDS", 0.5)  # five times the timeout
    transport = FlakyTransport(documents())
    transport.drop_download_of = 2
    manager = await run_to_the_end(conn, transport)
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_telethon_retry_exhaustion_is_retried_and_the_file_lands_once(conn):
    transport = FlakyTransport(documents())
    real = transport.download_media_to
    failed = []

    async def exhausted(message_id, path):
        if message_id == 2 and not failed:
            failed.append(message_id)
            raise ValueError("Request was unsuccessful 6 time(s)")
        await real(message_id, path)

    transport.download_media_to = exhausted
    manager = await run_to_the_end(conn, transport)
    assert failed == [2]
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_an_unresolvable_peer_still_ends_the_job(conn):
    transport = FlakyTransport(documents())

    async def missing(message_id, path):
        raise ValueError("Could not find the input entity for PeerUser(user_id=9)")

    transport.download_media_to = missing
    manager = await run_to_the_end(conn, transport)
    assert manager.snapshot()["job"]["status"] == "error"


# --- planned waits never trip the watchdog -----------------------------------------------

@pytest.mark.asyncio
async def test_a_pause_in_a_backoff_longer_than_the_watchdog_stays_paused(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.15)
    transport = FlakyTransport(documents())
    manager = _backing_off_manager(conn, monkeypatch, transport)
    await _until(lambda: manager.snapshot()["job"]["status"] == "waiting")
    manager.pause()
    await asyncio.sleep(0.6)  # four times the watchdog timeout
    assert manager.snapshot()["job"]["status"] == "paused"
    assert not manager._task.done()
    manager.resume()
    await asyncio.wait_for(manager._task, DEADLINE)
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_waiting_for_the_session_lease_is_not_a_stall(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.1)
    transport = FlakyTransport(documents())
    lock = asyncio.Lock()
    await lock.acquire()  # another operation holds the session lease
    original = transport.iter_messages

    async def queued_behind_the_lease(*args, **kwargs):
        if lock.locked() and not kwargs.get("search"):
            asyncio.get_running_loop().call_later(0.4, lock.release)  # four times the timeout
        async with telethon_io.waiting_for_lease(lock):
            pass
        async for m in original(*args, **kwargs):
            yield m

    transport.iter_messages = queued_behind_the_lease
    manager = await run_to_the_end(conn, transport)
    assert_archived_once(conn, transport, manager)


@pytest.mark.asyncio
async def test_a_genuine_stall_still_ends_the_job(conn, monkeypatch):
    monkeypatch.setattr(api, "JOB_IDLE_TIMEOUT_SECONDS", 0.1)
    transport = FlakyTransport(documents())

    async def hang(message_id, path):
        await asyncio.sleep(30)

    transport.download_media_to = hang
    manager = await run_to_the_end(conn, transport)
    job = manager.snapshot()["job"]
    assert job["status"] == "interrupted" and job["error"]
