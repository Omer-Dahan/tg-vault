"""Claims expire by lease, not by presence: a live run keeps its ranges."""
import asyncio
import socket
import time

import pytest

from tgvault import archive
from test_interruptions import (  # noqa: F401  (db_path is a fixture)
    MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, ServerTransport, db_path, open_db, sources,
)


def statuses(conn, job_id):
    return {r["start_id"]: (r["status"], r["claimed_by"]) for r in conn.execute(
        "SELECT start_id, status, claimed_by FROM job_ranges WHERE job_id = ?", (job_id,))}


async def run(conn, transport, job_id, worker_id=None):
    return await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=4,
        range_size=2, worker_id=worker_id,
    )


def test_second_run_does_not_release_a_live_claim(db_path):
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    archive.claim_range(conn, job, "live")
    archive._requeue_stale_claims(conn, job, "second")
    assert statuses(conn, job)[1] == ("claimed", "live")
    archive._requeue_stale_claims(conn, job, "live")  # its own owner may release it
    assert statuses(conn, job)[1] == ("pending", None)


def test_claim_older_than_the_lease_is_released_and_picked_up(db_path):
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    archive.claim_range(conn, job, "dead")
    conn.execute("UPDATE job_ranges SET updated_at = ?",
                 (int(time.time()) - archive.CLAIM_LEASE_S - 5,))
    conn.commit()
    archive._requeue_stale_claims(conn, job, "second")
    assert statuses(conn, job)[1] == ("pending", None)
    assert archive.claim_range(conn, job, "second")["start_id"] == 1


@pytest.mark.asyncio
async def test_displaced_run_fails_typed_and_archives_nothing(db_path):
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    row = archive.claim_range(conn, job, "displaced")
    conn.execute("UPDATE job_ranges SET claimed_by = 'other' WHERE start_id = ?", (row["start_id"],))
    conn.commit()
    archive._ensure_schema(conn)
    transport = ServerTransport(sources(4))
    with pytest.raises(archive.ClaimLost):
        await archive._process_range(
            conn, transport, job, row, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL,
            master_key=MASTER_KEY, sender_id=None, settings=archive.limits_mod.Settings.load(conn),
            publisher=None)
    assert transport.accepted_chunks == 0
    assert conn.execute("SELECT COUNT(*) AS c FROM processed_messages").fetchone()["c"] == 0


@pytest.mark.asyncio
async def test_run_with_a_range_held_by_a_live_run_is_not_done(db_path):
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    archive.claim_range(conn, job, "live")
    result = await run(conn, ServerTransport(sources(4)), job, "second")
    assert result["status"] == "error"
    assert statuses(conn, job)[1] == ("claimed", "live")


@pytest.mark.asyncio
async def test_single_run_completes_every_range_exactly_once(db_path):
    conn = open_db(db_path)
    transport = ServerTransport(sources(4))
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    result = await run(conn, transport, job)
    assert result["status"] == "done"
    assert archive.range_counts(conn, job) == (2, 2)
    assert transport.accepted_chunks == 4
    rows = conn.execute("SELECT message_id FROM processed_messages WHERE job_id = ?", (job,)).fetchall()
    assert sorted(r["message_id"] for r in rows) == [1, 2, 3, 4]


class SlowTransport(ServerTransport):
    """One transfer that takes longer than the lease."""

    async def iter_messages(self, *args, **kwargs):
        await asyncio.sleep(2.5)
        async for message in super().iter_messages(*args, **kwargs):
            yield message


@pytest.mark.asyncio
async def test_transfer_longer_than_the_lease_keeps_the_claim(db_path, monkeypatch):
    monkeypatch.setattr(archive, "CLAIM_HEARTBEAT_S", 0.3)
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    held = []

    async def rival():
        while True:
            await asyncio.sleep(0.3)
            archive._requeue_stale_claims(conn, job, "rival", lease_s=1)
            held.append(statuses(conn, job).get(1))

    task = asyncio.create_task(rival())
    try:
        result = await run(conn, SlowTransport(sources(4)), job)
    finally:
        task.cancel()
    assert result["status"] == "done"
    assert len(held) >= 5
    assert all(h is not None and h[0] == "claimed" for h in held[:5])


def test_two_api_instances_have_different_owner_ids(db_path):
    from tgvault.api import JobManager
    a = JobManager(open_db(db_path), transport_factory=None, master_key=None)
    b = JobManager(open_db(db_path), transport_factory=None, master_key=None)
    assert a._owner != b._owner
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    archive.claim_range(conn, job, a._owner)
    archive._requeue_stale_claims(conn, job, b._owner)
    assert statuses(conn, job)[1] == ("claimed", a._owner)


@pytest.mark.asyncio
async def test_dead_process_claim_is_recovered_by_the_next_run(db_path):
    import subprocess
    import sys
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()  # its pid no longer exists
    dead = f"worker:{socket.gethostname()}:{proc.pid}:abc"
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    archive.claim_range(conn, job, dead)  # fresh claim, well inside the lease
    result = await run(conn, ServerTransport(sources(4)), job)
    assert result["status"] == "done"
