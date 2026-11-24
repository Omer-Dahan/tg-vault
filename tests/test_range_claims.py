"""Claims expire by lease, not by presence: a live run keeps its ranges."""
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
