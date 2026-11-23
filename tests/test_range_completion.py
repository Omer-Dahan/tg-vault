"""A range is done only when its owner walked it to its end."""
import pytest

from tgvault import archive
from test_interruptions import (  # noqa: F401  (db_path is a fixture)
    MASTER_KEY, SOURCE_CHAT, TARGET_CHANNEL, ServerTransport, db_path, open_db, sources,
)


def statuses(conn, job_id):
    return {r["start_id"]: r["status"] for r in conn.execute(
        "SELECT start_id, status FROM job_ranges WHERE job_id = ?", (job_id,))}


def record(conn, job_id, message_id):
    archive._ensure_schema(conn)
    conn.execute("INSERT INTO processed_messages (job_id, message_id, processed_at) "
                 "VALUES (?, ?, 0)", (job_id, message_id))
    conn.commit()


async def run(conn, transport, job_id, worker_id=None):
    return await archive.run_job(
        conn, transport, job_id=job_id, source_chat=SOURCE_CHAT,
        target_channel=TARGET_CHANNEL, master_key=MASTER_KEY, min_id=1, max_id=4,
        range_size=2, worker_id=worker_id,
    )


def test_unwalked_range_stays_pending_despite_higher_id_from_another_run(db_path):
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, job, min_id=1, max_id=4, range_size=2)
    record(conn, job, 4)  # another run recorded a higher id for the same job
    archive.reconcile_ranges(conn, job)
    assert statuses(conn, job) == {1: "pending", 3: "pending"}
    assert archive.range_counts(conn, job) == (0, 2)
    # a non-owner can neither mark nor close a range
    row = archive.claim_range(conn, job, "A")
    assert not archive.mark_walked(conn, job, row["start_id"], "B")
    assert not archive.complete_range(conn, job, row["start_id"], "B")
    assert not archive.complete_range(conn, job, row["start_id"], "A")  # not walked yet
    assert statuses(conn, job)[1] == "claimed"


@pytest.mark.asyncio
async def test_walked_range_cut_before_close_is_closed_once_and_counts_agree(db_path, monkeypatch):
    transport = ServerTransport(sources(4))
    conn = open_db(db_path)
    job = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)

    def die(*_a, **_k):
        raise KeyboardInterrupt
    monkeypatch.setattr(archive, "complete_range", die)
    with pytest.raises(KeyboardInterrupt):
        await run(conn, transport, job)
    monkeypatch.undo()
    assert transport.accepted_chunks == 2
    conn.close()

    conn = open_db(db_path)
    transport.downloads.clear()
    await run(conn, transport, job)
    assert transport.downloads == [3, 4]
    assert statuses(conn, job) == {1: "done", 3: "done"}
    assert archive.range_counts(conn, job) == (2, 2)
    assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 4
    archive.reconcile_ranges(conn, job)  # closing again changes nothing
    assert archive.range_counts(conn, job) == (2, 2)


@pytest.mark.asyncio
async def test_second_job_over_same_chat_is_unaffected(db_path):
    transport = ServerTransport(sources(4))
    conn = open_db(db_path)
    first = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    second = archive.create_job(conn, source_chat=SOURCE_CHAT, target_channel=TARGET_CHANNEL)
    archive.ensure_ranges(conn, second, min_id=1, max_id=4, range_size=2)
    record(conn, first, 4)
    await run(conn, transport, first)
    assert statuses(conn, second) == {1: "pending", 3: "pending"}
    archive.reconcile_ranges(conn, second)
    assert archive.range_counts(conn, second) == (0, 2)
