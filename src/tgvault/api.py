"""
api.py — local control API for tgvault: FastAPI app exposing vault/job/account
state over HTTP, plus `/api/events` for live push via Server-Sent Events.

This is a thin control surface over existing engine code (`archive.py`,
`limits.py`); no new archiving logic lives here. `JobManager` runs the same
claim/process/complete loop as `archive.run_job`, but checks a pause event
and a stop flag between ranges so the API can pause/resume/stop a job that
`archive.run_job` itself cannot (it only runs to completion or crash).

The server is read-only by default: `/api/job/start` and `/api/job/resume`
(the two endpoints that start new work) are rejected with 403 unless the app
was built with `approve=True`. Every endpoint requires the single local
bearer token passed to `create_app`. Intended bind is `0.0.0.0`, which covers
both `127.0.0.1` and the LAN interface — see `serve()`.
"""
from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import secrets
import sqlite3
import time
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, suppress
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable

from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import archive as archive_mod
from . import catalog as catalog_mod
from . import crypto as crypto_mod
from . import dialogs as dialogs_mod
from . import limits as limits_mod
from . import login as login_mod
from . import oplog as oplog_mod
from . import store as store_mod
from . import streaming as streaming_mod
from . import verify as verify_mod
from .api_requests import (
    InitBody, JobStartBody, LoginCodeBody, LoginPasswordBody, LoginStartBody,
    ScanBody, SettingsBody, UnlockBody,
)
from .manifest import ManifestPublisher
from .message_range import validate_scan_range
from .progress import STEP_LABELS, ProgressTracker
from .runs import SourceBusy, SourceRuns

logger = logging.getLogger(__name__)
JOB_IDLE_TIMEOUT_SECONDS = 60
# First pause after a dropped Telegram connection; it doubles up to five minutes.
RECONNECT_BASE_SECONDS = 2.0
JOB_CLEANUP_TIMEOUT_SECONDS = 5
JOB_KIND = "גיבוי"
TRIAL_KIND = "ריצת ניסיון"
TRIAL_DONE_NOTICE = "ריצת הניסיון הסתיימה: הקבצים הראשונים נשמרו ואומתו מערוץ האחסון. אפשר להפעיל גיבוי מלא."
TELEGRAM_TIMEOUT_MESSAGE = "טלגרם לא השלימה את הפעולה בזמן. יש לנסות שוב."
CHAT_NOT_FOUND_MESSAGE = "הצ׳אט לא נמצא בחשבון הזה; בחר אותו מהרשימה מימין"
PLAY_TICKET_TTL = 600.0  # seconds a play address stays valid; the viewer asks for a fresh one
NO_SESSION_MESSAGE = "אין חיבור פעיל לטלגרם. יש להתחבר לטלגרם דרך אשף ההתחברות."


def _scan_bounds(body: ScanBody) -> tuple[int, int]:
    min_id, max_id = body.min_id, body.max_id
    try:
        validate_scan_range(min_id, max_id)
    except ValueError as exc:
        raise HTTPException(400, f"{exc} (max_id)") from exc
    return min_id, max_id


_FIELD_LABELS = {
    "min_id": "ID מזערי",
    "max_id": "ID מרבי",
    "bytes_per_day": "מכסת הנתונים היומית",
    "download_bytes_per_day": "מכסת ההורדות היומית",
    "messages_per_day": "מכסת ההודעות היומית",
}

_FORMAT_ERRORS = {
    "name": "יש להזין שם חשבון ללא לוכסנים או תווי בקרה",
    "phone": "יש להזין מספר טלפון תקין",
    "code": "יש להזין קוד שמכיל ספרות בלבד",
    "window_start": "יש להזין שעה בפורמט HH:MM",
    "window_end": "יש להזין שעה בפורמט HH:MM",
}

_BODY_PARSE_ERROR = "לא ניתן לקרוא את גוף הבקשה (body) כ־JSON תקין."


def _validation_message(error: dict[str, Any]) -> str:
    location = error["loc"]
    kind = error["type"]
    if kind == "json_invalid":
        return _BODY_PARSE_ERROR
    if len(location) < 2:
        return "יש לשלוח גוף בקשה (body) שמכיל אובייקט JSON."

    field = str(location[1]).encode("utf-8", errors="backslashreplace").decode("utf-8")
    label = _FIELD_LABELS.get(field, "השדה")
    context = error.get("ctx", {})
    if kind == "missing":
        reason = "הוא שדה חובה"
    elif kind == "extra_forbidden":
        reason = "אינו שדה מוכר"
    elif kind == "null_value" or error.get("input") is None:
        reason = "חייב להכיל ערך"
    elif kind == "int_type":
        reason = "חייב להיות מספר שלם"
    elif kind == "zero_id":
        reason = "חייב להיות מזהה שאינו אפס"
    elif kind in {"float_type", "finite_number"}:
        reason = "חייב להיות מספר סופי"
    elif kind == "bool_type":
        reason = "חייב להיות ערך בוליאני (true או false)"
    elif kind in {"string_type", "string_unicode"}:
        reason = "חייב להכיל טקסט תקין"
    elif kind == "blank":
        reason = "חייב להכיל טקסט"
    elif kind == "string_too_short":
        reason = f"חייב להכיל לפחות {context['min_length']} תווים"
    elif kind == "session_name_length":
        reason = "ארוך מדי לשם חשבון"
    elif kind == "greater_than_equal":
        reason = f"חייב להיות גדול או שווה ל־{context['ge']}"
    elif kind == "less_than_equal":
        reason = f"חייב להיות קטן או שווה ל־{context['le']}"
    elif kind == "string_pattern_mismatch":
        guidance = _FORMAT_ERRORS.get(field, "יש לבדוק את פורמט הערך")
        return f"הערך בשדה ({field}) אינו תקין. {guidance}."
    else:
        reason = "מכיל ערך שאינו תקין"
    return f"{label} ({field}) {reason}."


def _is_entity_not_found(exc: Exception) -> bool:
    return isinstance(exc, ValueError) and "Could not find the input entity" in str(exc)


@dataclass
class JobRecord:
    id: str
    source_chat: int
    target_channel: int
    min_id: int
    max_id: int
    sender_id: int | None = None
    status: str = "running"  # running | interrupted | paused | stopping | stopped | done | partial | error | waiting | blocked | session_expired
    done_ranges: int = 0
    total_ranges: int = 0
    error: str | None = None
    flood_wait_seconds: float = 0.0
    trial: bool = False
    notice: str | None = None
    resume_at: str | None = None
    wait_reason: str | None = None


class JobManager:
    """Runs one archive job at a time as a background task.

    Pause takes effect between ranges. Stop is persisted before any in-flight
    transfer or limit wait is cancelled.
    """

    def __init__(self, conn: sqlite3.Connection, *, transport_factory: Callable[..., Any] | None,
                 master_key: bytes | None, wall_clock: Callable[[], datetime] | None = None) -> None:
        self._conn = conn
        self._owner = archive_mod.new_owner_id("api")
        self._transport_factory = transport_factory
        self._master_key = master_key
        self._wall_clock = wall_clock or limits_mod.archive_clock.get()
        self._settings_changed = asyncio.Event()
        archive_mod._ensure_schema(conn)
        self._job = self._recover_job()
        self._task: asyncio.Task | None = None
        self._transport: Any = None
        self._pause_event = asyncio.Event()
        self._pause_event.set()
        self._stop_requested = False
        self._reconnecting = False
        self._range_task: asyncio.Task | None = None
        self._subscribers: list[asyncio.Queue] = []
        self._beat: Callable[[float | None], None] | None = None
        self.runs = SourceRuns()
        self.progress = ProgressTracker(self._publish)

    def _recover_job(self) -> JobRecord | None:
        row = self._conn.execute(
            """SELECT j.id, j.source_chat, j.target_channel, j.status, a.min_id, a.max_id, a.sender_id, a.trial
               FROM jobs j JOIN api_jobs a ON a.job_id = j.id
               ORDER BY j.rowid DESC LIMIT 1"""
        ).fetchone()
        if row is None or row["status"] in ("done", "stopped", "error", "partial"):
            return None
        archive_mod.release_earlier_owners(self._conn, row["id"], "api", self._owner)
        archive_mod._requeue_stale_claims(self._conn, row["id"], self._owner)
        if row["status"] == "stopping":
            self._mark_stopped(row["id"])
            return None
        job = JobRecord(**dict(row))
        job.trial = bool(job.trial)
        if job.status not in ("blocked", "session_expired"):
            job.status = "interrupted"
        counts = self._conn.execute(
            "SELECT COUNT(*) AS total, COUNT(CASE WHEN status = 'done' THEN 1 END) AS done "
            "FROM job_ranges WHERE job_id = ?", (job.id,),
        ).fetchone()
        job.total_ranges, job.done_ranges = counts["total"], counts["done"]
        archive_mod._set_job_status(self._conn, job.id, job.status)
        return job

    def set_master_key(self, key: bytes) -> None:
        self._master_key = key

    def recover_unlocked(self) -> None:
        if (self._master_key is not None and self._transport_factory is not None
                and self._job is not None and self._job.status == "interrupted"):
            self._resume_job(self._job)

    def settings_changed(self) -> None:
        self._settings_changed.set()

    def snapshot(self) -> dict[str, Any]:
        snap = self._job_snapshot()
        activity = self.progress.snapshot()
        if activity is not None:
            snap["activity"] = activity
        return snap

    def _job_snapshot(self) -> dict[str, Any]:
        if self._job is None:
            return {"job": None}
        j = self._job
        return {
            "job": {
                "id": j.id, "source_chat": j.source_chat, "target_channel": j.target_channel,
                "min_id": j.min_id, "max_id": j.max_id, "sender_id": j.sender_id,
                "status": j.status, "done_ranges": j.done_ranges, "total_ranges": j.total_ranges,
                "error": j.error, "trial": j.trial, "notice": j.notice,
                "resume_at": j.resume_at, "wait_reason": j.wait_reason,
                "flood_wait_seconds": j.flood_wait_seconds + getattr(self._transport, "flood_wait_seconds", 0),
                "quota_overshoot": limits_mod.overshoot_today(self._conn),
                "quarantined": archive_mod.quarantined_files(self._conn, j.id),
            }
        }

    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(self.snapshot())
        self._subscribers.append(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        if queue in self._subscribers:
            self._subscribers.remove(queue)

    def _publish(self) -> None:
        # Any visible progress (a step, a chunk) proves the run is alive.
        if self._beat is not None and not self._reconnecting:
            self._beat(0)  # a planned backoff is never re-armed by a pause or a status change
        snap = self.snapshot()
        for queue in self._subscribers:
            queue.put_nowait(snap)

    def start(self, *, source_chat: int, target_channel: int, min_id: int, max_id: int,
               sender_id: int | None = None, trial: bool = False) -> dict[str, Any]:
        if ((self._task is not None and not self._task.done())
                or (self._job is not None and self._job.status in ("blocked", "session_expired", "interrupted"))):
            raise HTTPException(409, "כבר יש משימת גיבוי פעילה")
        if self._transport_factory is None:
            raise HTTPException(409, NO_SESSION_MESSAGE)
        if self._master_key is None:
            raise HTTPException(409, "הכספת נעולה; יש להזין סיסמה")
        settings = limits_mod.Settings.load(self._conn)
        transport = (self._transport_factory(chat=source_chat)
                     if limits_mod.in_window(settings, now=self._wall_clock())
                     and not self._quota_spent(settings) else None)
        self.runs.claim(source_chat, TRIAL_KIND if trial else JOB_KIND)
        try:
            job_id = archive_mod.create_job(
                self._conn, source_chat=source_chat, target_channel=target_channel,
                api_range=(min_id, max_id), sender_id=sender_id, trial=trial,
            )
            total = self._conn.execute(
                "SELECT COUNT(*) AS c FROM job_ranges WHERE job_id = ?", (job_id,)
            ).fetchone()["c"]
        except BaseException:
            self.runs.release(source_chat)
            raise
        self._job = JobRecord(
            id=job_id, source_chat=source_chat, target_channel=target_channel,
            min_id=min_id, max_id=max_id, sender_id=sender_id, total_ranges=total, trial=trial,
        )
        self._launch(transport)
        self._publish()
        return self.snapshot()

    def _launch(self, transport: Any = None) -> None:
        self._stop_requested = False
        self._reconnecting = False
        self._pause_event.set()
        self._transport = transport
        self._task = asyncio.create_task(self._run(transport))

    async def _watch(self, work: Any) -> Any:
        """Await `work`, failing with TimeoutError when Telegram makes no progress for too long."""
        loop = asyncio.get_running_loop()
        deadline = asyncio.timeout(None)
        active = False

        def beat(wait: float | None = 0) -> None:
            if active and not deadline.expired():
                deadline.reschedule(None if wait is None else loop.time() + JOB_IDLE_TIMEOUT_SECONDS + wait)

        token = limits_mod.telegram_progress.set(beat)
        self._beat = beat
        try:
            async with deadline:
                active = True
                beat()
                return await work
        finally:
            active = False
            self._beat = None
            limits_mod.telegram_progress.reset(token)

    def _stall_message(self) -> str:
        label = STEP_LABELS.get(self.progress.step_name)
        if label is None:
            return TELEGRAM_TIMEOUT_MESSAGE
        message = (f"המשימה נעצרה בשלב {label} כי טלגרם לא הגיבה "
                   f"{JOB_IDLE_TIMEOUT_SECONDS:g} שניות.")
        file = self.progress.file
        if file:
            message += f' ההודעה שנתקעה: {file["message_id"]}.'
        return message + " אפשר להמשיך את המשימה והיא תתחיל מהנקודה שנשמרה."

    async def _run_range(self, work: Callable[[], Awaitable[Any]]) -> bool:
        """Run one range as its own task so `stop()` can cancel a transfer mid-flight.

        Returns False when the range was cancelled by a stop. Cancelling the
        whole run still propagates, and the range task is cancelled with it.
        """
        async def run():
            await self._watch(work())

        task = asyncio.create_task(run())
        self._range_task = task
        try:
            await asyncio.wait({task})
        except BaseException:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
        finally:
            self._range_task = None
        if task.cancelled():
            return False
        task.result()
        return True

    def _quota_spent(self, settings: limits_mod.Settings) -> bool:
        try:
            limits_mod.require_telegram(self._conn, settings, now=self._wall_clock())
        except limits_mod.QuotaExceeded:
            return True
        return False

    async def _sleep_for_limit(self, seconds: float) -> None:
        with suppress(TimeoutError):
            await asyncio.wait_for(self._settings_changed.wait(), timeout=seconds)

    async def _wait_for_limit(self, exc: limits_mod.OutsideWindow | limits_mod.QuotaExceeded,
                              settings: limits_mod.Settings) -> None:
        job = self._require_job()
        if self._beat is not None and not self._pause_event.is_set():
            self._beat(None)
        await self._pause_event.wait()
        # One source of truth: the gate reads the stored settings, so the wait does too.
        vars(settings).update(vars(limits_mod.Settings.load(self._conn)))
        flood = isinstance(exc, limits_mod.FloodScheduled)
        key = f"flood.deadline.{job.id}"
        deadline: datetime | None = None
        if flood:
            # The deadline is persisted: a restart keeps it, and no wake may undercut it.
            deadline = getattr(exc, "deadline", None) or self._wall_clock() + timedelta(seconds=exc.seconds)
            store_mod.meta_set(self._conn, key, deadline.isoformat())
        waited = False
        try:
            while True:
                self._settings_changed.clear()
                vars(settings).update(vars(limits_mod.Settings.load(self._conn)))
                now = self._wall_clock()
                if flood:
                    # The wait Telegram asked for, pushed to the next opening if it lands outside the window.
                    until = limits_mod.resume_time(settings, max(now, deadline))
                else:
                    quota_day = (exc.day or now.date()) if isinstance(exc, limits_mod.QuotaExceeded) else None
                    until = limits_mod.resume_time(settings, now, quota_day=quota_day)
                if until <= now or self._stop_requested:
                    break
                if not waited or job.status != "waiting":
                    waited = True
                    archive_mod._set_job_status(self._conn, job.id, "waiting")
                    job.status = "waiting"
                job.resume_at = until.astimezone().isoformat(timespec="seconds")
                job.wait_reason = (str(exc) if isinstance(exc, (limits_mod.QuotaExceeded, limits_mod.FloodScheduled))
                                   else "מחוץ לחלון הפעולה המותר.")
                self._publish()
                if self._beat is not None:
                    self._beat(None)
                # Recheck wall time so clock adjustments don't strand a waiting run.
                await self._sleep_for_limit(min((until - now).total_seconds(), 60))
            if flood and not self._stop_requested:
                with self._conn:
                    self._conn.execute("DELETE FROM meta WHERE key = ?", (key,))
            if not self._stop_requested:
                archive_mod._set_job_status(self._conn, job.id, "running")
                job.status = "running"
        finally:
            job.resume_at = job.wait_reason = None
            if not self._stop_requested and job.status == "running":
                self._publish()

    def _reconnect_policy(self, job: JobRecord) -> archive_mod.Reconnect:
        """Retry transport failures in place; the run shows `waiting` while it backs off."""
        def dropped() -> None:
            self._reconnecting = True
            if self._beat is not None:
                self._beat(None)  # no watchdog time for the disconnect or the wait

        def retrying(exc: BaseException, failures: int, delay: float) -> None:
            if self._stop_requested:
                return
            if job.status != "paused":  # a pause requested meanwhile is never overwritten
                archive_mod._set_job_status(self._conn, job.id, "waiting")
                job.status = "waiting"
            job.resume_at = (datetime.now().astimezone() + timedelta(seconds=delay)).isoformat(timespec="seconds")
            if isinstance(exc, login_mod.SessionBusy):
                job.wait_reason = f"תהליך אחר משתמש בהתחברות לטלגרם. ממתין לשחרור, ניסיון {failures}."
            else:
                job.wait_reason = (f"החיבור לטלגרם נותק ({type(exc).__name__}). "
                                   f"מתחבר מחדש, ניסיון {failures}.")
            self._publish()

        def recovered() -> None:
            self._reconnecting = False
            job.resume_at = job.wait_reason = None
            if not self._stop_requested and job.status == "waiting":
                archive_mod._set_job_status(self._conn, job.id, "running")
                job.status = "running"
            self._publish()

        async def backoff(seconds: float) -> None:
            if self._beat is not None:
                self._beat(None)  # the stall watchdog must not count a planned pause
            await asyncio.sleep(seconds)
            await self._pause_event.wait()  # a pause holds the retry until resume or stop
            if self._beat is not None:
                self._beat()

        return archive_mod.Reconnect(base=RECONNECT_BASE_SECONDS, sleep=backoff,
                                     on_drop=dropped, on_retry=retrying, on_recovered=recovered,
                                     quota_check=lambda: limits_mod.require_traffic(self._conn))

    def _sync_counters(self, job: JobRecord) -> None:
        """Make the screen's range counters the index's, not a running tally."""
        archive_mod.reconcile_ranges(self._conn, job.id)
        job.done_ranges, job.total_ranges = archive_mod.range_counts(self._conn, job.id)

    async def _run(self, transport: Any) -> None:
        job = self._job
        assert job is not None
        status, reason = "done", None
        started = asyncio.get_running_loop().time()
        oplog_mod.ops_logger.info("job start job_id=%s source_chat=%s target_channel=%s ranges=%s",
                                  job.id, job.source_chat, job.target_channel, job.total_ranges)
        plan = archive_mod.RunPlan(file_limit=archive_mod.TRIAL_FILE_LIMIT if job.trial else None)
        if job.trial:
            self.progress.start("trial", total_files=archive_mod.TRIAL_FILE_LIMIT)
        else:
            self.progress.start("job", total_ranges=job.total_ranges, done_ranges=job.done_ranges)
        job.notice = None
        clock_token = limits_mod.archive_clock.set(self._wall_clock)
        try:
            archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
            self._sync_counters(job)
            last_done = archive_mod.last_completed_id(self._conn, job.id)
            if last_done is not None:
                self.progress.resumed(last_done + 1)
            settings = limits_mod.Settings.load(self._conn)
            reconnect = self._reconnect_policy(job)

            async def wait_for_limit(exc):
                if transport is not None:
                    try:
                        async with asyncio.timeout(JOB_CLEANUP_TIMEOUT_SECONDS):
                            await store_mod.disconnect_transport(transport)
                    except Exception:  # noqa: BLE001 - a failed cleanup must not turn a quota stop into an error
                        logger.warning("Closing the connection for the quota wait failed", exc_info=True)
                await self._wait_for_limit(exc, settings)

            async def wait_for_quota():
                while True:
                    try:
                        limits_mod.require_traffic(self._conn, settings)
                        return
                    except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                        await wait_for_limit(exc)

            if job.trial:
                plan.files_done = self._conn.execute(
                    "SELECT COUNT(*) FROM processed_messages WHERE job_id = ?", (job.id,),
                ).fetchone()[0]
            stored = store_mod.meta_get(self._conn, f"flood.deadline.{job.id}")
            if stored is not None and not self._stop_requested:
                restored = limits_mod.FloodScheduled(0, "טלגרם ביקשה להמתין. הריצה ממשיכה במועד שנקבע.")
                restored.deadline = datetime.fromisoformat(stored)
                if not await self._run_range(lambda: wait_for_limit(restored)):
                    self._finish_stopped(job)
                    return
            if self._stop_requested or (
                not limits_mod.in_window(settings) and not await self._run_range(
                    lambda: archive_mod.wait_for_window(self._conn, settings, wait_for_limit)
                )
            ):
                self._finish_stopped(job)
                return
            await self._pause_event.wait()
            if self._stop_requested:
                self._finish_stopped(job)
                return
            if not await self._run_range(wait_for_quota):
                self._finish_stopped(job)
                return
            if transport is None:
                try:
                    transport = self._transport_factory(chat=job.source_chat)
                except HTTPException as exc:
                    if exc.detail != NO_SESSION_MESSAGE:
                        raise
                    raise login_mod.SessionExpired() from exc
            self._transport = transport

            async def backfill():
                # Once per job, metadata only, no quota charge. It stops quietly while the
                # quota is spent (no `wait`), so it never holds the job.
                with suppress(limits_mod.QuotaExceeded, limits_mod.OutsideWindow):
                    await reconnect.call(transport, lambda: archive_mod.backfill_identities(
                        self._conn, transport, settings=settings))

            if not await self._run_range(backfill):
                self._finish_stopped(job)
                return
            publisher = ManifestPublisher(self._conn, transport, job.target_channel, settings,
                                          self._master_key)

            async def publish_final():
                while True:
                    try:
                        await publisher.publish(final=True)
                        return
                    except (limits_mod.OutsideWindow, limits_mod.QuotaExceeded) as exc:
                        await wait_for_limit(exc)

            while not self._stop_requested:
                await self._pause_event.wait()
                if self._stop_requested:
                    break
                range_row = archive_mod.claim_range(self._conn, job.id, self._owner)
                if range_row is None:
                    break
                async def process_range():
                    while True:
                        try:
                            # A dropped connection resumes the range from the last archived id.
                            await reconnect.call(transport, lambda: archive_mod._process_range(
                                self._conn, transport, job.id, range_row,
                                source_chat=job.source_chat, target_channel=job.target_channel,
                                master_key=self._master_key, sender_id=job.sender_id,
                                settings=settings, publisher=publisher,
                                progress=self.progress, plan=plan, wait=wait_for_limit,
                                reconnect=reconnect,
                            ))
                            return
                        except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                            await wait_for_limit(exc)

                try:
                    finished = await self._run_range(process_range)
                except archive_mod.TrialLimitReached:
                    archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
                    job.notice = TRIAL_DONE_NOTICE
                    break
                if not finished:
                    break  # stopped mid-range: the range is requeued below, nothing is counted
                if not archive_mod.complete_range(self._conn, job.id, range_row["start_id"], self._owner):
                    raise archive_mod.ClaimLost(f"range {range_row['start_id']} could not be closed")
                self._sync_counters(job)
                self.progress.range_done()
            if not self._stop_requested:
                await self._run_range(lambda: reconnect.call(transport, publish_final))
        except verify_mod.FileVerifyError as exc:
            logger.error("Job %s: %s", job.id, exc)
            status, reason = "error", f'אימות הקובץ "{exc.filename}" מערוץ האחסון נכשל. הגיבוי נעצר.'
        except archive_mod.DownloadAbandoned as exc:  # only from outside the file loop
            archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
            logger.error("Job %s: %s", job.id, exc)
            status, reason = "error", archive_mod.abandoned_reason(exc)
        except login_mod.SessionExpired as exc:
            archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
            status, reason = "session_expired", str(exc)
        except limits_mod.Blocked as exc:
            status, reason = "blocked", str(exc)
        except TimeoutError:
            archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
            if self._reconnecting or job.status == "waiting":
                # The watchdog fired while the run was only waiting (lease, reconnect, limit):
                # that is not a Telegram stall, and the checkpoint is kept for a resume.
                status, reason = "interrupted", None
            else:
                # A stall is recoverable: the checkpoint and the staged download stay, and
                # the owner (or the next unlock) resumes from there instead of re-walking.
                status, reason = "interrupted", self._stall_message()
        except Exception as exc:  # noqa: BLE001 - surfaced to clients via job.error
            logger.exception("Job %s failed", job.id)
            archive_mod._requeue_stale_claims(self._conn, job.id, self._owner)
            status, reason = "error", str(exc)
        finally:
            with suppress(Exception):
                self._sync_counters(job)
            try:
                async with asyncio.timeout(JOB_CLEANUP_TIMEOUT_SECONDS):
                    if transport is not None:
                        await store_mod.disconnect_transport(transport)
            except Exception as exc:
                logger.exception("Job transport cleanup failed")
                if reason is None:
                    status, reason = "error", str(exc) or TELEGRAM_TIMEOUT_MESSAGE
            limits_mod.archive_clock.reset(clock_token)
            job.flood_wait_seconds += getattr(transport, "flood_wait_seconds", 0)
            self._transport = None
            self.runs.release(job.source_chat)
            self.progress.finish()
        if self._stop_requested:
            self._finish_stopped(job)
            return
        if status == "done":
            missing = archive_mod.quarantined_files(self._conn, job.id)
            if missing:  # never a clean `done` over a file that could not be downloaded
                status, reason = "partial", archive_mod.quarantine_reason(missing)
        if status in ("done", "partial"):  # an error or interruption keeps the staged download for a resume
            with self._conn:
                archive_mod.discard_waiting_download(self._conn, job.id)
        archive_mod._set_job_status(self._conn, job.id, status)
        job.status, job.error = status, reason
        level = logging.ERROR if status == "error" else logging.INFO
        oplog_mod.ops_logger.log(level, "job end job_id=%s status=%s after %.1fs%s", job.id, status,
                                 asyncio.get_running_loop().time() - started,
                                 f" reason={reason}" if reason else "")
        self._publish()

    def _mark_stopped(self, job_id: str) -> None:
        archive_mod._requeue_stale_claims(self._conn, job_id, self._owner)
        with self._conn:
            archive_mod.discard_waiting_download(self._conn, job_id)
            self._conn.execute("UPDATE jobs SET status = 'stopped' WHERE id = ?", (job_id,))

    def _finish_stopped(self, job: JobRecord) -> None:
        self._mark_stopped(job.id)
        job.status, job.error = "stopped", None
        job.resume_at = job.wait_reason = None
        self._publish()

    def _require_job(self) -> JobRecord:
        if self._job is None:
            raise HTTPException(404, "טרם הופעלה משימת גיבוי")
        return self._job

    def pause(self) -> dict[str, Any]:
        job = self._require_job()
        if job.status != "running" and not (job.status == "waiting" and self._reconnecting):
            raise HTTPException(409, f"אי אפשר להשהות את משימת הגיבוי במצב הנוכחי ({job.status})")
        archive_mod._set_job_status(self._conn, job.id, "paused")
        job.status = "paused"
        self._pause_event.clear()
        self._publish()
        return self.snapshot()

    def resume(self) -> dict[str, Any]:
        job = self._require_job()
        if job.status == "paused":
            archive_mod._set_job_status(self._conn, job.id, "running")
            job.status = "running"
            self._pause_event.set()
            self._publish()
            return self.snapshot()
        if job.status in ("blocked", "session_expired", "interrupted", "error"):
            if self._task is not None and not self._task.done():
                raise HTTPException(409, "פעולת הטלגרם הקודמת עדיין מסתיימת.")
            if self._transport_factory is None:
                raise HTTPException(409, NO_SESSION_MESSAGE)
            if self._master_key is None:
                raise HTTPException(409, "הכספת נעולה; יש להזין סיסמה")
            settings = limits_mod.Settings.load(self._conn)
            transport = None if self._quota_spent(settings) else self._transport_factory(chat=job.source_chat)
            self._resume_job(job, transport)
            return self.snapshot()
        raise HTTPException(409, f"אי אפשר להמשיך את משימת הגיבוי במצב הנוכחי ({job.status})")

    def _resume_job(self, job: JobRecord, transport: Any = None) -> None:
        self.runs.claim(job.source_chat, TRIAL_KIND if job.trial else JOB_KIND)
        archive_mod._set_job_status(self._conn, job.id, "running")
        job.status, job.error = "running", None
        self._launch(transport)
        self._publish()

    def stop(self) -> dict[str, Any]:
        job = self._require_job()
        if job.status in ("blocked", "session_expired", "interrupted", "error"):
            self._finish_stopped(job)
            return self.snapshot()
        if job.status not in ("running", "paused", "waiting"):
            raise HTTPException(409, f"אי אפשר לעצור את משימת הגיבוי במצב הנוכחי ({job.status})")
        archive_mod._set_job_status(self._conn, job.id, "stopping")
        self._stop_requested = True
        job.status = "stopping"
        self._pause_event.set()
        if self._range_task is not None:
            self._range_task.cancel()
        self._publish()
        return self.snapshot()


def create_app(
    *,
    conn: sqlite3.Connection,
    token: str,
    dialogs_provider: Callable[[], list[dict[str, Any]]] | None = None,
    dialogs_refresh: Callable[[], Any] | None = None,
    transport_factory: Callable[..., Any] | None = None,
    master_key: bytes | None = None,
    approve: bool = False,
    static_dir: str | Path | None = None,
    login_client_factory: Callable[[str], Any] | None = None,
    sessions_dir: str | Path | None = None,
    session_provider: Callable[[], Path] | None = None,
    telegram_lifespan: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    log_path: str | Path | None = None,
    thumbnail_dir: str | Path | None = None,
    play_ttl: float = PLAY_TICKET_TTL,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], datetime] | None = None,
) -> FastAPI:
    """Build the control API app.

    `approve` gates the two endpoints that can start new network work
    (`/api/job/start`, `/api/job/resume`); everything else is read-only and
    only needs the bearer `token`.

    `static_dir`, when given and existing, is mounted at `/` after every
    `/api/*` route so the exported web UI and the control API share one
    port; routes are registered first so the catch-all static mount never
    shadows them.
    """
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Runs that were not started through the API have neither a scan plan nor archive ranges.
        with conn:
            conn.execute(
                "UPDATE jobs SET status = 'interrupted' WHERE status = 'running' "
                "AND NOT EXISTS (SELECT 1 FROM api_jobs WHERE job_id = jobs.id) "
                "AND NOT EXISTS (SELECT 1 FROM job_ranges WHERE job_id = jobs.id)"
            )
        async with AsyncExitStack() as resources:
            if telegram_lifespan is not None:
                await resources.enter_async_context(telegram_lifespan())
            try:
                if approve:
                    manager.recover_unlocked()
                yield
            finally:
                if manager._task is not None and not manager._task.done():
                    manager._task.cancel()
                    await asyncio.gather(manager._task, return_exceptions=True)
                if app.state.login_manager is not None:
                    await app.state.login_manager.close()

    app = FastAPI(title="tgvault control API", lifespan=lifespan)
    # Set when the server is told to stop; open SSE streams end on it so uvicorn can drain.
    app.state.stopping = asyncio.Event()

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request: Request, exc: RequestValidationError) -> JSONResponse:
        detail = " ".join(_validation_message(error) for error in exc.errors())
        return JSONResponse(status_code=400, content={"detail": detail})

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        detail = exc.detail
        if exc.status_code == 400 and detail == "There was an error parsing the body":
            detail = _BODY_PARSE_ERROR
        elif request.url.path.startswith("/api/"):
            if exc.status_code == 404 and detail == "Not Found":
                detail = "נתיב הבקשה לא נמצא."
            elif exc.status_code == 405 and detail == "Method Not Allowed":
                detail = "שיטת הבקשה אינה נתמכת בנתיב הזה."
        return JSONResponse(status_code=exc.status_code, content={"detail": detail}, headers=exc.headers)

    @app.exception_handler(Exception)
    async def unexpected_failure(request: Request, exc: Exception) -> JSONResponse:
        logger.error("Unhandled error serving %s %s", request.method, request.url.path, exc_info=exc)
        return JSONResponse(status_code=500, content={"detail": "אירעה שגיאה פנימית בשרת. יש לנסות שוב."})

    @app.exception_handler(TimeoutError)
    async def telegram_timeout(request: Request, exc: TimeoutError) -> JSONResponse:
        logger.error("TimeoutError serving %s %s", request.method, request.url.path, exc_info=exc)
        return JSONResponse(status_code=504, content={"detail": TELEGRAM_TIMEOUT_MESSAGE})

    @app.exception_handler(SourceBusy)
    async def source_busy(request: Request, exc: SourceBusy) -> JSONResponse:
        oplog_mod.ops_logger.warning("refused %s %s: %s already running on source_chat=%s",
                                     request.method, request.url.path, exc.kind, exc.source_chat)
        return JSONResponse(status_code=409, content={"code": "source_busy", "detail": str(exc)})

    @app.exception_handler(login_mod.SessionExpired)
    async def session_expired(_request, exc: login_mod.SessionExpired) -> JSONResponse:
        return JSONResponse(status_code=409, content={"code": "session_expired", "detail": str(exc)})

    @app.exception_handler(login_mod.SessionBusy)
    async def session_busy(_request, exc: login_mod.SessionBusy) -> JSONResponse:
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    def require_telegram() -> None:
        limits_mod.require_traffic(conn, now=wall_clock() if wall_clock else None)

    @app.exception_handler(limits_mod.OutsideWindow)
    async def outside_window(_request: Request, exc: limits_mod.OutsideWindow) -> Response:
        return JSONResponse(status_code=429, content={"detail": str(exc)})

    @app.exception_handler(limits_mod.QuotaExceeded)
    async def quota_exceeded(_request: Request, exc: limits_mod.QuotaExceeded) -> Response:
        return JSONResponse(status_code=429, content={"detail": str(exc)})

    @app.exception_handler(limits_mod.Blocked)
    async def telegram_blocked(_request, exc: limits_mod.Blocked) -> JSONResponse:
        return JSONResponse(status_code=409, content={"code": "blocked", "detail": str(exc)})

    manager = JobManager(conn, transport_factory=transport_factory, master_key=master_key, wall_clock=wall_clock)
    app.state.manager = manager
    app.state.master_key = master_key
    app.state.dialogs_provider = dialogs_provider
    app.state.dialogs_refresh = dialogs_refresh
    app.state.approve = approve
    app.state.login_manager = (
        login_mod.LoginManager(
            login_client_factory,
            sessions_dir=Path(sessions_dir) if sessions_dir is not None else None,
        )
        if login_client_factory is not None
        else None
    )

    def check_token(
        authorization: str | None = Header(default=None),
        token_qs: str | None = Query(default=None, alias="token"),
    ) -> None:
        # EventSource cannot set headers, so /api/events is reachable via ?token=
        # in addition to the Authorization header every other endpoint uses.
        if authorization == f"Bearer {token}" or token_qs == token:
            return
        raise HTTPException(401, "אסימון הגישה (token) חסר או אינו תקין")

    def require_approve() -> None:
        if not app.state.approve:
            raise HTTPException(403, "השרת במצב קריאה בלבד. יש להפעיל אותו מחדש עם הרשאת כתיבה (approve)")

    def require_unlocked() -> None:
        # Mirrors the check in JobManager.start; /api/unlock is the only way
        # to clear this once the process has restarted with no passphrase.
        if app.state.master_key is None:
            raise HTTPException(409, "הכספת נעולה; יש להזין סיסמה")

    @app.get("/api/state")
    async def get_state(_: None = Depends(check_token)) -> dict[str, Any]:
        return {
            "approve": app.state.approve,
            "initialized": store_mod.meta_get(conn, "kdf_salt") is not None,
            "unlocked": app.state.master_key is not None,
            **manager.snapshot(),
        }

    @app.get("/api/accounts")
    async def get_accounts(_: None = Depends(check_token)) -> dict[str, Any]:
        if session_provider is None:
            return {"accounts": []}
        try:
            session = session_provider()
        except HTTPException:
            return {"accounts": []}
        settings = limits_mod.Settings.load(conn)
        _, sent_today = limits_mod.usage_today(conn, now=wall_clock() if wall_clock else None)
        return {"accounts": [{
            "id": session.stem,
            "daily_cap": settings.messages_per_day,
            "sent_today": sent_today,
        }]}

    @app.get("/api/vault")
    async def get_vault(_: None = Depends(check_token)) -> dict[str, Any]:
        initialized = store_mod.meta_get(conn, "kdf_salt") is not None
        target_channel = store_mod.meta_get(conn, "target_channel")
        index_channel = store_mod.meta_get(conn, "index_channel")
        return {
            "initialized": initialized,
            "target_channel": int(target_channel) if target_channel is not None else None,
            "index_channel": int(index_channel) if index_channel is not None else None,
        }

    @app.get("/api/init/status")
    async def init_status(_: None = Depends(check_token)) -> dict[str, Any]:
        from . import cli as cli_mod

        initialized = store_mod.meta_get(conn, "kdf_salt") is not None
        if session_provider is not None:
            try:
                session_provider()
            except HTTPException:
                return {"initialized": initialized, "has_session": False}
            return {"initialized": initialized, "has_session": True}
        try:
            has_session = cli_mod._resolve_session(None) is not None
        except cli_mod.CliError:
            has_session = True
        return {"initialized": initialized, "has_session": has_session}

    @app.post("/api/init")
    async def init_vault(body: InitBody, _: None = Depends(check_token)) -> dict[str, Any]:
        if store_mod.meta_get(conn, "kdf_salt") is not None:
            raise HTTPException(409, "הכספת כבר מאותחלת")
        provider = app.state.dialogs_provider
        dialogs = provider() if provider else []
        allowed = {d["id"] for d in dialogs_mod.manifest_destinations(dialogs)}
        if body.index_channel not in allowed and any(d["id"] == body.index_channel for d in dialogs):
            raise HTTPException(400, "אי אפשר לשלוח את המניפסט לבוט או לקבוצה")
        try:
            key = store_mod.initialize_vault(
                conn, passphrase=body.passphrase,
                target_channel=body.target_channel, index_channel=body.index_channel,
            )
        except store_mod.VaultAlreadyInitialized as exc:
            raise HTTPException(409, str(exc)) from exc
        except crypto_mod.WeakPassphrase as exc:
            raise HTTPException(400, str(exc)) from exc
        manager.set_master_key(key)
        app.state.master_key = key
        if approve:
            manager.recover_unlocked()
        return {"ok": True}

    @app.post("/api/unlock")
    async def unlock_vault(body: UnlockBody, _: None = Depends(check_token)) -> dict[str, Any]:
        """Install the master key after a restart; see check_token for why /api/unlock needs no `approve`."""
        if store_mod.meta_get(conn, "kdf_salt") is None:
            raise HTTPException(409, "הכספת אינה מאותחלת")
        try:
            key = store_mod.unlock(conn, body.passphrase)
        except crypto_mod.MissingVerifier as exc:
            raise HTTPException(409, str(exc)) from exc
        except crypto_mod.PassphraseError as exc:
            raise HTTPException(401, str(exc)) from exc
        manager.set_master_key(key)
        app.state.master_key = key
        if approve:
            manager.recover_unlocked()
        return {"ok": True}

    def _settings_payload(settings: limits_mod.Settings) -> dict[str, Any]:
        used_bytes, used_messages = limits_mod.usage_today(conn, now=wall_clock() if wall_clock else None)
        job = manager.snapshot()["job"]
        return {
            **asdict(settings),
            "media_types": sorted(settings.media_kinds, key=limits_mod.MEDIA_KINDS.index),
            "usage_today": {"bytes": used_bytes, "messages": used_messages},
            "job": {"status": job["status"] if job else None},
        }

    @app.get("/api/settings")
    async def get_settings(_: None = Depends(check_token)) -> dict[str, Any]:
        limits_mod.ensure_schema(conn)
        return _settings_payload(limits_mod.Settings.load(conn))

    @app.put("/api/settings")
    async def put_settings(body: SettingsBody, _: None = Depends(check_token)) -> dict[str, Any]:
        limits_mod.ensure_schema(conn)
        current = limits_mod.Settings.load(conn)
        changes = body.model_dump(exclude_unset=True)
        if changes.get("media_types") is None:
            changes.pop("media_types", None)
        else:
            changes["media_types"] = ",".join(dict.fromkeys(changes["media_types"]))
        updated = replace(current, **changes)
        updated.save(conn)
        manager.settings_changed()
        return _settings_payload(updated)

    @app.get("/api/usage")
    async def get_usage(_: None = Depends(check_token)) -> dict[str, Any]:
        limits_mod.ensure_schema(conn)
        settings = limits_mod.Settings.load(conn)
        used_bytes, used_messages = limits_mod.usage_today(conn, now=wall_clock() if wall_clock else None)
        job = manager.snapshot()["job"]
        return {
            "usage_today": {"bytes": used_bytes, "messages": used_messages},
            "limits": {"bytes_per_day": settings.bytes_per_day, "messages_per_day": settings.messages_per_day},
            "job": {"status": job["status"] if job else None},
        }

    @app.get("/api/log")
    async def get_log(lines: int = Query(default=200, ge=1, le=2000),
                      _: None = Depends(check_token)) -> dict[str, Any]:
        return {"available": log_path is not None, "lines": oplog_mod.tail(log_path, lines)}

    thumbs_path = Path(thumbnail_dir) if thumbnail_dir is not None else None

    @app.get("/api/files")
    async def list_files(offset: int = Query(default=0, ge=0),
                         limit: int = Query(default=catalog_mod.DEFAULT_LIMIT, ge=1, le=catalog_mod.MAX_LIMIT),
                         _: None = Depends(check_token)) -> dict[str, Any]:
        return catalog_mod.list_files(conn, offset=offset, limit=limit, cache_dir=thumbs_path)

    @app.get("/api/files/{file_id}/thumbnail")
    async def file_thumbnail(file_id: str, _: None = Depends(check_token)) -> Response:
        if thumbs_path is None:
            raise HTTPException(404, "אין תמונה ממוזערת לקובץ הזה")
        try:
            legacy = catalog_mod.thumbnail_path(thumbs_path, file_id)
        except ValueError as exc:
            raise HTTPException(404, "אין תמונה ממוזערת לקובץ הזה") from exc
        master_key = app.state.master_key
        cached = legacy.is_file() or (
            master_key is not None
            and legacy.with_suffix(catalog_mod.ENCRYPTED_THUMBNAIL_SUFFIX).is_file()
        )
        if not cached:
            if master_key is None:
                raise HTTPException(404, "אין תמונה ממוזערת במטמון")
            try:
                require_telegram()
            except (limits_mod.QuotaExceeded, limits_mod.OutsideWindow) as exc:
                raise HTTPException(404, "אין תמונה ממוזערת במטמון") from exc
            if transport_factory is None:
                raise HTTPException(409, NO_SESSION_MESSAGE)
        data = await catalog_mod.get_thumbnail(conn, transport_factory, thumbs_path, file_id, master_key)
        if data is None:
            raise HTTPException(404, "אין תמונה ממוזערת לקובץ הזה")
        return Response(data, media_type="image/jpeg",
                        headers={"Cache-Control": "private, max-age=86400"})

    # Play tickets live only in this process: a restart (a new session) voids all of them.
    tickets: dict[str, tuple[str, float]] = {}
    downloads: dict[str, tuple[str, float]] = {}  # single-use: popped on first request

    def playable(row) -> str | None:
        mime = catalog_mod.media_type(row)
        ok = mime.startswith(("image/", "video/", "audio/")) and "svg" not in mime
        return mime if ok else None

    @app.post("/api/files/{file_id}/play")
    async def issue_play_address(file_id: str, _: None = Depends(check_token),
                                 __: None = Depends(require_unlocked)) -> dict[str, Any]:
        try:
            row, _chunks = streaming_mod.load_file(conn, file_id)
        except streaming_mod.UnknownFile as exc:
            raise HTTPException(404, "הקובץ לא נמצא בארכיון") from exc
        if playable(row) is None:
            raise HTTPException(415, "אפשר לנגן או להציג רק תמונות, סרטונים ואודיו")
        now = clock()
        for stale in [t for t, (_f, exp) in tickets.items() if exp <= now]:
            del tickets[stale]
        ticket = secrets.token_urlsafe(32)
        tickets[ticket] = (file_id, now + play_ttl)
        return {"url": f"/api/play/{ticket}", "expires_in": play_ttl}

    @app.get("/api/files/{file_id}/content")
    async def file_content_refused(file_id: str, _: None = Depends(check_token)) -> Response:
        raise HTTPException(403, "הורדת קבצים אינה נתמכת; הקבצים מתנגנים בתוך המוצר בלבד")

    @app.get("/api/play/{ticket}")
    async def play(ticket: str, request: Request,
                   __: None = Depends(require_unlocked)) -> Response:
        # The unguessable, expiring ticket is the credential: <video> cannot send a header.
        if "download" in request.query_params or request.headers.get("sec-fetch-dest") == "document":
            raise HTTPException(403, "הורדת קבצים אינה נתמכת; הקבצים מתנגנים בתוך המוצר בלבד")
        entry = tickets.get(ticket)
        if entry is None or entry[1] <= clock():
            tickets.pop(ticket, None)
            raise HTTPException(410, "כתובת הניגון פגה; יש לבקש כתובת חדשה")
        return await serve_file(entry[0], request, "inline")

    @app.post("/api/files/{file_id}/download")
    async def issue_download_address(file_id: str, _: None = Depends(check_token),
                                     __: None = Depends(require_unlocked)) -> dict[str, Any]:
        try:
            streaming_mod.load_file(conn, file_id)
        except streaming_mod.UnknownFile as exc:
            raise HTTPException(404, "הקובץ לא נמצא בארכיון") from exc
        now = clock()
        for stale in [t for t, (_f, exp) in downloads.items() if exp <= now]:
            del downloads[stale]
        ticket = secrets.token_urlsafe(32)
        downloads[ticket] = (file_id, now + play_ttl)
        return {"url": f"/api/download/{ticket}", "expires_in": play_ttl}

    @app.get("/api/download/{ticket}")
    async def download(ticket: str, request: Request,
                       __: None = Depends(require_unlocked)) -> Response:
        # One transfer per address: it is spent the moment it is used. The bytes are decrypted
        # frame by frame in memory and sent; nothing is written to disk, so nothing is left behind.
        entry = downloads.pop(ticket, None)
        if entry is None or entry[1] <= clock():
            raise HTTPException(410, "כתובת ההורדה פגה או נוצלה; יש לבקש כתובת חדשה")
        return await serve_file(entry[0], request, "attachment")

    async def serve_file(file_id: str, request: Request, disposition: str) -> Response:
        try:
            row, _chunks = streaming_mod.load_file(conn, file_id)
        except streaming_mod.UnknownFile as exc:
            raise HTTPException(404, "הקובץ לא נמצא בארכיון") from exc
        if transport_factory is None:
            raise HTTPException(409, NO_SESSION_MESSAGE)
        size = row["size"]
        try:
            span = streaming_mod.parse_range(
                request.headers.get("range"), size,
                streaming_mod.PLAY_WINDOW if disposition == "inline" else None)
        except streaming_mod.RangeNotSatisfiable:
            return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
        start, end = span if span is not None else (0, size - 1)
        media = playable(row) or "application/octet-stream"
        headers = {
            "Accept-Ranges": "bytes",
            "Cache-Control": "private, no-store",
            "X-Content-Type-Options": "nosniff",
            "Content-Disposition": disposition,
        }
        if disposition == "attachment":
            ext = mimetypes.guess_extension(media) or ""
            headers["Content-Disposition"] = f'attachment; filename="{row["name"]}{ext}"'
        if size == 0:
            return Response(b"", media_type=media, headers=headers)
        if span is not None:
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        headers["Content-Length"] = str(end - start + 1)
        transport = transport_factory()
        storage_reads = getattr(transport, "allow_storage_reads", None)
        if storage_reads is not None:
            storage_reads()
        pieces = streaming_mod.stream_range(conn, transport, app.state.master_key, file_id, start, end)

        async def close() -> None:
            await pieces.aclose()
            disconnect = getattr(transport, "disconnect", None)
            if disconnect is not None:
                await disconnect()

        try:
            first = await anext(pieces)  # a failure here still gets a proper error status
        except BaseException:
            await close()
            raise

        async def body() -> Any:
            try:
                yield first
                async for piece in pieces:
                    yield piece
            finally:
                await close()

        return StreamingResponse(body(), status_code=206 if span is not None else 200,
                                 media_type=media, headers=headers)

    @app.get("/api/dialogs")
    async def get_dialogs(_: None = Depends(check_token)) -> dict[str, Any]:
        provider = app.state.dialogs_provider
        return {"dialogs": provider() if provider else []}

    @app.get("/api/manifest-destinations")
    async def get_manifest_destinations(_: None = Depends(check_token)) -> dict[str, Any]:
        provider = app.state.dialogs_provider
        return {"destinations": dialogs_mod.manifest_destinations(provider() if provider else [])}

    @app.post("/api/dialogs/refresh")
    async def refresh_dialogs(_: None = Depends(check_token)) -> dict[str, Any]:
        refresh = app.state.dialogs_refresh
        if refresh is not None:
            require_telegram()
            if session_provider is not None:
                session_provider()
            await refresh()
        provider = app.state.dialogs_provider
        return {"dialogs": provider() if provider else []}

    preview_lock = asyncio.Lock()

    @app.post("/api/range/preview")
    async def range_preview(body: ScanBody, request: Request,
                            _: None = Depends(check_token)) -> dict[str, Any]:
        min_id, max_id = _scan_bounds(body)
        if transport_factory is None:
            raise HTTPException(409, NO_SESSION_MESSAGE)

        async def scan() -> dict[str, Any]:
            async with preview_lock:
                require_telegram()
                transport = transport_factory()
                breakdown = {True: {"count": 0, "bytes": 0}, False: {"count": 0, "bytes": 0}}
                sender_id = body.sender_id
                try:
                    async for message in transport.iter_messages(
                        body.source_chat, min_id=min_id, max_id=max_id,
                    ):
                        if sender_id is not None and getattr(message, "sender_id", None) != sender_id:
                            continue
                        out = bool(getattr(message, "out", False))
                        breakdown[out]["count"] += 1
                        breakdown[out]["bytes"] += int(getattr(message, "file_size", 0) or 0)
                except ValueError as exc:
                    if _is_entity_not_found(exc):
                        raise HTTPException(400, CHAT_NOT_FOUND_MESSAGE) from exc
                    raise
                finally:
                    await store_mod.disconnect_transport(transport)
                return {"out_true": breakdown[True], "out_false": breakdown[False]}

        async def wait_for_disconnect() -> None:
            while (await request.receive())["type"] != "http.disconnect":
                pass

        scan_task = asyncio.create_task(scan())
        disconnect_task = asyncio.create_task(wait_for_disconnect())
        try:
            done, _ = await asyncio.wait((scan_task, disconnect_task), return_when=asyncio.FIRST_COMPLETED)
            if scan_task in done:
                return scan_task.result()
            raise HTTPException(499, "התצוגה המקדימה בוטלה.")
        finally:
            for task in (disconnect_task, scan_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(disconnect_task, scan_task, return_exceptions=True)

    def require_login_manager() -> login_mod.LoginManager:
        if app.state.login_manager is None:
            raise HTTPException(503, "התחברות לטלגרם אינה זמינה בהגדרות השרת")
        return app.state.login_manager

    @app.post("/api/login/start")
    async def login_start(body: LoginStartBody, _: None = Depends(check_token),
                           __: None = Depends(require_approve)) -> dict[str, Any]:
        require_telegram()
        manager = require_login_manager()
        try:
            return await manager.start(body.name, body.phone)
        except login_mod.LoginError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/login/code")
    async def login_code(body: LoginCodeBody, _: None = Depends(check_token),
                          __: None = Depends(require_approve)) -> dict[str, Any]:
        require_telegram()
        manager = require_login_manager()
        try:
            return await manager.submit_code(body.login_id, body.code)
        except login_mod.LoginError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/login/password")
    async def login_password(body: LoginPasswordBody, _: None = Depends(check_token),
                              __: None = Depends(require_approve)) -> dict[str, Any]:
        require_telegram()
        manager = require_login_manager()
        try:
            return await manager.submit_password(body.login_id, body.password)
        except login_mod.LoginError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/job/start")
    async def job_start(body: JobStartBody, _: None = Depends(check_token),
                         __: None = Depends(require_approve)) -> dict[str, Any]:
        min_id, max_id = _scan_bounds(body)
        return manager.start(
            source_chat=body.source_chat, target_channel=body.target_channel,
            min_id=min_id, max_id=max_id, sender_id=body.sender_id, trial=body.trial,
        )

    @app.post("/api/job/pause")
    async def job_pause(_: None = Depends(check_token)) -> dict[str, Any]:
        return manager.pause()

    @app.post("/api/job/resume")
    async def job_resume(_: None = Depends(check_token), __: None = Depends(require_approve)) -> dict[str, Any]:
        return manager.resume()

    @app.post("/api/job/stop")
    async def job_stop(_: None = Depends(check_token)) -> dict[str, Any]:
        return manager.stop()

    @app.get("/api/events")
    async def events(_: None = Depends(check_token)):
        queue = manager.subscribe()
        stopping: asyncio.Event = app.state.stopping

        async def gen() -> Any:
            try:
                while not stopping.is_set():
                    getter = asyncio.ensure_future(queue.get())
                    stopper = asyncio.ensure_future(stopping.wait())
                    try:
                        await asyncio.wait({getter, stopper}, return_when=asyncio.FIRST_COMPLETED)
                    finally:
                        getter.cancel()
                        stopper.cancel()
                    if not getter.done() or getter.cancelled():
                        break
                    snap = getter.result()
                    yield f"data: {json.dumps(snap)}\n\n"
            finally:
                manager.unsubscribe(queue)

        return StreamingResponse(gen(), media_type="text/event-stream")

    if static_dir is not None and Path(static_dir).is_dir():
        app.mount("/", StaticFiles(directory=str(static_dir), html=True), name="web")

    return app


def serve(app: FastAPI, *, host: str = "0.0.0.0", port: int = 8765) -> None:
    """Run the API with uvicorn. Default host covers both 127.0.0.1 and the LAN."""
    import uvicorn

    class StoppingServer(uvicorn.Server):
        def handle_exit(self, sig, frame):
            app.state.stopping.set()
            super().handle_exit(sig, frame)

    StoppingServer(uvicorn.Config(app, host=host, port=port, timeout_graceful_shutdown=5)).run()
