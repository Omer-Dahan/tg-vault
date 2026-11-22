"use client";

import { useEffect, useState } from "react";
import {
  type ApiConfig,
  type JobRecord,
  type JobStatus,
  pauseJob,
  previewRange,
  resumeJob,
  startJob,
  stopJob,
} from "@/lib/api";

const FORM_STORAGE_KEY = "tgvault_form";
const MAX_MESSAGE_ID = 2_147_483_647;
const MAX_SCAN_SPAN = 100_000;

function scanRangeError(minId: string, maxId: string): string | null {
  for (const [value, label] of [[minId, "ID מזערי"], [maxId, "ID מרבי"]]) {
    if (!/^[0-9]+$/.test(value) || Number(value) < 1 || Number(value) > MAX_MESSAGE_ID) {
      return `${label} חייב להיות מספר שלם בין 1 ל־2,147,483,647`;
    }
  }
  if (Number(maxId) < Number(minId)) return "ID מרבי חייב להיות גדול או שווה ל־ID מזערי";
  if (Number(maxId) - Number(minId) + 1 > MAX_SCAN_SPAN) {
    return "יש להקטין את הערך בשדה ID מרבי. הטווח מוגבל ל־100,000 מזהים";
  }
  return null;
}

interface StoredForm {
  sourceChat: string;
  targetChannel: string;
  minId: string;
  maxId: string;
  senderId: string;
}

function statusLabel(status: JobRecord["status"]): string {
  switch (status) {
    case "running":
      return "רץ";
    case "interrupted":
      return "נקטע באתחול";
    case "paused":
      return "מושהה";
    case "stopping":
      return "מפסיק";
    case "stopped":
      return "הופסק";
    case "done":
      return "הסתיים";
    case "error":
      return "שגיאה";
    case "waiting":
      return "מחוץ לחלון הפעולה";
    case "quota":
      return "חריגה ממכסה";
    case "blocked":
      return "חסום";
    case "session_expired":
      return "נדרשת התחברות מחדש";
  }
}

function statusTone(status: JobStatus): string {
  switch (status) {
    case "running":
    case "done":
      return "border-[var(--accent)] text-[var(--accent)]";
    case "error":
    case "blocked":
    case "session_expired":
      return "border-[var(--danger)] text-[var(--danger)]";
    case "paused":
    case "stopping":
    case "waiting":
    case "quota":
    case "interrupted":
      return "border-[var(--warn)] text-[var(--warn)]";
    default:
      return "border-[var(--border)] text-[var(--text-muted)]";
  }
}

function isBlockedStatus(status: JobStatus): boolean {
  return status === "quota" || status === "waiting" || status === "blocked";
}

export default function JobPanel({
  config,
  job,
  onJobChange,
  sourceChat,
  onSourceChatChange,
  targetChannel,
  onTargetChannelChange,
}: {
  config: ApiConfig;
  job: JobRecord | null;
  onJobChange: (job: JobRecord | null) => void;
  sourceChat: string;
  onSourceChatChange: (value: string) => void;
  targetChannel: string;
  onTargetChannelChange: (value: string) => void;
}) {
  const [minId, setMinId] = useState("");
  const [maxId, setMaxId] = useState("");
  const [senderId, setSenderId] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [rangePreview, setRangePreview] = useState<{ mine: number; bot: number } | null>(null);
  const [restored, setRestored] = useState(false);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const raw = window.localStorage.getItem(FORM_STORAGE_KEY);
    if (raw) {
      try {
        const stored = JSON.parse(raw) as Partial<StoredForm>;
        if (stored.sourceChat) onSourceChatChange(stored.sourceChat);
        if (stored.targetChannel) onTargetChannelChange(stored.targetChannel);
        if (stored.minId) setMinId(stored.minId);
        if (stored.maxId) setMaxId(stored.maxId);
        if (stored.senderId) setSenderId(stored.senderId);
      } catch {
        // ignore malformed storage
      }
    }
    setRestored(true);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (!restored || typeof window === "undefined") return;
    const stored: StoredForm = { sourceChat, targetChannel, minId, maxId, senderId };
    window.localStorage.setItem(FORM_STORAGE_KEY, JSON.stringify(stored));
  }, [restored, sourceChat, targetChannel, minId, maxId, senderId]);

  const rangeError = scanRangeError(minId, maxId);

  useEffect(() => {
    setRangePreview(null);
    if (!sourceChat || rangeError) {
      return;
    }
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      previewRange(config, {
        source_chat: Number(sourceChat),
        min_id: Number(minId),
        max_id: Number(maxId),
        ...(senderId ? { sender_id: Number(senderId) } : {}),
      }, controller.signal)
        .then((result) => {
          if (!controller.signal.aborted) {
            setRangePreview({ mine: result.out_true.count, bot: result.out_false.count });
          }
        })
        .catch(() => {
          if (!controller.signal.aborted) setRangePreview(null);
        });
    }, 250);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [config, sourceChat, minId, maxId, senderId, rangeError]);

  const interrupted = job?.status === "interrupted";
  const canResume = interrupted || job?.status === "paused" || job?.status === "session_expired";
  const hasActiveJob =
    job !== null && (job.status === "running" || job.status === "stopping" || canResume || isBlockedStatus(job.status));
  const missingLabel =
    sourceChat === "" && targetChannel === ""
      ? "חסר צ׳אט מקור וערוץ יעד"
      : sourceChat === ""
        ? "חסר צ׳אט מקור"
        : targetChannel === ""
          ? "חסר ערוץ יעד"
          : null;

  async function run(action: () => Promise<{ job: JobRecord | null }>) {
    setBusy(true);
    setError(null);
    try {
      const result = await action();
      onJobChange(result.job);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  function handleStart(trial: boolean) {
    run(() =>
      startJob(config, {
        trial,
        source_chat: Number(sourceChat),
        target_channel: Number(targetChannel),
        min_id: Number(minId),
        max_id: Number(maxId),
        ...(senderId ? { sender_id: Number(senderId) } : {}),
      }),
    );
  }

  const progress = job && job.total_ranges > 0 ? job.done_ranges / job.total_ranges : 0;

  return (
    <section className="flex w-full flex-col gap-5 border-b border-[var(--border)] bg-[var(--panel)] p-4 md:p-6">
      <div className="flex items-center justify-between">
        <h1 className="text-lg font-semibold text-[var(--text)]">ארכוב</h1>
        {job && (
          <span className={`shrink-0 rounded-sm border px-2 py-1 text-xs font-medium ${statusTone(job.status)}`}>
            {statusLabel(job.status)}
          </span>
        )}
      </div>

      {!hasActiveJob && (
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <label className="flex w-full flex-col gap-1 text-xs text-[var(--text-muted)]">
            צ׳אט מקור
            <input
              className="w-full min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
              value={sourceChat}
              onChange={(e) => onSourceChatChange(e.target.value)}
              placeholder="בחר מהרשימה"
              dir="ltr"
              inputMode="numeric"
            />
          </label>
          <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
            ערוץ יעד
            <input
              className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
              value={targetChannel}
              onChange={(e) => onTargetChannelChange(e.target.value)}
              placeholder="בחר מהרשימה"
              dir="ltr"
              inputMode="numeric"
            />
          </label>
          <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
            ID מזערי
            <input
              className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
              value={minId}
              onChange={(e) => setMinId(e.target.value)}
              dir="ltr"
              inputMode="numeric"
            />
          </label>
          <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
            ID מרבי
            <input
              className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
              value={maxId}
              onChange={(e) => setMaxId(e.target.value)}
              dir="ltr"
              inputMode="numeric"
            />
          </label>
          <label className="col-span-1 flex w-full flex-col gap-1 text-xs text-[var(--text-muted)] sm:col-span-2">
            שולח ספציפי (אופציונלי)
            <input
              className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
              value={senderId}
              onChange={(e) => setSenderId(e.target.value)}
              placeholder="ID משתמש"
              dir="ltr"
              inputMode="numeric"
            />
          </label>
        </div>
      )}

      {interrupted && job && (
        <p className="text-sm text-[var(--text)]">
          מקור <bdi dir="ltr">{job.source_chat}</bdi>, יעד <bdi dir="ltr">{job.target_channel}</bdi>,
          טווח <bdi dir="ltr">{job.min_id}–{job.max_id}</bdi>
          {job.sender_id !== null && <>, שולח <bdi dir="ltr">{job.sender_id}</bdi></>}
        </p>
      )}

      {job && job.total_ranges > 0 && (
        <div className="flex flex-col gap-1.5">
          <div className="h-1.5 w-full overflow-hidden rounded-full bg-[var(--panel-raised)]">
            <div
              className="h-full rounded-full bg-[var(--accent)] transition-[width]"
              style={{ width: `${Math.round(progress * 100)}%` }}
            />
          </div>
          <span className="text-xs text-[var(--text-muted)]">
            {job.done_ranges} / {job.total_ranges} טווחים
          </span>
        </div>
      )}

      {job && isBlockedStatus(job.status) && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-[var(--danger)] bg-[var(--danger)]/10 p-3">
          <p className="min-w-0 break-words text-sm text-[var(--danger)]">
            {job.error ?? "הארכיון הושהה"}
          </p>
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => resumeJob(config))}
            className="min-h-11 rounded-md border border-[var(--danger)] px-4 text-sm font-medium text-[var(--danger)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            {job.status === "blocked" ? "נסה שוב" : "המשך מחר"}
          </button>
        </div>
      )}

      {job?.error && !isBlockedStatus(job.status) && (
        <p role="alert" className="break-words text-sm text-[var(--danger)]">{job.error}</p>
      )}

      {!hasActiveJob && missingLabel && (
        <p className="text-xs text-[var(--text-muted)]">{missingLabel}</p>
      )}

      {!hasActiveJob && (minId || maxId) && rangeError && (
        <p role="alert" className="text-sm text-[var(--danger)]">{rangeError}</p>
      )}

      {!hasActiveJob && rangePreview && !rangeError && (
        <p className="text-xs text-[var(--text-muted)]">
          בטווח: {rangePreview.mine} קבצים שלך, {rangePreview.bot} של הבוט
        </p>
      )}

      {job?.notice && !hasActiveJob && (
        <p role="status" className="text-sm text-[var(--accent)]">{job.notice}</p>
      )}

      <div className="flex flex-col gap-2">
        {!hasActiveJob && (
          <>
            <button
              type="button"
              disabled={busy || missingLabel !== null || rangeError !== null}
              onClick={() => handleStart(true)}
              className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
            >
              ריצת ניסיון (עד 3 קבצים)
            </button>
            <button
              type="button"
              disabled={busy || missingLabel !== null || rangeError !== null}
              onClick={() => handleStart(false)}
              className="min-h-11 rounded-md border border-[var(--border)] px-4 py-2 text-sm font-medium text-[var(--text)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
            >
              הפעל גיבוי מלא
            </button>
            <span className="text-xs text-[var(--text-muted)]">
              שלושת הקבצים הראשונים של כל ריצה מאומתים מערוץ האחסון
            </span>
          </>
        )}
        {job?.status === "running" && (
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => pauseJob(config))}
            className="min-h-11 rounded-md border border-[var(--warn)] px-4 py-2 text-sm font-medium text-[var(--warn)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            השהה
          </button>
        )}
        {canResume && (
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => resumeJob(config))}
            className="min-h-11 rounded-md border border-[var(--accent)] px-4 py-2 text-sm font-medium text-[var(--accent)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            {interrupted ? "המשך ארכוב" : "המשך"}
          </button>
        )}
        {hasActiveJob && job?.status !== "stopping" && (
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => stopJob(config))}
            className="min-h-11 rounded-md border border-[var(--danger)] px-4 py-2 text-sm font-medium text-[var(--danger)] transition-colors hover:bg-[var(--danger-hover)] hover:text-[var(--text)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            {interrupted ? "בטל משימה" : "עצור"}
          </button>
        )}
      </div>

      {error && <p role="alert" className="break-words text-sm text-[var(--danger)]">{error}</p>}
    </section>
  );
}
