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
import DemoPanel from "@/components/DemoPanel";

const FORM_STORAGE_KEY = "tgvault_form";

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
  vaultInitialized,
}: {
  config: ApiConfig;
  job: JobRecord | null;
  onJobChange: (job: JobRecord | null) => void;
  sourceChat: string;
  onSourceChatChange: (value: string) => void;
  targetChannel: string;
  onTargetChannelChange: (value: string) => void;
  vaultInitialized: boolean;
}) {
  const [minId, setMinId] = useState("");
  const [maxId, setMaxId] = useState("");
  const [senderId, setSenderId] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [demoPassedChat, setDemoPassedChat] = useState<string | null>(null);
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

  useEffect(() => {
    if (vaultInitialized && minId === "" && maxId === "") {
      setMinId("0");
      setMaxId("9999999999");
    }
  }, [vaultInitialized, minId, maxId]);

  useEffect(() => {
    if (!sourceChat || !minId || !maxId) {
      setRangePreview(null);
      return;
    }
    let cancelled = false;
    previewRange(config, {
      source_chat: Number(sourceChat),
      min_id: Number(minId),
      max_id: Number(maxId),
      ...(senderId ? { sender_id: Number(senderId) } : {}),
    })
      .then((result) => {
        if (cancelled) return;
        setRangePreview({ mine: result.out_true.count, bot: result.out_false.count });
      })
      .catch(() => {
        if (!cancelled) setRangePreview(null);
      });
    return () => {
      cancelled = true;
    };
  }, [config, sourceChat, minId, maxId, senderId]);

  const hasActiveJob =
    job !== null && (job.status === "running" || job.status === "paused" || isBlockedStatus(job.status));
  const demoPassed = sourceChat !== "" && demoPassedChat === sourceChat;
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

  function handleStart() {
    run(() =>
      startJob(config, {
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
          <span className="rounded-sm border border-[var(--border)] px-2 py-1 text-xs font-medium text-[var(--text-muted)]">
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
              placeholder="בחר מהרשימה מימין"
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
              placeholder="בחר מהרשימה מימין"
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
          <p className="text-sm text-[var(--danger)]">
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
        <p className="text-sm text-[var(--danger)]">{job.error}</p>
      )}

      {!hasActiveJob && missingLabel && (
        <p className="text-xs text-[var(--text-muted)]">{missingLabel}</p>
      )}

      {!hasActiveJob && rangePreview && (
        <p className="text-xs text-[var(--text-muted)]">
          בטווח: {rangePreview.mine} קבצים שלך, {rangePreview.bot} של הבוט
        </p>
      )}

      {!hasActiveJob && (
        <DemoPanel
          config={config}
          sourceChat={sourceChat}
          targetChannel={targetChannel}
          minId={minId}
          maxId={maxId}
          senderId={senderId}
          onResult={(passed, chat) => setDemoPassedChat(passed ? chat : null)}
        />
      )}

      <div className="flex flex-col gap-2">
        {!hasActiveJob && (
          <>
            <button
              type="button"
              disabled={busy || !demoPassed}
              onClick={handleStart}
              className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
            >
              הפעל
            </button>
            {!demoPassed && (
              <span className="text-xs text-[var(--text-muted)]">
                יש להריץ דמו מוצלח עבור צ׳אט המקור הזה לפני ההפעלה
              </span>
            )}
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
        {job?.status === "paused" && (
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => resumeJob(config))}
            className="min-h-11 rounded-md border border-[var(--accent)] px-4 py-2 text-sm font-medium text-[var(--accent)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            המשך
          </button>
        )}
        {hasActiveJob && (
          <button
            type="button"
            disabled={busy}
            onClick={() => run(() => stopJob(config))}
            className="min-h-11 rounded-md border border-[var(--danger)] px-4 py-2 text-sm font-medium text-[var(--danger)] transition-colors hover:bg-[var(--danger-hover)] hover:text-[var(--text)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            עצור
          </button>
        )}
      </div>

      {error && <p className="text-sm text-[var(--danger)]">{error}</p>}
    </section>
  );
}
