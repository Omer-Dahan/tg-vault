"use client";

import { useEffect, useState } from "react";
import {
  type ApiConfig,
  type DialogInfo,
  type JobRecord,
  getDialogs,
  pauseJob,
  previewRange,
  refreshDialogs,
  resumeJob,
  startJob,
  stopJob,
} from "@/lib/api";
import { bytes, count, statusText } from "@/lib/format";

const FORM_STORAGE_KEY = "tgvault_form";
const MAX_MESSAGE_ID = 2_147_483_647;
const MAX_SCAN_SPAN = 100_000;

interface StoredForm {
  sourceChat: string;
  targetChannel: string;
  minId: string;
  maxId: string;
  senderId: string;
}

function rangeProblem(minId: string, maxId: string): string | null {
  for (const [value, label] of [[minId, "הודעה ראשונה"], [maxId, "הודעה אחרונה"]]) {
    if (!/^[0-9]+$/.test(value) || Number(value) < 1 || Number(value) > MAX_MESSAGE_ID) {
      return `${label}: מספר שלם בין 1 ל-2,147,483,647`;
    }
  }
  if (Number(maxId) < Number(minId)) return "ההודעה האחרונה חייבת להיות גדולה או שווה לראשונה";
  if (Number(maxId) - Number(minId) + 1 > MAX_SCAN_SPAN) return "הטווח מוגבל ל-100,000 מזהי הודעות";
  return null;
}

function title(dialogs: DialogInfo[], id: number | string): string | null {
  return dialogs.find((d) => String(d.id) === String(id))?.title ?? null;
}

function ChatWell({ label, name, id }: { label: string; name: string | null; id: number | string }) {
  return (
    <div className="well flex min-w-0 flex-1 flex-col gap-[var(--s-1)] p-[var(--s-3)]">
      <span className="lbl">{label}</span>
      <span className="truncate text-[length:var(--t-lg)] font-bold">{name ?? "לא ברשימת הצ׳אטים"}</span>
      <span className="ltr mono truncate text-start text-[length:var(--t-sm)] text-[var(--ink-3)]">{id}</span>
    </div>
  );
}

export default function RunPanel({
  config,
  job,
  onJobChange,
  defaultTarget,
}: {
  config: ApiConfig;
  job: JobRecord | null;
  onJobChange: (job: JobRecord | null) => void;
  defaultTarget: string;
}) {
  const [dialogs, setDialogs] = useState<DialogInfo[]>([]);
  const [dialogsError, setDialogsError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [sourceChat, setSourceChat] = useState("");
  const [targetChannel, setTargetChannel] = useState("");
  const [minId, setMinId] = useState("");
  const [maxId, setMaxId] = useState("");
  const [senderId, setSenderId] = useState("");
  const [restored, setRestored] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [preview, setPreview] = useState<{ mine: number; bot: number; bytes: number } | null>(null);

  useEffect(() => {
    getDialogs(config)
      .then((res) => setDialogs(res.dialogs))
      .catch((err: Error) => setDialogsError(err.message));
  }, [config]);

  useEffect(() => {
    const raw = window.localStorage.getItem(FORM_STORAGE_KEY);
    if (raw) {
      try {
        const stored = JSON.parse(raw) as Partial<StoredForm>;
        if (stored.sourceChat) setSourceChat(stored.sourceChat);
        if (stored.targetChannel) setTargetChannel(stored.targetChannel);
        if (stored.minId) setMinId(stored.minId);
        if (stored.maxId) setMaxId(stored.maxId);
        if (stored.senderId) setSenderId(stored.senderId);
      } catch {
        // a malformed form in storage is simply ignored
      }
    }
    setRestored(true);
  }, []);

  useEffect(() => {
    if (restored && targetChannel === "" && defaultTarget !== "") setTargetChannel(defaultTarget);
  }, [restored, targetChannel, defaultTarget]);

  useEffect(() => {
    if (!restored) return;
    const stored: StoredForm = { sourceChat, targetChannel, minId, maxId, senderId };
    window.localStorage.setItem(FORM_STORAGE_KEY, JSON.stringify(stored));
  }, [restored, sourceChat, targetChannel, minId, maxId, senderId]);

  const problem = rangeProblem(minId, maxId);

  useEffect(() => {
    setPreview(null);
    if (!sourceChat || problem) return;
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      previewRange(config, {
        source_chat: Number(sourceChat),
        min_id: Number(minId),
        max_id: Number(maxId),
        ...(senderId ? { sender_id: Number(senderId) } : {}),
      }, controller.signal)
        .then((r) => {
          if (!controller.signal.aborted) {
            setPreview({ mine: r.out_true.count, bot: r.out_false.count, bytes: r.out_true.bytes });
          }
        })
        .catch(() => undefined);
    }, 250);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [config, sourceChat, minId, maxId, senderId, problem]);

  async function handleRefresh() {
    setRefreshing(true);
    try {
      const res = await refreshDialogs(config);
      setDialogs(res.dialogs);
      setDialogsError(null);
    } catch (err) {
      setDialogsError(err instanceof Error ? err.message : String(err));
    } finally {
      setRefreshing(false);
    }
  }

  async function act(action: () => Promise<{ job: JobRecord | null }>) {
    setBusy(true);
    setError(null);
    try {
      onJobChange((await action()).job);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  function start() {
    act(() =>
      startJob(config, {
        source_chat: Number(sourceChat),
        target_channel: Number(targetChannel),
        min_id: Number(minId),
        max_id: Number(maxId),
        ...(senderId ? { sender_id: Number(senderId) } : {}),
      }),
    );
  }

  const status = job?.status ?? null;
  const resumable = status === "interrupted" || status === "paused" || status === "session_expired" || status === "blocked";
  const active = status !== null && (status === "running" || status === "stopping" || resumable || status === "waiting" || status === "quota");
  const targets = dialogs.filter((d) => d.type === "channel" && d.is_admin === true);
  const missing =
    sourceChat === "" && targetChannel === ""
      ? "בחר צ׳אט מקור וערוץ אחסון כדי להתחיל"
      : sourceChat === ""
        ? "בחר צ׳אט מקור כדי להתחיל"
        : targetChannel === ""
          ? "בחר ערוץ אחסון כדי להתחיל"
          : null;
  const startBlocked = busy ? "שולח את הבקשה לשרת..." : missing ?? (problem && (minId || maxId) ? problem : problem ? "הזן את טווח ההודעות כדי להתחיל" : null);

  return (
    <section className="panel flex flex-col gap-[var(--s-4)]" aria-labelledby="run-h">
      <div className="ph !mb-0">
        <h2 id="run-h">ריצה</h2>
        {job && <span className="note">{statusText(job.status)}</span>}
      </div>

      {active && job ? (
        <>
          <div className="flex flex-col items-stretch gap-[var(--s-2)] sm:flex-row sm:items-center">
            <ChatWell label="מקור" name={title(dialogs, job.source_chat)} id={job.source_chat} />
            <span aria-hidden className="self-center text-[var(--ink-3)]">
              <span className="sm:hidden">↓</span>
              <span className="hidden sm:inline">←</span>
            </span>
            <ChatWell label="ערוץ אחסון" name={title(dialogs, job.target_channel)} id={job.target_channel} />
          </div>
          <div className="flex flex-wrap items-baseline justify-between gap-[var(--s-2)]">
            <span className="lbl">טווח הודעות</span>
            <span className="ltr mono text-[length:var(--t-lg)]">
              {count(job.min_id)} - {count(job.max_id)}
            </span>
          </div>
          {job.sender_id !== null && (
            <p className="note">
              רק הודעות של השולח <span className="ltr mono">{job.sender_id}</span>
            </p>
          )}
        </>
      ) : (
        <div className="flex flex-col gap-[var(--s-3)]">
          <div className="grid grid-cols-1 gap-[var(--s-3)] sm:grid-cols-2">
            <label className="field">
              צ׳אט מקור
              <select className="input" value={sourceChat} onChange={(e) => setSourceChat(e.target.value)}>
                <option value="">בחר צ׳אט</option>
                {sourceChat && !dialogs.some((d) => String(d.id) === sourceChat) && (
                  <option value={sourceChat}>{sourceChat}</option>
                )}
                {dialogs.map((d) => (
                  <option key={d.id} value={String(d.id)}>
                    {d.title}
                    {d.is_bot ? " (בוט)" : ""}
                  </option>
                ))}
              </select>
            </label>
            <label className="field">
              ערוץ אחסון
              <select className="input" value={targetChannel} onChange={(e) => setTargetChannel(e.target.value)}>
                <option value="">בחר ערוץ</option>
                {targetChannel && !targets.some((d) => String(d.id) === targetChannel) && (
                  <option value={targetChannel}>{title(dialogs, targetChannel) ?? targetChannel}</option>
                )}
                {targets.map((d) => (
                  <option key={d.id} value={String(d.id)}>
                    {d.title}
                  </option>
                ))}
              </select>
            </label>
            <label className="field">
              הודעה ראשונה
              <input className="input mono" dir="ltr" inputMode="numeric" value={minId} onChange={(e) => setMinId(e.target.value)} />
            </label>
            <label className="field">
              הודעה אחרונה
              <input className="input mono" dir="ltr" inputMode="numeric" value={maxId} onChange={(e) => setMaxId(e.target.value)} />
            </label>
            <label className="field sm:col-span-2">
              שולח מסוים (לא חובה)
              <input
                className="input mono"
                dir="ltr"
                inputMode="numeric"
                placeholder="מזהה משתמש"
                value={senderId}
                onChange={(e) => setSenderId(e.target.value)}
              />
            </label>
          </div>
          <div className="flex flex-wrap items-center justify-between gap-[var(--s-2)]">
            <p className="note min-w-0">
              {preview
                ? <>בטווח: <span className="ltr mono">{count(preview.mine)}</span> קבצים שלך, <span className="ltr mono">{count(preview.bot)}</span> של הבוט</>
                : `${count(dialogs.length)} צ׳אטים בחשבון`}
            </p>
            <button type="button" className="key key-sm" onClick={handleRefresh} disabled={refreshing}>
              {refreshing ? "מרענן..." : "רענן צ׳אטים"}
            </button>
          </div>
          {dialogsError && <p role="alert" className="err">{dialogsError}</p>}
        </div>
      )}

      {job?.status === "waiting" && (
        <p role="status" className="note text-[var(--ink)]">
          {job.wait_reason}{" "}
          {job.resume_at && <>חידוש אוטומטי ב־<time dateTime={job.resume_at} className="ltr mono">
            {job.resume_at.slice(0, 16).replace("T", " ")}
          </time> (שעון השרת).</>}
        </p>
      )}
      {job?.quota_overshoot && (
        <p role="status" className="note text-[var(--ink)]">
          המכסה היומית ({job.quota_overshoot.kind === "download" ? "הורדה" : "העלאה"}) נחצתה בקובץ אחד,
          בחריגה של <span className="ltr mono">{job.quota_overshoot.over_by.toLocaleString("en-US")}</span> בתים.
        </p>
      )}
      {job?.quarantined && job.quarantined.length > 0 && (
        <div role="alert" className="err">
          <p>{job.quarantined.length} קבצים לא הורדו, הריצה הבאה תנסה אותם שוב:</p>
          <ul>
            {job.quarantined.map((f) => (
              <li key={f.message_id}>
                הודעה <span className="ltr mono">{f.message_id}</span> · {f.kind ?? "קובץ"} · <span className="ltr mono">{bytes(f.size)}</span>
              </li>
            ))}
          </ul>
        </div>
      )}
      {job?.error && active && <p role="alert" className="err">{job.error}</p>}
      {job?.notice && !active && <p role="status" className="note text-[var(--ink)]">{job.notice}</p>}

      <div className="flex flex-col gap-[var(--s-2)]">
        {!active && (
          <button type="button" className="key key-accent key-l" disabled={startBlocked !== null} onClick={() => start()}>
            התחל גיבוי
          </button>
        )}
        {active && job && (
          <div className="grid grid-cols-1 gap-[var(--s-2)] sm:grid-cols-2">
            {status === "running" && (
              <button type="button" className="key key-accent key-l" disabled={busy} onClick={() => act(() => stopJob(config))}>
                <span className="stop-glyph" aria-hidden /> עצור ריצה
              </button>
            )}
            {status === "running" && (
              <button type="button" className="key key-l" disabled={busy} onClick={() => act(() => pauseJob(config))}>
                השהה
              </button>
            )}
            {resumable && (
              <button type="button" className="key key-accent key-l" disabled={busy} onClick={() => act(() => resumeJob(config))}>
                {status === "interrupted" ? "המשך מהנקודה שנקטעה" : status === "blocked" ? "נסה שוב" : "המשך"}
              </button>
            )}
            {(resumable || status === "waiting" || status === "quota") && (
              <button type="button" className="key key-l" disabled={busy} onClick={() => act(() => stopJob(config))}>
                {status === "interrupted" ? "בטל את הריצה" : "עצור"}
              </button>
            )}
            {status === "stopping" && (
              <button type="button" className="key key-l sm:col-span-2" disabled>
                נעצר, מסיים את החלק הנוכחי
              </button>
            )}
          </div>
        )}
        {error ? (
          <p role="alert" className="err">{error}</p>
        ) : !active && startBlocked ? (
          <p className="note">{startBlocked}</p>
        ) : !active ? (
          <p className="note">הקבצים הראשונים מאומתים מערוץ האחסון.</p>
        ) : null}
      </div>
    </section>
  );
}
