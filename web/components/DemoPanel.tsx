"use client";

import { useState } from "react";
import { type ApiConfig, type DemoResponse, runDemo } from "@/lib/api";

export default function DemoPanel({
  config,
  sourceChat,
  targetChannel,
  minId,
  maxId,
  rangeValid,
  senderId,
  onResult,
}: {
  config: ApiConfig;
  sourceChat: string;
  targetChannel: string;
  minId: string;
  maxId: string;
  rangeValid: boolean;
  senderId?: string;
  onResult?: (passed: boolean, sourceChat: string) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<DemoResponse | null>(null);

  async function handleRunDemo() {
    setBusy(true);
    setError(null);
    setResult(null);
    const controller = new AbortController();
    const deadline = window.setTimeout(() => controller.abort(), 55_000);
    try {
      const res = await runDemo(config, {
        source_chat: Number(sourceChat),
        target_channel: Number(targetChannel),
        min_id: Number(minId),
        max_id: Number(maxId),
        ...(senderId ? { sender_id: Number(senderId) } : {}),
      }, controller.signal);
      setResult(res);
      onResult?.(res.passed, sourceChat);
    } catch (err) {
      if (controller.signal.aborted) {
        setError("לא התקבלה תשובה מהשרת בזמן. אפשר לנסות שוב.");
      } else if (err instanceof SyntaxError) {
        setError("התקבלה תשובה לא תקינה מהשרת. אפשר לנסות שוב.");
      } else if (err instanceof Error && !(err instanceof TypeError)) {
        setError(err.message);
      } else {
        setError("החיבור לשרת נכשל. אפשר לנסות שוב.");
      }
    } finally {
      window.clearTimeout(deadline);
      setBusy(false);
    }
  }

  const demoPassed = result?.passed ?? false;

  return (
    <section className="flex flex-col gap-3 border-b border-[var(--border)] p-4">
      <h2 className="text-xs font-semibold uppercase tracking-wide text-[var(--text-muted)]">
        ריצת דמו
      </h2>

      <button
        type="button"
        disabled={busy || !sourceChat || !targetChannel || !rangeValid}
        onClick={handleRunDemo}
        className="rounded-md border border-[var(--accent)] bg-[var(--accent)] min-h-11 px-4 py-2 text-base font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
      >
        {busy ? "הדמו מתבצע…" : "הפעל דמו (3 קבצים)"}
      </button>

      {busy && (
        <p role="status" className="text-sm text-[var(--text)]">
          השרת מחפש קבצים, מגבה אותם ומאמת את הגיבוי.
        </p>
      )}

      {result && (
        <div className="flex flex-col gap-1.5">
          {result.files.map((file) => (
            <div
              key={file.name}
              className="flex items-center justify-between rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-xs text-[var(--text)]"
            >
              <span className="truncate">{file.name}</span>
              <span className="text-[var(--text-muted)]">{file.size} בייטים</span>
              <span className="text-[var(--text-muted)]">{file.chunks} חלקים</span>
              <span className="text-[var(--text-muted)]">
                {file.elapsed_seconds.toFixed(2)} שנ&apos;
              </span>
              <span className={file.sha256_match ? "text-[var(--accent)]" : "text-[var(--danger)]"}>
                {file.sha256_match ? "sha256 תואם" : "sha256 לא תואם"}
              </span>
            </div>
          ))}
          <p className={demoPassed ? "text-sm text-[var(--accent)]" : "text-sm text-[var(--danger)]"}>
            {demoPassed
              ? "הדמו עבר בהצלחה"
              : result.files.length < 3
                ? "נמצאו פחות משלושה קבצים מתאימים. יש לבדוק את טווח ההודעות ואת השולח."
                : "אימות הגיבוי נכשל. יש לנסות שוב."}
          </p>
        </div>
      )}

      <button
        type="button"
        disabled={!demoPassed}
        className="rounded-md border border-[var(--border)] min-h-11 px-4 py-2 text-base font-medium text-[var(--text)] transition-colors hover:bg-[var(--panel-raised)] disabled:cursor-not-allowed disabled:opacity-50"
      >
        המשך לריצה מלאה
      </button>

      {error && <p role="alert" className="text-sm text-[var(--danger)]">{error}</p>}
    </section>
  );
}
