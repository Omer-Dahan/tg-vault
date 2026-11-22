"use client";

import { useCallback, useEffect, useState } from "react";
import { type ApiConfig, getLog } from "@/lib/api";

const LINES = 80;

/** The server's Telegram operation log, newest first, refreshed while a run moves. */
export default function LogPanel({ config, running }: { config: ApiConfig; running: boolean }) {
  const [lines, setLines] = useState<string[] | null>(null);
  const [available, setAvailable] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(() => {
    setBusy(true);
    getLog(config, LINES)
      .then((log) => {
        setLines([...log.lines].reverse());
        setAvailable(log.available);
        setError(null);
      })
      .catch((err: Error) => setError(err.message))
      .finally(() => setBusy(false));
  }, [config]);

  useEffect(() => {
    load();
    if (!running) return;
    const interval = setInterval(load, 5000);
    return () => clearInterval(interval);
  }, [load, running]);

  return (
    <section className="panel flex flex-col gap-[var(--s-3)]" aria-labelledby="log-h">
      <div className="ph !mb-0">
        <h2 id="log-h">יומן פעולות טלגרם</h2>
        <button type="button" className="key key-sm" onClick={load} disabled={busy}>
          {busy ? "טוען..." : "רענן"}
        </button>
      </div>
      <p className="note">{running ? "החדש למעלה, מתרענן כל 5 שניות בזמן ריצה" : "החדש למעלה"}</p>
      {error && <p role="alert" className="err">{error}</p>}
      {!available && <p className="note">היומן אינו מופעל בשרת הזה.</p>}
      {available && lines !== null && lines.length === 0 && <p className="note">עדיין לא נרשמו פעולות.</p>}
      {lines !== null && lines.length > 0 && (
        <ol className="well scrollbar-thin max-h-[360px] overflow-y-auto px-[var(--s-3)]" dir="ltr">
          {lines.map((line, i) => (
            <li
              key={`${i}-${line}`}
              className="mono border-b border-[var(--hair)] py-[var(--s-2)] text-[length:var(--t-xs)] leading-[var(--lh)] text-[var(--ink-2)] last:border-b-0 [overflow-wrap:anywhere]"
            >
              {line}
            </li>
          ))}
        </ol>
      )}
    </section>
  );
}
