"use client";

import { useState } from "react";
import { type ApiConfig, getLog } from "@/lib/api";

export default function LogPanel({ config }: { config: ApiConfig }) {
  const [lines, setLines] = useState<string[] | null>(null);
  const [available, setAvailable] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  function load() {
    setBusy(true);
    setError(null);
    getLog(config)
      .then((log) => {
        setLines(log.lines);
        setAvailable(log.available);
      })
      .catch((err: Error) => setError(err.message))
      .finally(() => setBusy(false));
  }

  return (
    <details
      className="border-b border-[var(--border)] bg-[var(--panel)] p-4 md:p-6"
      onToggle={(event) => {
        if ((event.currentTarget as HTMLDetailsElement).open) load();
      }}
    >
      <summary className="min-h-11 cursor-pointer text-sm font-medium">יומן פעולות טלגרם</summary>
      <div className="mt-3 flex flex-col gap-3">
        <button
          type="button"
          onClick={load}
          disabled={busy}
          className="min-h-11 w-full self-start rounded-md border border-[var(--border)] px-3 text-sm md:w-auto"
        >
          {busy ? "טוען…" : "רענן"}
        </button>
        {error && <p role="alert" className="text-sm text-[var(--danger)]">{error}</p>}
        {!available && <p className="text-sm">היומן אינו מופעל בשרת הזה.</p>}
        {available && lines !== null && lines.length === 0 && (
          <p className="text-sm">עדיין לא נרשמו פעולות.</p>
        )}
        {lines !== null && lines.length > 0 && (
          <pre dir="ltr" className="max-h-72 overflow-auto whitespace-pre-wrap break-all text-xs">
            {lines.join("\n")}
          </pre>
        )}
      </div>
    </details>
  );
}
