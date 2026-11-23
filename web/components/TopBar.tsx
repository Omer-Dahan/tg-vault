"use client";

import { PHASES, type Phase } from "@/lib/format";

function lampTone(key: Phase, current: Phase): "accent" | "ink" | "fail" | undefined {
  if (key !== current) return undefined;
  if (key === "running") return "accent";
  if (key === "failed") return "fail";
  return "ink";
}

export default function TopBar({ phase, connected }: { phase: Phase; connected: boolean }) {
  return (
    <header className="border-b border-[var(--edge-lo)] bg-[var(--panel)] px-[var(--s-4)] py-[var(--s-3)] shadow-[0_3px_0_var(--drop)] lg:px-[var(--s-6)]">
      <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-[var(--s-3)]">
        <div className="flex min-w-0 flex-col">
          <span className="ltr text-[length:var(--t-lg)] font-bold leading-[var(--lh-tight)]">tgvault</span>
          <span className="note flex items-center gap-[var(--s-2)]">
            <span className="lamp" data-on={connected ? "ink" : undefined} aria-hidden />
            {connected ? "מחובר לשרת, נתונים חיים" : "מתחבר לשרת..."}
          </span>
        </div>
        <ol
          aria-label="מצב הכספת"
          className="well grid w-full grid-cols-3 gap-x-[var(--s-2)] gap-y-[var(--s-1)] p-[var(--s-2)] sm:w-auto sm:grid-cols-7"
        >
          {PHASES.map(({ key, label }) => {
            const on = key === phase;
            return (
              <li
                key={key}
                aria-current={on ? "true" : undefined}
                className={
                  "flex min-h-[36px] items-center justify-center gap-[var(--s-2)] px-[var(--s-2)] text-[length:var(--t-sm)] " +
                  (on ? "font-bold text-[var(--ink)]" : "text-[var(--ink-3)]")
                }
              >
                <span className="lamp" data-on={lampTone(key, phase)} aria-hidden />
                {label}
              </li>
            );
          })}
        </ol>
      </div>
    </header>
  );
}
