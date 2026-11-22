"use client";

import { useEffect, useRef, useState } from "react";
import { type ApiConfig, type StateResponse, eventsUrl } from "@/lib/api";

interface LogLine {
  at: string;
  text: string;
}

function describe(snapshot: StateResponse): string {
  if (snapshot.activity) return snapshot.activity.text;
  if (!snapshot.job) return "אין עבודה פעילה";
  const j = snapshot.job;
  return `עבודה ${j.id}: ${j.status} (${j.done_ranges}/${j.total_ranges})${
    j.error ? ` — ${j.error}` : ""
  }`;
}

export default function LiveState({
  config,
  onSnapshot,
}: {
  config: ApiConfig;
  onSnapshot: (snapshot: StateResponse) => void;
}) {
  const [lines, setLines] = useState<LogLine[]>([]);
  const [connected, setConnected] = useState(false);
  const bottomRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const source = new EventSource(eventsUrl(config));

    source.onopen = () => setConnected(true);
    source.onerror = () => setConnected(false);
    source.onmessage = (event) => {
      try {
        const snapshot = JSON.parse(event.data) as StateResponse;
        onSnapshot(snapshot);
        setLines((prev) => [
          ...prev.slice(-199),
          { at: new Date().toLocaleTimeString("he-IL"), text: describe(snapshot) },
        ]);
      } catch {
        // ignore malformed frames
      }
    };

    return () => source.close();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [config.baseUrl, config.token]);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ block: "end" });
  }, [lines]);

  return (
    <footer className="flex h-48 shrink-0 flex-col border-t border-[var(--border)] bg-[var(--panel)]">
      <div className="flex items-center justify-between border-b border-[var(--border)] px-4 py-2">
        <span className="text-xs font-semibold tracking-wide text-[var(--text-muted)]">
          יומן חי
        </span>
        <span
          className={
            "flex items-center gap-1.5 text-xs " +
            (connected ? "text-[var(--accent)]" : "text-[var(--text-muted)]")
          }
        >
          <span
            className={
              "h-1.5 w-1.5 rounded-full " +
              (connected ? "bg-[var(--accent)]" : "bg-[var(--text-muted)]")
            }
          />
          {connected ? "מחובר" : "מתחבר..."}
        </span>
      </div>
      <div className="scrollbar-thin flex-1 overflow-y-auto px-4 py-2 font-mono text-xs leading-relaxed text-[var(--text-muted)]">
        {lines.length === 0 && <p>מחכה לאירועים...</p>}
        {lines.map((line, idx) => (
          <p key={idx} className="break-words">
            <bdi dir="ltr" className="text-[var(--text-muted)]">[{line.at}]</bdi>{" "}
            <span className="text-[var(--text)]">{line.text}</span>
          </p>
        ))}
        <div ref={bottomRef} />
      </div>
    </footer>
  );
}
