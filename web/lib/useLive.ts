"use client";

import { useEffect, useRef, useState } from "react";
import { type ApiConfig, type StateResponse, eventsUrl } from "@/lib/api";

export interface Live {
  snapshot: StateResponse | null;
  connected: boolean;
  /** Bytes per second over the last few frames, null until two samples exist. */
  rate: number | null;
}

const WINDOW_MS = 10_000;

/** Bytes moved so far: finished files plus the file in flight. */
function movedBytes(snapshot: StateResponse): number | null {
  const activity = snapshot.activity;
  if (!activity) return null;
  return activity.bytes_archived + (activity.file?.bytes_done ?? 0);
}

/**
 * The server-sent event stream as React state. The rate is measured from the
 * byte counters the server reports, never estimated: when a counter steps
 * backwards (a new step restarts per-file bytes) the window starts over.
 */
export function useLive(config: ApiConfig): Live {
  const [snapshot, setSnapshot] = useState<StateResponse | null>(null);
  const [connected, setConnected] = useState(false);
  const [rate, setRate] = useState<number | null>(null);
  const samples = useRef<{ at: number; moved: number }[]>([]);

  useEffect(() => {
    const source = new EventSource(eventsUrl(config));
    source.onopen = () => setConnected(true);
    source.onerror = () => setConnected(false);
    source.onmessage = (event) => {
      let next: StateResponse;
      try {
        next = JSON.parse(event.data) as StateResponse;
      } catch {
        return;
      }
      setSnapshot(next);
      const moved = movedBytes(next);
      const now = Date.now();
      if (moved === null) {
        samples.current = [];
        setRate(null);
        return;
      }
      const list = samples.current;
      if (list.length > 0 && moved < list[list.length - 1].moved) list.length = 0;
      list.push({ at: now, moved });
      while (list.length > 2 && now - list[0].at > WINDOW_MS) list.shift();
      const first = list[0];
      const span = (now - first.at) / 1000;
      setRate(span >= 1 ? (moved - first.moved) / span : null);
    };
    return () => source.close();
  }, [config]);

  return { snapshot, connected, rate };
}
