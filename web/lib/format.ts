import type { JobStatus } from "@/lib/api";

const UNITS = ["B", "KiB", "MiB", "GiB", "TiB"];

export function bytes(n: number): string {
  let value = n;
  let unit = 0;
  while (value >= 1024 && unit < UNITS.length - 1) {
    value /= 1024;
    unit += 1;
  }
  if (unit === 0) return `${n} B`;
  return `${value.toFixed(value >= 100 ? 0 : value >= 10 ? 1 : 2)} ${UNITS[unit]}`;
}

/** A number and its unit separately, for the big readouts. */
export function bytesParts(n: number): [string, string] {
  const [value, unit] = bytes(n).split(" ");
  return [value, unit];
}

export function count(n: number): string {
  return n.toLocaleString("en-US");
}

/** Server timestamps are epoch seconds; tolerate milliseconds too. */
export function toDate(ts: number): Date {
  return new Date(ts > 1e12 ? ts : ts * 1000);
}

export function dateTime(ts: number): string {
  const d = toDate(ts);
  const pad = (v: number) => String(v).padStart(2, "0");
  return `${pad(d.getDate())}.${pad(d.getMonth() + 1)}.${d.getFullYear()} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

const MONTHS = ["ינואר", "פברואר", "מרץ", "אפריל", "מאי", "יוני", "יולי", "אוגוסט", "ספטמבר", "אוקטובר", "נובמבר", "דצמבר"];

export function monthKey(ts: number): string {
  const d = toDate(ts);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
}

export function monthLabel(key: string): string {
  const [year, month] = key.split("-");
  return `${MONTHS[Number(month) - 1]} ${year}`;
}

export function extension(name: string): string {
  const dot = name.lastIndexOf(".");
  return dot > 0 && dot > name.length - 7 ? name.slice(dot + 1).toUpperCase() : "";
}

export type MediaKind = "image" | "video" | "audio" | "other";

export function mediaKind(mime: string): MediaKind {
  if (mime.startsWith("image/") && !mime.includes("svg")) return "image";
  if (mime.startsWith("video/")) return "video";
  if (mime.startsWith("audio/")) return "audio";
  return "other";
}

export const KIND_LABEL: Record<MediaKind, string> = {
  image: "תמונה",
  video: "סרטון",
  audio: "שמע",
  other: "קובץ",
};

/**
 * The six states the owner has to tell apart at a glance. Every job status the
 * server can report folds into exactly one of them.
 */
export type Phase = "locked" | "idle" | "running" | "stopped" | "failed" | "interrupted";

export const PHASES: { key: Phase; label: string }[] = [
  { key: "locked", label: "נעול" },
  { key: "idle", label: "ממתין" },
  { key: "running", label: "פועל" },
  { key: "stopped", label: "נעצר" },
  { key: "interrupted", label: "נקטע" },
  { key: "failed", label: "נכשל" },
];

export function phaseOf(unlocked: boolean | null, status: JobStatus | null | undefined): Phase {
  if (unlocked === false) return "locked";
  switch (status) {
    case "running":
    case "stopping":
      return "running";
    case "paused":
    case "stopped":
    case "waiting":
    case "quota":
      return "stopped";
    case "interrupted":
      return "interrupted";
    case "error":
    case "blocked":
    case "session_expired":
      return "failed";
    default:
      return "idle";
  }
}

export function statusText(status: JobStatus): string {
  switch (status) {
    case "running":
      return "הריצה פועלת";
    case "interrupted":
      return "הריצה נקטעה באתחול השרת";
    case "paused":
      return "הריצה מושהית";
    case "stopping":
      return "הריצה נעצרת";
    case "stopped":
      return "הריצה נעצרה";
    case "done":
      return "הריצה הסתיימה";
    case "error":
      return "הריצה נכשלה";
    case "waiting":
      return "מחוץ לחלון הריצה, ממתין";
    case "quota":
      return "המכסה היומית נוצלה";
    case "blocked":
      return "טלגרם חסם זמנית את החשבון";
    case "session_expired":
      return "נדרשת התחברות מחדש לטלגרם";
  }
}

/** 83.4 -> "1:23", 3725 -> "1:02:05". */
export function clock(seconds: number): string {
  const total = Math.max(0, Math.round(seconds));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = String(total % 60).padStart(2, "0");
  return h > 0 ? `${h}:${String(m).padStart(2, "0")}:${s}` : `${m}:${s}`;
}
