"use client";

import type { Activity, JobRecord, SettingsResponse, UsageResponse } from "@/lib/api";
import { bytes, bytesParts, count, extension } from "@/lib/format";

const STEPS: { key: string; label: string }[] = [
  { key: "scan", label: "סריקה" },
  { key: "download", label: "הורדה" },
  { key: "archive", label: "העלאה" },
  { key: "verify", label: "אימות" },
  { key: "manifest", label: "מניפסט" },
];

const TRIAL_FILES = 3; // archive.TRIAL_FILE_LIMIT on the server
const MAX_SEGMENTS = 40;

/** Segments for a done/total meter; long totals are bucketed so the row never overflows. */
function segments(done: number, total: number, inFlight: boolean): ("lit" | "now" | undefined)[] {
  if (total <= 0) return [];
  const n = Math.min(total, MAX_SEGMENTS);
  const per = total / n;
  return Array.from({ length: n }, (_, i) => {
    const start = i * per;
    if (done >= start + per) return "lit";
    if (inFlight && done >= start && done < start + per) return "now";
    return undefined;
  });
}

export function NowPanel({ activity, running }: { activity: Activity | undefined; running: boolean }) {
  const file = activity?.file ?? null;
  return (
    <section className="panel flex flex-col gap-[var(--s-4)]" aria-labelledby="now-h">
      <div className="ph !mb-0">
        <h2 id="now-h">קובץ נוכחי</h2>
        {file && (
          <span className="note">
            הודעה <span className="ltr mono">{count(file.message_id)}</span>
          </span>
        )}
      </div>

      {!activity ? (
        <p className="note">אין ריצה פעילה. כשריצה תתחיל יופיעו כאן השלב, הקובץ והחלקים שהועלו.</p>
      ) : (
        <>
          <ol className="grid grid-cols-5 gap-[var(--s-1)]" aria-label="שלבי העבודה">
            {STEPS.map((step) => {
              const on = step.key === activity.step;
              return (
                <li
                  key={step.key}
                  aria-current={on ? "step" : undefined}
                  className={
                    "well flex min-h-[44px] min-w-0 flex-col items-center justify-center gap-[var(--s-1)] px-[var(--s-1)] py-[var(--s-2)] text-[length:var(--t-xs)] sm:text-[length:var(--t-sm)] " +
                    (on ? "font-bold text-[var(--ink)]" : "text-[var(--ink-3)]")
                  }
                >
                  <span className="lamp" data-on={on ? "accent" : undefined} aria-hidden />
                  {step.label}
                </li>
              );
            })}
          </ol>
          <p className="note text-[var(--ink)]">{activity.step_label || "מתכונן"}</p>

          {file && file.name ? (
            <div className="flex min-w-0 flex-col gap-[var(--s-1)]">
              <span className="ltr mono truncate text-start text-[length:var(--t-lg)]" title={file.name}>
                {file.name}
              </span>
              <span className="note">
                {extension(file.name) && <span className="ltr mono">{extension(file.name)}</span>}
                {extension(file.name) && " · "}
                <span className="ltr mono">{bytes(file.size)}</span>
                {" · "}
                <span className="ltr mono">{count(file.size)}</span> בתים
              </span>
            </div>
          ) : (
            <p className="note">{file ? "מאתר את הקובץ בהודעה..." : "מחפש את ההודעה הבאה עם מדיה..."}</p>
          )}

          {file && file.chunks_total > 0 && (
            <div className="flex flex-col gap-[var(--s-2)]">
              <div className="well meter" role="img" aria-label={`${file.chunks_done} מתוך ${file.chunks_total} חלקים`}>
                {segments(file.chunks_done, file.chunks_total, running).map((v, i) => (
                  <i key={i} data-v={v} />
                ))}
              </div>
              <div className="flex flex-wrap items-baseline justify-between gap-[var(--s-2)]">
                <span className="note">
                  חלקים <span className="ltr mono text-[var(--ink)]">{file.chunks_done}/{file.chunks_total}</span>
                </span>
                <span className="ltr mono text-[length:var(--t-sm)] text-[var(--ink-2)]">
                  {bytes(file.bytes_done)} / {bytes(file.size)}
                </span>
              </div>
            </div>
          )}
        </>
      )}
    </section>
  );
}

function Readout({ label, value, unit, note }: { label: string; value: string; unit?: string; note?: React.ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-[var(--s-1)]">
      <span className="lbl">{label}</span>
      <div className="well px-[var(--s-3)] py-[var(--s-3)]">
        <span className="bigno ltr block truncate text-start">
          {value}
          {unit && <small>{unit}</small>}
        </span>
      </div>
      {note && <span className="note">{note}</span>}
    </div>
  );
}

export function NumbersPanel({ activity, job, rate }: { activity: Activity | undefined; job: JobRecord | null; rate: number | null }) {
  if (!activity) {
    return (
      <section className="panel" aria-labelledby="num-h">
        <div className="ph">
          <h2 id="num-h">התקדמות</h2>
        </div>
        <p className="note">
          {job && job.total_ranges > 0
            ? <>בריצה האחרונה הושלמו <span className="ltr mono">{job.done_ranges}/{job.total_ranges}</span> קטעי טווח.</>
            : "המספרים נמדדים בזמן ריצה ויופיעו כאן כשריצה תפעל."}
        </p>
      </section>
    );
  }
  const trial = activity.kind === "trial";
  const [movedValue, movedUnit] = bytesParts(activity.bytes_archived + (activity.file?.bytes_done ?? 0));
  const [archivedValue, archivedUnit] = bytesParts(activity.bytes_archived);
  const [rateValue, rateUnit] = rate === null ? ["-", ""] : bytesParts(Math.max(0, Math.round(rate)));
  const percent = activity.overall_percent;
  return (
    <section className="panel flex flex-col gap-[var(--s-4)]" aria-labelledby="num-h">
      <div className="ph !mb-0">
        <h2 id="num-h">{trial ? "התקדמות ריצת הניסיון" : "התקדמות הגיבוי"}</h2>
        <span className="ltr mono text-[length:var(--t-sm)] text-[var(--ink-2)]">{percent}%</span>
      </div>
      <div className="well meter" role="img" aria-label={`${percent} אחוז`}>
        {segments(Math.round(percent), 100, false).map((v, i) => (
          <i key={i} data-v={v} />
        ))}
      </div>
      <div className="grid grid-cols-2 gap-[var(--s-3)]">
        <Readout
          label="קבצים שנשמרו"
          value={count(activity.files_done)}
          unit={trial ? `/ ${TRIAL_FILES}` : undefined}
          note={!trial && job && job.total_ranges > 0 ? <>קטעי טווח <span className="ltr mono">{job.done_ranges}/{job.total_ranges}</span></> : undefined}
        />
        <Readout label="הועבר בריצה" value={movedValue} unit={movedUnit} note={<>מתוכם הושלמו <span className="ltr mono">{archivedValue} {archivedUnit}</span></>} />
        <Readout label="קצב העלאה" value={rateValue} unit={rateUnit ? `${rateUnit}/s` : undefined} note="ממוצע 10 השניות האחרונות" />
        <Readout
          label="חלקים בקובץ"
          value={activity.file && activity.file.chunks_total > 0 ? `${activity.file.chunks_done}/${activity.file.chunks_total}` : "-"}
          note="חלק אחד עד 64 MiB"
        />
      </div>
    </section>
  );
}

function hourOf(hhmm: string): number {
  const [h, m] = hhmm.split(":").map(Number);
  return (h || 0) + (m || 0) / 60;
}

function inWindow(hour: number, start: number, end: number): boolean {
  return start <= end ? hour >= start && hour < end : hour >= start || hour < end;
}

export function QuotaPanel({ usage, settings }: { usage: UsageResponse | null; settings: SettingsResponse | null }) {
  const now = new Date();
  const currentHour = now.getHours();
  return (
    <section className="panel flex flex-col gap-[var(--s-4)]" aria-labelledby="quota-h">
      <div className="ph !mb-0">
        <h2 id="quota-h">מכסה יומית</h2>
        {usage && (
          <span className="note">
            <span className="ltr mono">{count(usage.usage_today.messages)} / {count(usage.limits.messages_per_day)}</span> הודעות
          </span>
        )}
      </div>
      {!usage ? (
        <p className="note">טוען את הצריכה היומית...</p>
      ) : (
        <>
          <span className="bigno ltr block text-start">
            {bytesParts(usage.usage_today.bytes)[0]}
            <small>
              {bytesParts(usage.usage_today.bytes)[1]} / {bytes(usage.limits.bytes_per_day)}
            </small>
          </span>
          <div className="well meter" role="img" aria-label="ניצול המכסה">
            {segments(Math.round((usage.usage_today.bytes / Math.max(usage.limits.bytes_per_day, 1)) * 20), 20, false).map((v, i) => (
              <i key={i} data-v={v} />
            ))}
          </div>
        </>
      )}

      {settings && (
        <div className="flex flex-col gap-[var(--s-2)]">
          <div className="flex flex-wrap items-baseline justify-between gap-[var(--s-2)]">
            <span className="lbl">חלון ריצה</span>
            <span className="note">
              {settings.window_enabled
                ? <span className="ltr mono">{settings.window_start} - {settings.window_end}</span>
                : "כבוי, ריצה בכל שעה"}
            </span>
          </div>
          <div className="well flex gap-[var(--s-0)] p-[var(--s-2)]" dir="ltr" role="img" aria-label="שעות היממה, החלון מודגש">
            {Array.from({ length: 24 }, (_, h) => {
              const open = !settings.window_enabled || inWindow(h + 0.5, hourOf(settings.window_start), hourOf(settings.window_end));
              return (
                <span
                  key={h}
                  className="h-[20px] flex-1 rounded-[var(--r-xs)]"
                  style={{ background: h === currentHour ? "var(--accent)" : open ? "var(--seg-mid)" : "var(--seg-low)" }}
                />
              );
            })}
          </div>
          <div className="mono flex justify-between text-[length:var(--t-xs)] text-[var(--ink-3)]" dir="ltr">
            <span>00</span>
            <span>06</span>
            <span>12</span>
            <span>18</span>
            <span>24</span>
          </div>
        </div>
      )}
    </section>
  );
}
