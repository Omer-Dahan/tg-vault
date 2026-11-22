"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { type ApiConfig, type ArchivedFile, getDownloadAddress, getFiles, getPlayAddress } from "@/lib/api";
import { KIND_LABEL, type MediaKind, bytes, clock, count, dateTime, mediaKind, monthKey, monthLabel } from "@/lib/format";

const PAGE = 60;
type Filter = "all" | "image" | "video" | "other";

const FILTERS: { key: Filter; label: string }[] = [
  { key: "all", label: "הכול" },
  { key: "image", label: "תמונות" },
  { key: "video", label: "סרטונים" },
  { key: "other", label: "אחר" },
];

function matches(filter: Filter, kind: MediaKind): boolean {
  if (filter === "all") return true;
  if (filter === "other") return kind === "audio" || kind === "other";
  return filter === kind;
}

/** A neutral frame naming the media kind and the file number. No preview bytes are ever requested. */
function Thumb({ file }: { file: ArchivedFile }) {
  const kind = mediaKind(file.type);
  return (
    <div className="media-black relative flex aspect-[4/3] w-full flex-col items-center justify-center gap-[var(--s-1)] overflow-hidden p-[var(--s-2)] text-center">
      <span className="text-[length:var(--t-lg)] font-bold text-[var(--ink-2)]">{KIND_LABEL[kind]}</span>
      <span className="ltr mono text-[length:var(--t-sm)] text-[var(--ink-3)]">
        #{file.source_msg_id !== null ? count(file.source_msg_id) : file.id.slice(0, 8)}
      </span>
    </div>
  );
}

function Viewer({ config, file }: { config: ApiConfig; file: ArchivedFile | null }) {
  const [failed, setFailed] = useState(false);
  const [src, setSrc] = useState<string | null>(null);
  const [renewals, setRenewals] = useState(0);
  const [saving, setSaving] = useState(false);
  const fileId = file?.id ?? null;
  const kind = file ? mediaKind(file.type) : "other";
  const playable = kind === "video" || kind === "image" || kind === "audio";

  // Ask for a fresh short-lived address whenever the file changes or the old one ran out.
  useEffect(() => {
    setFailed(false);
    setSrc(null);
    setRenewals(0);
    if (!fileId || !playable) return;
    let cancelled = false;
    getPlayAddress(config, fileId)
      .then((address) => !cancelled && setSrc(`${config.baseUrl}${address.url}`))
      .catch(() => !cancelled && setFailed(true));
    return () => {
      cancelled = true;
    };
  }, [config, fileId, playable]);

  const renew = useCallback(
    (resumeAt: number) => {
      if (!fileId || renewals >= 2) return setFailed(true);
      setRenewals((n) => n + 1);
      getPlayAddress(config, fileId)
        .then((address) => setSrc(`${config.baseUrl}${address.url}${resumeAt > 0 ? `#t=${Math.floor(resumeAt)}` : ""}`))
        .catch(() => setFailed(true));
    },
    [config, fileId, renewals],
  );

  const download = useCallback(() => {
    if (!fileId) return;
    setSaving(true);
    getDownloadAddress(config, fileId)
      .then((address) => {
        const link = document.createElement("a");
        link.href = `${config.baseUrl}${address.url}`;
        link.download = "";
        link.click();
      })
      .catch(() => setFailed(true))
      .finally(() => setSaving(false));
  }, [config, fileId]);

  if (!file) {
    return (
      <section id="viewer" className="panel !p-0 overflow-hidden scroll-mt-[var(--s-4)]" aria-label="צפייה">
        <div className="media-black flex aspect-video w-full items-center justify-center p-[var(--s-5)] text-center">
          <p className="note">בחר קובץ מהספרייה כדי לצפות בו. סרטונים מתנגנים ישירות מערוץ האחסון, עם קפיצה לכל נקודה.</p>
        </div>
      </section>
    );
  }

  return (
    <section id="viewer" className="panel !p-0 overflow-hidden scroll-mt-[var(--s-4)]" aria-label="צפייה">
      <div className="media-black flex aspect-video w-full items-center justify-center">
        {failed ? (
          <p className="err p-[var(--s-5)] text-center">
            הקובץ לא נטען. ייתכן שהחיבור לטלגרם אינו זמין כרגע או שהדפדפן אינו תומך בפורמט.
          </p>
        ) : !playable ? (
          <p className="note p-[var(--s-5)] text-center">אין תצוגה מקדימה לסוג הקובץ הזה, והמוצר אינו מאפשר הורדה.</p>
        ) : !src ? (
          <p className="note p-[var(--s-5)] text-center">טוען…</p>
        ) : kind === "video" ? (
          <video key={file.id} src={src} controls controlsList="nodownload" preload="metadata" playsInline className="h-full w-full"
            onContextMenu={(e) => e.preventDefault()} onError={(e) => renew(e.currentTarget.currentTime)} />
        ) : kind === "image" ? (
          // eslint-disable-next-line @next/next/no-img-element
          <img key={file.id} src={src} alt="" draggable={false} className="h-full w-full object-contain"
            onContextMenu={(e) => e.preventDefault()} onError={() => renew(0)} />
        ) : (
          <audio key={file.id} src={src} controls controlsList="nodownload" preload="metadata" className="w-[90%]"
            onError={(e) => renew(e.currentTarget.currentTime)} />
        )}
      </div>
      <div className="flex flex-col gap-[var(--s-3)] p-[var(--s-4)] sm:flex-row sm:items-center sm:justify-between">
        <div className="flex min-w-0 flex-col gap-[var(--s-1)]">
          <span className="ltr mono truncate text-start text-[length:var(--t-lg)]" >{file.name}</span>
          <span className="note">
            {KIND_LABEL[kind]} · <span className="ltr mono">{bytes(file.size)}</span> · {file.original_date !== null
              ? <>נשלח <span className="ltr mono">{dateTime(file.original_date)}</span> · אורכב <span className="ltr mono">{dateTime(file.archived_at)}</span></>
              : <>אורכב <span className="ltr mono">{dateTime(file.archived_at)}</span> · תאריך מקור לא ידוע</>}
            {file.duration !== null && <> · <span className="ltr mono">{clock(file.duration)}</span></>}
            {file.width !== null && file.height !== null && <> · <span className="ltr mono">{file.width}×{file.height}</span></>}
            {file.source_msg_id !== null && <> · הודעה <span className="ltr mono">{count(file.source_msg_id)}</span>
              {file.source_chat !== null && <> בצ׳אט <span className="ltr mono">{file.source_chat}</span></>}</>}
          </span>
        </div>
        <div className="flex flex-col gap-[var(--s-1)] sm:items-end">
          <button type="button" className="key key-accent" onClick={download} disabled={saving}>
            {saving ? "מכין הורדה…" : "הורדה"}
          </button>
          <span className="note">הקובץ נשאר בארכיון. רק העותק המוגש להורדה זמני, נשלח פעם אחת ואינו נשמר בשרת.</span>
        </div>
      </div>
    </section>
  );
}

export default function Library({ config, filesDone }: { config: ApiConfig; filesDone: number }) {
  const [files, setFiles] = useState<ArchivedFile[]>([]);
  const [total, setTotal] = useState<number | null>(null);
  const [nextOffset, setNextOffset] = useState<number | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [filter, setFilter] = useState<Filter>("all");

  const loadFirst = useCallback(() => {
    getFiles(config, 0, PAGE)
      .then((page) => {
        setTotal(page.total);
        setError(null);
        // Merge the newest page in front, keeping any older pages already loaded.
        setFiles((current) => {
          const fresh = new Set(page.files.map((f) => f.id));
          const older = current.filter((f) => !fresh.has(f.id));
          return current.length > page.files.length ? [...page.files, ...older] : page.files;
        });
        setNextOffset((current) => (current === null || current <= PAGE ? page.next_offset : current));
      })
      .catch((err: Error) => setError(err.message));
  }, [config]);

  // Reload the newest page whenever the run reports another finished file.
  useEffect(() => {
    loadFirst();
  }, [loadFirst, filesDone]);

  async function loadMore() {
    if (nextOffset === null) return;
    setBusy(true);
    try {
      const page = await getFiles(config, nextOffset, PAGE);
      setTotal(page.total);
      setFiles((current) => {
        const seen = new Set(current.map((f) => f.id));
        return [...current, ...page.files.filter((f) => !seen.has(f.id))];
      });
      setNextOffset(page.next_offset);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  const counts = useMemo(() => {
    const c: Record<Filter, number> = { all: files.length, image: 0, video: 0, other: 0 };
    for (const f of files) {
      const k = mediaKind(f.type);
      if (k === "image") c.image += 1;
      else if (k === "video") c.video += 1;
      else c.other += 1;
    }
    return c;
  }, [files]);

  const groups = useMemo(() => {
    const map = new Map<string, ArchivedFile[]>();
    for (const f of files) {
      if (!matches(filter, mediaKind(f.type))) continue;
      const key = monthKey(f.archived_at);
      const list = map.get(key);
      if (list) list.push(f);
      else map.set(key, [f]);
    }
    return [...map.entries()];
  }, [files, filter]);

  const selected = files.find((f) => f.id === selectedId) ?? null;
  const loadedAll = total !== null && files.length >= total;

  return (
    <div className="flex flex-col gap-[var(--s-4)]">
      <Viewer config={config} file={selected} />

      <section className="panel flex flex-col gap-[var(--s-4)]" aria-labelledby="lib-h">
        <div className="flex flex-col gap-[var(--s-3)] sm:flex-row sm:items-center sm:justify-between">
          <div className="flex min-w-0 flex-col gap-[var(--s-1)]">
            <h2 id="lib-h" className="text-[length:var(--t-xl)] font-bold">ספרייה</h2>
            <p className="note">
              {total === null
                ? "טוען את רשימת הקבצים..."
                : <><span className="ltr mono">{count(total)}</span> קבצים בארכיון{!loadedAll && <>, מוצגים <span className="ltr mono">{count(files.length)}</span> החדשים</>}</>}
            </p>
          </div>
          <div className="well seg w-full sm:w-auto" role="group" aria-label="סינון לפי סוג">
            {FILTERS.map((f) => (
              <button key={f.key} type="button" aria-pressed={filter === f.key} onClick={() => setFilter(f.key)}>
                {f.label}
                <span className="ltr mono text-[length:var(--t-xs)] text-[var(--ink-3)]">{counts[f.key]}</span>
              </button>
            ))}
          </div>
        </div>

        {error && <p role="alert" className="err">{error}</p>}
        {total === 0 && <p className="note">הארכיון עדיין ריק. קבצים יופיעו כאן מיד אחרי שהריצה הראשונה תשמור אותם.</p>}
        {total !== null && total > 0 && groups.length === 0 && <p className="note">אין קבצים מהסוג הזה בין הקבצים שנטענו.</p>}

        {groups.map(([key, list]) => (
          <div key={key} className="flex flex-col gap-[var(--s-3)]">
            <div className="flex items-baseline justify-between gap-[var(--s-3)] border-b border-[var(--hair)] pb-[var(--s-2)]">
              <h3 className="text-[length:var(--t-lg)] font-bold">{monthLabel(key)}</h3>
              <span className="note">
                <span className="ltr mono">{list.length}</span> קבצים
              </span>
            </div>
            <ul className="grid grid-cols-2 gap-[var(--s-3)] md:grid-cols-3 xl:grid-cols-4">
              {list.map((file) => {
                const kind = mediaKind(file.type);
                return (
                  <li key={file.id} className="min-w-0">
                    <button
                      type="button"
                      className="tile w-full"
                      aria-pressed={file.id === selectedId}
                      onClick={() => {
                        setSelectedId(file.id);
                        document.getElementById("viewer")?.scrollIntoView({ block: "start", behavior: "auto" });
                      }}
                    >
                      <Thumb file={file} />
                      <span className="flex min-w-0 flex-col gap-[var(--s-0)] p-[var(--s-2)]">
                        <span className="ltr mono truncate text-start text-[length:var(--t-sm)]" >{file.name}</span>
                        <span className="flex items-baseline justify-between gap-[var(--s-2)] text-[length:var(--t-xs)] text-[var(--ink-2)]">
                          <span>{KIND_LABEL[kind]}</span>
                          <span className="ltr mono">{bytes(file.size)}</span>
                        </span>
                      </span>
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>
        ))}

        {nextOffset !== null && (
          <button type="button" className="key self-stretch sm:self-start" disabled={busy} onClick={loadMore}>
            {busy ? "טוען..." : "טען קבצים ישנים יותר"}
          </button>
        )}
      </section>
    </div>
  );
}
