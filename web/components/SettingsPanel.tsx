"use client";

import { useEffect, useState } from "react";
import { type ApiConfig, type MediaType, type SettingsResponse, putSettings } from "@/lib/api";

const GIB = 1024 ** 3;

const MEDIA_CHOICES: { value: MediaType; label: string }[] = [
  { value: "photo", label: "תמונות" },
  { value: "video", label: "סרטונים" },
  { value: "audio", label: "שמע" },
  { value: "voice", label: "הודעות קוליות" },
  { value: "document", label: "קבצים אחרים" },
];

function toForm(settings: SettingsResponse) {
  return {
    delay_min_s: String(settings.delay_min_s),
    delay_max_s: String(settings.delay_max_s),
    bytes_per_day_gib: String(Math.round((settings.bytes_per_day / GIB) * 100) / 100),
    download_bytes_per_day_gib: String(Math.round((settings.download_bytes_per_day / GIB) * 100) / 100),
    messages_per_day: String(settings.messages_per_day),
    window_enabled: settings.window_enabled,
    window_start: settings.window_start,
    window_end: settings.window_end,
    flood_wait_max_s: String(settings.flood_wait_max_s),
    media_types: settings.media_types,
  };
}

type FormState = ReturnType<typeof toForm>;

function NumberField({
  label,
  value,
  onChange,
  min,
  max,
  step,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  min: number;
  max: number;
  step: number;
}) {
  return (
    <label className="field">
      {label}
      <input type="number" className="input mono" dir="ltr" min={min} max={max} step={step} value={value} onChange={(e) => onChange(e.target.value)} />
    </label>
  );
}

export default function SettingsPanel({
  config,
  settings,
  loadError,
  onSaved,
}: {
  config: ApiConfig;
  settings: SettingsResponse | null;
  loadError: string | null;
  onSaved: (settings: SettingsResponse) => void;
}) {
  const [open, setOpen] = useState(false);
  const [form, setForm] = useState<FormState | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);

  useEffect(() => {
    if (settings && form === null) setForm(toForm(settings));
  }, [settings, form]);

  function update<K extends keyof FormState>(key: K, value: FormState[K]) {
    setForm((prev) => (prev ? { ...prev, [key]: value } : prev));
    setSaved(false);
  }

  function toggleMedia(kind: MediaType) {
    if (form === null) return;
    const next = form.media_types.includes(kind)
      ? form.media_types.filter((k) => k !== kind)
      : [...form.media_types, kind];
    update("media_types", next);
  }

  async function handleSave() {
    if (form === null) return;
    setBusy(true);
    setError(null);
    try {
      const result = await putSettings(config, {
        delay_min_s: Number(form.delay_min_s),
        delay_max_s: Number(form.delay_max_s),
        bytes_per_day: Math.round(Number(form.bytes_per_day_gib) * GIB),
        download_bytes_per_day: Math.round(Number(form.download_bytes_per_day_gib) * GIB),
        messages_per_day: Number(form.messages_per_day),
        window_enabled: form.window_enabled,
        window_start: form.window_start,
        window_end: form.window_end,
        flood_wait_max_s: Number(form.flood_wait_max_s),
        media_types: form.media_types,
      });
      onSaved(result);
      setForm(toForm(result));
      setSaved(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <section className="panel flex flex-col gap-[var(--s-3)]" aria-labelledby="set-h">
      <div className="ph !mb-0">
        <h2 id="set-h">הגדרות</h2>
        <span className="note">שינוי חל מהקובץ הבא</span>
      </div>

      {loadError && <p role="alert" className="err">{loadError}</p>}

      {settings && (
        <button
          type="button"
          className="key min-h-[var(--key-m)] w-full !justify-between gap-[var(--s-3)] text-start"
          aria-expanded={open}
          aria-controls="settings-form"
          onClick={() => setOpen((v) => !v)}
        >
          <span className="flex min-w-0 flex-col gap-[var(--s-1)]">
            <span>קצב, מכסה וחלון ריצה</span>
            <span className="note truncate">
              <span className="ltr mono">{settings.delay_min_s}-{settings.delay_max_s}</span> שנ׳ בין הודעות,{" "}
              <span className="ltr mono">{Math.round((settings.bytes_per_day / GIB) * 100) / 100} GiB</span> ביום
            </span>
          </span>
          <span aria-hidden className="text-[var(--ink-2)]">{open ? "−" : "+"}</span>
        </button>
      )}

      {open && form && (
        <div id="settings-form" className="flex flex-col gap-[var(--s-3)]">
          <div className="grid grid-cols-1 gap-[var(--s-3)] sm:grid-cols-2">
            <NumberField label="השהיה מזערית (שניות)" value={form.delay_min_s} onChange={(v) => update("delay_min_s", v)} min={0.5} max={120} step={0.5} />
            <NumberField label="השהיה מרבית (שניות)" value={form.delay_max_s} onChange={(v) => update("delay_max_s", v)} min={0.5} max={120} step={0.5} />
            <NumberField label="מכסת נתונים יומית (GiB)" value={form.bytes_per_day_gib} onChange={(v) => update("bytes_per_day_gib", v)} min={1} max={200} step={1} />
            <NumberField label="מכסת הורדות יומית (GiB)" value={form.download_bytes_per_day_gib} onChange={(v) => update("download_bytes_per_day_gib", v)} min={1} max={200} step={1} />
            <NumberField label="מכסת הודעות יומית" value={form.messages_per_day} onChange={(v) => update("messages_per_day", v)} min={50} max={20000} step={1} />
            <NumberField label="המתנה מרבית לחסימת קצב (שניות)" value={form.flood_wait_max_s} onChange={(v) => update("flood_wait_max_s", v)} min={10} max={3600} step={1} />
          </div>

          <div className="flex flex-col gap-[var(--s-2)]">
            <span className="note">סוגי מדיה לארכוב</span>
            <div className="flex flex-wrap gap-[var(--s-2)]" role="group" aria-label="סוגי מדיה לארכוב">
              {MEDIA_CHOICES.map((choice) => (
                <button
                  key={choice.value}
                  type="button"
                  className="key choice min-h-[var(--key-m)]"
                  aria-pressed={form.media_types.includes(choice.value)}
                  onClick={() => toggleMedia(choice.value)}
                >
                  {choice.label}
                </button>
              ))}
            </div>
            {form.media_types.length === 0 && <span role="alert" className="err">יש לבחור לפחות סוג אחד</span>}
          </div>

          <div className="well seg" role="group" aria-label="חלון ריצה">
            <button type="button" aria-pressed={!form.window_enabled} onClick={() => update("window_enabled", false)}>
              ריצה בכל שעה
            </button>
            <button type="button" aria-pressed={form.window_enabled} onClick={() => update("window_enabled", true)}>
              רק בחלון שעות
            </button>
          </div>
          {form.window_enabled && (
            <div className="grid grid-cols-2 gap-[var(--s-3)]">
              <label className="field">
                משעה
                <input type="time" className="input mono" dir="ltr" value={form.window_start} onChange={(e) => update("window_start", e.target.value)} />
              </label>
              <label className="field">
                עד שעה
                <input type="time" className="input mono" dir="ltr" value={form.window_end} onChange={(e) => update("window_end", e.target.value)} />
              </label>
            </div>
          )}

          <div className="flex flex-wrap items-center gap-[var(--s-3)]">
            <button type="button" className="key key-accent" disabled={busy || form.media_types.length === 0} onClick={handleSave}>
              {busy ? "שומר..." : "שמור הגדרות"}
            </button>
            {saved && <span role="status" className="note">נשמר</span>}
          </div>
          {error && <p role="alert" className="err">{error}</p>}
        </div>
      )}
    </section>
  );
}
