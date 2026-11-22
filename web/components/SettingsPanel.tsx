"use client";

import { useEffect, useState } from "react";
import {
  type ApiConfig,
  type SettingsResponse,
  getSettings,
  getUsage,
  putSettings,
} from "@/lib/api";

const GIB = 1024 ** 3;

function toForm(settings: SettingsResponse) {
  return {
    delay_min_s: String(settings.delay_min_s),
    delay_max_s: String(settings.delay_max_s),
    bytes_per_day_gib: String(Math.round((settings.bytes_per_day / GIB) * 100) / 100),
    messages_per_day: String(settings.messages_per_day),
    window_enabled: settings.window_enabled,
    window_start: settings.window_start,
    window_end: settings.window_end,
    flood_wait_max_s: String(settings.flood_wait_max_s),
    on_peer_flood: settings.on_peer_flood,
  };
}

type FormState = ReturnType<typeof toForm>;

export default function SettingsPanel({ config }: { config: ApiConfig }) {
  const [settings, setSettings] = useState<SettingsResponse | null>(null);
  const [form, setForm] = useState<FormState | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);

  useEffect(() => {
    getSettings(config)
      .then((result) => {
        setSettings(result);
        setForm(toForm(result));
      })
      .catch((err) => setError(err instanceof Error ? err.message : String(err)));
  }, [config]);

  useEffect(() => {
    let cancelled = false;

    async function refreshUsage() {
      try {
        const { usage_today } = await getUsage(config);
        if (!cancelled) {
          setSettings((current) => current && { ...current, usage_today });
        }
      } catch {
        // Keep the last successful reading until the next refresh.
      }
    }

    const interval = setInterval(refreshUsage, 15000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [config]);

  if (form === null || settings === null) {
    return (
      <section className="w-full border-b border-[var(--border)] bg-[var(--panel)] p-4 md:p-6" dir="rtl">
        <h2 className="text-lg font-semibold text-[var(--text)]">הגדרות</h2>
      </section>
    );
  }

  function update<K extends keyof FormState>(key: K, value: FormState[K]) {
    setForm((prev) => (prev ? { ...prev, [key]: value } : prev));
    setSaved(false);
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
        messages_per_day: Number(form.messages_per_day),
        window_enabled: form.window_enabled,
        window_start: form.window_start,
        window_end: form.window_end,
        flood_wait_max_s: Number(form.flood_wait_max_s),
        on_peer_flood: form.on_peer_flood,
      });
      setSettings(result);
      setForm(toForm(result));
      setSaved(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  const usedGb = Math.round((settings.usage_today.bytes / GIB) * 100) / 100;
  const quotaGb = Math.round((settings.bytes_per_day / GIB) * 100) / 100;

  return (
    <section className="flex w-full flex-col gap-4 border-b border-[var(--border)] bg-[var(--panel)] p-4 md:p-6" dir="rtl">
      <h2 className="text-lg font-semibold text-[var(--text)]">הגדרות</h2>

      <p className="text-sm text-[var(--text-muted)]">
        היום: {usedGb} GB, {settings.usage_today.messages} הודעות מתוך {quotaGb} GB /{" "}
        {settings.messages_per_day} הודעות
      </p>

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
        <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
          השהיה מזערית (שניות)
          <input
            type="number"
            min={0.5}
            max={120}
            step={0.5}
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.delay_min_s}
            onChange={(e) => update("delay_min_s", e.target.value)}
            dir="ltr"
          />
        </label>
        <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
          השהיה מרבית (שניות)
          <input
            type="number"
            min={0.5}
            max={120}
            step={0.5}
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.delay_max_s}
            onChange={(e) => update("delay_max_s", e.target.value)}
            dir="ltr"
          />
        </label>
        <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
          מכסת נתונים יומית (GiB)
          <input
            type="number"
            min={1}
            max={200}
            step={1}
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.bytes_per_day_gib}
            onChange={(e) => update("bytes_per_day_gib", e.target.value)}
            dir="ltr"
          />
        </label>
        <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
          מכסת הודעות יומית
          <input
            type="number"
            min={50}
            max={20000}
            step={1}
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.messages_per_day}
            onChange={(e) => update("messages_per_day", e.target.value)}
            dir="ltr"
          />
        </label>
        <label className="flex flex-col gap-1 text-xs text-[var(--text-muted)]">
          זמן המתנה מרבי לפלוד (שניות)
          <input
            type="number"
            min={10}
            max={3600}
            step={1}
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.flood_wait_max_s}
            onChange={(e) => update("flood_wait_max_s", e.target.value)}
            dir="ltr"
          />
        </label>
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <button
          type="button"
          role="switch"
          aria-checked={form.window_enabled}
          onClick={() => update("window_enabled", !form.window_enabled)}
          className={`min-h-11 rounded-md border px-4 text-sm font-medium transition-colors ${
            form.window_enabled
              ? "border-[var(--accent)] bg-[var(--accent)] text-[#0b1310]"
              : "border-[var(--border)] text-[var(--text-muted)]"
          }`}
        >
          חלון פעולה {form.window_enabled ? "פעיל" : "כבוי"}
        </button>
        <label className="flex items-center gap-2 text-xs text-[var(--text-muted)]">
          משעה
          <input
            type="time"
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.window_start}
            onChange={(e) => update("window_start", e.target.value)}
            dir="ltr"
          />
        </label>
        <label className="flex items-center gap-2 text-xs text-[var(--text-muted)]">
          עד שעה
          <input
            type="time"
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={form.window_end}
            onChange={(e) => update("window_end", e.target.value)}
            dir="ltr"
          />
        </label>
      </div>

      <div className="flex items-center gap-3">
        <button
          type="button"
          disabled={busy}
          onClick={handleSave}
          className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
        >
          שמור
        </button>
        {saved && <span className="text-xs text-[var(--accent)]">נשמר</span>}
      </div>

      {error && <p className="text-sm text-[var(--danger)]">{error}</p>}
    </section>
  );
}
