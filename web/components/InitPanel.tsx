"use client";

import { useEffect, useState } from "react";
import {
  type ApiConfig,
  type DestinationKind,
  type DialogInfo,
  type ManifestDestination,
  getDialogs,
  getManifestDestinations,
  initVault,
} from "@/lib/api";

const KIND_LABEL: Record<DestinationKind, string> = {
  channel: "ערוץ",
  saved: "ההודעות השמורות שלי",
  user: "שיחה אישית",
};

export default function InitPanel({
  config,
  onInitialized,
}: {
  config: ApiConfig;
  onInitialized: () => void;
}) {
  const [passphrase, setPassphrase] = useState("");
  const [confirm, setConfirm] = useState("");
  const [targetChannel, setTargetChannel] = useState("");
  const [indexChannel, setIndexChannel] = useState("");
  const [channels, setChannels] = useState<DialogInfo[]>([]);
  const [destinations, setDestinations] = useState<ManifestDestination[]>([]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    getDialogs(config)
      .then((res) => setChannels(res.dialogs.filter((d) => d.type === "channel")))
      .catch(() => undefined);
    getManifestDestinations(config)
      .then((res) => setDestinations(res.destinations))
      .catch(() => undefined);
  }, [config]);

  const target = channels.find((c) => String(c.id) === targetChannel);
  const index = destinations.find((d) => String(d.id) === indexChannel);

  async function handleCreate() {
    setError(null);
    // The server also rejects repeats and common sequences; this is the quick check.
    if (passphrase.length < 15) {
      setError("הסיסמה חייבת להיות לפחות 15 תווים");
      return;
    }
    if (passphrase !== confirm) {
      setError("הסיסמאות אינן תואמות");
      return;
    }
    if (!targetChannel || !indexChannel) {
      setError("יש לבחור ערוץ מטרה וערוץ אינדקס");
      return;
    }
    setBusy(true);
    try {
      await initVault(config, {
        passphrase,
        target_channel: Number(targetChannel),
        index_channel: Number(indexChannel),
      });
      onInitialized();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div dir="rtl" className="mx-auto flex w-full max-w-md flex-col gap-3 p-6">
      <h1 className="text-lg font-semibold text-[var(--text)]">יצירת כספת</h1>

      <p className="well p-3 text-sm text-[var(--danger)]">
        אם הסיסמה הזו תלך לאיבוד, כל הארכיון יישאר מוצפן לצמיתות ולא ניתן לשחזור. אין דרך לאפס אותה.
      </p>

      <input
        type="password"
        className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
        value={passphrase}
        onChange={(e) => setPassphrase(e.target.value)}
        placeholder="סיסמת הכספת (15 תווים לפחות)"
      />
      <input
        type="password"
        className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
        value={confirm}
        onChange={(e) => setConfirm(e.target.value)}
        placeholder="אימות הסיסמה"
      />

      <select
        className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
        value={targetChannel}
        onChange={(e) => setTargetChannel(e.target.value)}
      >
        <option value="">ערוץ מטרה (אחסון הקבצים)</option>
        {channels.map((c) => (
          <option key={c.id} value={c.id}>
            {c.title}
          </option>
        ))}
      </select>

      <select
        className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
        value={indexChannel}
        onChange={(e) => setIndexChannel(e.target.value)}
      >
        <option value="">יעד המניפסט (האינדקס המוצפן)</option>
        {destinations.map((d) => (
          <option key={d.id} value={d.id}>
            {d.title} · {KIND_LABEL[d.kind]}
          </option>
        ))}
      </select>

      {target && index && (
        <div className="well flex flex-col gap-1 p-3 text-sm text-[var(--text)]">
          <p>
            קבצי המדיה המוצפנים יישלחו אל <strong>{target.title}</strong>.
          </p>
          <p>
            המניפסט המוצפן (שמות, גדלים ומזהי הודעות) יישלח אל <strong>{index.title}</strong>
            {" "}({KIND_LABEL[index.kind]}). השחזור יעבוד מכל אחד מהיעדים האלה, ומקובץ מניפסט מקומי.
          </p>
          {index.shared && (
            <p className="text-[var(--danger)]">
              זו שיחה עם אדם נוסף: הוא יראה שהתקבל קובץ מוצפן ויוכל להעתיק אותו, אבל בלי הסיסמה אי אפשר
              לקרוא אותו. אם תמחקו את השיחה, המניפסט יאבד משם.
            </p>
          )}
        </div>
      )}

      <button
        type="button"
        disabled={busy}
        onClick={handleCreate}
        className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
      >
        צור כספת
      </button>

      {error && <p role="alert" className="break-words text-sm text-[var(--danger)]">{error}</p>}
    </div>
  );
}
