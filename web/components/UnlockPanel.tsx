"use client";

import { useState } from "react";
import { type ApiConfig, unlockVault } from "@/lib/api";

export default function UnlockPanel({
  config,
  onUnlocked,
}: {
  config: ApiConfig;
  onUnlocked: () => void;
}) {
  const [passphrase, setPassphrase] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function handleUnlock() {
    setError(null);
    setBusy(true);
    try {
      await unlockVault(config, { passphrase });
      onUnlocked();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div dir="rtl" className="mx-auto flex w-full max-w-md flex-col gap-3 p-6">
      <h1 className="text-lg font-semibold text-[var(--text)]">פתיחת הכספת</h1>
      <p className="text-sm text-[var(--text-muted)]">
        השרת הופעל מחדש ואינו זוכר את הסיסמה; יש להזין אותה כדי להמשיך.
      </p>

      <input
        type="password"
        className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
        value={passphrase}
        onChange={(e) => setPassphrase(e.target.value)}
        placeholder="סיסמת הכספת"
        onKeyDown={(e) => {
          if (e.key === "Enter") handleUnlock();
        }}
      />

      <button
        type="button"
        disabled={busy}
        onClick={handleUnlock}
        className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
      >
        פתח
      </button>

      {error && <p role="alert" className="break-words text-sm text-[var(--danger)]">{error}</p>}
    </div>
  );
}
