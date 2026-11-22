"use client";

import { useState } from "react";
import { type ApiConfig, unlockVault } from "@/lib/api";

/** The locked state is a screen of its own, not a modal over a half-working panel. */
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
    <form
      className="panel flex w-full max-w-md flex-col gap-[var(--s-4)] !p-[var(--s-5)]"
      onSubmit={(e) => {
        e.preventDefault();
        if (passphrase) handleUnlock();
      }}
    >
      <div className="flex items-center gap-[var(--s-3)]">
        <span className="lamp" data-on="ink" aria-hidden />
        <h1 className="text-[length:var(--t-xl)] font-bold">הכספת נעולה</h1>
      </div>
      <p className="note">
        השרת הופעל מחדש ואינו שומר את הסיסמה בזיכרון. הזן אותה כדי לחזור לריצות ולספרייה.
      </p>
      <label className="field">
        סיסמת הכספת
        <input
          type="password"
          className="input"
          autoComplete="current-password"
          value={passphrase}
          onChange={(e) => setPassphrase(e.target.value)}
        />
      </label>
      <button type="submit" className="key key-accent key-l" disabled={busy || passphrase === ""}>
        {busy ? "פותח..." : "פתח את הכספת"}
      </button>
      {error ? (
        <p role="alert" className="err">{error}</p>
      ) : passphrase === "" ? (
        <p className="note">הכפתור יופעל אחרי הזנת הסיסמה.</p>
      ) : null}
    </form>
  );
}
