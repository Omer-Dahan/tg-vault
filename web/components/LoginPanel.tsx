"use client";

import { useState } from "react";
import {
  type ApiConfig,
  type LoginStatus,
  loginCode,
  loginPassword,
  loginStart,
} from "@/lib/api";

export default function LoginPanel({
  config,
  onLoggedIn,
}: {
  config: ApiConfig;
  onLoggedIn?: () => void;
}) {
  const [step, setStep] = useState<"phone" | "code" | "password" | "done">("phone");
  const [name, setName] = useState("");
  const [phone, setPhone] = useState("");
  const [code, setCode] = useState("");
  const [password, setPassword] = useState("");
  const [loginId, setLoginId] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  function applyStatus(status: LoginStatus) {
    if (status === "code_sent") setStep("code");
    else if (status === "password_needed") setStep("password");
    else {
      setStep("done");
      onLoggedIn?.();
    }
  }

  async function handleStart() {
    setBusy(true);
    setError(null);
    try {
      const res = await loginStart(config, { name, phone });
      setLoginId(res.login_id);
      applyStatus(res.status);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  async function handleCode() {
    if (!loginId) return;
    setBusy(true);
    setError(null);
    try {
      const res = await loginCode(config, { login_id: loginId, code });
      applyStatus(res.status);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  async function handlePassword() {
    if (!loginId) return;
    setBusy(true);
    setError(null);
    try {
      const res = await loginPassword(config, { login_id: loginId, password });
      applyStatus(res.status);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  function reset() {
    setStep("phone");
    setName("");
    setPhone("");
    setCode("");
    setPassword("");
    setLoginId(null);
    setError(null);
  }

  return (
    <section className="border-b border-[var(--border)] p-4">
      <h2 className="mb-3 text-xs font-semibold tracking-wide text-[var(--text-muted)]">
        {onLoggedIn ? "התחברות לטלגרם" : "הוספת חשבון"}
      </h2>

      {step === "phone" && (
        <div className="flex flex-col gap-2">
          <input
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="שם לחשבון"
          />
          <input
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={phone}
            onChange={(e) => setPhone(e.target.value)}
            placeholder="+972500000000"
            dir="ltr"
          />
          <button
            type="button"
            disabled={busy || !name || !phone}
            onClick={handleStart}
            className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            שלח קוד
          </button>
        </div>
      )}

      {step === "code" && (
        <div className="flex flex-col gap-2">
          <input
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={code}
            onChange={(e) => setCode(e.target.value)}
            placeholder="קוד מטלגרם"
            dir="ltr"
            inputMode="numeric"
            autoComplete="one-time-code"
          />
          <button
            type="button"
            disabled={busy || !code}
            onClick={handleCode}
            className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            אשר קוד
          </button>
        </div>
      )}

      {step === "password" && (
        <div className="flex flex-col gap-2">
          <input
            type="password"
            className="min-h-11 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2 text-sm text-[var(--text)] outline-none focus:border-[var(--accent)]"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            placeholder="סיסמת אימות דו-שלבי"
          />
          <button
            type="button"
            disabled={busy || !password}
            onClick={handlePassword}
            className="min-h-11 rounded-md border border-[var(--accent)] bg-[var(--accent)] px-4 py-2 text-sm font-medium text-[#0b1310] transition-colors hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
          >
            אשר סיסמה
          </button>
        </div>
      )}

      {step === "done" && (
        <div className="flex flex-col gap-2">
          <p className="text-sm text-[var(--accent)]">החשבון חובר בהצלחה</p>
          <button
            type="button"
            onClick={reset}
            className="min-h-11 rounded-md border border-[var(--border)] px-4 py-2 text-sm font-medium text-[var(--text)] transition-colors hover:bg-[var(--panel-raised)]"
          >
            הוסף חשבון נוסף
          </button>
        </div>
      )}

      {error && <p role="alert" className="mt-2 break-words text-sm text-[var(--danger)]">{error}</p>}
    </section>
  );
}
