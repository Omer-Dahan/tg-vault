"use client";

import { useEffect, useState } from "react";
import {
  type AccountInfo,
  type ApiConfig,
  type DialogInfo,
  getAccounts,
  getDialogs,
  refreshDialogs,
} from "@/lib/api";
import LoginPanel from "@/components/LoginPanel";

function AccountRow({ account }: { account: AccountInfo }) {
  return (
    <li className="flex items-center justify-between gap-3 rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 py-2">
      <div className="flex flex-col">
        <span className="text-sm font-medium text-[var(--text)]">
          {account.id}
        </span>
        <span className="text-xs text-[var(--text-muted)]">
          {account.sent_today} / {account.daily_cap} היום
        </span>
      </div>
      <span
        className={
          "shrink-0 rounded-sm px-2 py-0.5 text-xs font-medium " +
          (account.parked
            ? "border border-[var(--warn)] text-[var(--warn)]"
            : "border border-[var(--accent)] text-[var(--accent)]")
        }
        title={account.parked_reason ?? undefined}
      >
        {account.parked ? "מושבת" : "פעיל"}
      </span>
    </li>
  );
}

function DialogBadge({ dialog }: { dialog: DialogInfo }) {
  if (dialog.is_bot) {
    return (
      <span className="shrink-0 rounded-sm border border-[var(--border)] bg-[var(--panel)] px-1.5 py-0.5 text-[10px] font-medium text-[var(--text-muted)]">
        של הבוט
      </span>
    );
  }
  if (dialog.is_mine) {
    return (
      <span className="shrink-0 rounded-sm border border-[var(--accent)] bg-[var(--panel)] px-1.5 py-0.5 text-[10px] font-medium text-[var(--accent)]">
        שלי
      </span>
    );
  }
  return null;
}

export default function Sidebar({
  config,
  onPick,
  onPickTarget,
  sourceChat,
  targetChannel,
}: {
  config: ApiConfig;
  onPick?: (dialog: DialogInfo) => void;
  onPickTarget?: (dialog: DialogInfo) => void;
  sourceChat?: string;
  targetChannel?: string;
}) {
  const [accounts, setAccounts] = useState<AccountInfo[]>([]);
  const [dialogs, setDialogs] = useState<DialogInfo[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);

  async function handleRefresh() {
    setRefreshing(true);
    try {
      const res = await refreshDialogs(config);
      setDialogs(res.dialogs);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setRefreshing(false);
    }
  }

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        const accRes = await getAccounts(config);
        if (cancelled) return;
        setAccounts(accRes.accounts);
        setError(null);
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      }
    }
    load();
    const interval = setInterval(load, 15000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [config]);

  useEffect(() => {
    let cancelled = false;
    getDialogs(config)
      .then((res) => {
        if (!cancelled) setDialogs(res.dialogs);
      })
      .catch((err) => {
        if (!cancelled) setError(err instanceof Error ? err.message : String(err));
      });
    return () => {
      cancelled = true;
    };
  }, [config]);

  return (
    <aside className="flex h-64 w-full shrink-0 flex-col border-b border-[var(--border)] bg-[var(--panel)] md:h-full md:w-80 md:border-b-0 md:border-l">
      <div className="flex-1 overflow-y-auto scrollbar-thin">
        <LoginPanel config={config} />

        <section className="border-b border-[var(--border)] p-4">
          <h2 className="mb-3 text-xs font-semibold uppercase tracking-wide text-[var(--text-muted)]">
            חשבונות
          </h2>
          <ul className="flex flex-col gap-2">
            {accounts.map((account) => (
              <AccountRow key={account.id} account={account} />
            ))}
            {accounts.length === 0 && !error && (
              <li className="text-sm text-[var(--text-muted)]">אין חשבונות</li>
            )}
          </ul>
        </section>

        <section className="border-b border-[var(--border)] p-4">
          <div className="mb-3 flex items-center justify-between gap-2">
            <h2 className="text-xs font-semibold uppercase tracking-wide text-[var(--text-muted)]">
              צ׳אטים למקור
            </h2>
            <button
              type="button"
              onClick={handleRefresh}
              disabled={refreshing}
              className="flex h-11 shrink-0 items-center justify-center rounded-md border border-[var(--border)] bg-[var(--panel-raised)] px-3 text-xs font-medium text-[var(--text)] transition-colors hover:bg-[var(--panel)] disabled:opacity-50"
            >
              {refreshing ? "מרענן…" : "רענן צ׳אטים"}
            </button>
          </div>
          <ul className="flex flex-col gap-1">
            {dialogs.map((dialog) => {
              const selected = sourceChat === String(dialog.id);
              return (
                <li key={dialog.id}>
                  <button
                    type="button"
                    onClick={() => onPick?.(dialog)}
                    className={
                      "flex w-full items-center justify-between gap-2 rounded-md px-2 py-2 text-right transition-colors hover:bg-[var(--panel-raised)] " +
                      (selected ? "bg-[var(--panel-raised)] ring-1 ring-[var(--accent)]" : "")
                    }
                  >
                    <span className="truncate text-sm text-[var(--text)]">
                      {dialog.title}
                    </span>
                    <DialogBadge dialog={dialog} />
                  </button>
                </li>
              );
            })}
            {dialogs.length === 0 && !error && (
              <li className="text-sm text-[var(--text-muted)]">אין צ׳אטים</li>
            )}
          </ul>
        </section>

        <section className="p-4">
          <h2 className="mb-3 text-xs font-semibold uppercase tracking-wide text-[var(--text-muted)]">
            ערוצי יעד
          </h2>
          <ul className="flex flex-col gap-1">
            {dialogs
              .filter((dialog) => dialog.type === "channel" && dialog.is_admin === true)
              .map((dialog) => {
                const selected = targetChannel === String(dialog.id);
                return (
                  <li key={dialog.id}>
                    <button
                      type="button"
                      onClick={() => onPickTarget?.(dialog)}
                      className={
                        "flex w-full items-center justify-between gap-2 rounded-md px-2 py-2 text-right transition-colors hover:bg-[var(--panel-raised)] " +
                        (selected ? "bg-[var(--panel-raised)] ring-1 ring-[var(--accent)]" : "")
                      }
                    >
                      <span className="truncate text-sm text-[var(--text)]">
                        {dialog.title}
                      </span>
                      <DialogBadge dialog={dialog} />
                    </button>
                  </li>
                );
              })}
            {dialogs.filter((dialog) => dialog.type === "channel" && dialog.is_admin === true)
              .length === 0 && !error && (
              <li className="text-sm text-[var(--text-muted)]">אין ערוצים שאתה מנהל בהם</li>
            )}
          </ul>
        </section>
      </div>

      {error && (
        <div className="border-t border-[var(--danger)] bg-[var(--panel-raised)] p-3 text-xs text-[var(--danger)]">
          {error}
        </div>
      )}
    </aside>
  );
}
