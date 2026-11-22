"use client";

import { useCallback, useEffect, useState } from "react";
import {
  type JobRecord,
  type SettingsResponse,
  type UsageResponse,
  getInitStatus,
  getSettings,
  getState,
  getUsage,
  getVault,
  readApiConfig,
} from "@/lib/api";
import { phaseOf } from "@/lib/format";
import { useLive } from "@/lib/useLive";
import TopBar from "@/components/TopBar";
import RunPanel from "@/components/RunPanel";
import { NowPanel, NumbersPanel, QuotaPanel } from "@/components/Telemetry";
import SettingsPanel from "@/components/SettingsPanel";
import LogPanel from "@/components/LogPanel";
import Library from "@/components/Library";
import InitPanel from "@/components/InitPanel";
import UnlockPanel from "@/components/UnlockPanel";
import LoginPanel from "@/components/LoginPanel";

function Centered({ children }: { children: React.ReactNode }) {
  return <div className="flex min-h-dvh items-center justify-center p-[var(--s-4)]">{children}</div>;
}

export default function Home() {
  const [config] = useState(() => readApiConfig());
  const live = useLive(config);
  const [job, setJob] = useState<JobRecord | null>(null);
  const [defaultTarget, setDefaultTarget] = useState("");
  const [initialized, setInitialized] = useState<boolean | null>(null);
  const [hasSession, setHasSession] = useState<boolean | null>(null);
  const [unlocked, setUnlocked] = useState<boolean | null>(null);
  const [settings, setSettings] = useState<SettingsResponse | null>(null);
  const [settingsError, setSettingsError] = useState<string | null>(null);
  const [usage, setUsage] = useState<UsageResponse | null>(null);

  const refreshSession = useCallback(() => {
    getInitStatus(config)
      .then((status) => {
        setInitialized(status.initialized);
        setHasSession(status.has_session);
      })
      .catch(() => setInitialized((current) => current ?? true));
  }, [config]);

  useEffect(() => {
    refreshSession();
    const interval = setInterval(refreshSession, 3000);
    return () => clearInterval(interval);
  }, [refreshSession]);

  const refreshState = useCallback(() => {
    getState(config)
      .then((snapshot) => {
        setJob(snapshot.job);
        setUnlocked(snapshot.unlocked);
      })
      .catch(() => undefined);
  }, [config]);

  useEffect(() => {
    if (initialized) refreshState();
  }, [refreshState, initialized, hasSession]);

  // Every server-sent frame is the source of truth for the job and the lock.
  const snapshot = live.snapshot;
  useEffect(() => {
    if (!snapshot) return;
    setJob(snapshot.job);
    setUnlocked(snapshot.unlocked);
    if (snapshot.job?.status === "session_expired") refreshSession();
  }, [snapshot, refreshSession]);

  const ready = initialized === true && unlocked === true && hasSession === true;

  useEffect(() => {
    if (!ready) return;
    getVault(config)
      .then((vault) => {
        if (vault.target_channel !== null) setDefaultTarget(String(vault.target_channel));
      })
      .catch(() => undefined);
    getSettings(config)
      .then((result) => {
        setSettings(result);
        setSettingsError(null);
      })
      .catch((err: Error) => setSettingsError(err.message));
  }, [config, ready]);

  const running = job?.status === "running" || job?.status === "stopping";

  useEffect(() => {
    if (!ready) return;
    let cancelled = false;
    const load = () =>
      getUsage(config)
        .then((result) => {
          if (!cancelled) setUsage(result);
        })
        .catch(() => undefined);
    load();
    const interval = setInterval(load, running ? 5000 : 30000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [config, ready, running]);

  if (initialized === false) {
    return (
      <Centered>
        <div className="panel w-full max-w-md !p-0">
          <InitPanel
            config={config}
            onInitialized={() => {
              window.localStorage.removeItem("tgvault_form");
              setInitialized(true);
            }}
          />
        </div>
      </Centered>
    );
  }

  if (initialized === null || unlocked === null) {
    return (
      <Centered>
        <p className="note">מתחבר לשרת...</p>
      </Centered>
    );
  }

  if (unlocked === false) {
    return (
      <Centered>
        <UnlockPanel config={config} onUnlocked={refreshState} />
      </Centered>
    );
  }

  if (hasSession === false) {
    return (
      <Centered>
        <div className="panel w-full max-w-md !p-0">
          {job?.status === "session_expired" && job.error && (
            <p role="status" className="err px-[var(--s-4)] pt-[var(--s-4)]">{job.error}</p>
          )}
          <LoginPanel config={config} onLoggedIn={refreshSession} />
        </div>
      </Centered>
    );
  }

  const activity = snapshot?.activity;

  return (
    <div className="min-h-dvh overflow-x-clip">
      <TopBar phase={phaseOf(unlocked, job?.status)} connected={live.connected} />
      <main className="mx-auto grid max-w-[1440px] grid-cols-1 gap-[var(--s-4)] p-[var(--s-3)] sm:p-[var(--s-4)] lg:grid-cols-[minmax(0,1fr)_minmax(0,1.45fr)] lg:gap-[var(--s-5)] lg:p-[var(--s-6)] xl:grid-cols-[440px_minmax(0,1fr)]">
        <div className="flex min-w-0 flex-col gap-[var(--s-4)]">
          <RunPanel config={config} job={job} onJobChange={setJob} defaultTarget={defaultTarget} />
          <NowPanel activity={activity} running={running} />
          <NumbersPanel activity={activity} job={job} rate={live.rate} />
          <QuotaPanel usage={usage} settings={settings} />
          <SettingsPanel config={config} settings={settings} loadError={settingsError} onSaved={setSettings} />
        </div>
        <div className="flex min-w-0 flex-col gap-[var(--s-4)]">
          <Library config={config} filesDone={activity?.files_done ?? 0} />
          <LogPanel config={config} running={running} />
        </div>
      </main>
    </div>
  );
}
