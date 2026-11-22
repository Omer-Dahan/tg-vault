"use client";

import { useCallback, useEffect, useState } from "react";
import { type JobRecord, type StateResponse, getInitStatus, getState, getVault, readApiConfig } from "@/lib/api";
import Sidebar from "@/components/Sidebar";
import JobPanel from "@/components/JobPanel";
import SettingsPanel from "@/components/SettingsPanel";
import LiveState from "@/components/LiveState";
import LogPanel from "@/components/LogPanel";
import InitPanel from "@/components/InitPanel";
import UnlockPanel from "@/components/UnlockPanel";
import LoginPanel from "@/components/LoginPanel";

export default function Home() {
  const [config] = useState(() => readApiConfig());
  const [job, setJob] = useState<JobRecord | null>(null);
  const [sourceChat, setSourceChat] = useState("");
  const [targetChannel, setTargetChannel] = useState("");
  const [initialized, setInitialized] = useState<boolean | null>(null);
  const [hasSession, setHasSession] = useState<boolean | null>(null);
  const [unlocked, setUnlocked] = useState<boolean | null>(null);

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

  useEffect(() => {
    if (!initialized) return;
    getVault(config)
      .then((vault) => {
        if (vault.target_channel !== null) setTargetChannel(String(vault.target_channel));
      })
      .catch(() => undefined);
  }, [config, initialized]);

  const refreshState = useCallback(() => {
    getState(config)
      .then((snapshot) => {
        setJob(snapshot.job);
        setUnlocked(snapshot.unlocked);
      })
      .catch(() => undefined);
  }, [config]);

  useEffect(() => {
    if (!initialized) return;
    refreshState();
  }, [refreshState, initialized, hasSession]);

  function handleSnapshot(snapshot: StateResponse) {
    setJob(snapshot.job);
    if (snapshot.job?.status === "session_expired") refreshSession();
  }

  if (initialized === false) {
    return (
      <div className="flex h-screen items-center justify-center overflow-y-auto">
        <InitPanel
          config={config}
          onInitialized={() => {
            if (typeof window !== "undefined") {
              window.localStorage.removeItem("tgvault_form");
            }
            setInitialized(true);
          }}
        />
      </div>
    );
  }

  if (initialized === null || (initialized && unlocked === null)) {
    return <div className="h-screen" />;
  }

  if (initialized && unlocked === false) {
    return (
      <div className="flex h-screen items-center justify-center overflow-y-auto">
        <UnlockPanel config={config} onUnlocked={refreshState} />
      </div>
    );
  }

  if (hasSession === false) {
    return (
      <div className="flex h-screen items-center justify-center overflow-y-auto">
        <div className="w-full max-w-sm">
          {job?.status === "session_expired" && (
            <p role="status" className="px-4 text-sm text-[var(--danger)]">{job.error}</p>
          )}
          <LoginPanel config={config} onLoggedIn={refreshSession} />
        </div>
      </div>
    );
  }

  return (
    <div className="flex h-screen flex-col overflow-y-auto md:flex-row md:overflow-hidden">
      <Sidebar
        config={config}
        onPick={(dialog) => setSourceChat(String(dialog.id))}
        onPickTarget={(dialog) => setTargetChannel(String(dialog.id))}
        sourceChat={sourceChat}
        targetChannel={targetChannel}
      />
      <main className="flex min-w-0 w-full flex-1 flex-col">
        <JobPanel
          config={config}
          job={job}
          onJobChange={setJob}
          sourceChat={sourceChat}
          onSourceChatChange={setSourceChat}
          targetChannel={targetChannel}
          onTargetChannelChange={setTargetChannel}
        />
        <SettingsPanel config={config} />
        <LogPanel config={config} />
        <div className="flex-1" />
        <LiveState config={config} onSnapshot={handleSnapshot} />
      </main>
    </div>
  );
}
