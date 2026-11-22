"use client";

import { useEffect, useState } from "react";
import { type JobRecord, type StateResponse, getInitStatus, getState, readApiConfig } from "@/lib/api";
import Sidebar from "@/components/Sidebar";
import JobPanel from "@/components/JobPanel";
import SettingsPanel from "@/components/SettingsPanel";
import LiveState from "@/components/LiveState";
import InitPanel from "@/components/InitPanel";
import UnlockPanel from "@/components/UnlockPanel";

export default function Home() {
  const [config] = useState(() => readApiConfig());
  const [job, setJob] = useState<JobRecord | null>(null);
  const [sourceChat, setSourceChat] = useState("");
  const [initialized, setInitialized] = useState<boolean | null>(null);
  const [unlocked, setUnlocked] = useState<boolean | null>(null);

  useEffect(() => {
    getInitStatus(config)
      .then((status) => setInitialized(status.initialized))
      .catch(() => setInitialized(true));
  }, [config]);

  function refreshState() {
    getState(config)
      .then((snapshot) => {
        setJob(snapshot.job);
        setUnlocked(snapshot.unlocked);
      })
      .catch(() => undefined);
  }

  useEffect(() => {
    if (!initialized) return;
    refreshState();
  }, [config, initialized]);

  function handleSnapshot(snapshot: StateResponse) {
    setJob(snapshot.job);
  }

  if (initialized === false) {
    return (
      <div className="flex h-screen items-center justify-center overflow-y-auto">
        <InitPanel config={config} onInitialized={() => setInitialized(true)} />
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

  return (
    <div className="flex h-screen flex-col overflow-y-auto md:flex-row md:overflow-hidden">
      <Sidebar config={config} onPick={(dialog) => setSourceChat(String(dialog.id))} />
      <main className="flex min-w-0 w-full flex-1 flex-col">
        <JobPanel
          config={config}
          job={job}
          onJobChange={setJob}
          sourceChat={sourceChat}
          onSourceChatChange={setSourceChat}
        />
        <SettingsPanel config={config} />
        <div className="flex-1" />
        <LiveState config={config} onSnapshot={handleSnapshot} />
      </main>
    </div>
  );
}
