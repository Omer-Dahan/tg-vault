"use client";

import { useEffect, useState } from "react";
import { type JobRecord, type StateResponse, getState, readApiConfig } from "@/lib/api";
import Sidebar from "@/components/Sidebar";
import JobPanel from "@/components/JobPanel";
import LiveState from "@/components/LiveState";

export default function Home() {
  const [config] = useState(() => readApiConfig());
  const [job, setJob] = useState<JobRecord | null>(null);

  useEffect(() => {
    getState(config)
      .then((snapshot) => setJob(snapshot.job))
      .catch(() => undefined);
  }, [config]);

  function handleSnapshot(snapshot: StateResponse) {
    setJob(snapshot.job);
  }

  return (
    <div className="flex h-screen overflow-hidden">
      <Sidebar config={config} />
      <main className="flex min-w-0 flex-1 flex-col">
        <JobPanel config={config} job={job} onJobChange={setJob} />
        <div className="flex-1" />
        <LiveState config={config} onSnapshot={handleSnapshot} />
      </main>
    </div>
  );
}
