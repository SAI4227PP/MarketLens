"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function DecayLabPage() {
  const [factor, setFactor] = useState("quality");
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const run = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.backtestDecay(factor);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Decay request failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="flex flex-col gap-3.5">
      <Topbar
        title="Decay Lab"
        subtitle="Factor persistence and alpha durability analysis"
        right={error ? <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</span> : null}
      />
      <Panel title="Run Decay Analysis">
        <div className="mb-2.5 flex flex-wrap gap-2">
          <input className="rounded-lg border border-(--border) bg-white px-2.5 py-2" value={factor} onChange={(e) => setFactor(e.target.value)} />
          <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105 disabled:cursor-not-allowed disabled:opacity-60" onClick={run} disabled={loading}>{loading ? "Running" : "Run"}</button>
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
