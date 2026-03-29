"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function RiskLabPage() {
  const [symbols, setSymbols] = useState("AAPL,MSFT,NVDA");
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const run = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.portfolioRisk(symbols);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Risk request failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="flex flex-col gap-3.5">
      <Topbar
        title="Risk Lab"
        subtitle="Portfolio risk decomposition and diagnostics"
        right={error ? <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</span> : null}
      />
      <Panel title="Run Risk Model">
        <div className="mb-2.5 flex flex-wrap gap-2">
          <input className="min-w-[220px] flex-1 rounded-lg border border-(--border) bg-white px-2.5 py-2" value={symbols} onChange={(e) => setSymbols(e.target.value.toUpperCase())} />
          <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105 disabled:cursor-not-allowed disabled:opacity-60" onClick={run} disabled={loading}>{loading ? "Running" : "Run"}</button>
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
