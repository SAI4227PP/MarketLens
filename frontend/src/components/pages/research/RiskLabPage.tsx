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
    <div className="page-stack">
      <Topbar title="Risk Lab" subtitle="Portfolio risk decomposition and diagnostics" right={error ? <span className="badge">{error}</span> : null} />
      <Panel title="Run Risk Model">
        <div className="control-row">
          <input className="input workbench-wide-input" value={symbols} onChange={(e) => setSymbols(e.target.value.toUpperCase())} />
          <button className="button" onClick={run} disabled={loading}>{loading ? "Running" : "Run"}</button>
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
