"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function CorrelationLabPage() {
  const [exchange, setExchange] = useState("NASDAQ");
  const [symbolA, setSymbolA] = useState("AAPL");
  const [symbolB, setSymbolB] = useState("MSFT");
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const run = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.correlation(symbolA, symbolB, exchange);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Correlation request failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="page-stack">
      <Topbar title="Correlation Lab" subtitle="Pair analytics and co-movement diagnostics" right={error ? <span className="badge">{error}</span> : null} />
      <Panel title="Run Correlation">
        <div className="control-row">
          <select className="select" value={exchange} onChange={(e) => setExchange(e.target.value)}>
            <option value="NASDAQ">NASDAQ</option>
            <option value="NSE">NSE</option>
            <option value="BSE">BSE</option>
          </select>
          <input className="input" value={symbolA} onChange={(e) => setSymbolA(e.target.value.toUpperCase())} />
          <input className="input" value={symbolB} onChange={(e) => setSymbolB(e.target.value.toUpperCase())} />
          <button className="button" onClick={run} disabled={loading}>{loading ? "Running" : "Run"}</button>
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
