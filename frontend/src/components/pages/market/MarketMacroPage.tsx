"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function MarketMacroPage() {
  const [market, setMarket] = useState("NASDAQ");
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.macroRegime(market);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Macro regime request failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="flex flex-col gap-3.5">
      <Topbar title="Macro Console" subtitle="Regime intelligence layer for tactical and strategic positioning" />
      <Panel title="Macro Regime">
        <div className="mb-2.5 flex flex-wrap gap-2">
          <select className="rounded-lg border border-(--border) bg-white px-2.5 py-2" value={market} onChange={(e) => setMarket(e.target.value)}>
            <option value="NASDAQ">NASDAQ</option>
            <option value="NSE">NSE</option>
            <option value="BSE">BSE</option>
            <option value="CRYPTO">CRYPTO</option>
          </select>
          <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105 disabled:cursor-not-allowed disabled:opacity-60" onClick={load} disabled={loading}>{loading ? "Running" : "Load Regime"}</button>
          {error ? <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</span> : null}
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
