"use client";

import { useEffect, useMemo, useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { MultiChartGrid } from "@/components/charts/MultiChartGrid";
import { endpoints } from "@/lib/api/endpoints";
import { toChartData } from "@/lib/utils/format";

export function MarketScreenerPage() {
  const [exchange, setExchange] = useState("NASDAQ");
  const [limit, setLimit] = useState(20);
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.screener(exchange, limit);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Screener failed");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  const chartData = useMemo(() => {
    if (Array.isArray(payload)) return toChartData(payload);
    if (payload && typeof payload === "object") {
      const rec = payload as Record<string, unknown>;
      const rows = Array.isArray(rec.results) ? rec.results : Array.isArray(rec.data) ? rec.data : null;
      return toChartData(rows);
    }
    return toChartData(null);
  }, [payload]);

  return (
    <div className="page-stack">
      <Topbar title="Market Screener" subtitle="Quant ranking and scan console for US and India universes" />
      <Panel title="Run Screener">
        <div className="control-row">
          <select className="select" value={exchange} onChange={(e) => setExchange(e.target.value)}>
            <option value="NASDAQ">NASDAQ</option>
            <option value="NSE">NSE</option>
            <option value="BSE">BSE</option>
          </select>
          <input className="input" type="number" min={5} max={100} value={limit} onChange={(e) => setLimit(Number(e.target.value) || 20)} />
          <button className="button" onClick={load} disabled={loading}>{loading ? "Running" : "Refresh"}</button>
          {error ? <span className="badge">{error}</span> : null}
        </div>
      </Panel>

      <MultiChartGrid data={chartData} />

      <Panel title="Screener Raw Response">
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
