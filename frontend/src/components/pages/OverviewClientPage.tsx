"use client";

import { useEffect, useMemo, useState } from "react";
import { motion } from "framer-motion";
import { Topbar } from "@/components/layout/Topbar";
import { StatCard } from "@/components/ui/StatCard";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { MultiChartGrid } from "@/components/charts/MultiChartGrid";
import { endpoints } from "@/lib/api/endpoints";
import { useMarketStream } from "@/lib/ws/useMarketStream";
import { formatNumber, toChartData } from "@/lib/utils/format";

export function OverviewClientPage() {
  const [health, setHealth] = useState<string>("checking");
  const [macro, setMacro] = useState<unknown>(null);
  const [screener, setScreener] = useState<unknown>(null);
  const [error, setError] = useState<string>("");
  const { latest, connected } = useMarketStream();

  useEffect(() => {
    const run = async () => {
      setError("");
      try {
        const [h, m, s] = await Promise.all([
          endpoints.health(),
          endpoints.macroRegime("NASDAQ"),
          endpoints.screener("NASDAQ", 20)
        ]);

        setHealth(typeof h === "string" ? h : "ok");
        setMacro(m);
        setScreener(s);
      } catch (err) {
        setError(err instanceof Error ? err.message : "Failed to load overview data");
      }
    };

    void run();
  }, []);

  const chartData = useMemo(() => {
    if (Array.isArray(screener)) return toChartData(screener);
    if (screener && typeof screener === "object") {
      const rec = screener as Record<string, unknown>;
      const list = Array.isArray(rec.results) ? rec.results : Array.isArray(rec.data) ? rec.data : null;
      return toChartData(list);
    }
    return toChartData(null);
  }, [screener]);

  return (
    <>
      <Topbar
        title="Overview"
        subtitle="Backend status, macro pulse, and live market stream"
        right={
          <span className="badge">
            <span className={`badge-dot ${connected ? "live" : ""}`} />
            {connected ? "Live stream connected" : "Stream disconnected"}
          </span>
        }
      />

      <motion.div className="grid" initial="hidden" animate="show" variants={{ hidden: {}, show: { transition: { staggerChildren: 0.08 } } }}>
        <div className="col-3">
          <StatCard label="API Health" value={health.toUpperCase()} note="/health" />
        </div>
        <div className="col-3">
          <StatCard label="Last Symbol" value={String((latest as Record<string, unknown> | null)?.symbol ?? "-")} note="stream tick" />
        </div>
        <div className="col-3">
          <StatCard label="Last Price" value={formatNumber((latest as Record<string, unknown> | null)?.price)} note="stream tick" />
        </div>
        <div className="col-3">
          <StatCard label="Universe" value="NASDAQ" note="default dashboard market" />
        </div>
      </motion.div>

      <div style={{ height: 14 }} />

      <MultiChartGrid data={chartData} />

      <div style={{ height: 14 }} />

      <div className="grid">
        <div className="col-6">
          <Panel title="Macro Regime Response">
            {error ? <div className="badge">{error}</div> : <JsonPreview data={macro} />}
          </Panel>
        </div>

        <div className="col-6">
          <Panel title="Latest Stream Tick">
            <JsonPreview data={latest} />
          </Panel>
        </div>
      </div>
    </>
  );
}
