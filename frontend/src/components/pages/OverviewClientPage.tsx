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
          <span className="inline-flex items-center gap-1.5 rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">
            <span className={`h-2 w-2 rounded-full ${connected ? "bg-(--primary) animate-pulse" : "bg-[#9aa8bf]"}`} />
            {connected ? "Live stream connected" : "Stream disconnected"}
          </span>
        }
      />

      <motion.div className="grid grid-cols-12 gap-3.5" initial="hidden" animate="show" variants={{ hidden: {}, show: { transition: { staggerChildren: 0.08 } } }}>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3">
          <StatCard label="API Health" value={health.toUpperCase()} note="/health" />
        </div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3">
          <StatCard label="Last Symbol" value={String((latest as Record<string, unknown> | null)?.symbol ?? "-")} note="stream tick" />
        </div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3">
          <StatCard label="Last Price" value={formatNumber((latest as Record<string, unknown> | null)?.price)} note="stream tick" />
        </div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3">
          <StatCard label="Universe" value="NASDAQ" note="default dashboard market" />
        </div>
      </motion.div>

      <div className="h-3.5" />

      <MultiChartGrid data={chartData} />

      <div className="h-3.5" />

      <div className="grid grid-cols-12 gap-3.5">
        <div className="col-span-12 lg:col-span-6">
          <Panel title="Macro Regime Response">
            {error ? <div className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</div> : <JsonPreview data={macro} />}
          </Panel>
        </div>

        <div className="col-span-12 lg:col-span-6">
          <Panel title="Latest Stream Tick">
            <JsonPreview data={latest} />
          </Panel>
        </div>
      </div>
    </>
  );
}
