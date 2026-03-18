"use client";

import Link from "next/link";
import { motion } from "framer-motion";
import { Topbar } from "@/components/layout/Topbar";

const modules = [
  {
    title: "Execution Terminal",
    desc: "Cross-venue chart and signal terminal for US, India, and crypto instruments.",
    href: "/market/terminal",
    metric: "24/7",
    metricLabel: "Session"
  },
  {
    title: "Factor Screener",
    desc: "Institutional scanning layer for ranked opportunities and breadth snapshots.",
    href: "/market/screener",
    metric: "Top 20",
    metricLabel: "Default Universe"
  },
  {
    title: "Macro Intelligence",
    desc: "Regime-aware macro console for top-down overlays and tactical tilts.",
    href: "/market/macro",
    metric: "Regime",
    metricLabel: "Live"
  }
];

const brief = [
  { label: "Coverage", value: "US + India + Crypto" },
  { label: "Stack", value: "Trading + Screening + Macro" },
  { label: "Feed", value: "WebSocket + REST" },
  { label: "Latency", value: "Realtime" }
];

export function MarketOverviewWorkspace() {
  return (
    <div className="page-stack">
      <Topbar
        title="Market Command Desk"
        subtitle="Professional-grade quant surface for discovery, execution, and market intelligence"
        right={<span className="badge"><span className="badge-dot live" /> Desk Online</span>}
      />

      <section className="market-brief">
        {brief.map((item) => (
          <div key={item.label} className="market-brief-item">
            <div className="market-brief-label">{item.label}</div>
            <div className="market-brief-value">{item.value}</div>
          </div>
        ))}
      </section>

      <div className="grid">
        {modules.map((item, index) => (
          <motion.article
            key={item.href}
            className="col-4 market-module-card"
            initial={{ opacity: 0, y: 12 }}
            animate={{ opacity: 1, y: 0 }}
            transition={{ delay: index * 0.07, duration: 0.24 }}
          >
            <div className="market-module-head">
              <h3>{item.title}</h3>
              <span className="market-metric-pill">{item.metric}</span>
            </div>
            <p>{item.desc}</p>
            <div className="market-module-footer">
              <span>{item.metricLabel}</span>
              <Link className="button" href={item.href}>Open</Link>
            </div>
          </motion.article>
        ))}
      </div>

      <div className="grid">
        <section className="col-8 market-checklist panel">
          <h3>Session Runbook</h3>
          <div className="market-run-item">1. Validate data feed and stream health before signal consumption.</div>
          <div className="market-run-item">2. Sweep screener for high-conviction names by exchange and liquidity bucket.</div>
          <div className="market-run-item">3. Confirm macro regime alignment before allocation shifts.</div>
          <div className="market-run-item">4. Move to execution terminal for timing and entry structure.</div>
        </section>

        <section className="col-4 panel">
          <h3>Desk Notes</h3>
          <p className="section-muted">
            The desk is optimized for multi-market monitoring with a clear separation between signal generation,
            macro context, and execution workflow.
          </p>
        </section>
      </div>
    </div>
  );
}
