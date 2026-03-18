"use client";

import Link from "next/link";
import { motion } from "framer-motion";
import { Topbar } from "@/components/layout/Topbar";
import { StatCard } from "@/components/ui/StatCard";
import { Panel } from "@/components/ui/Panel";

const modules = [
  { title: "Research Workbench", desc: "Unified sandbox for correlation, risk, and decay workflows.", href: "/research/workbench" },
  { title: "Correlation Lab", desc: "Pair relationships, co-movement checks, and diagnostics.", href: "/research/correlation" },
  { title: "Risk Lab", desc: "Portfolio risk factors and concentration surfaces.", href: "/research/risk" },
  { title: "Decay Lab", desc: "Factor durability and alpha half-life diagnostics.", href: "/research/decay" }
];

export function ResearchOverviewWorkspace() {
  return (
    <div className="page-stack">
      <Topbar
        title="Research Desk"
        subtitle="Institutional quant research workspace with dedicated labs"
        right={<span className="badge"><span className="badge-dot live" /> Research Cluster Active</span>}
      />

      <div className="grid">
        <div className="col-3"><StatCard label="Labs" value="4" note="Workbench + 3 specialists" /></div>
        <div className="col-3"><StatCard label="Pipelines" value="Realtime + Batch" note="API-driven" /></div>
        <div className="col-3"><StatCard label="Focus" value="Signal Quality" note="Correlation / Risk / Decay" /></div>
        <div className="col-3"><StatCard label="Readiness" value="Production" note="Backend connected" /></div>
      </div>

      <div className="grid">
        {modules.map((item, index) => (
          <motion.div key={item.href} className="col-6" initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: index * 0.06, duration: 0.28 }}>
            <Panel title={item.title}>
              <p className="section-muted">{item.desc}</p>
              <Link className="button" href={item.href}>Open Lab</Link>
            </Panel>
          </motion.div>
        ))}
      </div>
    </div>
  );
}
