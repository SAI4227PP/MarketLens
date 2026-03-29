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
    <div className="flex flex-col gap-3.5">
      <Topbar
        title="Research Desk"
        subtitle="Institutional quant research workspace with dedicated labs"
        right={<span className="inline-flex items-center gap-1.5 rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)"><span className="h-2 w-2 rounded-full bg-(--primary) animate-pulse" /> Research Cluster Active</span>}
      />

      <div className="grid grid-cols-12 gap-3.5">
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><StatCard label="Labs" value="4" note="Workbench + 3 specialists" /></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><StatCard label="Pipelines" value="Realtime + Batch" note="API-driven" /></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><StatCard label="Focus" value="Signal Quality" note="Correlation / Risk / Decay" /></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><StatCard label="Readiness" value="Production" note="Backend connected" /></div>
      </div>

      <div className="grid grid-cols-12 gap-3.5">
        {modules.map((item, index) => (
          <motion.div key={item.href} className="col-span-12 lg:col-span-6" initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: index * 0.06, duration: 0.28 }}>
            <Panel title={item.title}>
              <p className="m-0 leading-[1.55] text-(--text-muted)">{item.desc}</p>
              <Link className="mt-3 inline-flex rounded-md bg-(--primary) px-3 py-2 text-white transition hover:brightness-105" href={item.href}>Open Lab</Link>
            </Panel>
          </motion.div>
        ))}
      </div>
    </div>
  );
}
