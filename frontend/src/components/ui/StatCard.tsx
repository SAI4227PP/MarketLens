"use client";

import { motion } from "framer-motion";

interface StatCardProps {
  label: string;
  value: string;
  note?: string;
}

export function StatCard({ label, value, note }: StatCardProps) {
  return (
    <motion.div
      className="rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow)"
      whileHover={{ y: -3, scale: 1.01 }}
      transition={{ type: "spring", stiffness: 250, damping: 16 }}
    >
      <div className="text-[0.82rem] text-(--text-muted)">{label}</div>
      <div className="text-[1.55rem] font-bold leading-tight">{value}</div>
      {note ? <div className="text-[0.82rem] text-(--text-muted)">{note}</div> : null}
    </motion.div>
  );
}
