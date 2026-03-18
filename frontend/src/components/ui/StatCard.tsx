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
      className="panel"
      whileHover={{ y: -3, scale: 1.01 }}
      transition={{ type: "spring", stiffness: 250, damping: 16 }}
    >
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      {note ? <div className="stat-label">{note}</div> : null}
    </motion.div>
  );
}
