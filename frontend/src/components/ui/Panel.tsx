"use client";

import { ReactNode } from "react";
import { motion } from "framer-motion";

interface PanelProps {
  title: string;
  children: ReactNode;
  className?: string;
}

export function Panel({ title, children, className }: PanelProps) {
  return (
    <motion.section
      className={`rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) ${className ?? ""}`.trim()}
      initial={{ opacity: 0, y: 10 }}
      whileInView={{ opacity: 1, y: 0 }}
      viewport={{ once: true, amount: 0.2 }}
      transition={{ duration: 0.26 }}
    >
      <h3 className="mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.02rem] font-bold">{title}</h3>
      {children}
    </motion.section>
  );
}
