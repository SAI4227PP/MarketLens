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
      className={`panel ${className ?? ""}`.trim()}
      initial={{ opacity: 0, y: 10 }}
      whileInView={{ opacity: 1, y: 0 }}
      viewport={{ once: true, amount: 0.2 }}
      transition={{ duration: 0.26 }}
    >
      <h3>{title}</h3>
      {children}
    </motion.section>
  );
}
