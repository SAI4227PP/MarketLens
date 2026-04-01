import type { Metadata } from "next";

export const metadata: Metadata = {
  title: "Market Workspace",
  description: "Professional multi-module market workspace for execution, screening, and macro diagnostics."
};

export default function MarketLayout({ children }: { children: React.ReactNode }) {
  return children;
}
