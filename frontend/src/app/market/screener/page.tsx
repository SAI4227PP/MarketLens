import type { Metadata } from "next";
import { MarketScreenerPage } from "@/components/pages/market/MarketScreenerPage";

export const metadata: Metadata = {
  title: "Market Screener",
  description: "Quant screener workspace for multi-exchange ranking and scan diagnostics."
};

export default function Page() {
  return <MarketScreenerPage />;
}
