import type { Metadata } from "next";
import { MarketOverviewWorkspace } from "@/components/pages/market/MarketOverviewWorkspace";

export const metadata: Metadata = {
  title: "Market Desk",
  description: "Institutional-style market desk overview for top-quant workflow."
};

export default function MarketPage() {
  return <MarketOverviewWorkspace />;
}
