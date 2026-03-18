import type { Metadata } from "next";
import { MarketClientPage } from "@/components/pages/MarketClientPage";

export const metadata: Metadata = {
  title: "Market Terminal",
  description: "Cross-asset chart terminal with TradingView and analytics overlays."
};

export default function MarketTerminalPage() {
  return <MarketClientPage />;
}
