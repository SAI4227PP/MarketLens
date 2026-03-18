import type { Metadata } from "next";
import { MarketMacroPage } from "@/components/pages/market/MarketMacroPage";

export const metadata: Metadata = {
  title: "Macro Console",
  description: "Market macro regime console for top-down quant overlays."
};

export default function Page() {
  return <MarketMacroPage />;
}
