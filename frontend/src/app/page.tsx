import type { Metadata } from "next";
import { HomeLandingPage } from "@/components/pages/HomeLandingPage";

export const metadata: Metadata = {
  title: "MarketLens",
  description: "TradingView-inspired MarketLens landing page with pro-grade market intelligence workflow."
};

export default function Page() {
  return <HomeLandingPage />;
}
