import type { Metadata } from "next";
import { OverviewProfessionalPage } from "@/components/pages/OverviewProfessionalPage";

export const metadata: Metadata = {
  title: "Overview",
  description: "Professional market overview with TradingView heatmap, sector board, stories, and quote matrix."
};

export default function OverviewPage() {
  return <OverviewProfessionalPage />;
}
