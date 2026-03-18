import type { Metadata } from "next";
import { OverviewClientPage } from "@/components/pages/OverviewClientPage";

export const metadata: Metadata = {
  title: "Research",
  description: "Backend health, macro regime, live stream, and quant research dashboard."
};

export default function ResearchPage() {
  return <OverviewClientPage />;
}
