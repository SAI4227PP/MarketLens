import type { Metadata } from "next";
import { ResearchClientPage } from "@/components/pages/ResearchClientPage";

export const metadata: Metadata = {
  title: "Research Workbench",
  description: "Unified research sandbox for correlation, risk, and decay execution."
};

export default function Page() {
  return <ResearchClientPage />;
}
