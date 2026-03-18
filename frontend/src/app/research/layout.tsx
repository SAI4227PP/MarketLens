import type { Metadata } from "next";
import { ResearchSubnav } from "@/components/pages/research/ResearchSubnav";

export const metadata: Metadata = {
  title: "Research Workspace",
  description: "Professional research workspace for correlation, risk, and decay labs."
};

export default function ResearchLayout({ children }: { children: React.ReactNode }) {
  return (
    <>
      <ResearchSubnav />
      {children}
    </>
  );
}
