import type { Metadata } from "next";
import { RiskLabPage } from "@/components/pages/research/RiskLabPage";

export const metadata: Metadata = {
  title: "Risk Lab",
  description: "Dedicated risk research module for portfolio diagnostics."
};

export default function Page() {
  return <RiskLabPage />;
}
