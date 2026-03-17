import type { Metadata } from "next";
import { CorrelationLabPage } from "@/components/pages/research/CorrelationLabPage";

export const metadata: Metadata = {
  title: "Correlation Lab",
  description: "Dedicated correlation research module for pair diagnostics."
};

export default function Page() {
  return <CorrelationLabPage />;
}
