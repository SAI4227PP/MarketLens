import type { Metadata } from "next";
import { DecayLabPage } from "@/components/pages/research/DecayLabPage";

export const metadata: Metadata = {
  title: "Decay Lab",
  description: "Dedicated decay analysis module for factor durability checks."
};

export default function Page() {
  return <DecayLabPage />;
}
