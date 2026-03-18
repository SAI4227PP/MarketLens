import type { Metadata } from "next";
import { StockFundamentalsPage } from "@/components/pages/stocks/StockFundamentalsPage";

interface StockPageProps {
  params: Promise<{ symbol: string }>;
}

export async function generateMetadata({ params }: StockPageProps): Promise<Metadata> {
  const { symbol } = await params;
  const value = String(symbol ?? "").toUpperCase();
  return {
    title: `${value} | Stock Fundamentals`,
    description: `Complete fundamentals page for ${value}.`
  };
}

export default async function StockPage({ params }: StockPageProps) {
  const { symbol } = await params;
  const normalized = String(symbol ?? "").trim().toUpperCase();
  return <StockFundamentalsPage symbol={normalized} />;
}
