import type { Metadata } from "next";
import { MarketStockFundamentalsPage } from "@/components/pages/market/MarketStockFundamentalsPage";

interface StockPageProps {
  params: Promise<{ symbol: string }>;
}

export async function generateMetadata({ params }: StockPageProps): Promise<Metadata> {
  const { symbol } = await params;
  const value = String(symbol ?? "").toUpperCase();
  return {
    title: `${value} Fundamentals`,
    description: `Fundamentals and SEC profile view for ${value}.`
  };
}

export default async function StockPage({ params }: StockPageProps) {
  const { symbol } = await params;
  const normalized = String(symbol ?? "").trim().toUpperCase();
  return <MarketStockFundamentalsPage symbol={normalized} />;
}
