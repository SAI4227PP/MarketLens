import type { Metadata } from "next";
import { StockFundamentalsPage } from "@/components/pages/stocks/StockFundamentalsPage";

interface StockPageProps {
  params: Promise<{ symbol: string }>;
}

export async function generateMetadata({ params }: StockPageProps): Promise<Metadata> {
  const { symbol } = await params;
  const raw = String(symbol ?? "").trim();
  const decoded = (() => {
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  })();
  const value = decoded.toUpperCase();
  return {
    title: `${value} | Stock Fundamentals`,
    description: `Complete fundamentals page for ${value}.`
  };
}

export default async function StockPage({ params }: StockPageProps) {
  const { symbol } = await params;
  const raw = String(symbol ?? "").trim();
  const decoded = (() => {
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  })();
  const normalized = decoded.toUpperCase();
  return <StockFundamentalsPage symbol={normalized} />;
}
