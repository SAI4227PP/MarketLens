import type { Metadata } from "next";
import { StockFundamentalsPage } from "@/components/pages/stocks/StockFundamentalsPage";

interface StockPageProps {
  params: Promise<{ symbol: string }>;
  searchParams?: Promise<{ instrument_id?: string }>;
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

export default async function StockPage({ params, searchParams }: StockPageProps) {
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
  const qp = (await searchParams) ?? {};
  const initialInstrumentId = String(qp.instrument_id ?? "").trim();
  return (
    <StockFundamentalsPage
      symbol={normalized}
      initialInstrumentId={initialInstrumentId}
      activeTab="overview"
    />
  );
}


