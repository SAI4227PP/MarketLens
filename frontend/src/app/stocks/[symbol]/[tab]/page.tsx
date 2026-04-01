import type { Metadata } from "next";
import { StockFundamentalsPage } from "@/components/pages/stocks/StockFundamentalsPage";

interface StockTabPageProps {
  params: Promise<{ symbol: string; tab: string }>;
  searchParams?: Promise<{ instrument_id?: string }>;
}

function decodeParam(value: string): string {
  const raw = String(value ?? "").trim();
  try {
    return decodeURIComponent(raw);
  } catch {
    return raw;
  }
}

export async function generateMetadata({ params }: StockTabPageProps): Promise<Metadata> {
  const { symbol, tab } = await params;
  const normalizedSymbol = decodeParam(symbol).toUpperCase();
  const normalizedTab = decodeParam(tab).toLowerCase();
  return {
    title: `${normalizedSymbol} | ${normalizedTab} | Stock Fundamentals`,
    description: `Complete ${normalizedTab} view for ${normalizedSymbol}.`
  };
}

export default async function StockTabPage({ params, searchParams }: StockTabPageProps) {
  const { symbol, tab } = await params;
  const normalizedSymbol = decodeParam(symbol).toUpperCase();
  const activeTab = decodeParam(tab).toLowerCase();
  const qp = (await searchParams) ?? {};
  const initialInstrumentId = String(qp.instrument_id ?? "").trim();

  return (
    <StockFundamentalsPage
      symbol={normalizedSymbol}
      initialInstrumentId={initialInstrumentId}
      activeTab={activeTab}
    />
  );
}
