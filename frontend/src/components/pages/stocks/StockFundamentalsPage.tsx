"use client";

import { useEffect, useMemo, useState } from "react";
import { motion } from "framer-motion";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import type { SearchSymbolResult } from "@/lib/types/api";
import { BondFundamentalsChart, BondFundamentalsDetails } from "@/components/pages/stocks/fundamentals/BondFundamentals";
import { EtfFundamentalsChart, EtfFundamentalsDetails } from "@/components/pages/stocks/fundamentals/EtfFundamentals";
import { IndexFundamentalsChart, IndexFundamentalsDetails } from "@/components/pages/stocks/fundamentals/IndexFundamentals";
import { EquityFundamentalsChart, EquityFundamentalsDetails } from "@/components/pages/stocks/fundamentals/EquityFundamentals";
import { asRecord, formatMetric } from "@/components/pages/stocks/fundamentals/format";

interface StockFundamentalsPageProps {
  symbol: string;
}

function asRows(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => asRecord(item))
    .filter((item): item is Record<string, unknown> => item !== null);
}

function toFiniteNumber(value: unknown): number | null {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string") {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function readNextPage(payload: unknown): number | null {
  const rec = asRecord(payload);
  if (!rec) return null;
  const pageRec = asRecord(rec.pagination);
  if (!pageRec) return null;
  const hasMore = Boolean(pageRec.has_more);
  if (!hasMore) return null;
  const next = pageRec.next_page;
  if (typeof next === "number" && Number.isFinite(next) && next > 0) return next;
  return null;
}

function normalizeUpper(value: string | undefined): string {
  return typeof value === "string" ? value.trim().toUpperCase() : "";
}

function asString(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function resolveInstrumentCandidates(results: SearchSymbolResult[], symbol: string): string[] {
  const candidates = results
    .map((item) => {
      const instrumentId = item.instrument?.instrument_id ?? item.instrument_identifiers?.instrument_id;
      const itemSymbol = normalizeUpper(item.instrument?.symbol) || normalizeUpper(item.symbol);
      return {
        instrumentId,
        itemSymbol
      };
    })
    .filter((item): item is { instrumentId: string; itemSymbol: string } => Boolean(item.instrumentId));

  if (candidates.length === 0) return [];

  const exact = candidates.filter((item) => item.itemSymbol === symbol);
  const ordered = [...exact, ...candidates.filter((item) => item.itemSymbol !== symbol)];
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const c of ordered) {
    if (!seen.has(c.instrumentId)) {
      seen.add(c.instrumentId);
      unique.push(c.instrumentId);
    }
  }
  return unique;
}

async function fetchAllPages(
  fetchPage: (page: number) => Promise<unknown>,
  selectRows: (payload: unknown) => Record<string, unknown>[]
): Promise<{ items: Record<string, unknown>[]; pages: unknown[] }> {
  const pages: unknown[] = [];
  const items: Record<string, unknown>[] = [];
  let page = 1;
  let guard = 0;

  while (guard < 100) {
    const payload = await fetchPage(page);
    pages.push(payload);
    items.push(...selectRows(payload));
    const nextPage = readNextPage(payload);
    if (!nextPage) break;
    page = nextPage;
    guard += 1;
  }

  return { items, pages };
}

export function StockFundamentalsPage({ symbol }: StockFundamentalsPageProps) {
  const [profile, setProfile] = useState<unknown>(null);
  const [financials, setFinancials] = useState<Record<string, unknown>[]>([]);
  const [ratios, setRatios] = useState<Record<string, unknown>[]>([]);
  const [earnings, setEarnings] = useState<Record<string, unknown>[]>([]);  const [resolvedInstrumentId, setResolvedInstrumentId] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    const normalized = symbol.trim().toUpperCase();
    if (!normalized) return;

    let cancelled = false;
    const load = async () => {
      setLoading(true);
      setError("");
      try {
        const searchData = await endpoints.searchSymbols(normalized, 20);
        const candidates = resolveInstrumentCandidates(searchData.results ?? [], normalized);
        if (candidates.length === 0) {
          throw new Error(`No instrument_id found for ${normalized}`);
        }

        let instrumentId = "";
        let profileData: unknown = null;
        for (const candidate of candidates) {
          try {
            profileData = await endpoints.secCompanyProfile(candidate);
            instrumentId = candidate;
            break;
          } catch (err) {
            if (err instanceof ApiError && err.status === 404) continue;
            throw err;
          }
        }
        if (!instrumentId) {
          throw new Error(`No fundamentals data found for ${normalized} across available listings.`);
        }

        const fetchOptionalPages = async (
          fetchPage: (page: number) => Promise<unknown>,
          selectRows: (payload: unknown) => Record<string, unknown>[]
        ): Promise<{ items: Record<string, unknown>[]; pages: unknown[] }> => {
          try {
            return await fetchAllPages(fetchPage, selectRows);
          } catch (err) {
            if (err instanceof ApiError && err.status === 404) {
              return { items: [], pages: [] };
            }
            throw err;
          }
        };

        const financialPromise = fetchOptionalPages(
          (page) => endpoints.secFinancials(instrumentId, page, 100),
          (payload) => {
            const rec = asRecord(payload);
            return asRows(rec?.records ?? rec?.data);
          }
        );
        const ratiosPromise = fetchOptionalPages(
          (page) => endpoints.secRatios(instrumentId, page, 100),
          (payload) => {
            const rec = asRecord(payload);
            return asRows(rec?.data);
          }
        );
        const earningsPromise = fetchOptionalPages(
          (page) => endpoints.secEarnings(instrumentId, page, 100),
          (payload) => {
            const rec = asRecord(payload);
            return asRows(rec?.data);
          }
        );

        const [financialData, ratioData, earningsData] = await Promise.all([
          financialPromise,
          ratiosPromise,
          earningsPromise
        ]);

        if (cancelled) return;
        setResolvedInstrumentId(instrumentId);
        setProfile(profileData);
        setFinancials(financialData.items);
        setRatios(ratioData.items);
        setEarnings(earningsData.items);      } catch (err) {
        if (cancelled) return;
        if (err instanceof ApiError && err.status === 404) {
          setError(`No fundamentals data found for ${normalized}. Try a different exchange listing or symbol.`);
        } else {
          setError(err instanceof Error ? err.message : "Failed to fetch fundamentals");
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    };

    void load();
    return () => {
      cancelled = true;
    };
  }, [symbol]);

  const profileRec = asRecord(profile) ?? {};
  const profileInfo = asRecord(profileRec.profile) ?? {};
  const profileRow = asRecord(profileRec.record) ?? profileRec;

  const bondSpec = asRecord(profileRow.bond_specification) ?? {};
  const bondMarket = asRecord(profileRow.bond_market) ?? {};
  const bondLiquidity = asRecord(profileRow.bond_liquidity) ?? {};

  const etfClassification = asRecord(profileRow.etf_classification) ?? {};
  const etfMarket = asRecord(profileRow.etf_market) ?? {};
  const etfRange = asRecord(profileRow.etf_range) ?? {};
  const etfLiquidity = asRecord(profileRow.etf_liquidity) ?? {};
  const etfTracking = asRecord(profileRow.etf_tracking) ?? {};

  const indexAdvanceDecline = asRecord(profileRow.advance_decline) ?? {};
  const indexMarket = asRecord(profileRow.index_market) ?? {};
  const indexRange = asRecord(profileRow.index_range) ?? {};
  const indexPerformance = asRecord(profileRow.index_performance) ?? {};
  const indexLiquidity = asRecord(profileRow.index_liquidity) ?? {};
  const indexMarketCap = asRecord(profileRow.index_market_cap) ?? {};
  const indexProximity = asRecord(profileRow.index_proximity) ?? {};
  const indexConstituents = Array.isArray(profileRow.index_constituents) ? profileRow.index_constituents : [];

  const indexProvider = asString(profileInfo.index_provider) || asString(profileRow.index_provider);
  const indexConstituentsCount = indexConstituents.length;

  const industryTag = normalizeUpper(
    asString(profileInfo.industry) ||
      asString(profileRec.finnhubIndustry) ||
      asString(profileRow.industry)
  );

  const isBondInstrument =
    industryTag === "BOND" ||
    industryTag.includes("GOVERNMENT SECURITY") ||
    industryTag.includes("G-SEC") ||
    Object.keys(bondSpec).length > 0 ||
    Object.keys(bondMarket).length > 0 ||
    Object.keys(bondLiquidity).length > 0;

  const isEtfInstrument =
    etfClassification.is_etf === true ||
    Object.keys(etfMarket).length > 0 ||
    Object.keys(etfRange).length > 0 ||
    Object.keys(etfTracking).length > 0;

  const isIndexInstrument =
    industryTag.includes("INDEX") ||
    Object.keys(indexMarket).length > 0 ||
    indexConstituents.length > 0;

  const tickerTag = normalizeUpper(asString(profileRec.ticker) || asString(profileInfo.ticker));
  const nameTag = normalizeUpper(asString(profileRec.name) || asString(profileInfo.name));
  const instrumentTag = normalizeUpper(resolvedInstrumentId);
  const isBondEtf = isBondInstrument && (
    tickerTag.includes("ETF") ||
    nameTag.includes("ETF") ||
    instrumentTag.includes("ETF")
  );

  const assetClassLabel = isIndexInstrument ? "Index" : isEtfInstrument ? "ETF" : isBondInstrument ? "Bond" : "Equity";

  const chartTitle = isIndexInstrument ? "Index Session + Breadth" : isEtfInstrument ? "ETF Price Ladder" : isBondInstrument ? "Bond Snapshot" : "Ratio Trend";

  const indexSessionData = useMemo(() => {
    if (!isIndexInstrument) return [] as { label: string; value: number }[];
    return [
      { label: "Prev", value: toFiniteNumber(indexMarket.previous_close) },
      { label: "Open", value: toFiniteNumber(indexMarket.open) },
      { label: "Low", value: toFiniteNumber(indexMarket.day_low) },
      { label: "High", value: toFiniteNumber(indexMarket.day_high) },
      { label: "Last", value: toFiniteNumber(indexMarket.last_value) }
    ].filter((p): p is { label: string; value: number } => p.value !== null);
  }, [isIndexInstrument, indexMarket]);

  const indexBreadthData = useMemo(() => {
    if (!isIndexInstrument) return [] as { label: string; value: number }[];
    return [
      { label: "Adv", value: toFiniteNumber(indexAdvanceDecline.advances) },
      { label: "Dec", value: toFiniteNumber(indexAdvanceDecline.declines) },
      { label: "Unch", value: toFiniteNumber(indexAdvanceDecline.unchanged) }
    ].filter((p): p is { label: string; value: number } => p.value !== null);
  }, [isIndexInstrument, indexAdvanceDecline]);

  const etfPriceData = useMemo(() => {
    if (!isEtfInstrument) return [] as { label: string; value: number }[];
    return [
      { label: "Prev", value: toFiniteNumber(etfMarket.previous_close) },
      { label: "Open", value: toFiniteNumber(etfMarket.open) },
      { label: "Low", value: toFiniteNumber(etfRange.day_low) },
      { label: "High", value: toFiniteNumber(etfRange.day_high) },
      { label: "Last", value: toFiniteNumber(etfMarket.last_price) },
      { label: "NAV", value: toFiniteNumber(etfMarket.nav ?? etfTracking.nav) }
    ].filter((p): p is { label: string; value: number } => p.value !== null);
  }, [isEtfInstrument, etfMarket, etfRange, etfTracking]);

  const bondSnapshotData = useMemo(() => {
    if (!isBondInstrument) return [] as { label: string; value: number }[];
    return [
      { label: "Face", value: toFiniteNumber(bondSpec.face_value) },
      { label: "Coupon", value: toFiniteNumber(bondSpec.coupon_rate) },
      { label: "YTM", value: toFiniteNumber(bondMarket.yield_to_maturity) },
      { label: "Clean", value: toFiniteNumber(bondMarket.clean_price) },
      { label: "Dirty", value: toFiniteNumber(bondMarket.dirty_price) }
    ].filter((p): p is { label: string; value: number } => p.value !== null);
  }, [isBondInstrument, bondSpec, bondMarket]);

  const equityRatioTrendData = useMemo(() => {
    if (isBondInstrument || isEtfInstrument || isIndexInstrument) return [] as { label: string; eps: number; de: number }[];
    return ratios.slice(0, 8).map((row, idx) => {
      const metric = asRecord(row.metric ?? row.metrics) ?? {};
      return {
        label: asString(row.date) || `T${idx + 1}`,
        eps: toFiniteNumber(metric.epsTTM) ?? 0,
        de: toFiniteNumber(metric.debtToEquity) ?? 0
      };
    }).reverse();
  }, [ratios, isBondInstrument, isEtfInstrument, isIndexInstrument]);

  return (
    <div className="page-stack">
      <Topbar
        title={`${symbol.toUpperCase()} Fundamentals`}
        subtitle="Full company profile, financial statements, ratios, and earnings records"
        right={
          <>
            <span className="badge"><span className="badge-dot live" /> Fundamentals</span>
            {isBondEtf ? <span className="badge">Bond ETF</span> : null}
          </>
        }
      />

      <motion.section className="fund-hero" initial={{ opacity: 0, y: 10 }} animate={{ opacity: 1, y: 0 }} transition={{ duration: 0.3 }}>
        <div>
          <div className="fund-hero-title">{formatMetric(profileRec.name ?? profileInfo.name)}</div>
          <div className="fund-hero-subtitle">{formatMetric(profileRec.exchange ?? profileInfo.exchange)} | {formatMetric(profileRec.ticker ?? profileInfo.ticker)} | {assetClassLabel}</div>
          <div className="fund-hero-subtitle">Instrument: {formatMetric(resolvedInstrumentId)}</div>
        </div>
        <div className="fund-hero-pill">{loading ? "Refreshing..." : "Live Data"}</div>
      </motion.section>

      <div className="grid">
        <Panel title={chartTitle} className="col-8">
          <div className="fund-chart-wrap">
            {isIndexInstrument ? (
              <IndexFundamentalsChart indexSessionData={indexSessionData} indexBreadthData={indexBreadthData} />
            ) : isEtfInstrument ? (
              <EtfFundamentalsChart etfPriceData={etfPriceData} />
            ) : isBondInstrument ? (
              <BondFundamentalsChart bondSnapshotData={bondSnapshotData} />
            ) : (
              <EquityFundamentalsChart equityRatioTrendData={equityRatioTrendData} />
            )}
          </div>
        </Panel>
        <Panel title="Loaded Records" className="col-4">
          <div className="fund-record-stack">
            <div className="fund-record-item"><span>Financial Statements</span><strong>{financials.length}</strong></div>
            <div className="fund-record-item"><span>Ratios</span><strong>{ratios.length}</strong></div>
            <div className="fund-record-item"><span>Earnings</span><strong>{earnings.length}</strong></div>
          </div>
          {loading ? <div className="section-muted">Loading all pages...</div> : null}
          {error ? <div className="badge">{error}</div> : null}
        </Panel>
      </div>

      <section className="market-brief">
        <div className="market-brief-item">
          <div className="market-brief-label">Company</div>
          <div className="market-brief-value">{formatMetric(profileRec.name ?? profileInfo.name)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">Exchange</div>
          <div className="market-brief-value">{formatMetric(profileRec.exchange ?? profileInfo.exchange)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">Instrument ID</div>
          <div className="market-brief-value">{formatMetric(resolvedInstrumentId)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">Total Records</div>
          <div className="market-brief-value">{financials.length + ratios.length + earnings.length}</div>
        </div>
      </section>

      <Panel title="Company Profile">
        <div className="grid">
          <div className="col-3"><strong>Name</strong><div>{formatMetric(profileRec.name ?? profileInfo.name)}</div></div>
          <div className="col-3"><strong>Ticker</strong><div>{formatMetric(profileRec.ticker ?? profileInfo.ticker)}</div></div>
          <div className="col-3"><strong>Exchange</strong><div>{formatMetric(profileRec.exchange ?? profileInfo.exchange)}</div></div>
          <div className="col-3"><strong>Country</strong><div>{formatMetric(profileRec.country ?? profileInfo.country)}</div></div>
          <div className="col-3"><strong>Industry</strong><div>{formatMetric(profileRec.finnhubIndustry ?? profileInfo.industry)}</div></div>
          <div className="col-3"><strong>Sector</strong><div>{formatMetric(profileRec.gsector ?? profileInfo.sector)}</div></div>
          <div className="col-3"><strong>IPO Date</strong><div>{formatMetric(profileRec.ipoDate ?? profileInfo.ipo_date)}</div></div>
          <div className="col-3"><strong>Shares Outstanding</strong><div>{formatMetric(profileRec.sharesOutstanding ?? profileInfo.shares_outstanding)}</div></div>
        </div>
        <div className="grid">
          <div className="col-9"><strong>Website</strong><div>{formatMetric(profileRec.weburl ?? profileInfo.website)}</div></div>
          <div className="col-3"><strong>Market Cap</strong><div>{formatMetric(profileRec.marketCapitalization ?? profileInfo.market_cap)}</div></div>
        </div>
      </Panel>

      {isBondInstrument ? (
        <BondFundamentalsDetails
          bondSpec={bondSpec}
          bondMarket={bondMarket}
          bondLiquidity={bondLiquidity}
          recordId={profileRow.id ?? profileRec.id}
          instrumentId={resolvedInstrumentId}
          profileName={asString(profileInfo.name) || asString(profileRec.name)}
          profileTicker={asString(profileInfo.ticker) || asString(profileRec.ticker)}
          profileCountry={asString(profileInfo.country) || asString(profileRec.country)}
          profileCurrency={asString(profileInfo.currency) || asString(profileRec.currency)}
          profileExchange={asString(profileInfo.exchange) || asString(profileRec.exchange)}
          profileSector={asString(profileInfo.sector) || asString(profileRec.gsector)}
          profileIndustry={asString(profileInfo.industry) || asString(profileRec.finnhubIndustry)}
          profileLogo={profileInfo.logo ?? profileRec.logo}
          profilePhone={profileInfo.phone ?? profileRec.phone}
          profileWebsite={profileInfo.website ?? profileRec.weburl}
          updatedAt={profileRow.updated_at ?? profileRec.updated_at}
        />
      ) : isEtfInstrument ? (
        <EtfFundamentalsDetails
          etfClassification={etfClassification}
          etfMarket={etfMarket}
          etfRange={etfRange}
          etfLiquidity={etfLiquidity}
          etfTracking={etfTracking}
          recordId={profileRow.id ?? profileRec.id}
          instrumentId={resolvedInstrumentId}
          profileName={asString(profileInfo.name) || asString(profileRec.name)}
          profileTicker={asString(profileInfo.ticker) || asString(profileRec.ticker)}
          profileCountry={asString(profileInfo.country) || asString(profileRec.country)}
          profileCurrency={asString(profileInfo.currency) || asString(profileRec.currency)}
          profileExchange={asString(profileInfo.exchange) || asString(profileRec.exchange)}
          profileSector={asString(profileInfo.sector) || asString(profileRec.gsector)}
          profileIndustry={asString(profileInfo.industry) || asString(profileRec.finnhubIndustry)}
          profileLogo={profileInfo.logo ?? profileRec.logo}
          profilePhone={profileInfo.phone ?? profileRec.phone}
          profileWebsite={profileInfo.website ?? profileRec.weburl}
          profileIpoDate={profileInfo.ipo_date ?? profileRec.ipoDate}
          profileSharesOutstanding={profileInfo.shares_outstanding ?? profileRec.sharesOutstanding}
          profileMarketCap={profileInfo.market_cap ?? profileRec.marketCapitalization}
          updatedAt={profileRow.updated_at ?? profileRec.updated_at}
        />
      ) : isIndexInstrument ? (
        <IndexFundamentalsDetails
          indexMarket={indexMarket}
          indexRange={indexRange}
          indexPerformance={indexPerformance}
          indexAdvanceDecline={indexAdvanceDecline}
          indexLiquidity={indexLiquidity}
          indexMarketCap={indexMarketCap}
          indexProvider={indexProvider}
          indexConstituentsCount={indexConstituentsCount}
          indexProximity={indexProximity}
          indexConstituents={indexConstituents}
          recordId={profileRow.id ?? profileRec.id}
          instrumentId={resolvedInstrumentId}
          profileName={asString(profileInfo.name) || asString(profileRec.name)}
          profileTicker={asString(profileInfo.ticker) || asString(profileRec.ticker)}
          profileCountry={asString(profileInfo.country) || asString(profileRec.country)}
          profileCurrency={asString(profileInfo.currency) || asString(profileRec.currency)}
          profileExchange={asString(profileInfo.exchange) || asString(profileRec.exchange)}
          profileSector={asString(profileInfo.sector) || asString(profileRec.gsector)}
          profileIndustry={asString(profileInfo.industry) || asString(profileRec.finnhubIndustry)}
          profileLogo={profileInfo.logo ?? profileRec.logo}
          profilePhone={profileInfo.phone ?? profileRec.phone}
          profileWebsite={profileInfo.website ?? profileRec.weburl}
          updatedAt={profileRow.updated_at ?? profileRec.updated_at}
        />
      ) : (
        <EquityFundamentalsDetails ratios={ratios} financials={financials} earnings={earnings} />
      )}`r`n    </div>
  );
}








