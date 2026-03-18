"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import type { SearchSymbolResult } from "@/lib/types/api";

interface StockFundamentalsPageProps {
  symbol: string;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" ? (value as Record<string, unknown>) : null;
}

function asRows(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => asRecord(item))
    .filter((item): item is Record<string, unknown> => item !== null);
}

function formatMetric(value: unknown): string {
  if (typeof value === "number") {
    return Number.isFinite(value) ? value.toLocaleString(undefined, { maximumFractionDigits: 2 }) : "-";
  }
  if (typeof value === "string" && value.trim()) return value;
  return "-";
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

function formatList(value: unknown, max = 12): string {
  if (!Array.isArray(value)) return "-";
  const items = value.filter((v) => typeof v === "string").slice(0, max) as string[];
  if (items.length === 0) return "-";
  return items.join(", ") + (value.length > max ? " ..." : "");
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
  const [earnings, setEarnings] = useState<Record<string, unknown>[]>([]);
  const [financialPages, setFinancialPages] = useState<unknown[]>([]);
  const [ratioPages, setRatioPages] = useState<unknown[]>([]);
  const [earningsPages, setEarningsPages] = useState<unknown[]>([]);
  const [resolvedInstrumentId, setResolvedInstrumentId] = useState("");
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
        setEarnings(earningsData.items);
        setFinancialPages(financialData.pages);
        setRatioPages(ratioData.pages);
        setEarningsPages(earningsData.pages);
      } catch (err) {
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
  const isIndexInstrument = industryTag.includes("INDEX") || Object.keys(indexMarket).length > 0 || indexConstituents.length > 0;
  const tickerTag = normalizeUpper(asString(profileRec.ticker) || asString(profileInfo.ticker));
  const nameTag = normalizeUpper(asString(profileRec.name) || asString(profileInfo.name));
  const instrumentTag = normalizeUpper(resolvedInstrumentId);
  const isBondEtf = isBondInstrument && (
    tickerTag.includes("ETF") ||
    nameTag.includes("ETF") ||
    instrumentTag.includes("ETF")
  );
  const latestRatioRow = ratios.length > 0 ? ratios[0] : {};
  const latestRatioMetric = asRecord(latestRatioRow.metric ?? latestRatioRow.metrics) ?? {};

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

      <Panel title="Loaded Records">
        <div className="grid">
          <div className="col-4"><strong>Financial Statements</strong><div>{financials.length}</div></div>
          <div className="col-4"><strong>Ratios</strong><div>{ratios.length}</div></div>
          <div className="col-4"><strong>Earnings</strong><div>{earnings.length}</div></div>
        </div>
        {loading ? <div className="section-muted">Loading all pages...</div> : null}
        {error ? <div className="badge">{error}</div> : null}
      </Panel>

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
        <Panel title="Bond Overview">
          <div className="grid">
            <div className="col-3"><strong>Issuer</strong><div>{formatMetric(bondSpec.issuer)}</div></div>
            <div className="col-3"><strong>Coupon Type</strong><div>{formatMetric(bondSpec.coupon_type)}</div></div>
            <div className="col-3"><strong>Coupon Rate</strong><div>{formatMetric(bondSpec.coupon_rate)}</div></div>
            <div className="col-3"><strong>Interest Frequency</strong><div>{formatMetric(bondSpec.interest_frequency)}</div></div>
            <div className="col-3"><strong>Face Value</strong><div>{formatMetric(bondSpec.face_value)}</div></div>
            <div className="col-3"><strong>Maturity Date</strong><div>{formatMetric(bondSpec.maturity_date)}</div></div>
            <div className="col-3"><strong>YTM</strong><div>{formatMetric(bondMarket.yield_to_maturity)}</div></div>
            <div className="col-3"><strong>Outstanding Amount</strong><div>{formatMetric(bondLiquidity.outstanding_amount)}</div></div>
          </div>
        </Panel>
      ) : isEtfInstrument ? (
        <Panel title="ETF Overview">
          <div className="grid">
            <div className="col-3"><strong>Last Price</strong><div>{formatMetric(etfMarket.last_price)}</div></div>
            <div className="col-3"><strong>NAV</strong><div>{formatMetric(etfMarket.nav ?? etfTracking.nav)}</div></div>
            <div className="col-3"><strong>Price Change</strong><div>{formatMetric(etfMarket.price_change)}</div></div>
            <div className="col-3"><strong>% Change</strong><div>{formatMetric(etfMarket.percent_change)}</div></div>
            <div className="col-3"><strong>Open</strong><div>{formatMetric(etfMarket.open)}</div></div>
            <div className="col-3"><strong>Previous Close</strong><div>{formatMetric(etfMarket.previous_close)}</div></div>
            <div className="col-3"><strong>Day High</strong><div>{formatMetric(etfRange.day_high)}</div></div>
            <div className="col-3"><strong>Day Low</strong><div>{formatMetric(etfRange.day_low)}</div></div>
            <div className="col-3"><strong>Year High</strong><div>{formatMetric(etfRange.year_high)}</div></div>
            <div className="col-3"><strong>Year Low</strong><div>{formatMetric(etfRange.year_low)}</div></div>
            <div className="col-3"><strong>Shares Outstanding</strong><div>{formatMetric(etfLiquidity.shares_outstanding)}</div></div>
            <div className="col-3"><strong>Face Value</strong><div>{formatMetric(etfLiquidity.face_value)}</div></div>
            <div className="col-3"><strong>Trading Status</strong><div>{formatMetric(etfLiquidity.trading_status)}</div></div>
            <div className="col-3"><strong>SLB Enabled</strong><div>{formatMetric(etfLiquidity.slb_enabled)}</div></div>
            <div className="col-3"><strong>NAV Discount</strong><div>{formatMetric(etfTracking.nav_discount)}</div></div>
            <div className="col-3"><strong>Tracking Index</strong><div>{formatMetric(etfTracking.tracking_index)}</div></div>
          </div>
        </Panel>
      ) : isIndexInstrument ? (
        <Panel title="Index Overview">
          <div className="grid">
            <div className="col-3"><strong>Last Value</strong><div>{formatMetric(indexMarket.last_value)}</div></div>
            <div className="col-3"><strong>Change</strong><div>{formatMetric(indexMarket.change)}</div></div>
            <div className="col-3"><strong>% Change</strong><div>{formatMetric(indexMarket.percent_change)}</div></div>
            <div className="col-3"><strong>Previous Close</strong><div>{formatMetric(indexMarket.previous_close)}</div></div>
            <div className="col-3"><strong>Day High</strong><div>{formatMetric(indexMarket.day_high)}</div></div>
            <div className="col-3"><strong>Day Low</strong><div>{formatMetric(indexMarket.day_low)}</div></div>
            <div className="col-3"><strong>Year High</strong><div>{formatMetric(indexRange.year_high)}</div></div>
            <div className="col-3"><strong>Year Low</strong><div>{formatMetric(indexRange.year_low)}</div></div>
            <div className="col-3"><strong>Return 30D</strong><div>{formatMetric(indexPerformance.return_30d)}</div></div>
            <div className="col-3"><strong>As Of 30D Date</strong><div>{formatMetric(indexPerformance.date_30d_ago)}</div></div>
            <div className="col-3"><strong>Return 365D</strong><div>{formatMetric(indexPerformance.return_365d)}</div></div>
            <div className="col-3"><strong>As Of 365D Date</strong><div>{formatMetric(indexPerformance.date_365d_ago)}</div></div>
            <div className="col-3"><strong>Advances</strong><div>{formatMetric(indexAdvanceDecline.advances)}</div></div>
            <div className="col-3"><strong>Declines</strong><div>{formatMetric(indexAdvanceDecline.declines)}</div></div>
            <div className="col-3"><strong>Unchanged</strong><div>{formatMetric(indexAdvanceDecline.unchanged)}</div></div>
            <div className="col-3"><strong>Traded Volume</strong><div>{formatMetric(indexLiquidity.total_traded_volume)}</div></div>
            <div className="col-3"><strong>Traded Value</strong><div>{formatMetric(indexLiquidity.total_traded_value)}</div></div>
            <div className="col-3"><strong>Free Float MCap</strong><div>{formatMetric(indexMarketCap.free_float_market_cap)}</div></div>
            <div className="col-3"><strong>Index Provider</strong><div>{formatMetric(indexProvider)}</div></div>
            <div className="col-3"><strong>Constituents</strong><div>{formatMetric(indexConstituentsCount)}</div></div>
            <div className="col-3"><strong>Dist From Year High %</strong><div>{formatMetric(indexProximity.distance_from_year_high_percent)}</div></div>
            <div className="col-3"><strong>Dist From Year Low %</strong><div>{formatMetric(indexProximity.distance_from_year_low_percent)}</div></div>
            <div className="col-6"><strong>Top Constituents</strong><div>{formatList(indexConstituents)}</div></div>
          </div>
        </Panel>
      ) : (
        <Panel title="Latest Ratio Snapshot">
          <div className="grid">
            <div className="col-3"><strong>Revenue TTM</strong><div>{formatMetric(latestRatioMetric.revenueTTM)}</div></div>
            <div className="col-3"><strong>Net Income TTM</strong><div>{formatMetric(latestRatioMetric.netIncomeTTM)}</div></div>
            <div className="col-3"><strong>EPS TTM</strong><div>{formatMetric(latestRatioMetric.epsTTM)}</div></div>
            <div className="col-3"><strong>Debt/Equity</strong><div>{formatMetric(latestRatioMetric.debtToEquity)}</div></div>
          </div>
        </Panel>
      )}

      {!isBondInstrument && !isEtfInstrument && !isIndexInstrument ? (
        <>
          <Panel title="All Financial Statement Rows">
            {financials.length > 0 ? (
              <div>
                {financials.map((row, idx) => (
                  <div key={`${String(row.endDate ?? row.period ?? "row")}-${idx}`} className="market-run-item">
                    {`${String(row.endDate ?? "n/a")} | Period: ${String(row.period ?? "n/a")} | Year: ${String(row.year ?? "n/a")} | Quarter: ${String(row.quarter ?? "n/a")}`}
                  </div>
                ))}
              </div>
            ) : (
              <div className="section-muted">No financial statement rows available.</div>
            )}
          </Panel>

          <Panel title="All Ratios Rows">
            {ratios.length > 0 ? (
              <div>
                {ratios.map((row, idx) => {
                  const metric = asRecord(row.metric ?? row.metrics) ?? {};
                  return (
                    <div key={`${String(row.date ?? "date")}-${idx}`} className="market-run-item">
                      {`${String(row.date ?? "n/a")} | Revenue TTM: ${formatMetric(metric.revenueTTM)} | Net Income TTM: ${formatMetric(metric.netIncomeTTM)} | EPS TTM: ${formatMetric(metric.epsTTM)}`}
                    </div>
                  );
                })}
              </div>
            ) : (
              <div className="section-muted">No ratios rows available.</div>
            )}
          </Panel>

          <Panel title="All Earnings Rows">
            {earnings.length > 0 ? (
              <div>
                {earnings.map((row, idx) => (
                  <div key={`${String(row.period ?? "period")}-${idx}`} className="market-run-item">
                    {`${String(row.period ?? row.endDate ?? "n/a")} | Actual: ${formatMetric(row.actual)} | Estimate: ${formatMetric(row.estimate)} | Surprise: ${formatMetric(row.surprisePercent)}`}
                  </div>
                ))}
              </div>
            ) : (
              <div className="section-muted">No earnings rows available.</div>
            )}
          </Panel>
        </>
      ) : null}

      <div className="grid">
        <Panel title="Company Profile Raw" className="col-6">
          <JsonPreview data={profile} />
        </Panel>
        <Panel title="Financials Raw (All Pages)" className="col-6">
          <JsonPreview data={financialPages} />
        </Panel>
      </div>

      <div className="grid">
        <Panel title="Ratios Raw (All Pages)" className="col-6">
          <JsonPreview data={ratioPages} />
        </Panel>
        <Panel title="Earnings Raw (All Pages)" className="col-6">
          <JsonPreview data={earningsPages} />
        </Panel>
      </div>

      <Link href="/" className="button">Back to Home</Link>
    </div>
  );
}


