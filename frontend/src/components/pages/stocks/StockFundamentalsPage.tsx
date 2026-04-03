"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";
import type { SearchSymbolResult } from "@/lib/types/api";
import { subscribeReferenceSessionSocket, type AppSocketState } from "@/lib/ws/appSocketClient";
import { asRecord, formatMetric } from "@/components/pages/stocks/fundamentals/format";
import { FinancialsTabView } from "@/components/pages/stocks/fundamentals/FinancialsTabView";
import { buildInstrumentLogoUrl } from "@/lib/utils/logo";

interface StockFundamentalsPageProps {
  symbol: string;
  initialInstrumentId?: string;
  activeTab?: string;
}

type ChartRange = "1D" | "5D" | "1M" | "6M" | "YTD" | "1Y" | "5Y" | "10Y" | "All";
type StockFundamentalsTabKey =
  | "overview"
  | "financials"
  | "news"
  | "documents"
  | "community"
  | "technicals"
  | "forecasts"
  | "seasonals"
  | "options"
  | "bonds"
  | "etfs";

const stockFundamentalsTabs: Array<{ key: StockFundamentalsTabKey; label: string }> = [
  { key: "overview", label: "Overview" },
  { key: "financials", label: "Financials" },
  { key: "news", label: "News" },
  { key: "documents", label: "Documents" },
  { key: "community", label: "Community" },
  { key: "technicals", label: "Technicals" },
  { key: "forecasts", label: "Forecasts" },
  { key: "seasonals", label: "Seasonals" },
  { key: "options", label: "Options" },
  { key: "bonds", label: "Bonds" },
  { key: "etfs", label: "ETFs" }
];

function normalizeStockTab(value: string | undefined): StockFundamentalsTabKey {
  const normalized = String(value ?? "")
    .trim()
    .toLowerCase();
  const match = stockFundamentalsTabs.find((tab) => tab.key === normalized);
  return match?.key ?? "overview";
}

function referenceFieldsForTab(tab: StockFundamentalsTabKey): string[] {
  switch (tab) {
    case "financials":
      return ["profile", "overview", "instrument_price", "financials", "ratios", "earnings", "exchange_products"];
    case "news":
      return ["profile", "overview", "instrument_price", "news_items", "related_stocks", "related_by", "related_value", "exchange_products"];
    case "documents":
    case "community":
    case "technicals":
    case "forecasts":
    case "seasonals":
    case "options":
    case "bonds":
    case "etfs":
      return ["profile", "overview", "instrument_price", "related_stocks", "related_by", "related_value", "news_items", "exchange_products", "ratios", "earnings"];
    case "overview":
    default:
      return ["profile", "overview", "instrument_price", "related_stocks", "related_by", "related_value", "news_items", "exchange_products", "ratios", "earnings", "financials"];
  }
}
const chartRanges: ChartRange[] = ["1D", "5D", "1M", "6M", "YTD", "1Y", "5Y", "10Y", "All"];

interface CalendarAnnouncement {
  eventId: string;
  symbol?: string;
  headline?: string;
  attchmntText?: string;
  date?: string;
  source?: string;
}

interface NewsCard {
  id: string;
  title: string;
  source: string;
  dateText: string;
}
interface StoryPeer {
  symbol: string;
  name: string;
}

interface RelatedStockCard {
  instrumentId: string;
  symbol: string;
  name: string;
  exchange: string;
  value: number | null;
  changePct: number | null;
}

interface ExchangeProduct {
  instrumentId: string;
  symbol: string;
  isin: string;
  exchange: string;
  source: string;
  currency: string;
}

const energyPeers: StoryPeer[] = [
  { symbol: "ONGC", name: "Oil & Natural Gas Corp." },
  { symbol: "BPCL", name: "Bharat Petroleum" },
  { symbol: "OIL", name: "Oil India" },
  { symbol: "HINDPETRO", name: "Hindustan Petroleum" },
  { symbol: "MRPL", name: "Mangalore Refinery" },
  { symbol: "CASTROLIND", name: "Castrol India" },
  { symbol: "CHENNPETRO", name: "Chennai Petroleum" },
  { symbol: "GULFOILLUB", name: "Gulf Oil Lubricants" }
];

const fallbackNews: NewsCard[] = [
  { id: "n1", title: "Brokerages remain selective as refiners track margin pressure.", source: "Reuters", dateText: "2 days ago" },
  { id: "n2", title: "Energy names gain on stronger demand signals from Asia.", source: "Moneycontrol", dateText: "3 days ago" },
  { id: "n3", title: "Investors watch policy cues ahead of quarterly updates.", source: "CNBC TV18", dateText: "4 days ago" },
  { id: "n4", title: "Market breadth improves while heavyweights hold support levels.", source: "Economic Times", dateText: "5 days ago" },
  { id: "n5", title: "Analysts trim near-term forecasts but keep long-term targets.", source: "Bloomberg", dateText: "6 days ago" }
];
const genericPeers: StoryPeer[] = [
  { symbol: "TCS", name: "Tata Consultancy Services" },
  { symbol: "INFY", name: "Infosys" },
  { symbol: "HDFCBANK", name: "HDFC Bank" },
  { symbol: "ICICIBANK", name: "ICICI Bank" },
  { symbol: "ITC", name: "ITC" },
  { symbol: "LT", name: "Larsen & Toubro" },
  { symbol: "KOTAKBANK", name: "Kotak Mahindra Bank" },
  { symbol: "SBIN", name: "State Bank of India" }
];

function asRows(value: unknown): Record<string, unknown>[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => asRecord(item))
    .filter((item): item is Record<string, unknown> => item !== null);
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

function looksLikeCountryCode(value: string): boolean {
  return /^[A-Z]{2}$/.test(value);
}

function countryCodeFromExchange(exchange: string): string {
  switch (exchange.trim().toUpperCase()) {
    case "NSE":
    case "BSE":
    case "XNSE":
    case "XBOM":
    case "IN":
      return "IN";
    case "NASDAQ":
    case "NYSE":
    case "AMEX":
    case "ARCX":
    case "BATS":
    case "IEX":
    case "IEXG":
    case "XMEM":
    case "OTC":
    case "US":
      return "US";
    case "LSE":
    case "XLON":
    case "UK":
    case "GB":
      return "GB";
    default:
      return "";
  }
}

function countryNameFromCode(code: string): string {
  switch (code.trim().toUpperCase()) {
    case "IN":
      return "India";
    case "US":
      return "United States";
    case "GB":
      return "United Kingdom";
    default:
      return code.trim().toUpperCase();
  }
}

function marketLabelFromAssetClass(value: string): string {
  const normalized = value.trim().toUpperCase();
  switch (normalized) {
    case "ETF":
    case "ETFS":
      return "ETFs";
    case "INDEX":
    case "INDICES":
      return "Indices";
    case "BOND":
    case "BONDS":
      return "Bonds";
    case "OPTION":
    case "OPTIONS":
      return "Options";
    case "FUTURE":
    case "FUTURES":
      return "Futures";
    case "FOREX":
    case "FX":
      return "Forex";
    case "CRYPTO":
      return "Crypto";
    case "STOCK":
    case "EQUITY":
    case "SHARE":
      return "Stocks";
    default:
      return "Stocks";
  }
}


function toNum(value: unknown): number | null {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string") {
    const n = Number(value.replace(/,/g, ""));
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function toStr(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function pickNumber(rec: Record<string, unknown>, keys: string[]): number | null {
  for (const key of keys) {
    const value = toNum(rec[key]);
    if (value !== null) return value;
  }
  return null;
}

function pickString(rec: Record<string, unknown>, keys: string[]): string {
  for (const key of keys) {
    const value = toStr(rec[key]).trim();
    if (value) return value;
  }
  return "";
}

function pickSymbolFromTVName(value: unknown): string {
  const raw = toStr(value).trim();
  if (!raw) return "";
  const parts = raw.split(":");
  return (parts[parts.length - 1] ?? "").trim().toUpperCase();
}

function extractAnnouncements(payload: unknown, symbol: string): NewsCard[] {
  const rec = asRecord(payload) ?? {};
  const rows = asRows(rec.events ?? rec.data ?? rec.results);
  const normalized = symbol.trim().toUpperCase();
  const mapped = rows.map((row, idx): NewsCard | null => {
    const rowSymbol = pickString(row, ["symbol"]).toUpperCase();
    const title = pickString(row, ["headline", "attchmntText"]);
    if (!title) return null;
    return {
      id: pickString(row, ["eventId", "id"]) || `news-${idx}`,
      title,
      source: pickString(row, ["source"]) || "MarketLens",
      dateText: pickString(row, ["date", "time", "created_at"]) || "recent"
    };
  }).filter((item): item is NewsCard => item !== null);

  const preferred = mapped.filter((item, idx) => {
    const row = rows[idx];
    const rowSymbol = pickString(row, ["symbol"]).toUpperCase();
    return rowSymbol === normalized || item.title.toUpperCase().includes(normalized);
  });

  return (preferred.length > 0 ? preferred : mapped).slice(0, 15);
}
function extractRelatedStocks(payload: unknown): { cards: RelatedStockCard[]; relatedBy: string; relatedValue: string } {
  const rec = asRecord(payload) ?? {};
  const rows = asRows(rec.results);

  const cards = rows
    .map((row): RelatedStockCard | null => {
      const instrumentId = pickString(row, ["instrument_id"]);
      const symbol = pickString(row, ["symbol"]).toUpperCase();
      const name = pickString(row, ["name"]);
      if (!symbol) return null;
      return {
        instrumentId,
        symbol,
        name: name || symbol,
        exchange: pickString(row, ["exchange", "market"]),
        value: pickNumber(asRecord(row.price) ?? {}, ["value", "last_price", "price"]),
        changePct: pickNumber(asRecord(row.price) ?? {}, ["change_pct", "pct", "percent_change"])
      };
    })
    .filter((item): item is RelatedStockCard => item !== null);

  return {
    cards,
    relatedBy: pickString(rec, ["related_by"]),
    relatedValue: pickString(rec, ["related_value"])
  };
}
function resolveInstrumentCandidates(results: SearchSymbolResult[], symbol: string): string[] {
  const candidates = results
    .map((item) => {
      const instrumentId = item.instrument_id ?? item.instrument?.instrument_id ?? item.instrument_identifiers?.instrument_id;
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

function exchangeRank(exchange: string): number {
  if (exchange === "NSE") return 0;
  if (exchange === "BSE") return 1;
  return 2;
}

function normalizeListingExchange(value: string): string {
  const upper = value.trim().toUpperCase();
  if (!upper) return "";
  if (upper === "XNSE" || upper === "NSE_EQ") return "NSE";
  if (upper === "XBOM" || upper === "BSE_EQ") return "BSE";
  return upper;
}

function buildExchangeProducts(results: SearchSymbolResult[], symbol: string): ExchangeProduct[] {
  const normalized = symbol.trim().toUpperCase();
  const mapped = results
    .map((item) => {
      const instrumentId = (item.instrument_id ?? item.instrument?.instrument_id ?? item.instrument_identifiers?.instrument_id ?? "").trim();
      const itemSymbol = (item.symbol ?? item.instrument?.symbol ?? "").trim().toUpperCase();
      const directExchange = (item.exchange ?? "").trim().toUpperCase();
      const nestedExchange = (item.instrument?.exchange ?? "").trim().toUpperCase();
      const sourceExchange = (toStr(item.source) || "").trim().toUpperCase();
      let itemExchange = normalizeListingExchange(directExchange || nestedExchange || sourceExchange);
      if (looksLikeCountryCode(itemExchange)) {
        itemExchange = normalizeListingExchange(nestedExchange || sourceExchange || itemExchange);
      }
      const itemCurrency = (item.currency ?? "").trim().toUpperCase();
      const nestedIdentifiers = asRecord(item.instrument_identifiers);
      const itemIsin = toStr(item.isin ?? nestedIdentifiers?.isin).trim();
      return {
        instrumentId,
        symbol: itemSymbol,
        isin: itemIsin,
        exchange: itemExchange,
        source: itemExchange,
        currency: itemCurrency
      };
    })
    .filter((item) => item.instrumentId && item.exchange);

  const exact = mapped.filter((item) => item.symbol === normalized);
  const base = exact.length > 0 ? exact : mapped;

  const deduped: ExchangeProduct[] = [];
  const seen = new Set<string>();
  for (const item of base) {
    const key = `${item.instrumentId}::${item.exchange}`;
    if (!seen.has(key)) {
      seen.add(key);
      deduped.push(item);
    }
  }

  deduped.sort((a, b) => {
    const rankDiff = exchangeRank(a.exchange) - exchangeRank(b.exchange);
    if (rankDiff !== 0) return rankDiff;
    if (a.symbol !== b.symbol) return a.symbol.localeCompare(b.symbol);
    return a.exchange.localeCompare(b.exchange);
  });

  return deduped.slice(0, 30);
}

function buildExchangeProductsFromListings(profileData: unknown, instrumentId: string, symbol: string): ExchangeProduct[] {
  const rec = asRecord(profileData) ?? {};
  const companyProfile = asRecord(rec.company_profile) ?? {};
  const listings = asRows(rec.listings ?? companyProfile.listings);
  const defaultInstrumentId = instrumentId || pickString(rec, ["instrument_id", "_id"]) || pickString(companyProfile, ["isin"]);
  const defaultIsin = pickString(rec, ["isin", "instrument_id", "_id"]) || pickString(companyProfile, ["isin"]);
  const defaultCurrency = pickString(rec, ["currency"]) || pickString(companyProfile, ["currency"]) || "INR";
  const fallbackSymbol = symbol.trim().toUpperCase();

  const mapped = listings
    .filter((row) => {
      const active = row.active;
      return typeof active === "boolean" ? active : true;
    })
    .map((row) => {
      const tradingSymbol = pickString(row, ["trading_symbol"]);
      const tradingPrefix = tradingSymbol.includes(":") ? tradingSymbol.split(":")[0] ?? "" : "";
      const exchange = normalizeListingExchange(
        pickString(row, ["exchange", "segment", "source"]) || tradingPrefix
      );
      const itemSymbol = pickString(row, ["symbol"]).toUpperCase() || fallbackSymbol;
      return {
        instrumentId: defaultInstrumentId,
        symbol: itemSymbol,
        isin: defaultIsin,
        exchange,
        source: exchange,
        currency: defaultCurrency.toUpperCase()
      };
    })
    .filter((item) => item.instrumentId && item.exchange);

  mapped.sort((a, b) => {
    const rankDiff = exchangeRank(a.exchange) - exchangeRank(b.exchange);
    if (rankDiff !== 0) return rankDiff;
    return a.exchange.localeCompare(b.exchange);
  });

  return mapped;
}

function mergeExchangeProducts(primary: ExchangeProduct[], secondary: ExchangeProduct[]): ExchangeProduct[] {
  const merged: ExchangeProduct[] = [];
  const seen = new Set<string>();

  for (const item of [...primary, ...secondary]) {
    const key = `${item.instrumentId}::${item.exchange}`;
    if (!item.instrumentId || !item.exchange || seen.has(key)) continue;
    seen.add(key);
    merged.push(item);
  }

  merged.sort((a, b) => {
    const rankDiff = exchangeRank(a.exchange) - exchangeRank(b.exchange);
    if (rankDiff !== 0) return rankDiff;
    if (a.symbol !== b.symbol) return a.symbol.localeCompare(b.symbol);
    return a.exchange.localeCompare(b.exchange);
  });

  return merged.slice(0, 30);
}
async function fetchAllPages(
  fetchPage: (page: number) => Promise<unknown>,
  selectRows: (payload: unknown) => Record<string, unknown>[]
): Promise<Record<string, unknown>[]> {
  const items: Record<string, unknown>[] = [];
  let page = 1;
  let guard = 0;

  while (guard < 100) {
    const payload = await fetchPage(page);
    items.push(...selectRows(payload));
    const nextPage = readNextPage(payload);
    if (!nextPage) break;
    page = nextPage;
    guard += 1;
  }

  return items;
}

function chartPath(points: number[], width: number, height: number, pad: number): string {
  const max = Math.max(...points);
  const min = Math.min(...points);
  const span = max - min || 1;
  const step = (width - pad * 2) / Math.max(points.length - 1, 1);

  return points
    .map((point, index) => {
      const x = pad + index * step;
      const y = height - pad - ((point - min) / span) * (height - pad * 2);
      return `${index === 0 ? "M" : "L"} ${x.toFixed(2)} ${y.toFixed(2)}`;
    })
    .join(" ");
}

function formatCompactNumber(value: number | null, unit?: string): string {
  if (value === null || !Number.isFinite(value)) return "--";
  const abs = Math.abs(value);
  if (abs >= 1_000_000_000_000) return `${(value / 1_000_000_000_000).toFixed(2)}T${unit ? ` ${unit}` : ""}`;
  if (abs >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(2)}B${unit ? ` ${unit}` : ""}`;
  if (abs >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M${unit ? ` ${unit}` : ""}`;
  return `${value.toLocaleString("en-IN")}${unit ? ` ${unit}` : ""}`;
}
function SymbolLogo({ symbol, size = 48, instrument_id }: { symbol: string; size?: number; instrument_id: string }) {
  const src = buildInstrumentLogoUrl(symbol, instrument_id);
  if (!src) {
    return (
      <span
        style={{ width: size, height: size }}
        className="inline-flex items-center justify-center rounded-full bg-(--panel-soft) text-[0.72rem] font-semibold text-(--text)"
      >
        {symbol.slice(0, 2).toUpperCase()}
      </span>
    );
  }
  return (
    <img
      src={src}
      alt={`${symbol} logo`}
      style={{ width: size, height: size }}
      className="rounded-full object-cover"
    />
  );
}

export function StockFundamentalsPage({ symbol, initialInstrumentId, activeTab }: StockFundamentalsPageProps) {
  const { theme } = useTheme();
  const dropdownRef = useRef<HTMLDivElement | null>(null);
  const fundamentalsClientIdRef = useRef("");
  const [profile, setProfile] = useState<unknown>(null);
  const [financials, setFinancials] = useState<Record<string, unknown>[]>([]);
  const [ratios, setRatios] = useState<Record<string, unknown>[]>([]);
  const [earnings, setEarnings] = useState<Record<string, unknown>[]>([]);
  const [newsItems, setNewsItems] = useState<NewsCard[]>([]);
  const [exchangeProducts, setExchangeProducts] = useState<ExchangeProduct[]>([]);
  const [resolvedInstrumentId, setResolvedInstrumentId] = useState("");
  const [instrumentPrice, setInstrumentPrice] = useState<unknown>(null);
  const [relatedStocks, setRelatedStocks] = useState<RelatedStockCard[]>([]);
  const [relatedBy, setRelatedBy] = useState("");
  const [relatedValue, setRelatedValue] = useState("");
  const [showProductsDropdown, setShowProductsDropdown] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [range, setRange] = useState<ChartRange>("1D");
  const activeTabKey = useMemo(() => normalizeStockTab(activeTab), [activeTab]);

  useEffect(() => {
    if (fundamentalsClientIdRef.current) return;
    if (typeof window === "undefined") return;

    const key = "ml_stock_fundamentals_ws_client_id";
    const existing = String(window.sessionStorage.getItem(key) ?? "").trim();
    if (existing) {
      fundamentalsClientIdRef.current = existing;
      return;
    }

    const generated = typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
      ? crypto.randomUUID()
      : `sf-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;

    fundamentalsClientIdRef.current = generated;
    window.sessionStorage.setItem(key, generated);
  }, []);
  useEffect(() => {
    setShowProductsDropdown(false);
  }, [symbol]);

  useEffect(() => {
    if (!showProductsDropdown) return;
    const onPointerDown = (event: MouseEvent) => {
      if (!dropdownRef.current) return;
      if (!dropdownRef.current.contains(event.target as Node)) {
        setShowProductsDropdown(false);
      }
    };
    document.addEventListener("mousedown", onPointerDown);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
    };
  }, [showProductsDropdown]);

  useEffect(() => {
    const normalized = symbol.trim().toUpperCase();
    if (!normalized) {
      setExchangeProducts([]);
      return;
    }

    setLoading(true);
    setError("");
    setInstrumentPrice(null);
    setRelatedStocks([]);
    setRelatedBy("");
    setRelatedValue("");

    const normalizeSocketStateError = (state: AppSocketState) => {
      if (state === "error") {
        setError((prev) => prev || "Fundamentals websocket connection failed.");
      }
    };

    const applyReferenceData = (payload: Record<string, unknown>) => {
      const overviewPayload = asRecord(payload.overview) ?? {};
      const relatedRows = asRows(payload.related_stocks);
      const mergedRelatedRows = relatedRows.length > 0 ? relatedRows : asRows(overviewPayload.related_stocks);
      const rawRelated = mergedRelatedRows
        .map((row) => {
          const symbol = pickString(row, ["symbol"]).toUpperCase() || pickSymbolFromTVName(row.n);
          if (!symbol) return null;
          return {
            instrumentId: pickString(row, ["instrumentId", "instrument_id", "pro_name", "n"]),
            symbol,
            name: pickString(row, ["name", "description"]) || symbol,
            exchange: pickString(row, ["exchange", "market"]),
            value: pickNumber(row, ["value", "last_price", "price", "lp"]),
            changePct: pickNumber(row, ["changePct", "change_pct", "pct", "percent_change", "chp"])
          };
        })
        .filter((item): item is RelatedStockCard => item !== null);

      const rawNews = asRows(payload.news_items).map((row, idx) => ({
        id: pickString(row, ["id"]) || `news-${idx}`,
        title: pickString(row, ["title"]),
        source: pickString(row, ["source"]) || "MarketLens",
        dateText: pickString(row, ["dateText", "date", "time"]) || "recent"
      })).filter((item) => item.title.length > 0);

      const rawProducts = asRows(payload.exchange_products).map((row) => ({
        instrumentId: pickString(row, ["instrumentId", "instrument_id"]),
        symbol: pickString(row, ["symbol"]).toUpperCase(),
        isin: pickString(row, ["isin"]),
        exchange: pickString(row, ["exchange"]),
        source: pickString(row, ["source"]) || pickString(row, ["exchange"]),
        currency: pickString(row, ["currency"]).toUpperCase()
      })).filter((item) => item.instrumentId && item.exchange);

      if ("instrument_id" in payload) {
        setResolvedInstrumentId(pickString(payload, ["instrument_id"]));
      }
      if ("profile" in payload) {
        setProfile(payload.profile ?? null);
      }
      if ("exchange_products" in payload) {
        setExchangeProducts(rawProducts);
      }
      if ("financials" in payload) {
        setFinancials(asRows(payload.financials));
      }
      if ("ratios" in payload) {
        setRatios(asRows(payload.ratios));
      }
      if ("earnings" in payload) {
        setEarnings(asRows(payload.earnings));
      }
      if ("news_items" in payload) {
        setNewsItems(rawNews);
      }
      if ("instrument_price" in payload) {
        const incomingInstrumentPrice = asRecord(payload.instrument_price);
        setInstrumentPrice((previous: unknown) => {
          if (!incomingInstrumentPrice) {
            return previous ?? null;
          }
          const previousRecord = asRecord(previous) ?? {};
          const previousPrice = asRecord(previousRecord.price) ?? {};
          const incomingPrice = asRecord(incomingInstrumentPrice.price) ?? {};
          const incomingValue = pickNumber(incomingPrice, ["value", "last_price", "price", "close"]);
          const previousValue = pickNumber(previousPrice, ["value", "last_price", "price", "close"]);

          if (incomingValue === null && previousValue !== null) {
            return {
              ...previousRecord,
              ...incomingInstrumentPrice,
              price: {
                ...previousPrice,
                ...incomingPrice,
                value: previousValue
              }
            };
          }

          return incomingInstrumentPrice;
        });
      }
      if ("related_stocks" in payload) {
        setRelatedStocks(rawRelated.slice(0, 8));
      }
      if ("related_by" in payload || "related_by" in overviewPayload) {
        setRelatedBy(pickString(payload, ["related_by"]) || pickString(overviewPayload, ["related_by"]));
      }
      if ("related_value" in payload || "related_value" in overviewPayload) {
        setRelatedValue(pickString(payload, ["related_value"]) || pickString(overviewPayload, ["related_value"]));
      }
      setError("");
      setLoading(false);
    };

    const unsubscribe = subscribeReferenceSessionSocket<{ type?: string; data?: unknown }>(
      {
        symbols: [normalized],
        clientId: fundamentalsClientIdRef.current,
        level: "L5",
        session: `qs_multiplexer_full_${(`${normalized}${activeTabKey}`).replace(/[^A-Za-z0-9]/g, "").toLowerCase() || "default"}`,
        fields: referenceFieldsForTab(activeTabKey),
        tab: activeTabKey,
        page: activeTabKey === "overview" ? "symbol_overview" : `symbol_${activeTabKey}`,
        usePageBootstrap: true
      },
      {
        onState: normalizeSocketStateError,
        onMessage: (message) => {
          const rawType = String(message?.type ?? "").trim().toLowerCase();
          const data = asRecord(message?.data) ?? {};
          const looksLikeSnapshot = Boolean(
            data.overview !== undefined ||
            data.profile !== undefined ||
            data.instrument_price !== undefined ||
            data.exchange_products !== undefined
          );
          const type = rawType === "reference" && looksLikeSnapshot ? "reference_snapshot" : rawType;

          if (type === "session_state" || type === "session_clock") {
            return;
          }

          if (type === "reference_loading") {
            setLoading(true);
            return;
          }

          if (type === "reference_error") {
            const details = pickString(data, ["message"]) || `No fundamentals data found for ${normalized}.`;
            setError(details);
            setExchangeProducts([]);
            setLoading(false);
            return;
          }

          if (type === "reference_snapshot") {
            applyReferenceData(data);
            return;
          }

          if (type === "reference_update") {
            const patch = asRecord(data.patch);
            if (patch) {
              applyReferenceData(patch);
            }
            return;
          }
        }
      }
    );

    return () => {
      unsubscribe();
    };
  }, [symbol, initialInstrumentId, activeTabKey]);

  const profileRec = asRecord(profile) ?? {};
  const profileInfo = asRecord(profileRec.profile) ?? {};
  const profileRow = asRecord(profileRec.record) ?? profileRec;
  const companyProfile = asRecord(profileRec.company_profile) ?? {};
  const classification = asRecord(profileRec.classification) ?? {};
  const keyStats = asRecord(profileRec.key_stats) ?? {};

  const name = pickString(profileRow, ["name"]) || pickString(profileInfo, ["name"]) || pickString(companyProfile, ["name"]) || symbol.toUpperCase();
  const ticker = pickString(profileRow, ["ticker", "symbol"]) || pickString(profileInfo, ["ticker", "symbol"]) || pickString(companyProfile, ["symbol"]) || symbol.toUpperCase();
  const exchange = pickString(profileRow, ["exchange"]) || pickString(profileInfo, ["exchange"]) || "NSE";
  const selectedProduct = exchangeProducts.find((item) => item.instrumentId === resolvedInstrumentId) ?? null;
  const instrumentIdFromProfile =
    pickString(profileRow, ["instrument_id", "_id"]) ||
    pickString(profileInfo, ["instrument_id", "_id"]) ||
    pickString(companyProfile, ["instrument_id", "_id", "isin"]) ||
    pickString(profileRec, ["instrument_id", "_id"]);
  const displayInstrumentId = (
    resolvedInstrumentId ||
    (initialInstrumentId ?? "").trim() ||
    selectedProduct?.instrumentId ||
    instrumentIdFromProfile
  ).trim();
  const displayExchange = selectedProduct?.exchange || exchange;
  const stocksCount = exchangeProducts.length;
  const futuresCount = exchangeProducts.filter((item) => /(fut|future)/i.test(item.symbol) || /(fut|future)/i.test(item.exchange)).length;

  const pricePayload = asRecord(instrumentPrice) ?? {};
  const livePrice = asRecord(pricePayload.price) ?? {};

  const profileLastPrice = pickNumber(profileRow, ["current_price", "last_price", "last_value", "price", "c", "close"]) ??
    pickNumber(profileInfo, ["current_price", "last_price", "price"]) ?? 0;
  const profilePrevClose = pickNumber(profileRow, ["previous_close", "prev_close", "pc", "open"]) ??
    pickNumber(profileInfo, ["previous_close", "prev_close"]);

  const priceValue = pickNumber(livePrice, ["value", "last_price", "price", "close"]);
  const priceChange = pickNumber(livePrice, ["change", "change_abs", "delta"]);
  const priceChangePct = pickNumber(livePrice, ["change_pct", "pct", "percent_change"]);
  const pricePrev = pickNumber(livePrice, ["prev", "previous_close", "prev_close"]);

  const lastPrice = priceValue ?? profileLastPrice;
  const prevClose = pricePrev ?? (priceChange !== null ? lastPrice - priceChange : (profilePrevClose ?? lastPrice));
  const absChange = priceChange ?? (lastPrice - prevClose);
  const pctChange = priceChangePct ?? (prevClose !== 0 ? (absChange / prevClose) * 100 : 0);
  const currencyCode = pickString(profileRow, ["currency"]) || pickString(profileInfo, ["currency"]) || "INR";
  const priceStatus = pickString(pricePayload, ["market_status"]);
  const priceAsOfText = pickString(pricePayload, ["as_of_text"]);

  const marketCap = pickNumber(profileRow, ["market_cap", "marketCapitalization"]) ??
    pickNumber(profileInfo, ["market_cap"]) ??
    pickNumber(keyStats, ["market_cap", "marketCapitalization"]);
  const epsTtm = (() => {
    const metric = asRecord(ratios[0]?.metric ?? ratios[0]?.metrics) ?? {};
    return pickNumber(metric, ["epsTTM", "eps_ttm", "eps"]) ??
      pickNumber(keyStats, ["eps_ttm", "epsTTM"]);
  })();
  const peTtm = (() => {
    const metric = asRecord(ratios[0]?.metric ?? ratios[0]?.metrics) ?? {};
    return pickNumber(metric, ["peTTM", "pe_ttm", "peRatio", "pe"]) ??
      pickNumber(keyStats, ["pe_ttm", "peTTM"]);
  })();
  const dividendYield = (() => {
    const metric = asRecord(ratios[0]?.metric ?? ratios[0]?.metrics) ?? {};
    return pickNumber(metric, ["currentDividendYieldTTM", "dividendYieldIndicatedAnnual", "dividend_yield"]);
  })();

  const sector = pickString(profileInfo, ["sector"]) ||
    pickString(profileRow, ["gsector", "sector"]) ||
    pickString(classification, ["sector", "macro"]);
  const industry = pickString(profileInfo, ["industry"]) ||
    pickString(profileRow, ["finnhubIndustry", "industry"]) ||
    pickString(classification, ["industry", "basic_industry"]);
  const ceo = pickString(profileRow, ["ceo"]) || pickString(profileInfo, ["ceo"]) || pickString(companyProfile, ["ceo"]);
  const headquarters = pickString(profileRow, ["headquarters", "city"]) ||
    pickString(profileInfo, ["city"]) ||
    pickString(companyProfile, ["headquarters"]);
  const founded = pickString(profileRow, ["founded"]) || pickString(profileInfo, ["founded"]) || pickString(companyProfile, ["founded"]);
  const ipoDate = pickString(profileRow, ["ipoDate"]) ||
    pickString(profileInfo, ["ipo_date"]) ||
    pickString(companyProfile, ["ipo_date", "listing_date"]);
  const website = pickString(profileRow, ["weburl"]) || pickString(profileInfo, ["website"]) || pickString(companyProfile, ["website"]);
  const isin = pickString(profileRow, ["isin"]) ||
    pickString(profileInfo, ["isin"]) ||
    pickString(companyProfile, ["isin"]) ||
    pickString(profileRec, ["instrument_id", "_id"]);
  const description = pickString(profileRow, ["description", "business_summary"]) ||
    pickString(profileInfo, ["description"]) ||
    pickString(profileRec, ["business_summary"]);
  const countryCodeRaw =
    pickString(profileRow, ["country_code", "country"]) ||
    pickString(profileInfo, ["country_code", "country"]) ||
    pickString(companyProfile, ["country_code", "country"]) ||
    countryCodeFromExchange(displayExchange);
  const countryCode = looksLikeCountryCode(countryCodeRaw.toUpperCase()) ? countryCodeRaw.toUpperCase() : "";
  const countryName = countryCode ? countryNameFromCode(countryCode) : "Global";
  const assetClass =
    pickString(profileRow, ["asset_class", "type"]) ||
    pickString(profileInfo, ["asset_class", "type"]) ||
    pickString(companyProfile, ["asset_class", "type"]) ||
    pickString(profileRec, ["asset_class", "type"]);
  const marketLabel = marketLabelFromAssetClass(assetClass);
  const industryLabel = industry || sector || "Industry";

  const latestEarnings = earnings[0] ?? {};
  const nextReportDate = pickString(latestEarnings, ["reportDate", "report_date", "date", "fiscalDateEnding"]);
  const reportPeriod = pickString(latestEarnings, ["period", "fiscalPeriod", "quarter", "fiscalQuarter"]);
  const epsEstimate = pickNumber(latestEarnings, ["epsEstimate", "eps_estimate", "estimateEPS", "eps"]) ?? epsTtm;
  const revenueEstimate = pickNumber(latestEarnings, ["revenueEstimate", "revenue_estimate", "estimateRevenue", "revenue"]);
  const netIncomeFy = pickNumber(latestEarnings, ["netIncome", "net_income", "netIncomeFY"]) ??
    pickNumber(financials[0] ?? {}, ["netIncome", "net_income", "profit_after_tax", "pat"]);
  const revenueFy = pickNumber(latestEarnings, ["revenue", "totalRevenue", "revenueFY"]) ??
    pickNumber(financials[0] ?? {}, ["revenue", "total_revenue", "sales"]);
  const sharesFloat = pickNumber(profileRow, ["free_float", "shares_float", "sharesFloat"]) ??
    pickNumber(profileInfo, ["free_float", "shares_float"]) ??
    pickNumber(companyProfile, ["shares_outstanding"]);
  const beta1y = (() => {
    const metric = asRecord(ratios[0]?.metric ?? ratios[0]?.metrics) ?? {};
    return pickNumber(metric, ["beta", "beta1Y", "beta_1y"]);
  })();

  const chartPoints = useMemo(() => {
    const series = ratios
      .slice(0, 120)
      .map((row, idx) => {
        const metric = asRecord(row.metric ?? row.metrics) ?? {};
        const value = pickNumber(metric, ["peTTM", "pbAnnual", "psTTM", "roeTTM", "netMargin"]);
        if (value !== null) return value;
        const fallback = lastPrice + Math.sin(idx / 3) * 2 + (idx % 7) * 0.08;
        return fallback;
      })
      .filter((v) => Number.isFinite(v));

    if (series.length >= 20) return series.reverse();

    const base = lastPrice || 100;
    return Array.from({ length: 120 }, (_, i) => {
      const wave = Math.sin(i / 6) * 2.1 + Math.cos(i / 17) * 1.2;
      const drift = i * 0.015;
      return base + wave + drift;
    });
  }, [ratios, lastPrice]);

  const [chartLine, chartArea] = useMemo(() => {
    const width = 1280;
    const height = 340;
    const pad = 8;
    const line = chartPath(chartPoints, width, height, pad);
    const area = `${line} L ${width - pad} ${height - pad} L ${pad} ${height - pad} Z`;
    return [line, area];
  }, [chartPoints, range]);

  const peers = useMemo(() => {
    if (relatedStocks.length > 0) {
      return relatedStocks;
    }
    const tag = `${sector} ${industry}`.toUpperCase();
    const source = tag.includes("ENERGY") || tag.includes("OIL") || tag.includes("REFIN") ? energyPeers : genericPeers;
    return source
      .filter((p) => p.symbol !== ticker)
      .slice(0, 8)
      .map((p) => ({
        instrumentId: "",
        symbol: p.symbol,
        name: p.name,
        exchange: "",
        value: null,
        changePct: null
      }));
  }, [relatedStocks, sector, industry, ticker]);

  const performanceRows = useMemo(() => {
    const rows = financials.slice(0, 5).reverse();
    if (rows.length === 0) {
      return [
        { q: "Q3 '24", revenue: 10.8, net: 0.9, margin: 7.4 },
        { q: "Q4 '24", revenue: 11.2, net: 0.8, margin: 7.1 },
        { q: "Q1 '25", revenue: 10.9, net: 1.0, margin: 10.4 },
        { q: "Q2 '25", revenue: 11.1, net: 0.85, margin: 6.7 },
        { q: "Q3 '25", revenue: 11.3, net: 0.92, margin: 6.6 }
      ];
    }
    return rows.map((row, idx) => {
      const metric = asRecord(row.metric ?? row.metrics) ?? row;
      const revenue = pickNumber(metric, ["revenue", "total_revenue", "sales"]) ?? 1;
      const net = pickNumber(metric, ["netIncome", "net_income", "profit_after_tax", "pat"]) ?? revenue * 0.08;
      const marginRaw = revenue !== 0 ? (net / revenue) * 100 : 0;
      return {
        q: pickString(row, ["period", "quarter", "fiscalPeriod"]) || `Q${idx + 1}`,
        revenue: Math.max(Math.abs(revenue), 0.1),
        net: Math.max(Math.abs(net), 0.05),
        margin: Number.isFinite(marginRaw) ? marginRaw : 0
      };
    });
  }, [financials]);

  const conversionBars = useMemo(() => {
    const revenue = revenueFy ?? 220;
    const cogs = -(revenue * 0.56);
    const gross = revenue * 0.44;
    const opEx = -(revenue * 0.21);
    const opIncome = revenue * 0.23;
    const nonOp = -(revenue * 0.04);
    const taxes = -(revenue * 0.03);
    const net = netIncomeFy ?? revenue * 0.16;
    return [revenue, cogs, gross, opEx, opIncome, nonOp, taxes, net];
  }, [netIncomeFy, revenueFy]);

  const debtCoverage = useMemo(() => {
    const rows = financials.slice(0, 5).reverse();
    if (rows.length === 0) {
      return [
        { debt: 0.2, fcf: 0.15, cash: 0.3 },
        { debt: 3.6, fcf: 0.0, cash: 0.5 },
        { debt: 0.1, fcf: 0.2, cash: 0.0 },
        { debt: 3.7, fcf: 0.0, cash: 0.9 },
        { debt: 0.1, fcf: 0.18, cash: 0.0 }
      ];
    }
    return rows.map((row) => {
      const metric = asRecord(row.metric ?? row.metrics) ?? row;
      return {
        debt: Math.max(Math.abs(pickNumber(metric, ["totalDebt", "debt", "borrowings"]) ?? 0.2), 0.05),
        fcf: Math.max(Math.abs(pickNumber(metric, ["freeCashFlow", "fcf", "cashFlow"]) ?? 0.1), 0.03),
        cash: Math.max(Math.abs(pickNumber(metric, ["cash", "cashAndEquivalents", "cash_equivalents"]) ?? 0.2), 0.05)
      };
    });
  }, [financials]);

  const earningsDots = useMemo(() => {
    const rows = earnings.slice(0, 5).reverse();
    if (rows.length === 0) {
      return [
        { actual: 12.8, estimate: 13.2 },
        { actual: 16.4, estimate: 14.1 },
        { actual: 11.9, estimate: 12.6 },
        { actual: 12.0, estimate: 13.0 },
        { actual: null, estimate: 14.6 }
      ];
    }
    return rows.map((row) => ({
      actual: pickNumber(row, ["epsActual", "actualEPS", "eps"]) ?? null,
      estimate: pickNumber(row, ["epsEstimate", "estimateEPS", "eps_estimate"]) ?? null
    }));
  }, [earnings]);

  const displayNews = useMemo(() => (newsItems.length > 0 ? newsItems.slice(0, 15) : fallbackNews), [newsItems]);
  const perfRevenueMax = Math.max(...performanceRows.map((row) => row.revenue), 1);
  const perfNetMax = Math.max(...performanceRows.map((row) => row.net), 1);
  const convMax = Math.max(...conversionBars.map((v) => Math.abs(v)), 1);
  const debtMax = Math.max(...debtCoverage.flatMap((r) => [r.debt, r.fcf, r.cash]), 1);
  const earningsMax = Math.max(...earningsDots.flatMap((d) => [d.actual ?? 0, d.estimate ?? 0]), 1);
  const perfMarginMin = Math.min(...performanceRows.map((row) => row.margin));
  const perfMarginMax = Math.max(...performanceRows.map((row) => row.margin));
  const perfMarginSpan = Math.max(perfMarginMax - perfMarginMin, 0.0001);
  const perfLinePoints = performanceRows.map((row, idx) => {
    const x = ((idx + 0.5) / performanceRows.length) * 100;
    const y = 78 - (((row.margin - perfMarginMin) / perfMarginSpan) * 66);
    return `${x.toFixed(2)},${y.toFixed(2)}`;
  }).join(" ");
  const badgeClasses = absChange >= 0 ? "text-[#009f8f]" : "text-[#d14d60]";
  const chartStroke = absChange >= 0 ? "#009f8f" : "#d14d60";
  const encodedSymbol = encodeURIComponent(symbol);
  const isDark = theme === "dark";
  const productToggleClass = isDark
    ? "inline-flex items-center gap-2 rounded-md border border-(--border) bg-[#141f32] px-3 py-1.5 text-(--text) hover:bg-[#1a2940]"
    : "inline-flex items-center gap-2 rounded-md border border-(--border) bg-[#f3f3f3] px-3 py-1.5 text-(--text) hover:bg-[#ebebeb]";
  const actionButtonClass = isDark
    ? "rounded-md border border-(--border) bg-[#1b2940] px-3 py-1.5 text-[0.9rem] font-semibold leading-none text-(--text-muted)"
    : "rounded-md border border-(--border) bg-[#ededed] px-3 py-1.5 text-[0.9rem] font-semibold leading-none text-(--text-muted)";
  const liveButtonClass = isDark
    ? "rounded-md border border-[#2c6f73] bg-[#153a3d] px-3 py-1.5 text-[0.9rem] leading-none text-[#7cd9d0]"
    : "rounded-md border border-[#b6e3e1] bg-[#cceeee] px-3 py-1.5 text-[0.9rem] leading-none text-[#0f6f71]";
  const productsPopupClass = isDark
    ? "absolute left-0 top-full z-30 mt-2 w-[min(460px,calc(100vw-2.5rem))] rounded-xl border border-(--border) bg-[#101927] p-3 shadow-[0_10px_30px_rgba(0,0,0,0.45)] sm:p-4"
    : "absolute left-0 top-full z-30 mt-2 w-[min(460px,calc(100vw-2.5rem))] rounded-xl border border-(--border) bg-[#f5f5f5] p-3 shadow-[0_10px_30px_rgba(0,0,0,0.12)] sm:p-4";
  const productsHeadClass = isDark ? "sticky top-0 bg-[#101927]" : "sticky top-0 bg-[#f5f5f5]";
  const selectedRowClass = isDark ? "bg-[#203656] text-white" : "bg-[#27282b] text-white";
  const sourceBadgeClass = isDark
    ? "inline-flex h-4 w-4 items-center justify-center rounded-full bg-[#233653] text-[0.55rem] font-semibold text-[#a9c7ff]"
    : "inline-flex h-4 w-4 items-center justify-center rounded-full bg-[#d8d8d8] text-[0.55rem] font-semibold text-[#3d3d3d]";

  return (
    <div className="flex flex-col gap-3.5 px-0 pb-6">
      <section className="rounded-xl border border-(--border) bg-(--panel) p-4 sm:p-5">
        <div className="mb-2 text-[0.78rem] text-(--text-muted)">
          Markets / {countryName} / {marketLabel} / {industryLabel} / {name}
        </div>

        <div className="relative flex flex-col gap-4 sm:flex-row sm:items-start sm:justify-between" ref={dropdownRef}>
          <div className="flex items-start gap-4">
            {pickString(profileInfo, ["logo"]) ? (
              <img src={pickString(profileInfo, ["logo"])} alt={`${ticker} logo`} className="h-20 w-20 rounded-full object-cover ring-1 ring-(--border)" />
            ) : (
              <SymbolLogo symbol={ticker} size={80} instrument_id={displayInstrumentId} />
            )}
            <div>
              <h1 className="font-['Space_Grotesk',sans-serif] text-[1.95rem] leading-[1.15] text-(--text)">{name}</h1>
              <div className="relative mt-2 flex flex-wrap items-center gap-2 text-[0.76rem]">
                <button
                  type="button"
                  onClick={() => setShowProductsDropdown((prev) => !prev)}
                  className={productToggleClass}
                  aria-expanded={showProductsDropdown}
                  aria-label="Toggle products dropdown"
                >
                  <span className="font-semibold">{ticker}</span>
                  <span className="text-(--text-muted)">&middot;</span>
                  <span>{displayExchange}</span>
                  <svg className={`h-3 w-3 transition-transform ${showProductsDropdown ? "rotate-180" : ""}`} viewBox="0 0 20 20" fill="currentColor" aria-hidden="true">
                    <path fillRule="evenodd" d="M5.23 7.21a.75.75 0 011.06.02L10 11.168l3.71-3.938a.75.75 0 111.08 1.04l-4.25 4.51a.75.75 0 01-1.08 0l-4.25-4.51a.75.75 0 01.02-1.06z" clipRule="evenodd" />
                  </svg>
                </button>
                <button
                  type="button"
                  className={actionButtonClass}
                  aria-label="Actions"
                >
                  -
                </button>
                <button
                  type="button"
                  className={liveButtonClass}
                  aria-label="Live updates"
                >
                  &#9819;
                </button>
                {showProductsDropdown ? (
                  <div className={productsPopupClass}>
                    <div className="text-[1.1rem] font-semibold text-(--text)">Products</div>
                    <div className="mt-2 flex items-center gap-6 border-b border-(--border) text-[0.95rem]">
                      <button type="button" className="border-b-2 border-(--text) pb-1.5 font-medium text-(--text)">
                        Stocks <span className="ml-1 rounded-full bg-(--border) px-1.5 text-[0.72rem]">{stocksCount}</span>
                      </button>
                      <button type="button" className="pb-1.5 text-(--text-muted)">
                        Futures <span className="ml-1 rounded-full bg-(--border) px-1.5 text-[0.72rem]">{futuresCount}</span>
                      </button>
                    </div>
                    <div className="mt-2 max-h-[500px] overflow-y-auto pr-1">
                      <table className="min-w-full text-left">
                        <thead className={productsHeadClass}>
                          <tr className="text-[0.76rem] text-(--text-muted)">
                            <th className="px-2 py-2 font-medium">Symbol</th>
                            <th className="px-2 py-2 font-medium">ISIN</th>
                            <th className="px-2 py-2 font-medium">Source</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(exchangeProducts.length > 0 ? exchangeProducts : [{ instrumentId: "", symbol: ticker, isin, exchange: displayExchange, source: displayExchange, currency: currencyCode }]).map((row) => {
                            const isSelected = Boolean(row.instrumentId) && row.instrumentId === resolvedInstrumentId;
                            return (
                              <tr key={`${row.instrumentId || row.symbol}-${row.exchange}`} className={isSelected ? selectedRowClass : "text-(--text)"}>
                                <td className="px-2 py-2 text-[0.9rem]">
                                  <span className={isSelected ? "font-semibold text-white" : "font-semibold"}>{row.symbol || ticker}</span>
                                  <span className={isSelected ? "ml-1 text-[0.72rem] text-white/70" : "ml-1 text-[0.72rem] text-(--text-muted)"}>{row.currency || currencyCode}</span>
                                </td>
                                <td className={isSelected ? "px-2 py-2 text-[0.9rem] text-white" : "px-2 py-2 text-[0.9rem]"}>{row.isin || "--"}</td>
                                <td className="px-2 py-2 text-[0.9rem]">
                                  <span className="inline-flex items-center gap-2">
                                    <span className={sourceBadgeClass}>
                                      {(row.source || row.exchange || "--").slice(0, 2)}
                                    </span>
                                    <span className={isSelected ? "text-white" : ""}>{row.source || row.exchange || "--"}</span>
                                  </span>
                                </td>
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>
                  </div>
                ) : null}
              </div>
              <div className="mt-2 flex items-end gap-2">
                <div className="text-[2.75rem] leading-none tracking-tight text-(--text)">{lastPrice > 0 ? lastPrice.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : "--"}</div>
                <div className="pb-1 text-[0.9rem] text-(--text-muted)">{currencyCode}</div>
                <div className={`pb-1 text-[1.4rem] font-semibold ${badgeClasses}`}>
                  {absChange >= 0 ? "+" : ""}{absChange.toFixed(2)} {absChange >= 0 ? "+" : ""}{pctChange.toFixed(2)}%
                </div>
              </div>
              {priceStatus || priceAsOfText ? (
                <div className="mt-1 flex flex-wrap items-center gap-2 text-[0.82rem] text-(--text-muted)">
                  {priceStatus ? <span>{priceStatus}</span> : null}
                  {priceStatus && priceAsOfText ? <span aria-hidden="true">&middot;</span> : null}
                  {priceAsOfText ? <span>{priceAsOfText}</span> : null}
                </div>
              ) : null}
            </div>
          </div>
        </div>

        <div className="mt-5 border-b border-(--border)">
          <div className="flex flex-wrap gap-4 pb-2 text-[0.84rem] text-(--text-muted)">
            {
            stockFundamentalsTabs.map((tab) => {
              const href =
                tab.key === "overview"
                  ? `/stocks/${encodedSymbol}`
                  : `/stocks/${encodedSymbol}/${tab.key}`;
              const isActive = tab.key === activeTabKey;
              return (
                <a
                  key={tab.key}
                  href={href}
                  className={
                    isActive
                      ? "border-b-2 border-(--text) pb-1 font-semibold text-(--text)"
                      : "pb-1 hover:text-(--text)"
                  }
                >
                  {tab.label}
                </a>
              );
            })
          }
          </div>
        </div>

        {activeTabKey === "financials" ? (
          <FinancialsTabView
            marketCap={marketCap}
            dividendYield={dividendYield}
            peTtm={peTtm}
            epsTtm={epsTtm}
            founded={founded}
            ceo={ceo}
            website={website}
            description={description}
            nextReportDate={nextReportDate}
            revenueFy={revenueFy}
            netIncomeFy={netIncomeFy}
            performanceRows={performanceRows}
            conversionBars={conversionBars}
            debtCoverage={debtCoverage}
            earningsDots={earningsDots}
          />
        ) : (
          <>
          <div className="mt-5">
          <div className="mb-2 font-['Space_Grotesk',sans-serif] text-[1.85rem] text-(--text)">Chart</div>
          <div className="rounded-xl border border-(--border) bg-(--panel-soft) p-2 sm:p-3">
            <svg className="h-[360px] w-full" viewBox="0 0 1280 340" preserveAspectRatio="none" aria-label="Price chart">
              <defs>
                <linearGradient id="fund-chart-fill" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%" stopColor={chartStroke} stopOpacity="0.28" />
                  <stop offset="100%" stopColor={chartStroke} stopOpacity="0.02" />
                </linearGradient>
              </defs>
              <path d={chartArea} fill="url(#fund-chart-fill)" />
              <path d={chartLine} fill="none" stroke={chartStroke} strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
            </svg>
          </div>

          <div className="mt-3 grid grid-cols-3 gap-2 text-center sm:grid-cols-9">
            {chartRanges.map((item) => (
              <button
                key={item}
                type="button"
                onClick={() => setRange(item)}
                className={range === item ? "rounded-md bg-(--panel-soft) px-2 py-2 text-[0.77rem] font-semibold text-(--text)" : "rounded-md px-2 py-2 text-[0.77rem] text-(--text-muted) hover:bg-(--panel-soft)"}
              >
                <div>{item.toLowerCase().replace("ytd", "year to date")}</div>
                <div className={badgeClasses}>{(pctChange * (Math.random() * 0.2 + 0.8)).toFixed(2)}%</div>
              </button>
            ))}
          </div>
        </div>

        <div className="mt-10">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.75rem] font-semibold text-(--text)">Upcoming earnings &#8250;</h2>
          <div className="mt-4 gap-y-5 gap-x-8" style={{ display: "grid", gridTemplateColumns: "repeat(4, minmax(0, 1fr))" }}>
            <div>
              <div className="text-[0.86rem] text-(--text)">Next report date</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{nextReportDate ? `~ ${nextReportDate}` : "--"}</div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Report period</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{reportPeriod || "--"}</div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">EPS estimate</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{epsEstimate !== null ? epsEstimate.toFixed(2) : "--"} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Revenue estimate</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{revenueEstimate !== null ? formatCompactNumber(revenueEstimate) : "--"} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
          </div>
        </div>

        <div className="mt-10">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.75rem] font-semibold text-(--text)">Key stats &#8250;</h2>
          <div className="mt-4 gap-y-5 gap-x-8" style={{ display: "grid", gridTemplateColumns: "repeat(4, minmax(0, 1fr))" }}>
            <div>
              <div className="text-[0.86rem] text-(--text)">Market capitalization</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{formatCompactNumber(marketCap)} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Dividend yield (indicated) &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{dividendYield !== null ? `${dividendYield.toFixed(2)}%` : "--"}</div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Price to earnings ratio (TTM) &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{peTtm !== null ? peTtm.toFixed(2) : "--"}</div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Basic EPS (TTM) &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{epsTtm !== null ? epsTtm.toFixed(2) : "--"} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Net income (FY) &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{formatCompactNumber(netIncomeFy)} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Revenue (FY) &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{formatCompactNumber(revenueFy)} <span className="text-[0.72rem] text-(--text-muted)">INR</span></div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Shares float &#8250;</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{formatCompactNumber(sharesFloat)}</div>
            </div>
            <div>
              <div className="text-[0.86rem] text-(--text)">Beta (1Y)</div>
              <div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{beta1y !== null ? beta1y.toFixed(2) : "--"}</div>
            </div>
          </div>
        </div>

        <div className="mt-10">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.75rem] font-semibold text-(--text)">About {name}</h2>
          <div className="mt-4 gap-x-8 gap-y-5" style={{ display: "grid", gridTemplateColumns: "repeat(4, minmax(0, 1fr))" }}>
            <div><div className="text-[0.86rem] text-(--text)">Sector</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{sector || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">Industry</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{industry || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">CEO</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{ceo || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">Website</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{website || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">Headquarters</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{headquarters || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">Founded</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{founded || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">IPO date</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{ipoDate || "--"}</div></div>
            <div><div className="text-[0.86rem] text-(--text)">Identifiers</div><div className="mt-1 text-[1.12rem] font-medium leading-[1.25] text-(--text)">{isin || "--"}</div></div>
          </div>

          <p className="mt-6 max-w-[130ch] text-[1.03rem] leading-[1.6] text-(--text)">
            {description || "Company profile description is not available for this instrument yet."}
          </p>
        </div>

        <div className="mt-8">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.9rem] text-(--text)">Related stocks</h2>
          <div className="mt-1 text-[0.82rem] text-(--text-muted)">
            Check out other names from the same {relatedBy ? relatedBy.replace("_", " ") : "industry"}
            {relatedValue ? ` (${relatedValue})` : ""} as {ticker}.
          </div>
          <div className="mt-3 flex gap-3 overflow-x-auto pb-1">
            {peers.map((peer) => {
              const pct = peer.changePct;
              return (
                <div key={`${peer.symbol}-${peer.instrumentId || "fallback"}`} className="min-w-[220px] rounded-xl border border-(--border) bg-(--panel-soft) p-3">
                  <div className="flex items-start gap-2.5">
                    <SymbolLogo symbol={peer.symbol} size={30} instrument_id={peer.instrumentId || ""} />
                    <div>
                      <div className="text-[0.82rem] font-semibold text-(--text)">{peer.symbol}</div>
                      <div className="line-clamp-1 text-[0.72rem] text-(--text-muted)">{peer.name}</div>
                    </div>
                  </div>
                  <div className="mt-2 text-[0.92rem] text-(--text)">
                    {peer.value !== null ? `${peer.value.toFixed(2)} INR` : "-- INR"}
                  </div>
                  <div className={pct !== null && pct >= 0 ? "text-[0.82rem] text-[#009f8f]" : "text-[0.82rem] text-[#d14d60]"}>
                    {pct !== null ? `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%` : "--"}
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        <div className="mt-10">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.9rem] text-(--text)">Financials&#8250;</h2>
          <div className="mt-3 grid gap-6 md:grid-cols-2">
            <section>
              <div className="mb-2 flex items-center justify-between text-[0.78rem] text-(--text)">
                <span className="font-semibold">Performance <span className="inline-flex h-4 w-4 items-center justify-center rounded-full bg-(--border) text-[0.62rem] text-(--text-muted)">?</span></span>
                <span className="text-(--text-muted)">Annual <span className="ml-2 rounded bg-(--panel-soft) px-1.5 py-0.5 text-(--text)">Quarterly</span></span>
              </div>
              <div className="relative h-36 border-y border-(--border)">
                <div className="pointer-events-none absolute inset-0 flex flex-col justify-between text-[0.62rem] text-(--text-muted)">
                  <span className="self-end">2.80T</span><span className="self-end">2.10T</span><span className="self-end">1.40T</span><span className="self-end">700.0B</span><span className="self-end">0.00</span>
                </div>
                <div className="flex h-full items-end justify-between gap-2 px-1 pr-10">
                  {performanceRows.map((row) => (
                    <div key={`perf-wide-${row.q}`} className="grid h-full flex-1 grid-cols-2 items-end gap-1 pb-1">
                      <div className="rounded-sm bg-[#4f86f7]" style={{ height: `${Math.max((row.revenue / perfRevenueMax) * 82, 6)}%` }} />
                      <div className="rounded-sm bg-[#66c4c7]" style={{ height: `${Math.max((row.net / perfNetMax) * 54, 5)}%` }} />
                    </div>
                  ))}
                </div>
                <svg className="pointer-events-none absolute inset-0 h-full w-full" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
                  <polyline points={perfLinePoints} fill="none" stroke="#ff8c2a" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" />
                  {performanceRows.map((row, idx) => {
                    const x = ((idx + 0.5) / performanceRows.length) * 100;
                    const y = 78 - (((row.margin - perfMarginMin) / perfMarginSpan) * 66);
                    return (
                      <circle
                        key={`perf-dot-${row.q}-${idx}`}
                        cx={x}
                        cy={y}
                        r="1.1"
                        fill="#ffffff"
                        stroke="#ff8c2a"
                        strokeWidth="1"
                      />
                    );
                  })}
                </svg>
              </div>
              <div className="mt-1 flex items-center justify-between text-[0.64rem] text-(--text-muted)">
                {performanceRows.map((row) => (<span key={`perf-l-${row.q}`}>{row.q}</span>))}
              </div>
              <div className="mt-2 flex items-center justify-center gap-3 text-[0.64rem] text-(--text-muted)">
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#4f86f7]" />Revenue</span>
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#66c4c7]" />Net income</span>
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#ff8c2a]" />Net margin %</span>
              </div>
            </section>

            <section>
              <div className="mb-2 flex items-center justify-between text-[0.78rem] text-(--text)">
                <span className="font-semibold">Revenue to profit conversion <span className="inline-flex h-4 w-4 items-center justify-center rounded-full bg-(--border) text-[0.62rem] text-(--text-muted)">?</span></span>
                <span className="text-(--text-muted)">Annual <span className="ml-2 rounded bg-(--panel-soft) px-1.5 py-0.5 text-(--text)">Quarterly</span></span>
              </div>
              <div className="relative h-36 border-y border-(--border) px-1 pr-10">
                <div className="absolute inset-x-1 top-1/2 h-px bg-(--border)" />
                <div className="pointer-events-none absolute right-0 top-0 bottom-0 flex flex-col justify-between text-[0.62rem] text-(--text-muted)">
                  <span>2.80T</span><span>2.10T</span><span>1.40T</span><span>700.0B</span><span>0.00</span>
                </div>
                <div className="grid h-full grid-cols-8 items-stretch gap-2">
                  {conversionBars.map((val, idx) => (
                    <div key={`conv-wide-${idx}`} className="relative h-full">
                      <div
                        className={val >= 0 ? "absolute bottom-1/2 left-1/2 w-7 -translate-x-1/2 rounded-sm bg-[#3f78df]" : "absolute left-1/2 top-1/2 w-7 -translate-x-1/2 rounded-sm bg-[#f43f87]"}
                        style={{ height: `${Math.max((Math.abs(val) / convMax) * 84, 4)}%` }}
                      />
                    </div>
                  ))}
                </div>
              </div>
              <div className="mt-1 grid grid-cols-8 text-center text-[0.62rem] text-(--text-muted)">
                <span>Revenue</span><span>COGS</span><span>Gross profit</span><span>Op expenses</span><span>Op income</span><span>Non-Op</span><span>Taxes</span><span>Net income</span>
              </div>
            </section>

            <section>
              <div className="mb-2 flex items-center justify-between text-[0.78rem] text-(--text)">
                <span className="font-semibold">Debt level and coverage <span className="inline-flex h-4 w-4 items-center justify-center rounded-full bg-(--border) text-[0.62rem] text-(--text-muted)">?</span></span>
                <span className="text-(--text-muted)">Annual <span className="ml-2 rounded bg-(--panel-soft) px-1.5 py-0.5 text-(--text)">Quarterly</span></span>
              </div>
              <div className="relative h-36 border-y border-(--border) pr-10">
                <div className="pointer-events-none absolute right-0 top-0 bottom-0 flex flex-col justify-between text-[0.62rem] text-(--text-muted)">
                  <span>4.00T</span><span>3.00T</span><span>2.00T</span><span>1.00T</span><span>0.00</span>
                </div>
                <div className="grid h-full grid-cols-5 items-end gap-3 px-1 pb-1">
                  {debtCoverage.map((row, idx) => (
                    <div key={`debt-wide-${idx}`} className="grid h-full grid-cols-3 items-end gap-1">
                      <div className="rounded-sm bg-[#ea5f90]" style={{ height: `${Math.max((row.debt / debtMax) * 86, 4)}%` }} />
                      <div className="rounded-sm bg-[#66c4c7]" style={{ height: `${Math.max((row.fcf / debtMax) * 86, 4)}%` }} />
                      <div className="rounded-sm bg-[#5b8ee6]" style={{ height: `${Math.max((row.cash / debtMax) * 86, 4)}%` }} />
                    </div>
                  ))}
                </div>
              </div>
              <div className="mt-1 flex items-center justify-between text-[0.64rem] text-(--text-muted)">
                {performanceRows.map((row) => (<span key={`debt-l-${row.q}`}>{row.q}</span>))}
              </div>
              <div className="mt-1 flex items-center justify-center gap-3 text-[0.64rem] text-(--text-muted)">
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#ea5f90]" />Debt</span>
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#66c4c7]" />Free cash flow</span>
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#5b8ee6]" />Cash & equivalents</span>
              </div>
            </section>

            <section>
              <div className="mb-2 flex items-center justify-between text-[0.78rem] text-(--text)">
                <span className="font-semibold">Earnings <span className="inline-flex h-4 w-4 items-center justify-center rounded-full bg-(--border) text-[0.62rem] text-(--text-muted)">?</span> <span className="ml-2 text-(--text-muted)">Next: {nextReportDate || "--"}</span></span>
                <span className="text-(--text-muted)">Annual <span className="ml-2 rounded bg-(--panel-soft) px-1.5 py-0.5 text-(--text)">Quarterly</span></span>
              </div>
              <div className="relative h-36 border-y border-(--border) pr-10">
                <div className="pointer-events-none absolute right-0 top-0 bottom-0 flex flex-col justify-between text-[0.62rem] text-(--text-muted)">
                  <span>20.00</span><span>15.00</span><span>10.00</span><span>5.00</span><span>0.00</span>
                </div>
                <div className="grid h-full grid-cols-5 items-center gap-3 px-1">
                  {earningsDots.map((dot, idx) => (
                    <div key={`earn-wide-${idx}`} className="relative h-full">
                      <div className="absolute left-1/2 top-0 bottom-0 w-px -translate-x-1/2 bg-(--border)" />
                      {dot.estimate !== null ? (
                        <div className="absolute left-1/2 h-3.5 w-3.5 -translate-x-1/2 rounded-full border border-(--border) bg-white" style={{ top: `${100 - (dot.estimate / earningsMax) * 84}%` }} />
                      ) : null}
                      {dot.actual !== null ? (
                        <div className="absolute left-1/2 h-3.5 w-3.5 -translate-x-1/2 rounded-full bg-[#1fad85]" style={{ top: `${100 - (dot.actual / earningsMax) * 84}%` }} />
                      ) : null}
                    </div>
                  ))}
                </div>
              </div>
              <div className="mt-1 flex items-center justify-between text-[0.64rem] text-(--text-muted)">
                {performanceRows.map((row) => (<span key={`earn-l-${row.q}`}>{row.q}</span>))}
              </div>
              <div className="mt-1 flex items-center justify-center gap-3 text-[0.64rem] text-(--text-muted)">
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full bg-[#1fad85]" />Actual</span>
                <span className="inline-flex items-center gap-1"><span className="h-1.5 w-1.5 rounded-full border border-(--border) bg-white" />Estimate</span>
              </div>
            </section>
          </div>
        </div>

        <div className="mt-10">
          <h2 className="font-['Space_Grotesk',sans-serif] text-[1.9rem] text-(--text)">News&#8250;</h2>
          <div className="mt-3 grid gap-x-8 gap-y-6 md:grid-cols-3 xl:grid-cols-5">
            {displayNews.map((item) => (
              <article key={item.id} className="min-h-[96px]">
                <div className="flex items-center gap-1 text-[0.74rem] text-(--text-muted)"><span>{item.dateText}</span><span className="inline-block h-1 w-1 rounded-full bg-(--text-muted)" aria-hidden="true" /><span>{item.source}</span></div>
                <div className="mt-1 text-[0.95rem] leading-[1.45] text-(--text)">{item.title}</div>
                <div className="mt-2 text-[0.84rem] text-(--text-muted)">Sign in to read exclusive news &#8250;</div>
              </article>
            ))}
          </div>
        </div>
          </>
        )}
        {error ? <div className="mt-5 rounded-md border border-[#d14d60]/40 bg-[#d14d60]/10 px-3 py-2 text-[0.82rem] text-[#ff7286]">{error}</div> : null}
      </section>

      <section className="sr-only">
        <div>{formatMetric(financials.length)}</div>
      </section>
    </div>
  );
}


