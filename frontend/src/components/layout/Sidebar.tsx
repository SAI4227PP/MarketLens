"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState, useTransition } from "react";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import { appSocketRequest } from "@/lib/ws/appSocketClient";
import type { SearchSymbolResult } from "@/lib/types/api";
import { ThemeToggle } from "@/components/theme/ThemeToggle";
import { useTheme } from "@/components/theme/ThemeProvider";
import {
  BarChart3,
  Briefcase,
  Calendar,
  CircleHelp,
  ChevronRight,
  Download,
  Medal,
  Globe,
  LineChart,
  Newspaper,
  SquarePlus,
  Search,
  SlidersHorizontal,
  Trophy,
  Lightbulb,
  Flag,
  Users,
  Star,
  type LucideIcon
} from "lucide-react";

const items = [
  { href: "#", label: "Products" },
  { href: "/research", label: "Community" },
  { href: "/market", label: "Markets" },
  { href: "#", label: "Brokers" },
  { href: "#", label: "More" }
];

const popularStocks = [
  { name: "Apple Inc", symbol: "AAPL", desc: "AAPL | AAPL | Common Stock" },
  { name: "Microsoft Corp", symbol: "MSFT", desc: "MSFT | MSFT | Common Stock" },
  { name: "Alphabet Inc", symbol: "GOOGL", desc: "GOOGL | GOOGL | Common Stock" },
  { name: "Amazon.com Inc", symbol: "AMZN", desc: "AMZN | AMZN | Common Stock" },
  { name: "Tesla Inc", symbol: "TSLA", desc: "TSLA | TSLA | Common Stock" },
  { name: "Meta Platforms Inc", symbol: "META", desc: "META | META | Common Stock" },
  { name: "NVIDIA Corp", symbol: "NVDA", desc: "NVDA | NVDA | Common Stock" },
  { name: "JPMorgan Chase & Co", symbol: "JPM", desc: "JPM | JPM | Common Stock" },
  { name: "Netflix Inc", symbol: "NFLX", desc: "NFLX | NFLX | Common Stock" },
  { name: "Oracle Corp", symbol: "ORCL", desc: "ORCL | ORCL | Common Stock" }
];
const moreTools: Array<{ label: string; Icon: LucideIcon }> = [
  { label: "Screeners", Icon: Search },
  { label: "Calendars", Icon: Calendar },
  { label: "News Flow", Icon: Newspaper },
  { label: "Portfolios", Icon: Briefcase },
  { label: "Fundamental Graphs", Icon: BarChart3 },
  { label: "Yield Curves", Icon: LineChart },
  { label: "Options", Icon: SlidersHorizontal },
  { label: "Macro Maps", Icon: Globe }
];

const moreAbout = ["Pricing", "Features", "What's new", "Market data"];

const communityItems: Array<{ label: string; Icon: LucideIcon }> = [
  { label: "Trading ideas", Icon: Lightbulb },
  { label: "Indicators and strategies", Icon: LineChart },
  { label: "Paid Spaces", Icon: Briefcase }
];

const marketsTopItems: Array<{ label: string; Icon: LucideIcon; hasArrow?: boolean }> = [
  { label: "Entire world", Icon: Globe },
  { label: "Countries", Icon: Flag, hasArrow: true },
  { label: "News", Icon: Newspaper, hasArrow: true }
];

const marketsAssets = [
  "Indices",
  "Stocks",
  "Crypto",
  "Futures",
  "Forex",
  "Government bonds",
  "Corporate bonds",
  "ETFs",
  "Economy"
];

const marketsCountries = [
  "India",
  "United States",
  "Canada",
  "United Kingdom",
  "Germany",
  "Japan",
  "Mainland China",
  "Hong Kong, China",
  "Saudi Arabia",
  "Australia",
  "More countries..."
];

const marketsCountryIndices = [
  { name: "Nifty 50", value: "22,331.40", changePct: -2.14 },
  { name: "Sensex", value: "71,947.55", changePct: -2.22 },
  { name: "Nifty 500", value: "20,528.05", changePct: -2.34 },
  { name: "Nifty MidCap", value: "52,650.00", changePct: -2.68 },
  { name: "Nifty SmallCap", value: "15,203.80", changePct: -2.66 },
  { name: "India VIX", value: "27.8875", changePct: 4.05 },
  { name: "Nifty banks", value: "50,275.35", changePct: -3.82 }
];

const marketsNewsSections = ["Overview", "Corporate activity", "Economics"];

const marketsNewsProviders = [
  "Reuters",
  "MarketWatch",
  "Dow Jones Newswires",
  "Trading Economics",
  "ShareCast",
  "dpa-AFX",
  "Moneycontrol",
  "CNBC TV18",
  "TradingView",
  "MarketBeat"
];

const marketsIndicesSections = ["All indices", "Major world indices", "US indices", "S&P sectors", "Currency indices"];
const marketsIndicesCards = [
  { name: "Nifty 50", value: "22,331.40", unit: "INR", changePct: -2.14 },
  { name: "Sensex", value: "71,947.55", unit: "INR", changePct: -2.22 },
  { name: "S&P 500", value: "6,343.73", unit: "USD", changePct: -0.39 },
  { name: "Nasdaq 100", value: "22,953.38", unit: "USD", changePct: -0.78 },
  { name: "Dow 30", value: "45,216.15", unit: "USD", changePct: 0.11 },
  { name: "Japan 225", value: "51,063.67", unit: "JPY", changePct: -1.58 },
  { name: "FTSE 100", value: "10,185.61", unit: "GBP", changePct: 0.57 }
];
const marketsStocksSections = [
  "All stocks",
  "Large-cap",
  "Top gainers",
  "Top losers",
  "World biggest companies",
  "Largest non-US companies",
  "World largest employers"
];
const marketsStocksCards = [
  { name: "Reliance Industries", value: "1,343.90", unit: "INR", changePct: -0.31 },
  { name: "Tata Consultancy Services", value: "2,358.90", unit: "INR", changePct: -1.29 },
  { name: "HDFC Bank", value: "731.55", unit: "INR", changePct: -3.26 },
  { name: "ICICI Bank", value: "1,205.90", unit: "INR", changePct: -2.26 },
  { name: "Hindustan Unilever", value: "2,055.20", unit: "INR", changePct: -0.93 },
  { name: "Infosys", value: "1,250.60", unit: "INR", changePct: -1.50 }
];
const marketsCryptoSections = [
  "All coins",
  "DeFi coins",
  "Most value locked",
  "Top gainers",
  "Top losers",
  "Large-cap",
  "Most traded",
  "Most transactions"
];
const marketsCryptoCards = [
  { name: "Bitcoin", value: "67,349.09", unit: "USD", changePct: 0.90 },
  { name: "Ethereum", value: "2,053.88", unit: "USD", changePct: 1.42 },
  { name: "Tether", value: "0.99917", unit: "USD", changePct: 0.0 },
  { name: "Binance Coin", value: "610.68", unit: "USD", changePct: 0.32 },
  { name: "USD Coin", value: "0.99979", unit: "USD", changePct: 0.0 },
  { name: "XRP", value: "1.3186", unit: "USD", changePct: -0.35 }
];

const marketsFuturesSections = [
  "All futures",
  "Agricultural",
  "Energy",
  "Currencies",
  "Metals",
  "World indices",
  "Interest rates"
];
const marketsFuturesCards = [
  { name: "Gold", value: "", unit: "INR / DAG", changePct: 0.0 },
  { name: "Silver", value: "", unit: "INR / KGM", changePct: 0.0 },
  { name: "Copper", value: "", unit: "INR / KGM", changePct: 0.0 },
  { name: "Zinc", value: "", unit: "INR / KGM", changePct: 0.0 },
  { name: "Oil", value: "", unit: "INR / BLL", changePct: 0.0 },
  { name: "Natural gas", value: "", unit: "INR / MMBTU", changePct: 0.0 },
  { name: "Turmeric", value: "15,564", unit: "INR / 100KGM", changePct: 4.91 }
];
const marketsForexSections = [
  "Cross rates",
  "Heatmap",
  "Currency indices",
  "All currency pairs",
  "Major",
  "Minor",
  "Exotic"
];
const marketsForexCards = [
  { name: "USD to INR", value: "93.9560", unit: "INR", changePct: -0.40 },
  { name: "EUR to INR", value: "107.8259", unit: "INR", changePct: -0.24 },
  { name: "EUR to USD", value: "1.14700", unit: "USD", changePct: 0.06 },
  { name: "USD to JPY", value: "159.605", unit: "JPY", changePct: -0.07 },
  { name: "GBP to USD", value: "1.3213", unit: "USD", changePct: 0.24 },
  { name: "AUD to USD", value: "0.68574", unit: "USD", changePct: 0.09 }
];
const marketsGovBondsSections = [
  "Yield curve",
  "Yield heatmap",
  "All bonds",
  "All 10Y",
  "Major 10Y",
  "Americas",
  "Europe",
  "Asia"
];
const marketsGovBondsCards = [
  { name: "India 10Y yield", value: "6.961", unit: "%", changePct: 0.42 },
  { name: "US 10Y yield", value: "4.323", unit: "%", changePct: -0.62 },
  { name: "Euro 10Y yield", value: "3.020", unit: "%", changePct: -0.89 },
  { name: "UK 10Y yield", value: "4.912", unit: "%", changePct: -0.32 },
  { name: "Germany 10Y yield", value: "3.020", unit: "%", changePct: -0.88 },
  { name: "France 10Y yield", value: "3.754", unit: "%", changePct: -0.42 }
];
const marketsCorpBondsSections = [
  "Highest yield",
  "Long-term",
  "Short-term",
  "Floating-rate",
  "Fixed-rate",
  "Zero-coupon"
];
const marketsCorpBondsCards = [
  { name: "NVIDIA 20/30", value: "94.79", unit: "% OF PAR", changePct: 0.11 },
  { name: "GameStop 25/30", value: "101.20", unit: "% OF PAR", changePct: -0.04 },
  { name: "Apple 22/52", value: "77.595", unit: "% OF PAR", changePct: 1.00 },
  { name: "Boeing 19/49", value: "73.02", unit: "% OF PAR", changePct: 0.19 },
  { name: "Microsoft 14/41", value: "101.985", unit: "% OF PAR", changePct: 1.36 },
  { name: "Vodafone 17/29", value: "94.68", unit: "% OF PAR", changePct: 0.04 }
];
const marketsEtfsSections = [
  "Largest ETFs",
  "Highest AUM growth",
  "Highest returns",
  "Biggest losses",
  "Most traded",
  "Equity",
  "Bitcoin",
  "Gold",
  "Fixed income"
];
const marketsEtfsCards = [
  { name: "SPDR S&P 500", value: "631.97", unit: "USD", changePct: -0.33 },
  { name: "Vanguard Total Stock", value: "311.68", unit: "USD", changePct: -0.45 },
  { name: "Invesco QQQ", value: "558.28", unit: "USD", changePct: -0.76 },
  { name: "SPDR Gold Trust", value: "414.58", unit: "USD", changePct: -0.03 },
  { name: "iShares Bitcoin Trust", value: "37.68", unit: "USD", changePct: 0.75 },
  { name: "VanEck Semiconductor", value: "362.53", unit: "USD", changePct: -3.13 }
];
const marketsEconomySections = [
  "Heatmap",
  "Global trends",
  "All countries",
  "India",
  "United States",
  "European Union",
  "All indicators",
  "GDP",
  "Inflation rate"
];
const marketsEconomyCards = [
  { name: "India GDP", value: "3.91", unit: "T USD", changePct: 0.00 },
  { name: "India GDP growth", value: "7.6", unit: "%", changePct: 0.00 },
  { name: "India real GDP", value: "84.54", unit: "T INR", changePct: 0.00 },
  { name: "India interest rate", value: "5.25", unit: "%", changePct: 0.00 },
  { name: "India inflation rate YoY", value: "3.21", unit: "%", changePct: 0.00 },
  { name: "India unemployment rate", value: "4.9", unit: "%", changePct: 0.00 }
];
const brokersMenuItems: Array<{ label: string; Icon: LucideIcon }> = [
  { label: "Top brokers", Icon: Medal },
  { label: "Compare brokers", Icon: Users },
  { label: "Open an account", Icon: SquarePlus },
  { label: "Awarded brokers", Icon: Trophy }
];
const moreTopItems: Array<{ label: string; Icon: LucideIcon; hasArrow?: boolean }> = [
  { label: "Help Center", Icon: CircleHelp },
  { label: "Downloads", Icon: Download, hasArrow: true },
  { label: "For business", Icon: Briefcase, hasArrow: true }
];
const moreCompanyItems: Array<{ label: string; hasArrow?: boolean }> = [
  { label: "About" },
  { label: "#TradingView" },
  { label: "Space mission" },
  { label: "Careers" },
  { label: "Blog and news" },
  { label: "Media kit" },
  { label: "Accessibility statement" },
  { label: "Merch", hasArrow: true }
];
const MENU_CARD_BASE =
  "absolute left-0 top-[calc(100%+8px)] z-[95] overflow-hidden rounded-[10px] bg-[#f2f2f3] text-[#15171b]";
const MENU_SINGLE_WIDTH = "w-[236px]";
const MENU_MEDIUM_WIDTH = "w-[252px]";
const MENU_DOUBLE_WIDTH = "w-[380px]";
const MENU_TRIPLE_WIDTH = "w-[560px]";

type ProductPaneKey = "Screeners" | "Calendars";
type MarketsPaneKey = "world" | "countries" | "news";
type MarketsAssetKey = "Indices" | "Stocks" | "Crypto" | "Futures" | "Forex" | "Government bonds" | "Corporate bonds" | "ETFs" | "Economy";

interface SearchItem {
  name: string;
  symbol: string;
  desc: string;
  instrumentId?: string;
  exchange?: string;
}

function isActive(pathname: string, href: string) {
  if (!href || href === "#") return false;
  if (href === "/") return pathname === "/";
  return pathname === href || pathname.startsWith(`${href}/`);
}

function mapSearchResultToItem(row: SearchSymbolResult): SearchItem {
  const symbol = String(row.symbol ?? "").trim();
  const name = String(row.name ?? symbol ?? "").trim() || "Unnamed";
  const exchange = String(row.exchange ?? "").trim();
  const type = String(row.type ?? "").trim();
  const instrumentId = String(row.instrument_id ?? row.instrument?.instrument_id ?? "").trim();
  const descParts = [symbol, exchange, type].filter(Boolean);

  return {
    symbol: symbol || name,
    name,
    desc: descParts.length > 0 ? descParts.join(" | ") : "No metadata",
    instrumentId: instrumentId || undefined,
    exchange: exchange || undefined
  };
}

export function Sidebar() {
  const pathname = usePathname();
  const router = useRouter();
  const { theme } = useTheme();
  const isLight = theme === "light";
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<SearchItem[]>(popularStocks);
  const [loading, setLoading] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const [, startTransition] = useTransition();
  const suppressRemoteUntilRef = useRef(0);
  const searchRequestSeqRef = useRef(0);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [moreOpen, setMoreOpen] = useState(false);
  const [communityOpen, setCommunityOpen] = useState(false);
  const [marketsOpen, setMarketsOpen] = useState(false);
  const [brokersOpen, setBrokersOpen] = useState(false);
  const [moreTabOpen, setMoreTabOpen] = useState(false);
  const [activeProductsPane, setActiveProductsPane] = useState<ProductPaneKey | null>(null);
  const [activeMarketsPane, setActiveMarketsPane] = useState<MarketsPaneKey>("world");
  const [activeMarketsAsset, setActiveMarketsAsset] = useState<MarketsAssetKey | null>(null);
  const moreCloseTimerRef = useRef<number | null>(null);
  const communityCloseTimerRef = useRef<number | null>(null);
  const marketsCloseTimerRef = useRef<number | null>(null);
  const brokersCloseTimerRef = useRef<number | null>(null);
  const moreTabCloseTimerRef = useRef<number | null>(null);
  const fallbackFiltered = useMemo(() => {
    const text = query.trim().toLowerCase();
    if (!text) return popularStocks;
    return popularStocks.filter((stock) => {
      return stock.name.toLowerCase().includes(text) || stock.symbol.toLowerCase().includes(text);
    });
  }, [query]);

  useEffect(() => {
    if (!searchOpen) return;

    const q = query.trim();
    if (!q) {
      setLoading(false);
      setSearchError(null);
      setResults(popularStocks);
      return;
    }

    if (q.length < 2 || Date.now() < suppressRemoteUntilRef.current) {
      setLoading(false);
      setSearchError(null);
      setResults(fallbackFiltered);
      return;
    }

    const timer = setTimeout(async () => {
      const requestSeq = searchRequestSeqRef.current + 1;
      searchRequestSeqRef.current = requestSeq;
      setLoading(true);
      setSearchError(null);

      try {
        const data = await appSocketRequest<{ results?: SearchSymbolResult[] }>(
          "search_symbols",
          { q, limit: 20 },
          { timeoutMs: 5000 }
        );
        if (searchRequestSeqRef.current !== requestSeq) return;
        const rows = Array.isArray(data?.results) ? data.results.map(mapSearchResultToItem) : [];
        setResults(rows);
      } catch {
        if (searchRequestSeqRef.current !== requestSeq) return;
        try {
          const data = await endpoints.searchSuggest(q, 20);
          if (searchRequestSeqRef.current !== requestSeq) return;
          const rows = Array.isArray(data.results) ? data.results.map(mapSearchResultToItem) : [];
          setResults(rows);
        } catch (err) {
          if (searchRequestSeqRef.current !== requestSeq) return;
          if (err instanceof ApiError && err.status >= 500) {
            suppressRemoteUntilRef.current = Date.now() + 30000;
          }
          setSearchError("Search backend unavailable, showing local results");
          setResults(fallbackFiltered);
        }
      } finally {
        if (searchRequestSeqRef.current === requestSeq) {
          setLoading(false);
        }
      }
    }, 250);

    return () => {
      clearTimeout(timer);
    };
  }, [fallbackFiltered, query, searchOpen]);

  useEffect(() => {
    if (!searchOpen) return;
    const timer = window.setTimeout(() => inputRef.current?.focus(), 0);
  return () => window.clearTimeout(timer);
  }, [searchOpen]);

  useEffect(() => {
    setMobileMenuOpen(false);
  }, [pathname]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setSearchOpen((prev) => !prev);
      }

      if (event.key === "Escape") {
        setSearchOpen(false);
        setMobileMenuOpen(false);
      }
    };

    window.addEventListener("keydown", onKeyDown);
  return () => window.removeEventListener("keydown", onKeyDown);
  }, []);
  useEffect(() => {
  return () => {
      if (moreCloseTimerRef.current !== null) {
        window.clearTimeout(moreCloseTimerRef.current);
      }
      if (communityCloseTimerRef.current !== null) {
        window.clearTimeout(communityCloseTimerRef.current);
      }
      if (marketsCloseTimerRef.current !== null) {
        window.clearTimeout(marketsCloseTimerRef.current);
      }
      if (brokersCloseTimerRef.current !== null) {
        window.clearTimeout(brokersCloseTimerRef.current);
      }
      if (moreTabCloseTimerRef.current !== null) {
        window.clearTimeout(moreTabCloseTimerRef.current);
      }
    };
  }, []);

  const openMoreMenu = () => {
    if (moreCloseTimerRef.current !== null) {
      window.clearTimeout(moreCloseTimerRef.current);
      moreCloseTimerRef.current = null;
    }
    setMoreOpen(true);
    setCommunityOpen(false);
    setMarketsOpen(false);
    setBrokersOpen(false);
    setMoreTabOpen(false);
    setActiveProductsPane(null);
  };

  const closeMoreMenu = () => {
    if (moreCloseTimerRef.current !== null) {
      window.clearTimeout(moreCloseTimerRef.current);
    }
    moreCloseTimerRef.current = window.setTimeout(() => {
      setMoreOpen(false);
      setActiveProductsPane(null);
      moreCloseTimerRef.current = null;
    }, 120);
  };

  const openCommunityMenu = () => {
    if (communityCloseTimerRef.current !== null) {
      window.clearTimeout(communityCloseTimerRef.current);
      communityCloseTimerRef.current = null;
    }
    setCommunityOpen(true);
    setMoreOpen(false);
    setMarketsOpen(false);
    setBrokersOpen(false);
    setMoreTabOpen(false);
    setActiveProductsPane(null);
  };

  const closeCommunityMenu = () => {
    if (communityCloseTimerRef.current !== null) {
      window.clearTimeout(communityCloseTimerRef.current);
    }
    communityCloseTimerRef.current = window.setTimeout(() => {
      setCommunityOpen(false);
      communityCloseTimerRef.current = null;
    }, 120);
  };

  const openMarketsMenu = () => {
    if (marketsCloseTimerRef.current !== null) {
      window.clearTimeout(marketsCloseTimerRef.current);
      marketsCloseTimerRef.current = null;
    }
    setMarketsOpen(true);
    setMoreOpen(false);
    setCommunityOpen(false);
    setBrokersOpen(false);
    setMoreTabOpen(false);
    setActiveProductsPane(null);
    if (!marketsOpen) {
      setActiveMarketsPane("world");
      setActiveMarketsAsset(null);
    }
  };

  const closeMarketsMenu = () => {
    if (marketsCloseTimerRef.current !== null) {
      window.clearTimeout(marketsCloseTimerRef.current);
    }
    marketsCloseTimerRef.current = window.setTimeout(() => {
      setMarketsOpen(false);
      marketsCloseTimerRef.current = null;
    }, 120);
  };

  const openBrokersMenu = () => {
    if (brokersCloseTimerRef.current !== null) {
      window.clearTimeout(brokersCloseTimerRef.current);
      brokersCloseTimerRef.current = null;
    }
    setBrokersOpen(true);
    setMoreOpen(false);
    setCommunityOpen(false);
    setMarketsOpen(false);
    setMoreTabOpen(false);
    setActiveProductsPane(null);
  };

  const closeBrokersMenu = () => {
    if (brokersCloseTimerRef.current !== null) {
      window.clearTimeout(brokersCloseTimerRef.current);
    }
    brokersCloseTimerRef.current = window.setTimeout(() => {
      setBrokersOpen(false);
      brokersCloseTimerRef.current = null;
    }, 120);
  };

  const openMoreTabMenu = () => {
    if (moreTabCloseTimerRef.current !== null) {
      window.clearTimeout(moreTabCloseTimerRef.current);
      moreTabCloseTimerRef.current = null;
    }
    setMoreTabOpen(true);
    setMoreOpen(false);
    setCommunityOpen(false);
    setMarketsOpen(false);
    setBrokersOpen(false);
    setActiveProductsPane(null);
  };

  const closeMoreTabMenu = () => {
    if (moreTabCloseTimerRef.current !== null) {
      window.clearTimeout(moreTabCloseTimerRef.current);
    }
    moreTabCloseTimerRef.current = window.setTimeout(() => {
      setMoreTabOpen(false);
      moreTabCloseTimerRef.current = null;
    }, 120);
  };

  const showMarketsAssetPane = activeMarketsPane === "world" && activeMarketsAsset !== null;
  const marketsPaneSections =
    activeMarketsAsset === "Indices"
      ? marketsIndicesSections
      : activeMarketsAsset === "Stocks"
        ? marketsStocksSections
        : activeMarketsAsset === "Crypto"
          ? marketsCryptoSections
          : activeMarketsAsset === "Futures"
            ? marketsFuturesSections
            : activeMarketsAsset === "Forex"
              ? marketsForexSections
              : activeMarketsAsset === "Government bonds"
                ? marketsGovBondsSections
                : activeMarketsAsset === "Corporate bonds"
                  ? marketsCorpBondsSections
                  : activeMarketsAsset === "ETFs"
                    ? marketsEtfsSections
                    : activeMarketsAsset === "Economy"
                      ? marketsEconomySections
                      : [];
  const marketsPaneCards =
    activeMarketsAsset === "Indices"
      ? marketsIndicesCards
      : activeMarketsAsset === "Stocks"
        ? marketsStocksCards
        : activeMarketsAsset === "Crypto"
          ? marketsCryptoCards
          : activeMarketsAsset === "Futures"
            ? marketsFuturesCards
            : activeMarketsAsset === "Forex"
              ? marketsForexCards
              : activeMarketsAsset === "Government bonds"
                ? marketsGovBondsCards
                : activeMarketsAsset === "Corporate bonds"
                  ? marketsCorpBondsCards
                  : activeMarketsAsset === "ETFs"
                    ? marketsEtfsCards
                    : activeMarketsAsset === "Economy"
                      ? marketsEconomyCards
                      : [];
  const marketsHasSidePane = activeMarketsPane === "countries" || activeMarketsPane === "news" || showMarketsAssetPane;

  return (
    <header
      className={`sticky top-0 z-50 border-b backdrop-blur-sm ${
        isLight
          ? "border-[#d7deea] bg-[linear-gradient(90deg,rgba(255,255,255,0.98),rgba(244,248,255,0.98)_55%,rgba(238,244,255,0.98))]"
          : "border-[#1c2432] bg-[linear-gradient(90deg,rgba(31,67,147,0.2),rgba(10,14,24,0.82)_35%,#070b13_55%),linear-gradient(180deg,#0b1119,#070b12)]"
      }`}
    >
      <div className="mx-auto flex h-[50px] w-full max-w-[1480px] items-center px-7 lg:px-11 xl:px-14">
        <div className="flex w-[228px] shrink-0 items-center">
          <Link
            href="/"
            className={`inline-flex items-center gap-2 leading-none ${isLight ? "text-[#0f172a]" : "text-white"}`}
            aria-label="MarketLens home"
          >
            <svg viewBox="0 0 28 18" width="24" height="15" focusable="false" className="shrink-0">
              <path d="M1.6 12.3L5.8 7.2L8.1 9.9L13.8 3.1" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />
              <path d="M16.2 1.4H21.6V16.6H16.2" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />
            </svg>
            <span className="text-[0.95rem] font-semibold tracking-[-0.01em]">MarketLens</span>
          </Link>
        </div>

        <div className="hidden min-w-0 flex-1 items-center justify-center gap-6 md:flex">
          <div className="relative shrink-0">
            <button
              type="button"
              className={`inline-flex h-[28px] w-[168px] items-center gap-1.5 rounded-[999px] border px-3.5 text-[0.78rem] font-medium transition-colors ${
                isLight
                  ? "border-[#c9d4e5] bg-[#f5f8ff] text-[#516179] hover:border-[#aebbd0] hover:text-[#1f2f46]"
                  : "border-[#363d48] bg-[#2a2f36] text-[#abb4c4] shadow-[inset_0_1px_0_rgba(255,255,255,0.06)] hover:border-[#4d5665] hover:text-[#e4eaf5]"
              }`}
              aria-label="Search symbols"
              onClick={() => setSearchOpen((prev) => !prev)}
            >
              <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className={isLight ? "text-[#74839b]" : "text-[#949fb3]"}>
                <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              </svg>
              <span>Search (Ctrl+K)</span>
            </button>

            {searchOpen ? (
              <div className={`fixed inset-x-3 top-[62px] z-[80] max-h-[calc(100dvh-96px)] overflow-hidden rounded-lg border shadow-[0_18px_60px_rgba(0,0,0,0.2)] md:absolute md:left-0 md:top-[calc(100%+10px)] md:w-[min(86vw,620px)] ${isLight ? "border-[#d5deea] bg-[#ffffff]" : "border-[#2a2f39] bg-[#0b0d12] shadow-[0_18px_60px_rgba(0,0,0,0.55)]"}`}>
                <div className={`flex items-center gap-2 border-b px-2.5 py-2 ${isLight ? "border-[#e2e8f0] bg-[#f8fafc]" : "border-[#20242d] bg-[#0f1118]"}`}>
                  <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className={`shrink-0 ${isLight ? "text-[#64748b]" : "text-[#7f8899]"}`}>
                    <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                    <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
                  </svg>
                  <input
                    ref={inputRef}
                    className={`w-full border-none bg-transparent text-[0.95rem] outline-none ${isLight ? "text-[#0f172a] placeholder:text-[#64748b]" : "text-[#dfe7f8] placeholder:text-[#7f8899]"}`}
                    value={query}
                    onChange={(event) => setQuery(event.target.value)}
                    placeholder="Search symbols..."
                  />
                  <button
                    type="button"
                    className={`px-0.5 text-[1.1rem] leading-none transition-colors ${isLight ? "text-[#64748b] hover:text-[#0f172a]" : "text-[#9ea8bb] hover:text-white"}`}
                    aria-label="Close search"
                    onClick={() => setSearchOpen(false)}
                  >
                    x
                  </button>
                </div>

                <div className={`px-2.5 py-[7px] text-[0.84rem] font-semibold ${isLight ? "bg-[#f1f5f9] text-[#334155]" : "bg-[#1a1f29] text-[#d2d9e8]"}`}>
                  {loading
                    ? "Searching..."
                    : query.trim()
                      ? `Search results (${results.length})`
                      : `Popular stocks (${popularStocks.length})`}
                </div>

                <div className="max-h-[430px] overflow-y-auto py-[5px]">
                  {searchError ? <div className={`px-3 py-[18px] text-[0.9rem] ${isLight ? "text-[#64748b]" : "text-[#8e9ab0]"}`}>{searchError}</div> : null}
                  {results.length > 0 ? (
                    results.map((stock) => (
                      <button
                        key={`${stock.symbol}-${stock.name}`}
                        type="button"
                        className={`grid w-full grid-cols-[16px_1fr] gap-2 bg-transparent px-2.5 py-[7px] text-left transition-colors ${isLight ? "text-[#0f172a] hover:bg-[#f1f5f9]" : "text-[#e6edf8] hover:bg-[#141923]"}`}
                        onClick={() => {
                          const symbol = stock.symbol.trim().toUpperCase();
                          if (symbol) {
                            const encodedSymbol = encodeURIComponent(symbol);
                            const exchange = String(stock.exchange ?? "").trim().toUpperCase();
                            if (typeof window !== "undefined") {
                              try {
                                if (exchange) {
                                  sessionStorage.setItem(`ml:exchange:${symbol}`, exchange);
                                  sessionStorage.setItem("ml:lastExchange", exchange);
                                }
                              } catch {
                                // ignore storage write errors
                              }
                            }
                            setSearchOpen(false);
                            startTransition(() => {
                              router.push(`/stocks/${encodedSymbol}`);
                            });
                            return;
                          }
                          setSearchOpen(false);
                        }}
                      >
                        <span className={`mt-0.5 inline-flex items-center justify-center ${isLight ? "text-[#64748b]" : "text-[#7d879a]"}`} aria-hidden="true">
                          <svg viewBox="0 0 24 24" width="12" height="12" focusable="false">
                            <path d="M7 17L17 7M10 7H17V14" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
                          </svg>
                        </span>
                        <span>
                          <span className={`block text-[0.97rem] font-semibold ${isLight ? "text-[#0f172a]" : "text-[#f2f6ff]"}`}>{stock.name}</span>
                          <span className={`mt-0.5 block text-[0.86rem] ${isLight ? "text-[#64748b]" : "text-[#909bb0]"}`}>{stock.desc}</span>
                        </span>
                      </button>
                    ))
                  ) : (
                    <div className={`px-3 py-[18px] text-[0.9rem] ${isLight ? "text-[#64748b]" : "text-[#8e9ab0]"}`}>No symbols found</div>
                  )}
                </div>
              </div>
            ) : null}
          </div>

          <nav className="flex h-full min-w-0 items-center gap-5" aria-label="Primary">
            {items.map((item) => {
              const active = isActive(pathname, item.href);

              if (item.label === "Products") {
  return (
                  <div
                    key={`${item.href}-${item.label}`}
                    className="relative"
                    onMouseEnter={openMoreMenu}
                    onMouseLeave={closeMoreMenu}
                  >
                    <button
                      type="button"
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${moreOpen ? (isLight ? "bg-[#dbeafe] text-[#0f172a]" : "bg-white/16 text-white") : (isLight ? "text-[#334155] hover:bg-[#e2e8f0] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white")}`}
                      aria-expanded={moreOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {moreOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${activeProductsPane ? MENU_DOUBLE_WIDTH : MENU_SINGLE_WIDTH}`}
                        role="menu"
                        onMouseEnter={openMoreMenu}
                        onMouseLeave={closeMoreMenu}
                      >
                        <div className={`grid ${activeProductsPane ? "grid-cols-[236px_156px]" : "grid-cols-[236px]"}`}>
                          <div>
                            <div className="px-3.5 py-2.5" style={{ border: "none", boxShadow: "none" }}>
                              <div className="flex items-center gap-2 text-[0.92rem] font-semibold leading-tight"><BarChart3 size={15} />Supercharts</div>
                              <div className="mt-1 text-[0.7rem] text-[#6f737b]">One terminal to rule them all</div>
                            </div>

                            <div className="px-3.5 pb-2.5 pt-2" style={{ border: "none", boxShadow: "none" }}>
                              <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Individual Tools</div>
                              <div className="space-y-0.5">
                                {moreTools.map(({ label, Icon }) => {
                                  const isPaneTrigger = label === "Screeners" || label === "Calendars";
                                  const highlighted = isPaneTrigger && activeProductsPane === label;
  return (
                                    <button
                                      key={label}
                                      type="button"
                                      className={`flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] transition-colors ${highlighted ? "bg-[#e5e7ea] text-[#15171b]" : "text-[#15171b] hover:bg-[#e5e7ea]"}`}
                                      onMouseEnter={() => setActiveProductsPane(isPaneTrigger ? (label as ProductPaneKey) : null)}
                                    >
                                      <span className="inline-flex items-center gap-2.5">
                                        <Icon size={16} className="text-[#1e2229]" strokeWidth={2} />
                                        <span>{label}</span>
                                      </span>
                                      {isPaneTrigger ? <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} /> : null}
                                    </button>
                                  );
                                })}
                              </div>
                            </div>

                            <div className="px-3.5 pb-2.5 pt-2" style={{ border: "none", boxShadow: "none" }}>
                              <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">About</div>
                              <div className="space-y-0.5">
                                {moreAbout.map((link) => (
                                  <button
                                    key={link}
                                    type="button"
                                    className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                                  >
                                    {link}
                                  </button>
                                ))}
                              </div>
                            </div>
                          </div>

                          {activeProductsPane ? (
                            <div className="px-3.5 py-2.5" style={{ border: "none", boxShadow: "none" }}>
                              {activeProductsPane === "Screeners" ? (
                                <div className="space-y-3">
                                  <div>
                                    <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Screeners</div>
                                    <div className="space-y-1.5 text-[0.86rem] text-[#15171b]">
                                      <div>Stocks</div>
                                      <div>ETFs</div>
                                      <div>Bonds</div>
                                      <div>Crypto coins</div>
                                      <div>CEX pairs</div>
                                      <div>DEX pairs</div>
                                      <div className="flex items-center gap-1.5">
                                        <span>Pine</span>
                                        <span className="rounded bg-[#d9dde3] px-1 py-[1px] text-[0.55rem] font-semibold uppercase text-[#535861]">Beta</span>
                                      </div>
                                    </div>
                                  </div>

                                  <div>
                                    <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Heatmaps</div>
                                    <div className="space-y-1.5 text-[0.86rem] text-[#15171b]">
                                      <div>Stocks</div>
                                      <div>ETFs</div>
                                      <div>Crypto coins</div>
                                    </div>
                                  </div>
                                </div>
                              ) : activeProductsPane === "Calendars" ? (
                                <div className="space-y-1.5 pt-0.5 text-[0.86rem] text-[#15171b]">
                                  <div>Economic</div>
                                  <div>Earnings</div>
                                  <div>Dividends</div>
                                  <div>IPO</div>
                                </div>
                              ) : null}
                            </div>
                          ) : null}
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              }

              if (item.label === "Community") {
  return (
                  <div
                    key={`${item.href}-${item.label}`}
                    className="relative"
                    onMouseEnter={openCommunityMenu}
                    onMouseLeave={closeCommunityMenu}
                  >
                    <button
                      type="button"
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${communityOpen ? (isLight ? "bg-[#dbeafe] text-[#0f172a]" : "bg-white/16 text-white") : (isLight ? "text-[#334155] hover:bg-[#e2e8f0] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white")}`}
                      aria-expanded={communityOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {communityOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${MENU_SINGLE_WIDTH}`}
                        role="menu"
                        onMouseEnter={openCommunityMenu}
                        onMouseLeave={closeCommunityMenu}
                      >
                        <div className="px-3.5 py-2.5" style={{ border: "none", boxShadow: "none" }}>
                          <div className="flex items-center gap-2 text-[0.92rem] font-semibold leading-tight"><Trophy size={15} />The Leap</div>
                          <div className="mt-1 text-[0.7rem] text-[#6f737b]">Compete for real-money prizes in a risk-free competition</div>
                        </div>

                        <div className="px-3.5 pb-2.5 pt-2" style={{ border: "none", boxShadow: "none" }}>
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Created by traders</div>
                          <div className="space-y-0.5">
                            {communityItems.map(({ label, Icon }) => (
                              <button
                                key={label}
                                type="button"
                                className="flex w-full items-center gap-2.5 rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                              >
                                <Icon size={16} className="text-[#1e2229]" strokeWidth={2} />
                                <span>{label}</span>
                              </button>
                            ))}
                          </div>
                        </div>

                        <div className="px-3.5 pb-2.5 pt-2" style={{ border: "none", boxShadow: "none" }}>
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">About</div>
                          <button
                            type="button"
                            className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                          >
                            Power of community
                          </button>
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              }

              if (item.label === "Markets") {
  return (
                  <div
                    key={`${item.href}-${item.label}`}
                    className="relative"
                    onMouseEnter={openMarketsMenu}
                    onMouseLeave={closeMarketsMenu}
                  >
                    <button
                      type="button"
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${marketsOpen ? (isLight ? "bg-[#dbeafe] text-[#0f172a]" : "bg-white/16 text-white") : (isLight ? "text-[#334155] hover:bg-[#e2e8f0] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white")}`}
                      aria-expanded={marketsOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {marketsOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${activeMarketsPane === "news" ? MENU_DOUBLE_WIDTH : marketsHasSidePane ? MENU_TRIPLE_WIDTH : MENU_SINGLE_WIDTH}`}
                        role="menu"
                        onMouseEnter={openMarketsMenu}
                        onMouseLeave={closeMarketsMenu}
                      >
                        <div className={`grid ${activeMarketsPane === "news" ? "grid-cols-[185px_195px]" : marketsHasSidePane ? "grid-cols-[185px_155px_220px]" : "grid-cols-1"}`}>
                          <div className={`${marketsHasSidePane ? "border-r border-[#dde2e8]" : ""} px-3.5 pb-2.5 pt-2.5`}>
                            <div className="space-y-0.5">
                              {marketsTopItems.map(({ label, Icon, hasArrow }) => {
                                const paneKey = label === "Entire world" ? "world" : label === "Countries" ? "countries" : label === "News" ? "news" : null;
                                const isPaneActive = paneKey !== null && activeMarketsPane === paneKey;
  return (
                                  <button
                                    key={label}
                                    type="button"
                                    className={`flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea] ${isPaneActive ? "bg-[#e5e7ea]" : ""}`}
                                    onMouseEnter={() => {
                                      if (paneKey) {
                                        setActiveMarketsPane(paneKey);
                                        setActiveMarketsAsset(null);
                                      }
                                    }}
                                  >
                                    <span className="inline-flex items-center gap-2.5">
                                      <Icon size={16} className="text-[#1e2229]" strokeWidth={2} />
                                      <span>{label}</span>
                                    </span>
                                    {hasArrow ? <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} /> : null}
                                  </button>
                                );
                              })}
                            </div>

                            <div className="pb-2 pt-3 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Assets</div>
                            <div className="space-y-0.5">
                              {marketsAssets.map((label) => {
                                const assetKey = label === "Indices" || label === "Stocks" || label === "Crypto" || label === "Futures" || label === "Forex" || label === "Government bonds" || label === "Corporate bonds" || label === "ETFs" || label === "Economy" ? (label as MarketsAssetKey) : null;
                                const isAssetActive = assetKey !== null && activeMarketsPane === "world" && activeMarketsAsset === assetKey;
                                return (
                                  <button
                                    key={label}
                                    type="button"
                                    className={`flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea] ${isAssetActive ? "bg-[#e5e7ea]" : ""}`}
                                    onMouseEnter={() => {
                                      setActiveMarketsPane("world");
                                      setActiveMarketsAsset(assetKey);
                                    }}
                                  >
                                    <span>{label}</span>
                                    <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} />
                                  </button>
                                );
                              })}

                            </div>
                          </div>

                          {activeMarketsPane === "countries" ? (
                            <>
                              <div className="border-r border-[#dde2e8] px-3.5 pb-2.5 pt-2.5">
                                <div className="space-y-0.5">
                                  {marketsCountries.map((country) => (
                                    <button
                                      key={country}
                                      type="button"
                                      className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                                    >
                                      {country}
                                    </button>
                                  ))}
                                </div>
                              </div>

                              <div className="px-3.5 pb-2.5 pt-2.5">
                                <div className="space-y-2">
                                  {marketsCountryIndices.map((row, idx) => (
                                    <div key={row.name} className="flex flex-col rounded-[8px] border border-[#d7dce2] bg-[#f7f8fa] px-2 py-1.5">
                                      <div className="flex items-center justify-between gap-2">
                                        <div className="flex min-w-0 items-center gap-1.5 text-[0.82rem] font-medium text-[#1a1f26]">
                                          <span className="inline-flex h-[18px] w-[18px] items-center justify-center rounded-full bg-[#26326f] text-[0.6rem] font-semibold text-white">{idx + 1}</span>
                                          <span className="truncate whitespace-nowrap">{row.name}</span>
                                        </div>
                                        <span className={`text-[0.82rem] font-medium ${row.changePct >= 0 ? "text-[#059669]" : "text-[#dc2626]"}`}>
                                          {row.changePct >= 0 ? "+" : ""}{row.changePct.toFixed(2)}%
                                        </span>
                                      </div>
                                      <div className="pt-0 text-[0.74rem] leading-tight text-[#485568]">{row.value} INR</div>
                                    </div>
                                  ))}
                                </div>
                              </div>
                            </>
                          ) : activeMarketsPane === "news" ? (
                            <div className="px-3.5 pb-2.5 pt-2.5">
                              <div className="space-y-0.5">
                                {marketsNewsSections.map((label) => (
                                  <button
                                    key={label}
                                    type="button"
                                    className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                                  >
                                    {label}
                                  </button>
                                ))}
                              </div>
                              <div className="pb-2 pt-3 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Top providers</div>
                              <div className="space-y-0.5">
                                {marketsNewsProviders.map((provider) => (
                                  <button
                                    key={provider}
                                    type="button"
                                    className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                                  >
                                    {provider}
                                  </button>
                                ))}
                              </div>
                            </div>
                          ) : showMarketsAssetPane ? (
                            <>
                              <div className="border-r border-[#dde2e8] px-3.5 pb-2.5 pt-2.5">
                                <div className="space-y-0.5">
                                  {marketsPaneSections.map((item) => (
                                    <button
                                      key={item}
                                      type="button"
                                      className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                                    >
                                      {item}
                                    </button>
                                  ))}
                                </div>
                              </div>

                              <div className="px-3.5 pb-2.5 pt-2.5">
                                <div className="space-y-2">
                                  {marketsPaneCards.map((row, idx) => (
                                    <div key={row.name} className="flex flex-col rounded-[8px] border border-[#d7dce2] bg-[#f7f8fa] px-2 py-1.5">
                                      <div className="flex items-center justify-between gap-2">
                                        <div className="flex min-w-0 items-center gap-1.5 text-[0.82rem] font-medium text-[#1a1f26]">
                                          <span className="inline-flex h-[18px] w-[18px] items-center justify-center rounded-full bg-[#26326f] text-[0.6rem] font-semibold text-white">{idx + 1}</span>
                                          <span className="truncate whitespace-nowrap">{row.name}</span>
                                        </div>
                                        <span className={`text-[0.82rem] font-medium ${row.changePct >= 0 ? "text-[#059669]" : "text-[#dc2626]"}`}>
                                          {row.changePct >= 0 ? "+" : ""}{row.changePct.toFixed(2)}%
                                        </span>
                                      </div>
                                      <div className="pt-0 text-[0.74rem] leading-tight text-[#485568]">{row.value} {row.unit}</div>
                                    </div>
                                  ))}
                                </div>
                              </div>
                            </>
                          ) : null}
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              }

              if (item.label === "Brokers") {
  return (
                  <div
                    key={`${item.href}-${item.label}`}
                    className="relative"
                    onMouseEnter={openBrokersMenu}
                    onMouseLeave={closeBrokersMenu}
                  >
                    <button
                      type="button"
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${brokersOpen ? (isLight ? "bg-[#dbeafe] text-[#0f172a]" : "bg-white/16 text-white") : (isLight ? "text-[#334155] hover:bg-[#e2e8f0] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white")}`}
                      aria-expanded={brokersOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {brokersOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${MENU_MEDIUM_WIDTH}`}
                        role="menu"
                        onMouseEnter={openBrokersMenu}
                        onMouseLeave={closeBrokersMenu}
                      >
                        <div className="px-3 py-2.5">
                          <div className="space-y-0.5">
                            {brokersMenuItems.map(({ label, Icon }, idx) => (
                              <button
                                key={label}
                                type="button"
                                className={`flex w-full items-center gap-2.5 rounded-[7px] px-1.5 py-1.5 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea] ${idx === 0 ? "bg-[#e5e7ea]" : ""}`}
                              >
                                <Icon size={16} className="text-[#1e2229]" strokeWidth={2} />
                                <span>{label}</span>
                              </button>
                            ))}
                          </div>
                        </div>

                        <div className="px-3 pb-2.5 pt-2">
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Top platinum brokers</div>
                          <button
                            type="button"
                            className="flex w-full items-center gap-2 rounded-[8px] bg-[#efefef] px-2 py-1.5 text-left transition-colors hover:bg-[#e8e8e8]"
                          >
                            <span className="inline-flex h-7 w-7 items-center justify-center rounded bg-[#d03a31] text-white">
                              <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true">
                                <path d="M15.5 4L8 12L12.2 13.6L8.5 20L16 12L11.8 10.4L15.5 4Z" fill="currentColor" />
                              </svg>
                            </span>
                            <span className="min-w-0">
                              <span className="block truncate text-[0.8rem] font-medium text-[#1a1c22]">Interactive Brokers</span>
                              <span className="mt-0.5 inline-flex items-center gap-1 text-[0.8rem] text-[#1a1c22]">
                                <span>4.2</span>
                                <Star size={12} fill="currentColor" className="text-[#111]" />
                                <Star size={12} fill="currentColor" className="text-[#111]" />
                                <Star size={12} fill="currentColor" className="text-[#111]" />
                                <Star size={12} fill="currentColor" className="text-[#111]" />
                                <Star size={12} className="text-[#111]" />
                              </span>
                            </span>
                          </button>
                        </div>

                        <div className="px-3 pb-2.5 pt-2">
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">About</div>
                          <button
                            type="button"
                            className="block w-full rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                          >
                            Trading space
                          </button>
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              }

              if (item.label === "More") {
  return (
                  <div
                    key={`${item.href}-${item.label}`}
                    className="relative"
                    onMouseEnter={openMoreTabMenu}
                    onMouseLeave={closeMoreTabMenu}
                  >
                    <button
                      type="button"
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${moreTabOpen ? (isLight ? "bg-[#dbeafe] text-[#0f172a]" : "bg-white/16 text-white") : (isLight ? "text-[#334155] hover:bg-[#e2e8f0] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white")}`}
                      aria-expanded={moreTabOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {moreTabOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${MENU_MEDIUM_WIDTH}`}
                        role="menu"
                        onMouseEnter={openMoreTabMenu}
                        onMouseLeave={closeMoreTabMenu}
                      >
                        <div className="px-3 py-2.5">
                          <div className="space-y-0.5">
                            {moreTopItems.map(({ label, Icon, hasArrow }, idx) => (
                              <button
                                key={label}
                                type="button"
                                className={`flex w-full items-center justify-between rounded-[7px] px-1.5 py-1.5 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea] ${idx === 0 ? "bg-[#e5e7ea]" : ""}`}
                              >
                                <span className="inline-flex items-center gap-2.5">
                                  <Icon size={16} className="text-[#1e2229]" strokeWidth={2} />
                                  <span>{label}</span>
                                </span>
                                {hasArrow ? <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} /> : null}
                              </button>
                            ))}
                          </div>
                        </div>

                        <div className="px-3 pb-2.5 pt-2">
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Company</div>
                          <div className="space-y-0.5">
                            {moreCompanyItems.map(({ label, hasArrow }) => (
                              <button
                                key={label}
                                type="button"
                                className="flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                              >
                                <span>{label}</span>
                                {hasArrow ? <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} /> : null}
                              </button>
                            ))}
                          </div>
                        </div>
                      </div>
                    ) : null}
                  </div>
                );
              }
  return (
                <Link
                  key={`${item.href}-${item.label}`}
                  href={item.href}
                  className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${active ? (isLight ? "bg-[#e2e8f0] text-[#0f172a]" : "bg-white/14 text-white") : (isLight ? "text-[#334155] hover:bg-[#edf2f7] hover:text-[#0f172a]" : "text-[#e3e8f1] hover:bg-white/10 hover:text-white")}`}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="ml-auto hidden w-[300px] shrink-0 items-center justify-end gap-2 sm:flex">
          <ThemeToggle
            className={`inline-flex h-[28px] items-center gap-1 rounded-full px-2 whitespace-nowrap text-[0.76rem] font-semibold transition-colors ${
              isLight ? "text-[#1f2937] hover:bg-[#e2e8f0]" : "text-[#f0f4fb] hover:bg-white/12"
            }`}
          />

          <button
            type="button"
            className={`inline-flex h-[28px] items-center gap-1 rounded-full px-2 text-[0.8rem] font-semibold transition-colors ${
              isLight ? "text-[#1f2937] hover:bg-[#e2e8f0]" : "text-[#f0f4fb] hover:bg-white/12"
            }`}
            aria-label="Selected country India"
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true">
              <circle cx="12" cy="12" r="9" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M3.6 12H20.4M12 3.6C14.4 6.2 15.7 9 15.7 12C15.7 15 14.4 17.8 12 20.4M12 3.6C9.6 6.2 8.3 9 8.3 12C8.3 15 9.6 17.8 12 20.4" fill="none" stroke="currentColor" strokeWidth="1.5" />
            </svg>
            <span>IN</span>
          </button>


          <button
            type="button"
            className={`inline-flex h-7 w-7 items-center justify-center rounded-full transition-colors ${
              isLight ? "text-[#1f2937] hover:bg-[#e2e8f0]" : "text-[#f0f4fb] hover:bg-white/12"
            }`}
            aria-label="Open profile"
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true">
              <circle cx="12" cy="8" r="3.3" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M5.4 19.3C6.5 15.9 9 14.2 12 14.2C15 14.2 17.5 15.9 18.6 19.3" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
            </svg>
          </button>

          <button
            type="button"
            className="inline-flex h-[30px] min-w-[94px] items-center justify-center whitespace-nowrap rounded-[9px] bg-[linear-gradient(112deg,#1f97ff_0%,#9a23ff_100%)] px-3 text-[0.75rem] font-semibold leading-none text-white shadow-[0_8px_20px_rgba(47,119,255,0.24)] transition-[filter] hover:brightness-110"
          >
            Get started
          </button>
        </div>

        <div className="ml-auto flex items-center gap-2 sm:hidden">
          <ThemeToggle
            className={`inline-flex h-8 w-8 items-center justify-center rounded-lg border [&>span:last-child]:hidden ${
              isLight
                ? "border-[#cbd5e1] bg-[#f8fafc] text-[#334155]"
                : "border-[#2f3948] bg-[#121826]/80 text-[#d4dff2]"
            }`}
          />
          <button
            type="button"
            className={`inline-flex h-8 w-8 items-center justify-center rounded-lg border ${
              isLight
                ? "border-[#cbd5e1] bg-[#f8fafc] text-[#334155]"
                : "border-[#2f3948] bg-[#121826]/80 text-[#d4dff2]"
            }`}
            aria-label="Open navigation menu"
            onClick={() => setMobileMenuOpen((prev) => !prev)}
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true">
              {mobileMenuOpen ? (
                <path d="M6 6L18 18M18 6L6 18" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              ) : (
                <path d="M4 7H20M4 12H20M4 17H20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              )}
            </svg>
          </button>
        </div>
      </div>

      {mobileMenuOpen ? (
        <div
          className={`border-t px-3.5 py-2.5 sm:hidden ${
            isLight ? "border-[#d7deea] bg-[#f8fbff]" : "border-[#1f2532] bg-[#0a0f18]/95"
          }`}
        >
          <button
            type="button"
            className={`mb-2 inline-flex h-10 w-full items-center gap-2.5 rounded-full border px-4 text-[0.92rem] font-medium ${
              isLight
                ? "border-[#cbd5e1] bg-[#eef4ff] text-[#334155]"
                : "border-[#313a49] bg-[#202631]/90 text-[#afb8c8]"
            }`}
            aria-label="Search symbols"
            onClick={() => {
              setMobileMenuOpen(false);
              setSearchOpen(true);
            }}
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true" className={isLight ? "text-[#64748b]" : "text-[#96a1b5]"}>
              <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
              <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
            </svg>
            <span>Search</span>
          </button>


          <ThemeToggle
            className={`mb-2 inline-flex h-10 w-full items-center justify-center gap-2 rounded-full border px-4 text-[0.92rem] font-semibold ${
              isLight
                ? "border-[#cbd5e1] bg-[#eef4ff] text-[#1f2937]"
                : "border-[#313a49] bg-[#202631]/90 text-[#dbe5f6]"
            }`}
          />

          <nav className="flex flex-col gap-1.5" aria-label="Primary mobile">
            {items.map((item) => {
              const active = isActive(pathname, item.href);
  return (
                <Link
                  key={`${item.href}-${item.label}-mobile`}
                  href={item.href}
                  className={`rounded-lg px-3 py-2 text-[0.95rem] ${
                    isLight
                      ? active
                        ? "bg-[#dbeafe] text-[#0f172a]"
                        : "text-[#334155] hover:bg-[#edf2f7]"
                      : active
                        ? "bg-[#1a2434] text-white"
                        : "text-[#dbe5f6]"
                  }`}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>

          <button
            type="button"
            className="mt-3 h-10 w-full rounded-xl bg-[linear-gradient(112deg,#1c94ff_0%,#a222ff_100%)] px-5 text-[0.92rem] font-semibold text-white"
          >
            Get started
          </button>
        </div>
      ) : null}
    </header>
  );
}





