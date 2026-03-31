"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import type { SearchSymbolResult } from "@/lib/types/api";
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
const MENU_DOUBLE_WIDTH = "w-[392px]";

type ProductPaneKey = "Screeners" | "Calendars";

interface SearchItem {
  name: string;
  symbol: string;
  desc: string;
  instrumentId?: string;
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
    instrumentId: instrumentId || undefined
  };
}

export function Sidebar() {
  const pathname = usePathname();
  const router = useRouter();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<SearchItem[]>(popularStocks);
  const [loading, setLoading] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const suppressRemoteUntilRef = useRef(0);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [moreOpen, setMoreOpen] = useState(false);
  const [communityOpen, setCommunityOpen] = useState(false);
  const [marketsOpen, setMarketsOpen] = useState(false);
  const [brokersOpen, setBrokersOpen] = useState(false);
  const [moreTabOpen, setMoreTabOpen] = useState(false);
  const [activeProductsPane, setActiveProductsPane] = useState<ProductPaneKey | null>(null);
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

    const controller = new AbortController();
    const timer = setTimeout(async () => {
      setLoading(true);
      setSearchError(null);
      try {
        const data = await endpoints.searchSuggest(q, 20, controller.signal);
        if (controller.signal.aborted) return;
        const rows = Array.isArray(data.results) ? data.results.map(mapSearchResultToItem) : [];
        setResults(rows);
      } catch (err) {
        if (controller.signal.aborted) return;
        if (err instanceof ApiError && err.status >= 500) {
          suppressRemoteUntilRef.current = Date.now() + 30000;
        }
        setSearchError("Search backend unavailable, showing local results");
        setResults(fallbackFiltered);
      } finally {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      }
    }, 250);

    return () => {
      controller.abort();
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

  return (
    <header className="sticky top-0 z-50 border-b border-[#1c2432] bg-[linear-gradient(90deg,rgba(31,67,147,0.2),rgba(10,14,24,0.82)_35%,#070b13_55%),linear-gradient(180deg,#0b1119,#070b12)] backdrop-blur-sm">
      <div className="mx-auto flex h-[50px] w-full max-w-[1480px] items-center px-7 lg:px-11 xl:px-14">
        <div className="flex w-[228px] shrink-0 items-center">
          <Link href="/" className="inline-flex items-center gap-2 leading-none text-white" aria-label="MarketLens home">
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
              className="inline-flex h-[28px] w-[168px] items-center gap-1.5 rounded-[999px] border border-[#363d48] bg-[#2a2f36] px-3.5 text-[0.78rem] font-medium text-[#abb4c4] shadow-[inset_0_1px_0_rgba(255,255,255,0.06)] transition-colors hover:border-[#4d5665] hover:text-[#e4eaf5]"
              aria-label="Search symbols"
              onClick={() => setSearchOpen((prev) => !prev)}
            >
              <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className="text-[#949fb3]">
                <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              </svg>
              <span>Search (Ctrl+K)</span>
            </button>

            {searchOpen ? (
              <div className="fixed inset-x-3 top-[62px] z-[80] max-h-[calc(100dvh-96px)] overflow-hidden rounded-lg border border-[#2a2f39] bg-[#0b0d12] shadow-[0_18px_60px_rgba(0,0,0,0.55)] md:absolute md:left-0 md:top-[calc(100%+10px)] md:w-[min(86vw,620px)]">
                <div className="flex items-center gap-2 border-b border-[#20242d] bg-[#0f1118] px-2.5 py-2">
                  <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className="shrink-0 text-[#7f8899]">
                    <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                    <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
                  </svg>
                  <input
                    ref={inputRef}
                    className="w-full border-none bg-transparent text-[0.95rem] text-[#dfe7f8] outline-none placeholder:text-[#7f8899]"
                    value={query}
                    onChange={(event) => setQuery(event.target.value)}
                    placeholder="Search symbols..."
                  />
                  <button
                    type="button"
                    className="px-0.5 text-[1.1rem] leading-none text-[#9ea8bb] transition-colors hover:text-white"
                    aria-label="Close search"
                    onClick={() => setSearchOpen(false)}
                  >
                    x
                  </button>
                </div>

                <div className="bg-[#1a1f29] px-2.5 py-[7px] text-[0.84rem] font-semibold text-[#d2d9e8]">
                  {loading
                    ? "Searching..."
                    : query.trim()
                      ? `Search results (${results.length})`
                      : `Popular stocks (${popularStocks.length})`}
                </div>

                <div className="max-h-[430px] overflow-y-auto py-[5px]">
                  {searchError ? <div className="px-3 py-[18px] text-[0.9rem] text-[#8e9ab0]">{searchError}</div> : null}
                  {results.length > 0 ? (
                    results.map((stock) => (
                      <button
                        key={`${stock.symbol}-${stock.name}`}
                        type="button"
                        className="grid w-full grid-cols-[16px_1fr] gap-2 bg-transparent px-2.5 py-[7px] text-left text-[#e6edf8] transition-colors hover:bg-[#141923]"
                        onClick={() => {
                          const symbol = stock.symbol.trim().toUpperCase();
                          if (symbol) {
                            const encodedSymbol = encodeURIComponent(symbol);
                            const instrumentId = stock.instrumentId?.trim();
                            if (instrumentId) {
                              router.push(`/stocks/${encodedSymbol}?instrument_id=${encodeURIComponent(instrumentId)}`);
                            } else {
                              router.push(`/stocks/${encodedSymbol}`);
                            }
                          }
                          setSearchOpen(false);
                        }}
                      >
                        <span className="mt-0.5 inline-flex items-center justify-center text-[#7d879a]" aria-hidden="true">
                          <svg viewBox="0 0 24 24" width="12" height="12" focusable="false">
                            <path d="M7 17L17 7M10 7H17V14" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
                          </svg>
                        </span>
                        <span>
                          <span className="block text-[0.97rem] font-semibold text-[#f2f6ff]">{stock.name}</span>
                          <span className="mt-0.5 block text-[0.86rem] text-[#909bb0]">{stock.desc}</span>
                        </span>
                      </button>
                    ))
                  ) : (
                    <div className="px-3 py-[18px] text-[0.9rem] text-[#8e9ab0]">No symbols found</div>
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
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${moreOpen ? "bg-white/16 text-white" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white"}`}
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
                              ) : (
                                <div className="space-y-1.5 pt-0.5 text-[0.86rem] text-[#15171b]">
                                  <div>Economic</div>
                                  <div>Earnings</div>
                                  <div>Dividends</div>
                                  <div>IPO</div>
                                </div>
                              )}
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
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${communityOpen ? "bg-white/16 text-white" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white"}`}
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
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${marketsOpen ? "bg-white/16 text-white" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white"}`}
                      aria-expanded={marketsOpen}
                      aria-haspopup="menu"
                    >
                      {item.label}
                    </button>

                    {marketsOpen ? (
                      <div
                        className={`${MENU_CARD_BASE} ${MENU_SINGLE_WIDTH}`}
                        role="menu"
                        onMouseEnter={openMarketsMenu}
                        onMouseLeave={closeMarketsMenu}
                      >
                        <div className="px-3.5 pt-2.5">
                          <div className="space-y-0.5">
                            {marketsTopItems.map(({ label, Icon, hasArrow }, idx) => (
                              <button
                                key={label}
                                type="button"
                                className={`flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea] ${idx === 0 ? "bg-[#e5e7ea]" : ""}`}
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

                        <div className="px-3.5 pb-2.5 pt-2" style={{ border: "none", boxShadow: "none" }}>
                          <div className="pb-2 text-[0.58rem] font-semibold uppercase tracking-[0.08em] text-[#8b9098]">Assets</div>
                          <div className="space-y-0.5">
                            {marketsAssets.map((label) => (
                              <button
                                key={label}
                                type="button"
                                className="flex w-full items-center justify-between rounded-[7px] px-1.5 py-1 text-left text-[0.86rem] text-[#15171b] transition-colors hover:bg-[#e5e7ea]"
                              >
                                <span>{label}</span>
                                <ChevronRight size={15} className="text-[#6e737c]" strokeWidth={2.2} />
                              </button>
                            ))}
                          </div>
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
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${brokersOpen ? "bg-white/16 text-white" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white"}`}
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
                      className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${moreTabOpen ? "bg-white/16 text-white" : "text-[#e3e8f1] hover:bg-white/14 hover:text-white"}`}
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
                  className={`inline-flex h-[28px] items-center rounded-full px-2.5 text-[0.74rem] font-semibold transition-colors ${active ? "bg-white/14 text-white" : "text-[#e3e8f1] hover:bg-white/10 hover:text-white"}`}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="ml-auto hidden w-[214px] shrink-0 items-center justify-end gap-2 sm:flex">
          <button
            type="button"
            className="inline-flex h-[28px] items-center gap-1 rounded-full px-2 text-[0.8rem] font-semibold text-[#f0f4fb] transition-colors hover:bg-white/12"
            aria-label="Selected country India"
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true">
              <circle cx="12" cy="12" r="9" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M3.6 12H20.4M12 3.6C14.4 6.2 15.7 9 15.7 12C15.7 15 14.4 17.8 12 20.4M12 3.6C9.6 6.2 8.3 9 8.3 12C8.3 15 9.6 17.8 12 20.4" fill="none" stroke="currentColor" strokeWidth="1.5" />
            </svg>
            <span>IN</span>
          </button>

          <button type="button" className="inline-flex h-7 w-7 items-center justify-center rounded-full text-[#f0f4fb] transition-colors hover:bg-white/12" aria-label="Open profile">
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true">
              <circle cx="12" cy="8" r="3.3" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M5.4 19.3C6.5 15.9 9 14.2 12 14.2C15 14.2 17.5 15.9 18.6 19.3" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
            </svg>
          </button>

          <button
            type="button"
            className="h-[28px] w-[74px] rounded-[9px] bg-[linear-gradient(112deg,#1f97ff_0%,#9a23ff_100%)] text-[0.75rem] font-semibold text-white shadow-[0_8px_20px_rgba(47,119,255,0.24)] transition-[filter] hover:brightness-110"
          >
            Get started
          </button>
        </div>

        <button
          type="button"
          className="ml-auto inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[#2f3948] bg-[#121826]/80 text-[#d4dff2] sm:hidden"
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

      {mobileMenuOpen ? (
        <div className="border-t border-[#1f2532] bg-[#0a0f18]/95 px-3.5 py-2.5 sm:hidden">
          <button
            type="button"
            className="mb-2 inline-flex h-10 w-full items-center gap-2.5 rounded-full border border-[#313a49] bg-[#202631]/90 px-4 text-[0.92rem] font-medium text-[#afb8c8]"
            aria-label="Search symbols"
            onClick={() => {
              setMobileMenuOpen(false);
              setSearchOpen(true);
            }}
          >
            <svg viewBox="0 0 24 24" width="15" height="15" aria-hidden="true" className="text-[#96a1b5]">
              <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
              <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
            </svg>
            <span>Search</span>
          </button>

          <nav className="flex flex-col gap-1.5" aria-label="Primary mobile">
            {items.map((item) => {
              const active = isActive(pathname, item.href);
              return (
                <Link
                  key={`${item.href}-${item.label}-mobile`}
                  href={item.href}
                  className={`rounded-lg px-3 py-2 text-[0.95rem] ${active ? "bg-[#1a2434] text-white" : "text-[#dbe5f6]"}`}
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


























