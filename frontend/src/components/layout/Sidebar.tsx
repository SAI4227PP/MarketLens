"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import type { SearchSymbolResult } from "@/lib/types/api";

const items = [
  { href: "/overview", label: "Overview" },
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

  return (
    <header className="sticky top-0 z-50 border-b border-[#1c2432] bg-[linear-gradient(90deg,rgba(31,67,147,0.2),rgba(10,14,24,0.82)_35%,#070b13_55%),linear-gradient(180deg,#0b1119,#070b12)] backdrop-blur-sm">
      <div className="mx-auto flex h-[68px] w-full items-center px-6 lg:px-7">
        <div className="flex w-[230px] shrink-0 items-center">
          <Link href="/" className="inline-flex items-center gap-2.5 leading-none text-white" aria-label="MarketLens home">
            <svg viewBox="0 0 28 18" width="28" height="18" focusable="false" className="shrink-0">
              <path d="M1.6 12.3L5.8 7.2L8.1 9.9L13.8 3.1" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />
              <path d="M16.2 1.4H21.6V16.6H16.2" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />
            </svg>
            <span className="text-[1.05rem] font-semibold tracking-[-0.01em]">MarketLens</span>
          </Link>
        </div>

        <div className="hidden min-w-0 flex-1 items-center justify-center gap-6 md:flex">
          <div className="relative shrink-0">
            <button
              type="button"
              className="inline-flex h-[36px] w-[180px] items-center gap-2.5 rounded-[999px] border border-[#363d48] bg-[#2a2f36] px-4 text-[0.82rem] font-medium text-[#abb4c4] shadow-[inset_0_1px_0_rgba(255,255,255,0.06)] transition-colors hover:border-[#4d5665] hover:text-[#e4eaf5]"
              aria-label="Search symbols"
              onClick={() => setSearchOpen((prev) => !prev)}
            >
              <svg viewBox="0 0 24 24" width="16" height="16" aria-hidden="true" className="text-[#949fb3]">
                <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              </svg>
              <span>Search (Ctrl+K)</span>
            </button>

            {searchOpen ? (
              <div className="fixed inset-x-3 top-[74px] z-[80] max-h-[calc(100dvh-96px)] overflow-hidden rounded-lg border border-[#2a2f39] bg-[#0b0d12] shadow-[0_18px_60px_rgba(0,0,0,0.55)] md:absolute md:left-0 md:top-[calc(100%+10px)] md:w-[min(86vw,620px)]">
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

          <nav className="flex h-full min-w-0 items-center gap-8" aria-label="Primary">
            {items.map((item) => {
              const active = isActive(pathname, item.href);
              return (
                <Link
                  key={`${item.href}-${item.label}`}
                  href={item.href}
                  className={`inline-flex h-full items-center text-[0.82rem] font-semibold transition-colors ${active ? "text-white" : "text-[#e3e8f1] hover:text-white"}`}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="ml-auto hidden w-[240px] shrink-0 items-center justify-end gap-4 sm:flex">
          <button
            type="button"
            className="inline-flex items-center gap-1.5 text-[0.88rem] font-semibold text-[#f0f4fb]"
            aria-label="Selected country India"
          >
            <svg viewBox="0 0 24 24" width="17" height="17" aria-hidden="true">
              <circle cx="12" cy="12" r="9" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M3.6 12H20.4M12 3.6C14.4 6.2 15.7 9 15.7 12C15.7 15 14.4 17.8 12 20.4M12 3.6C9.6 6.2 8.3 9 8.3 12C8.3 15 9.6 17.8 12 20.4" fill="none" stroke="currentColor" strokeWidth="1.5" />
            </svg>
            <span>IN</span>
          </button>

          <button type="button" className="inline-flex h-8 w-8 items-center justify-center text-[#f0f4fb]" aria-label="Open profile">
            <svg viewBox="0 0 24 24" width="17" height="17" aria-hidden="true">
              <circle cx="12" cy="8" r="3.3" fill="none" stroke="currentColor" strokeWidth="1.8" />
              <path d="M5.4 19.3C6.5 15.9 9 14.2 12 14.2C15 14.2 17.5 15.9 18.6 19.3" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
            </svg>
          </button>

          <button
            type="button"
            className="h-[38px] w-[90px] rounded-[12px] bg-[linear-gradient(112deg,#1f97ff_0%,#9a23ff_100%)] text-[0.82rem] font-semibold text-white shadow-[0_8px_20px_rgba(47,119,255,0.24)] transition-[filter] hover:brightness-110"
          >
            Get started
          </button>
        </div>

        <button
          type="button"
          className="ml-auto inline-flex h-9 w-9 items-center justify-center rounded-lg border border-[#2f3948] bg-[#121826]/80 text-[#d4dff2] sm:hidden"
          aria-label="Open navigation menu"
          onClick={() => setMobileMenuOpen((prev) => !prev)}
        >
          <svg viewBox="0 0 24 24" width="17" height="17" aria-hidden="true">
            {mobileMenuOpen ? (
              <path d="M6 6L18 18M18 6L6 18" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
            ) : (
              <path d="M4 7H20M4 12H20M4 17H20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
            )}
          </svg>
        </button>
      </div>

      {mobileMenuOpen ? (
        <div className="border-t border-[#1f2532] bg-[#0a0f18]/95 px-4 py-3 sm:hidden">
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











