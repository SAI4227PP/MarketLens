"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";
import { ThemeToggle } from "@/components/theme/ThemeToggle";
import { endpoints } from "@/lib/api/endpoints";
import { ApiError } from "@/lib/api/client";
import type { SearchSymbolResult } from "@/lib/types/api";

const items = [
  { href: "/", label: "Overview" },
  { href: "/market", label: "Market" },
  { href: "/research", label: "Research" }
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
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<SearchItem[]>(popularStocks);
  const [loading, setLoading] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const centerRef = useRef<HTMLDivElement | null>(null);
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
  }, [query, searchOpen, fallbackFiltered]);

  return (
    <header className="sidebar top-nav">
      <div className="brand">MarketLens</div>

      <div className="top-nav-center" ref={centerRef}>
        <button
          type="button"
          className="top-nav-icon-btn"
          aria-label="Search"
          onClick={() => setSearchOpen((prev) => !prev)}
        >
          <svg viewBox="0 0 24 24" width="16" height="16" aria-hidden="true">
            <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
            <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
          </svg>
        </button>

        {searchOpen ? (
          <div className="top-nav-search-popover" role="dialog" aria-label="Stock search">
            <div className="top-nav-search-input-wrap">
              <svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true" className="top-nav-search-input-icon">
                <circle cx="11" cy="11" r="6.5" fill="none" stroke="currentColor" strokeWidth="2" />
                <path d="M16 16L21 21" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
              </svg>
              <input
                ref={inputRef}
                className="top-nav-search-input"
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="Search symbols..."
              />
              <button
                type="button"
                className="top-nav-search-close"
                aria-label="Close search"
                onClick={() => setSearchOpen(false)}
              >
                x
              </button>
            </div>

            <div className="top-nav-search-section-title">
              {loading
                ? "Searching..."
                : query.trim()
                  ? `Search results (${results.length})`
                  : `Popular stocks (${popularStocks.length})`}
            </div>

            <div className="top-nav-search-list">
              {searchError ? <div className="top-nav-search-empty">{searchError}</div> : null}
              {results.length > 0 ? (
                results.map((stock) => (
                  <button
                    key={`${stock.symbol}-${stock.name}`}
                    type="button"
                    className="top-nav-search-item"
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
                    <span className="top-nav-search-item-arrow" aria-hidden="true">
                      <svg viewBox="0 0 24 24" width="12" height="12" focusable="false">
                        <path d="M7 17L17 7M10 7H17V14" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
                      </svg>
                    </span>
                    <span>
                      <span className="top-nav-search-item-name">{stock.name}</span>
                      <span className="top-nav-search-item-meta">{stock.desc}</span>
                    </span>
                  </button>
                ))
              ) : (
                <div className="top-nav-search-empty">No symbols found</div>
              )}
            </div>
          </div>
        ) : null}
      </div>

      <div className="top-nav-right">
        <nav className="nav-stack" aria-label="Primary">
          {items.map((item) => {
            const active = isActive(pathname, item.href);
            return (
              <Link key={item.href} href={item.href} className={`nav-link${active ? " active" : ""}`}>
                {item.label}
              </Link>
            );
          })}
        </nav>
        <ThemeToggle />
      </div>
    </header>
  );
}

