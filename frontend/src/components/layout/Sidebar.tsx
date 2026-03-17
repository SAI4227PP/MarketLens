"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";
import { ThemeToggle } from "@/components/theme/ThemeToggle";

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

function isActive(pathname: string, href: string) {
  if (href === "/") return pathname === "/";
  return pathname === href || pathname.startsWith(`${href}/`);
}

export function Sidebar() {
  const pathname = usePathname();
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const centerRef = useRef<HTMLDivElement | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);

  const filteredStocks = useMemo(() => {
    const text = query.trim().toLowerCase();
    if (!text) return popularStocks;
    return popularStocks.filter((stock) => {
      return stock.name.toLowerCase().includes(text) || stock.symbol.toLowerCase().includes(text);
    });
  }, [query]);

  useEffect(() => {
    if (!searchOpen) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") setSearchOpen(false);
    };
    const onMouseDown = (event: MouseEvent) => {
      if (!centerRef.current) return;
      if (!centerRef.current.contains(event.target as Node)) setSearchOpen(false);
    };

    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("mousedown", onMouseDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("mousedown", onMouseDown);
    };
  }, [searchOpen]);

  useEffect(() => {
    if (searchOpen) {
      setTimeout(() => inputRef.current?.focus(), 0);
    }
  }, [searchOpen]);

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
                placeholder="Search stocks..."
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
              {query.trim() ? `Search results (${filteredStocks.length})` : `Popular stocks (${popularStocks.length})`}
            </div>

            <div className="top-nav-search-list">
              {filteredStocks.length > 0 ? (
                filteredStocks.map((stock) => (
                  <button key={stock.symbol} type="button" className="top-nav-search-item" onClick={() => setSearchOpen(false)}>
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


