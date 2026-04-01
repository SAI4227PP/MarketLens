"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";
import { appSocketRequest } from "@/lib/ws/appSocketClient";

type FinancialQuote = {
  key: string;
  symbol: string;
  name: string;
  price: number;
  change: number;
  pct: number;
  open: number;
  high: number;
  low: number;
  prev: number;
};

type IntradayPrice = {
  value?: number;
  change?: number;
  change_pct?: number;
  prev?: number;
  close?: number;
  open?: number;
  high?: number;
  low?: number;
};

type IntradayResult = {
  instrument_id?: string;
  symbol?: string;
  name?: string;
  price?: IntradayPrice;
};

type InstrumentsIntradayResponse = {
  count?: number;
  total?: number;
  totalPages?: number;
  hasMore?: boolean;
  limit?: number;
  offset?: number;
  results?: IntradayResult[];
};

type CalendarEvent = {
  eventId: string;
  symbol?: string;
  instrument_id?: string;
  instrumentId?: string;
  headline?: string;
  attchmntText?: string;
  date?: string;
};

type CalendarEventsResponse = {
  events?: CalendarEvent[];
  limit?: number;
  offset?: number;
  total?: number;
};

const STORIES_PAGE_SIZE = 50;
const QUOTES_PAGE_SIZE = 20;
const MIN_NEXT_PAGE_LOADER_MS = 280;

function fmt(num: number): string {
  return num.toFixed(2);
}

function cls(value: number): string {
  return value >= 0 ? "text-[#22c07f]" : "text-[#ff5d78]";
}

function getStoryLogoUrl(symbol: string, theme: "light" | "dark", instrumentId?: string): string {
  const id = String(instrumentId ?? "").trim();
  const sym = String(symbol ?? "").trim();
  if (!id || !sym) return "";
  const encodedId = encodeURIComponent(id);
  const encodedSym = encodeURIComponent(sym);
  return `https://logo.trackeatfit.me/${encodedId}/${encodedSym}_${theme}.webp`;
}

function StoryLogo({ symbol, theme, instrumentId }: { symbol: string; theme: "light" | "dark"; instrumentId?: string }) {
  const [logoError, setLogoError] = useState(false);
  const src = getStoryLogoUrl(symbol, theme, instrumentId);

  useEffect(() => {
    setLogoError(false);
  }, [symbol, theme, instrumentId]);

  if (logoError || !src) {
    return (
      <span className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-(--panel-soft) text-[0.68rem] font-semibold text-(--text)">
        {symbol.slice(0, 2).toUpperCase()}
      </span>
    );
  }

  return (
    <img
      src={src}
      alt={`${symbol} logo`}
      className="h-8 w-8 shrink-0 rounded-full object-cover"
      onError={() => setLogoError(true)}
    />
  );
}

export function MarketOverviewWorkspace() {
  const { theme } = useTheme();
  const sector = "Financial";
  const [quotes, setQuotes] = useState<FinancialQuote[]>([]);
  const [quotesOffset, setQuotesOffset] = useState(0);
  const [quotesHasMore, setQuotesHasMore] = useState(true);
  const [quotesLoading, setQuotesLoading] = useState(false);
  const [quotesLoadingMore, setQuotesLoadingMore] = useState(false);
  const [quotesError, setQuotesError] = useState<string | null>(null);
  const [quotesInitialized, setQuotesInitialized] = useState(false);
  const [stories, setStories] = useState<CalendarEvent[]>([]);
  const [storiesOffset, setStoriesOffset] = useState(0);
  const [storiesHasMore, setStoriesHasMore] = useState(true);
  const [storiesLoading, setStoriesLoading] = useState(false);
  const [storiesError, setStoriesError] = useState<string | null>(null);
  const [storiesInitialized, setStoriesInitialized] = useState(false);
  const quotesFetchLockRef = useRef(false);
  const storiesFetchLockRef = useRef(false);

  const loadMoreQuotes = useCallback(async () => {
    if (quotesFetchLockRef.current || quotesLoading || !quotesHasMore) {
      return;
    }

    quotesFetchLockRef.current = true;
    const fetchStartedAt = Date.now();
    const isNextPageFetch = quotes.length > 0;
    if (isNextPageFetch) {
      setQuotesLoadingMore(true);
    }

    setQuotesLoading(true);
    setQuotesError(null);

    try {
      const payload = (await appSocketRequest<InstrumentsIntradayResponse>(
        "instruments_intraday",
        {
          country: "IN",
          exchange: "NSE",
          active_only: "true",
          limit: QUOTES_PAGE_SIZE,
          offset: quotesOffset
        },
        { timeoutMs: 10000 }
      )) as InstrumentsIntradayResponse;

      const nextResults = payload.results ?? [];
      const nextQuotes = nextResults.map((item): FinancialQuote => {
        const open = item.price?.open ?? 0;
        const value = item.price?.value ?? item.price?.close ?? 0;
        const prev = item.price?.prev ?? open;
        const high = item.price?.high ?? value;
        const low = item.price?.low ?? value;
        const change = item.price?.change ?? (value - prev);
        const pct = item.price?.change_pct ?? (prev !== 0 ? (change / prev) * 100 : 0);

        return {
          key: item.instrument_id ?? item.symbol ?? `${item.name ?? "unknown"}-${quotesOffset}`,
          symbol: item.symbol ?? "-",
          name: item.name ?? "Unknown",
          price: value,
          change,
          pct,
          open,
          high,
          low,
          prev
        };
      });

      setQuotes((prev) => {
        const merged = new Map<string, FinancialQuote>();
        for (const q of prev) {
          merged.set(q.key, q);
        }
        for (const q of nextQuotes) {
          merged.set(q.key, q);
        }
        return Array.from(merged.values());
      });

      const nextOffset = quotesOffset + nextResults.length;
      setQuotesOffset(nextOffset);

      if (typeof payload.hasMore === "boolean") {
        setQuotesHasMore(payload.hasMore);
      } else {
        const pageSize = payload.limit ?? QUOTES_PAGE_SIZE;
        const reachedEnd = nextResults.length < pageSize || nextResults.length === 0;
        setQuotesHasMore(!reachedEnd);
      }
    } catch (error) {
      setQuotesError(error instanceof Error ? error.message : "Failed to load quotes");
    } finally {
      if (isNextPageFetch) {
        const elapsedMs = Date.now() - fetchStartedAt;
        const remainingMs = MIN_NEXT_PAGE_LOADER_MS - elapsedMs;
        if (remainingMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, remainingMs));
        }
        setQuotesLoadingMore(false);
      }
      quotesFetchLockRef.current = false;
      setQuotesLoading(false);
      setQuotesInitialized(true);
    }
  }, [quotes.length, quotesHasMore, quotesLoading, quotesOffset]);

  const loadMoreStories = useCallback(async () => {
    if (storiesFetchLockRef.current || storiesLoading || !storiesHasMore) {
      return;
    }

    storiesFetchLockRef.current = true;
    const fetchStartedAt = Date.now();
    const isNextPageFetch = stories.length > 0;

    setStoriesLoading(true);
    setStoriesError(null);

    try {
      const payload = (await appSocketRequest<CalendarEventsResponse>(
        "calendar_all",
        {
          limit: STORIES_PAGE_SIZE,
          offset: storiesOffset
        },
        { timeoutMs: 10000 }
      )) as CalendarEventsResponse;
      const nextEvents = payload.events ?? [];

      setStories((prev) => {
        const merged = new Map<string, CalendarEvent>();
        for (const item of prev) {
          merged.set(item.eventId, item);
        }
        for (const item of nextEvents) {
          merged.set(item.eventId, item);
        }
        return Array.from(merged.values());
      });

      const nextOffset = storiesOffset + nextEvents.length;
      setStoriesOffset(nextOffset);

      const pageSize = payload.limit ?? STORIES_PAGE_SIZE;
      const reachedEndByPage = nextEvents.length < pageSize;
      const reachedEndByTotal = typeof payload.total === "number" ? nextOffset >= payload.total : false;
      setStoriesHasMore(!(reachedEndByPage || reachedEndByTotal));
    } catch (error) {
      setStoriesError(error instanceof Error ? error.message : "Failed to load stories");
    } finally {
      if (isNextPageFetch) {
        const elapsedMs = Date.now() - fetchStartedAt;
        const remainingMs = MIN_NEXT_PAGE_LOADER_MS - elapsedMs;
        if (remainingMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, remainingMs));
        }
      }
      storiesFetchLockRef.current = false;
      setStoriesLoading(false);
      setStoriesInitialized(true);
    }
  }, [stories.length, storiesHasMore, storiesLoading, storiesOffset]);

  useEffect(() => {
    void loadMoreQuotes();
    void loadMoreStories();
    // Initial page load only; subsequent pages are loaded from scroll.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const handleQuotesScroll = useCallback((event: React.UIEvent<HTMLDivElement>) => {
    const element = event.currentTarget;
    const nearBottom = element.scrollTop + element.clientHeight >= element.scrollHeight - 120;
    if (nearBottom) {
      void loadMoreQuotes();
    }
  }, [loadMoreQuotes]);

  const handleStoriesScroll = useCallback((event: React.UIEvent<HTMLDivElement>) => {
    const element = event.currentTarget;
    const nearBottom = element.scrollTop + element.clientHeight >= element.scrollHeight - 120;
    if (nearBottom) {
      void loadMoreStories();
    }
  }, [loadMoreStories]);

  return (
    <div className="market-overview-pro flex min-h-0 flex-col gap-3.5 min-[1201px]:h-[calc(100dvh-94px)] min-[1201px]:overflow-hidden">
      <section className="flex flex-1 flex-col items-stretch gap-3 min-[1201px]:h-full min-[1201px]:flex-row">
        <div className="min-[1201px]:basis-[67.6%] min-[1201px]:min-w-0 min-[1201px]:h-full rounded-xl border border-(--border) bg-(--panel) p-2.5 flex h-full flex-col">
          <div className="mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.3rem] text-(--text)">{sector.toUpperCase()} Quotes</div>
          <div className="relative min-h-0 flex-1 overflow-auto scroll-smooth rounded-[10px] border border-(--border)" onScroll={handleQuotesScroll}>
            <table className="w-full min-w-190 border-collapse">
              <thead>
                <tr>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Name</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Value</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Change</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Chg%</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Open</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">High</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Low</th>
                  <th className="sticky top-0 bg-(--panel-soft) px-2.5 py-2.25 text-left text-[0.86rem] text-(--text-muted)">Prev</th>
                </tr>
              </thead>
              <tbody>
                {quotes.map((q) => (
                  <tr key={`tbl-${q.key}`}>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{q.symbol} {q.name}</td>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{fmt(q.price)}</td>
                    <td className={`border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] ${cls(q.change)}`}>{q.change >= 0 ? "+" : ""}{fmt(q.change)}</td>
                    <td className={`border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] ${cls(q.pct)}`}>{q.pct >= 0 ? "+" : ""}{fmt(q.pct)}%</td>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{fmt(q.open)}</td>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{fmt(q.high)}</td>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{fmt(q.low)}</td>
                    <td className="border-b border-(--border) px-2.5 py-2.25 text-[0.86rem] text-(--text)">{fmt(q.prev)}</td>
                  </tr>
                ))}

                {quotes.length === 0 && quotesLoading ? (
                  Array.from({ length: 8 }).map((_, idx) => (
                    <tr key={`quotes-skeleton-${idx}`}>
                      <td className="border-b border-(--border) px-2.5 py-2.25" colSpan={8}>
                        <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
                      </td>
                    </tr>
                  ))
                ) : null}

                {quotesError ? (
                  <tr>
                    <td className="border-b border-(--border) px-2.5 py-2 text-[0.82rem] text-[#ff5d78]" colSpan={8}>{quotesError}</td>
                  </tr>
                ) : null}

                {quotesInitialized && !quotesLoading && !quotesError && quotes.length === 0 ? (
                  <tr>
                    <td className="border-b border-(--border) px-2.5 py-2 text-[0.82rem] text-(--text-muted)" colSpan={8}>No quotes available.</td>
                  </tr>
                ) : null}

              </tbody>
            </table>

            {quotes.length > 0 && quotesLoadingMore ? (
              <div aria-hidden="true" className="pointer-events-none absolute inset-x-0 bottom-0 space-y-2 bg-linear-to-t from-(--panel) via-(--panel)/95 to-transparent px-2.5 py-2.5">
                <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
                <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
                <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
              </div>
            ) : null}
          </div>
        </div>

        <div className="min-[1201px]:basis-[32.4%] min-[1201px]:h-full rounded-xl border border-(--border) bg-(--panel) p-2.5 flex h-full max-h-full flex-col">
          <div className="mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.3rem] text-(--text)">Top Stories</div>
          <div className="stories-scroll-hide relative min-h-0 flex-1 overflow-auto scroll-smooth rounded-[10px] border border-(--border)" onScroll={handleStoriesScroll}>
            <div className="divide-y divide-(--border)">
              {stories.length === 0 && storiesLoading ? (
                Array.from({ length: 6 }).map((_, idx) => (
                  <div key={`stories-skeleton-${idx}`} className="space-y-2 px-2.5 py-2.5">
                    <div className="h-5 w-3/4 animate-pulse rounded bg-(--panel-soft)" />
                    <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
                    <div className="h-4 w-5/6 animate-pulse rounded bg-(--panel-soft)" />
                    <div className="h-3 w-20 animate-pulse rounded bg-(--panel-soft)" />
                  </div>
                ))
              ) : null}

              {stories.map((story) => {
                const symbol = story.symbol?.trim() || "MARKET";
                const title = story.headline?.trim() || story.attchmntText?.trim() || `${story.symbol ?? "Market"} update`;
                const detail = story.attchmntText?.trim();

                return (
                  <div key={story.eventId} className="px-2.5 py-2.5">
                    <div className="flex items-start gap-2.5">
                      <StoryLogo symbol={symbol} theme={theme} instrumentId={story.instrument_id ?? story.instrumentId} />
                      <div className="min-w-0">
                        <div className="leading-[1.45] text-(--text)">{title}</div>
                        {detail && detail !== title ? (
                          <div className="mt-1 text-[0.82rem] leading-[1.35] text-(--text-muted)">{detail}</div>
                        ) : null}
                        {story.date ? (
                          <div className="mt-1 text-[0.76rem] text-(--text-muted)">{story.date}</div>
                        ) : null}
                      </div>
                    </div>
                  </div>
                );
              })}

              {storiesError ? (
                <div className="px-2.5 py-2 text-[0.82rem] text-[#ff5d78]">{storiesError}</div>
              ) : null}

              {storiesInitialized && !storiesLoading && !storiesError && stories.length === 0 ? (
                <div className="px-2.5 py-2 text-[0.82rem] text-(--text-muted)">No stories available.</div>
              ) : null}

            </div>

            {stories.length > 0 && storiesLoading ? (
              <div aria-hidden="true" className="pointer-events-none absolute inset-x-0 bottom-0 space-y-2 bg-linear-to-t from-(--panel) via-(--panel)/95 to-transparent px-2.5 py-2.5">
                <div className="h-5 w-3/4 animate-pulse rounded bg-(--panel-soft)" />
                <div className="h-4 w-full animate-pulse rounded bg-(--panel-soft)" />
                <div className="h-4 w-5/6 animate-pulse rounded bg-(--panel-soft)" />
                <div className="h-3 w-20 animate-pulse rounded bg-(--panel-soft)" />
              </div>
            ) : null}
          </div>
        </div>
      </section>
    </div>
  );
}






