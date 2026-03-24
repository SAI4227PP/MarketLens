"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { endpoints } from "@/lib/api/endpoints";
import { useMarketStream } from "@/lib/ws/useMarketStream";

type FeedRow = Record<string, unknown>;

type StockSnapshot = {
  symbol: string;
  name: string;
  price?: number;
  changePct?: number;
  volume?: number;
};

type CalendarSnapshot = {
  id: string;
  symbol: string;
  title: string;
  date: string;
  kind: string;
};

function toNumber(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string") {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

function toText(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function pickText(row: FeedRow, keys: string[]): string {
  for (const key of keys) {
    const value = toText(row[key]);
    if (value) return value;
  }
  return "";
}

function pickNumber(row: FeedRow, keys: string[]): number | undefined {
  for (const key of keys) {
    const value = toNumber(row[key]);
    if (value !== undefined) return value;
  }
  return undefined;
}

function extractRows(payload: unknown): FeedRow[] {
  if (Array.isArray(payload)) {
    return payload.filter((row): row is FeedRow => Boolean(row) && typeof row === "object");
  }
  if (!payload || typeof payload !== "object") return [];

  const rec = payload as Record<string, unknown>;
  const rows = Array.isArray(rec.events)
    ? rec.events
    : Array.isArray(rec.results)
      ? rec.results
      : Array.isArray(rec.data)
        ? rec.data
        : null;

  if (!rows) return [];
  return rows.filter((row): row is FeedRow => Boolean(row) && typeof row === "object");
}

function toStockSnapshots(payload: unknown, limit = 12): StockSnapshot[] {
  return extractRows(payload)
    .map((row) => {
      const symbol = pickText(row, ["symbol", "ticker", "code"]);
      const nestedPrice =
        row.price && typeof row.price === "object" ? (row.price as Record<string, unknown>) : undefined;
      const close = pickNumber(row, ["price", "last_price", "close", "ltp", "last"]);
      const nestedClose = nestedPrice ? pickNumber(nestedPrice, ["close", "last", "price"]) : undefined;
      const open = nestedPrice ? pickNumber(nestedPrice, ["open"]) : undefined;
      const explicitChangePct = pickNumber(row, ["change_pct", "change_percent", "pct_change", "return"]);
      const derivedChangePct =
        explicitChangePct === undefined && open !== undefined && open > 0 && nestedClose !== undefined
          ? ((nestedClose - open) / open) * 100
          : undefined;
      return {
        symbol,
        name: pickText(row, ["name", "company_name", "security_name"]) || symbol,
        price: close ?? nestedClose,
        changePct: explicitChangePct ?? derivedChangePct,
        volume: pickNumber(row, ["volume", "traded_volume", "total_volume"]) ??
          (nestedPrice ? pickNumber(nestedPrice, ["volume"]) : undefined)
      };
    })
    .filter((row) => row.symbol)
    .slice(0, limit);
}

function toCalendarSnapshots(payload: unknown, limit = 8): CalendarSnapshot[] {
  return extractRows(payload)
    .map((row) => {
      const symbol = pickText(row, ["symbol", "ticker", "code"]);
      const title = pickText(row, ["headline", "shortTitle", "description", "announcementText", "attchmntText"]);
      const date = pickText(row, ["displayDate", "date", "eventTime"]);
      const kind = pickText(row, ["eventType", "eventSubtype", "eventCategory", "rawType"]);
      const id = pickText(row, ["eventId", "id", "seqId"]);

      return {
        id: id || `${symbol}-${title}-${date}`,
        symbol,
        title: title || "Update",
        date: date || "TBA",
        kind: kind || "event"
      };
    })
    .filter((row) => row.title)
    .slice(0, limit);
}

function formatCompactNumber(value?: number): string {
  if (value === undefined) return "--";
  return Intl.NumberFormat("en-IN", {
    notation: "compact",
    maximumFractionDigits: 2
  }).format(value);
}

function formatPrice(value?: number): string {
  if (value === undefined) return "--";
  return Intl.NumberFormat("en-IN", {
    maximumFractionDigits: 2
  }).format(value);
}

function formatPct(value?: number): string {
  if (value === undefined) return "--";
  const sign = value > 0 ? "+" : "";
  return `${sign}${value.toFixed(2)}%`;
}

function formatEventDate(value: string): string {
  const trimmed = value.trim();
  if (!trimmed) return "TBA";

  const parsed = new Date(trimmed);
  if (Number.isNaN(parsed.getTime())) return trimmed;

  return Intl.DateTimeFormat("en-IN", {
    day: "2-digit",
    month: "short",
    year: "numeric"
  }).format(parsed);
}

export function MarketOverviewWorkspace() {
  const [stocks, setStocks] = useState<StockSnapshot[]>([]);
  const [actions, setActions] = useState<CalendarSnapshot[]>([]);
  const [announcements, setAnnouncements] = useState<CalendarSnapshot[]>([]);
  const [feedLoading, setFeedLoading] = useState(true);
  const [feedError, setFeedError] = useState("");
  const { latest } = useMarketStream("/v1/ws/market/stream?provider=nse");

  const loadDeskFeed = async () => {
    setFeedLoading(true);
    setFeedError("");

    try {
      const [stocksPayload, actionsPayload, announcementsPayload] = await Promise.all([
        endpoints.instrumentsIntraday({ limit: 20, active_only: 1 }),
        endpoints.calendarActions({ limit: 12 }),
        endpoints.calendarAnnouncements({ limit: 12 })
      ]);

      setStocks(toStockSnapshots(stocksPayload, 20));
      setActions(toCalendarSnapshots(actionsPayload, 12));
      setAnnouncements(toCalendarSnapshots(announcementsPayload, 12));
    } catch (err) {
      setFeedError(err instanceof Error ? err.message : "Failed to load market feed");
    } finally {
      setFeedLoading(false);
    }
  };

  useEffect(() => {
    void loadDeskFeed();
  }, []);

  useEffect(() => {
    if (!latest || typeof latest !== "object") return;

    const symbol = toText((latest as Record<string, unknown>).symbol).toUpperCase();
    const price = toNumber((latest as Record<string, unknown>).price);
    const changePct =
      toNumber((latest as Record<string, unknown>).change_pct) ??
      toNumber((latest as Record<string, unknown>).change_percent) ??
      toNumber((latest as Record<string, unknown>).pct_change);

    if (!symbol || price === undefined) return;

    setStocks((prev) => {
      const idx = prev.findIndex((row) => row.symbol.toUpperCase() === symbol);
      if (idx === -1) {
        return [{ symbol, name: symbol, price, changePct }, ...prev].slice(0, 20);
      }

      const next = [...prev];
      next[idx] = {
        ...next[idx],
        price,
        changePct: changePct ?? next[idx].changePct
      };
      return next;
    });
  }, [latest]);

  return (
    <div className="page-stack">
      <div className="grid">
        <section className="col-4 panel market-watchlist-panel">
          <div className="market-control-head">
            <h3>Live Stocks (NSE)</h3>
            <button className="button" onClick={loadDeskFeed} disabled={feedLoading}>
              {feedLoading ? "Loading" : "Refresh"}
            </button>
          </div>
          {feedError ? <div className="badge">{feedError}</div> : null}
          <div className="market-watchlist-scroll">
            {stocks.length === 0 ? (
              <div className="market-watch-row">No stock rows available.</div>
            ) : (
              stocks.map((row) => (
                <div key={row.symbol} className="market-watch-row">
                  <div className="market-watch-main">
                    <Link href={`/stocks/${encodeURIComponent(row.symbol)}`} className="market-symbol-link">
                      {row.symbol}
                    </Link>
                    <span>{formatPrice(row.price)}</span>
                    <span
                      className={`market-move ${
                        row.changePct === undefined ? "neutral" : row.changePct > 0 ? "up" : row.changePct < 0 ? "down" : "neutral"
                      }`}
                    >
                      {formatPct(row.changePct)}
                    </span>
                    <span>Vol {formatCompactNumber(row.volume)}</span>
                  </div>
                  <div className="market-watch-sub">{row.name}</div>
                </div>
              ))
            )}
          </div>
        </section>

        <section className="col-4 panel market-watchlist-panel">
          <h3>Calendar Actions</h3>
          <div className="market-watchlist-scroll">
            {actions.length === 0 ? (
              <div className="market-watch-row">No calendar actions found.</div>
            ) : (
              actions.map((row) => (
                <div key={row.id} className="market-watch-row">
                  <div className="market-watch-main">
                    <strong>{row.symbol || "NSE"}</strong>
                    <span>{row.kind}</span>
                    <span>{formatEventDate(row.date)}</span>
                  </div>
                  <div className="market-watch-sub">{row.title}</div>
                </div>
              ))
            )}
          </div>
        </section>

        <section className="col-4 panel market-watchlist-panel">
          <h3>Announcements</h3>
          <div className="market-watchlist-scroll">
            {announcements.length === 0 ? (
              <div className="market-watch-row">No announcements found.</div>
            ) : (
              announcements.map((row) => (
                <div key={row.id} className="market-watch-row">
                  <div className="market-watch-main">
                    <strong>{row.symbol || "NSE"}</strong>
                    <span>{formatEventDate(row.date)}</span>
                  </div>
                  <div className="market-watch-sub">{row.title}</div>
                </div>
              ))
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
