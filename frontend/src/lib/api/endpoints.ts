import { ApiError, apiGet } from "@/lib/api/client";
import type { SearchResponse } from "@/lib/types/api";
import { appSocketRequest } from "@/lib/ws/appSocketClient";

async function wsFirst<T>(
  command: string,
  payload: Record<string, unknown>,
  fallback: () => Promise<T>,
  timeoutMs = 8000
): Promise<T> {
  try {
    return await appSocketRequest<T>(command, payload, { timeoutMs });
  } catch {
    return fallback();
  }
}

export const endpoints = {
  health: () => apiGet<string>("/health"),
  macroRegime: (market = "NASDAQ") =>
    wsFirst(
      "macro_regime",
      { market },
      () => apiGet<unknown>("/v1/macro/regime", { market })
    ),
  screener: (exchange = "NASDAQ", limit = 20) =>
    wsFirst(
      "screener",
      { exchange, limit },
      () => apiGet<unknown>("/v1/screener", { exchange, limit })
    ),
  instrumentsIntraday: (params: Record<string, string | number | undefined> = { limit: 20 }) =>
    wsFirst(
      "instruments_intraday",
      params as Record<string, unknown>,
      () => apiGet<unknown>("/v1/instruments/intraday", params)
    ),
  instrumentsPrice: (
    instrumentId: string,
    params: Record<string, string | number | undefined> = {}
  ) =>
    wsFirst(
      "instruments_price",
      { instrument_id: instrumentId, ...params } as Record<string, unknown>,
      () => apiGet<unknown>("/v1/instruments/price", { instrument_id: instrumentId, ...params })
    ),
  instrumentsRelated: (
    instrumentId: string,
    params: Record<string, string | number | undefined> = {}
  ) =>
    wsFirst(
      "instruments_related",
      { instrument_id: instrumentId, ...params } as Record<string, unknown>,
      () => apiGet<unknown>("/v1/instruments/related", { instrument_id: instrumentId, ...params })
    ),
  correlation: (a = "AAPL", b = "MSFT", exchange = "NASDAQ") =>
    apiGet<unknown>("/v1/correlation", { symbol_a: a, symbol_b: b, exchange }),
  alphaSignals: (symbol = "AAPL", exchange = "NASDAQ") =>
    wsFirst(
      "alpha_signals",
      { symbol, exchange },
      () => apiGet<unknown>("/v1/alpha/signals", { symbol, exchange })
    ),
  portfolioRisk: (symbols = "AAPL,MSFT,NVDA") =>
    apiGet<unknown>("/v1/portfolio/risk", { symbols }),
  backtestDecay: (factor = "quality") =>
    apiGet<unknown>("/v1/backtest/decay", { factor }),
  searchSymbols: async (q: string, limit = 20) => {
    try {
      return await wsFirst(
        "search_symbols",
        { q, limit },
        () => apiGet<SearchResponse>("/v1/search", { q, limit })
      );
    } catch (error) {
      if (error instanceof ApiError && error.status === 502) {
        return apiGet<SearchResponse>("/v1/search/suggest", { q, limit });
      }
      throw error;
    }
  },
  searchSuggest: (q: string, limit = 20, signal?: AbortSignal) =>
    wsFirst(
      "search_symbols",
      { q, limit },
      () => apiGet<SearchResponse>("/v1/search/suggest", { q, limit }, { signal }),
      5000
    ),
  secCompanyProfile: (instrumentId: string) =>
    apiGet<unknown>("/v1/company-profile", { instrument_id: instrumentId }),
  secFinancials: (instrumentId: string, page = 1, limit = 100) =>
    apiGet<unknown>("/v1/financials-reported", { instrument_id: instrumentId, page, limit }),
  secRatios: (instrumentId: string, page = 1, limit = 100) =>
    apiGet<unknown>("/v1/ratios", { instrument_id: instrumentId, page, limit }),
  secEarnings: (instrumentId: string, page = 1, limit = 100) =>
    apiGet<unknown>("/v1/earnings", { instrument_id: instrumentId, page, limit }),
  calendarActions: (
    params: Record<string, string | number | undefined> = { limit: 8 }
  ) => apiGet<unknown>("/v1/calendar-events/actions", params),
  calendarAnnouncements: (
    params: Record<string, string | number | undefined> = { limit: 8 }
  ) => apiGet<unknown>("/v1/calendar-events/announcements", params),
  calendarAll: (
    params: Record<string, string | number | undefined> = { limit: 50, offset: 0 }
  ) =>
    wsFirst(
      "calendar_all",
      params as Record<string, unknown>,
      () => apiGet<unknown>("/v1/calendar-events/all", params)
    )
};

