"use client";

export type AppSocketState = "connecting" | "open" | "error" | "closed";

type AppSocketHandlers<T> = {
  onState?: (state: AppSocketState) => void;
  onMessage: (payload: T) => void;
};

type AppSocketOptions = {
  reconnectMs?: number;
  maxReconnectMs?: number;
  staleMs?: number;
};

type ReferenceSessionSubscribeRequest = {
  symbols: string[];
  clientId?: string;
  level?: "L1" | "L2" | "L3" | "L4" | "L5";
  session?: string;
  fields?: string[];
  tab?: string;
  page?: string;
  usePageBootstrap?: boolean;
  wireMode?: "json" | "tv";
};

type TVWireCommand = {
  m?: string;
  p?: unknown[];
};
function deriveWsBase(): string {
  const explicitWs = process.env.NEXT_PUBLIC_WS_BASE_URL?.trim();
  if (explicitWs) {
    return explicitWs.replace(/\/$/, "");
  }

  const apiBase = process.env.NEXT_PUBLIC_API_BASE_URL?.trim();
  if (apiBase) {
    try {
      const url = new URL(apiBase);
      if (url.protocol === "https:") {
        url.protocol = "wss:";
      } else if (url.protocol === "http:") {
        url.protocol = "ws:";
      }
      return url.toString().replace(/\/$/, "");
    } catch {
      // Fall back to hosted default.
    }
  }

  return "wss://backend.trackeatfit.me";
}

const WS_BASE = deriveWsBase();
const TV_SOCKET_DATE = formatTVDateParam(new Date());
let activeAppSocketTeardown: (() => void) | null = null;

let fundamentalsSocket: WebSocket | null = null;
let fundamentalsSocketPath: string | null = null;
let fundamentalsReconnectTimer: ReturnType<typeof setTimeout> | null = null;
let fundamentalsReconnectAttempt = 0;
let fundamentalsCurrent:
  | {
      id: string;
      request: ReferenceSessionSubscribeRequest;
      handlers: AppSocketHandlers<unknown>;
      activePath: string;
    }
  | null = null;

function randomSubId(): string {
  return `sub-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function normalizeFundamentalsLevel(level?: string): "L1" | "L2" | "L3" | "L4" | "L5" {
  const normalized = String(level ?? "").trim().toUpperCase();
  if (normalized === "L2") return "L2";
  if (normalized === "L3") return "L3";
  if (normalized === "L4") return "L4";
  if (normalized === "L5") return "L5";
  return "L1";
}

function normalizeReferenceSession(session?: string): string {
  const raw = String(session ?? "").trim();
  if (!raw) return buildTVMultiplexerSessionId();
  return raw;
}

function buildTVMultiplexerSessionId(): string {
  return `qs_multiplexer_full_${Math.random().toString(36).slice(2, 14)}`;
}

function isTVMultiplexerSession(session?: string): boolean {
  const raw = String(session ?? "").trim();
  return /^qs_multiplexer_(simple|full)_[A-Za-z0-9]+$/i.test(raw);
}

function normalizeTVSessionValue(session?: string): string {
  return ensureTVMultiplexerSession(session);
}

function ensureTVMultiplexerSession(session?: string): string {
  const raw = String(session ?? "").trim();
  if (!raw) {
    return buildTVMultiplexerSessionId();
  }
  if (isTVMultiplexerSession(raw)) return raw;
  return buildTVMultiplexerSessionId();
}

function normalizeReferenceFields(fields?: string[]): string[] {
  const base = ["profile", "fundamentals", "identifiers", "exchange_products"];
  const values = Array.isArray(fields) ? fields : base;
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of values) {
    const field = String(raw ?? "").trim().toLowerCase();
    if (!field || seen.has(field)) continue;
    seen.add(field);
    out.push(field);
  }
  return out.length > 0 ? out : base;
}

function normalizeReferenceSymbols(symbols?: string[]): string[] {
  if (!Array.isArray(symbols)) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of symbols) {
    const symbol = String(raw ?? "").trim().toUpperCase();
    if (!symbol || seen.has(symbol)) continue;
    seen.add(symbol);
    out.push(symbol);
  }
  return out;
}

function normalizeReferenceTab(tab?: string): string {
  const raw = String(tab ?? "").trim().toLowerCase();
  if (!raw) return "overview";
  return raw;
}

function normalizeReferencePage(page?: string): string {
  const raw = String(page ?? "").trim().toLowerCase();
  if (!raw) return "symbol_overview";
  return raw;
}



function buildTVFromQuery(symbols?: string[], tab?: string): string {
  const first = String((Array.isArray(symbols) ? symbols[0] : "") ?? "").trim();
  const tvSymbol = normalizeTVWireSymbol(first);
  const fromSymbol = (tvSymbol || "NSE:GLOBAL").replace(":", "-");
  const tabSlug = normalizeReferenceTab(tab);
  return `symbols/${fromSymbol}/${tabSlug}/`;
}

function formatTVDateParam(date: Date): string {
  const y = date.getFullYear();
  const m = String(date.getMonth() + 1).padStart(2, "0");
  const d = String(date.getDate()).padStart(2, "0");
  const hh = String(date.getHours()).padStart(2, "0");
  const mm = String(date.getMinutes()).padStart(2, "0");
  const ss = String(date.getSeconds()).padStart(2, "0");
  return `${y}-${m}-${d}T${hh}:${mm}:${ss}`;
}

function decodeTVWireFrames(raw: string): string[] {
  const input = String(raw ?? "").trim();
  if (!input) return [];
  if (!input.startsWith("~m~")) return [input];
  const out: string[] = [];
  let rest = input;
  while (rest.startsWith("~m~")) {
    rest = rest.slice(3);
    const marker = rest.indexOf("~m~");
    if (marker <= 0) break;
    const len = Number.parseInt(rest.slice(0, marker).trim(), 10);
    rest = rest.slice(marker + 3);
    if (!Number.isFinite(len) || len < 0 || len > rest.length) break;
    out.push(rest.slice(0, len));
    rest = rest.slice(len);
  }
  return out;
}

function encodeTVWireFrame(payload: string): string {
  return `~m~${payload.length}~m~${payload}`;
}

function normalizeTVWireSymbol(symbol: string): string {
  const raw = String(symbol ?? "").trim().toUpperCase();
  if (!raw) return "";
  if (raw.includes(":")) return raw;
  return `NSE:${raw}`;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  return value as Record<string, unknown>;
}

function asRecordArray(value: unknown): Array<Record<string, unknown>> {
  if (!Array.isArray(value)) return [];
  const out: Array<Record<string, unknown>> = [];
  for (const item of value) {
    const row = asRecord(item);
    if (row) out.push(row);
  }
  return out;
}

function asNumber(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string") {
    const n = Number(value.replace(/,/g, ""));
    if (Number.isFinite(n)) return n;
  }
  return null;
}

function tvSymbolOnly(input: string): string {
  const raw = String(input ?? "").trim();
  if (!raw) return "";
  const cut = raw.includes(":") ? raw.split(":").pop() ?? raw : raw;
  return cut.trim().toUpperCase();
}

function mapTVQSDToReferenceSnapshot(command: TVWireCommand): { type: string; data: Record<string, unknown> } | null {
  const params = Array.isArray(command.p) ? command.p : [];
  if (params.length < 2) return null;
  const payload = asRecord(params[1]);
  if (!payload) return null;
  const status = String(payload.s ?? "").trim().toLowerCase();
  const nRaw = String(payload.n ?? "").trim();
  const symbol = tvSymbolOnly(nRaw);
  if (status && status !== "ok") {
    return {
      type: "reference_error",
      data: {
        symbol,
        message: String(asRecord(payload.v)?.message ?? "quote stream returned error")
      }
    };
  }
  const v = asRecord(payload.v) ?? {};
  const lp = asNumber(v.lp);
  const ch = asNumber(v.ch);
  const chp = asNumber(v.chp);
  const isin = String(v["isin-displayed"] ?? v.isin ?? "").trim();
  const exchange = String(v.exchange ?? v.listed_exchange ?? "").trim().toUpperCase();
  const currency = String(v.currency_code ?? v.currency_id ?? "").trim().toUpperCase() || "INR";
  const instrumentId = isin || `${exchange}:${symbol}`;
  const name = String(v.short_description ?? v.description ?? v.short_name ?? symbol).trim();
  const country = String(v.country_code ?? "").trim().toUpperCase();
  const sector = String(v.sector ?? "").trim();
  const industry = String(v.industry ?? "").trim();
  const marketCap = asNumber(v.market_cap_basic ?? v.market_cap_calc);
  const pe = asNumber(v.price_earnings_ttm ?? v.price_earnings_current ?? v.price_earnings);
  const eps = asNumber(v.earnings_per_share_basic_ttm ?? v.last_annual_eps);
  const asOfUnix = asNumber(v.lp_time);
  const asOfISO = asOfUnix ? new Date(asOfUnix * 1000).toISOString() : null;
  const relatedStocks = asRecordArray(v.related_stocks);
  const relatedBy = String(v.related_by ?? "").trim();
  const relatedValue = String(v.related_value ?? "").trim();

  return {
    type: "reference_snapshot",
    data: {
      symbol,
      instrument_id: instrumentId,
      updated_at: new Date().toISOString(),
      profile: {
        instrument_id: instrumentId,
        isin,
        currency,
        country,
        timezone: String(v.timezone ?? "").trim(),
        business_summary: String(v.business_description ?? "").trim(),
        company_profile: {
          name,
          symbol,
          isin,
          website: String(v.web_site_url ?? "").trim(),
          ceo: String(v.ceo ?? "").trim(),
          founded: v.founded ?? null
        },
        classification: {
          sector,
          industry
        },
        key_stats: {
          market_cap: marketCap,
          pe_ttm: pe,
          eps_ttm: eps,
          "52w_low": asNumber(v.price_52_week_low),
          "52w_high": asNumber(v.price_52_week_high)
        }
      },
      overview: {
        symbol,
        instrument_id: instrumentId,
        name,
        exchange,
        isin,
        price: {
          last_price: lp,
          change_abs: ch,
          change_pct: chp,
          as_of: asOfISO
        },
        key_stats: {
          market_cap: marketCap,
          pe_ttm: pe,
          eps_ttm: eps
        },
        about: {
          business_summary: String(v.business_description ?? "").trim(),
          classification: { sector, industry },
          company_profile: {
            name,
            symbol,
            isin,
            website: String(v.web_site_url ?? "").trim()
          }
        },
        related_by: relatedBy,
        related_value: relatedValue,
        related_stocks: relatedStocks,
        news_items: []
      },
      instrument_price: {
        instrument_id: instrumentId,
        exchange,
        market_status: String(v.current_session ?? "").trim(),
        as_of: asOfISO,
        price: {
          value: lp,
          change: ch,
          change_pct: chp
        }
      },
      exchange_products: [
        {
          instrumentId,
          symbol,
          isin,
          exchange,
          source: String(v.source_id ?? exchange).trim().toUpperCase(),
          currency
        }
      ],
      related_by: relatedBy,
      related_value: relatedValue,
      related_stocks: relatedStocks,
      news_items: [],
      financials: [],
      ratios: [],
      earnings: []
    }
  };
}

function parseFundamentalsSocketPayload(raw: unknown): Array<Record<string, unknown>> {
  const text = String(raw ?? "");
  const frames = decodeTVWireFrames(text);
  if (frames.length === 0) return [];
  const out: Array<Record<string, unknown>> = [];
  for (const frame of frames) {
    const trimmed = frame.trim();
    if (!trimmed || trimmed === "~h~1") continue;
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown>;
      const maybeTV = asRecord(parsed);
      if (maybeTV && typeof maybeTV.m === "string") {
        const mapped = mapTVQSDToReferenceSnapshot(maybeTV as TVWireCommand);
        if (mapped) out.push(mapped);
        continue;
      }
      out.push(parsed);
    } catch {
      // Ignore malformed frame.
    }
  }
  return out;
}
function fundamentalsPath(clientId: string, level?: string, session?: string, wireMode?: "json" | "tv", tab?: string, page?: string, symbols?: string[]): string {
  const query = new URLSearchParams();
  if (clientId) {
    query.set("client_id", clientId);
  }
  query.set("level", normalizeFundamentalsLevel(level));
  query.set("session", wireMode === "tv" ? normalizeTVSessionValue(session) : normalizeReferenceSession(session));
  query.set("type", "reference");
  if (wireMode === "tv") {
    query.set("wire", "tv");
  }
  if (tab) {
    query.set("tab", normalizeReferenceTab(tab));
  }
  if (page) {
    query.set("page", normalizeReferencePage(page));
  }
  query.set("from", buildTVFromQuery(symbols, tab));
  query.set("date", TV_SOCKET_DATE);
  query.set("auth", "sessionid");
  const suffix = query.toString();
  const basePath = "/v1/ws/stocks/websocket";
  return suffix ? `${basePath}?${suffix}` : basePath;
}

function sendFundamentals(payload: Record<string, unknown>) {
  if (!fundamentalsSocket || fundamentalsSocket.readyState !== WebSocket.OPEN) return;
  try {
    fundamentalsSocket.send(JSON.stringify(payload));
  } catch {
    // Ignore transient send failures.
  }
}

function sendFundamentalsTVCommand(message: { m: string; p: unknown[] }) {
  if (!fundamentalsSocket || fundamentalsSocket.readyState !== WebSocket.OPEN) return;
  try {
    const json = JSON.stringify(message);
    fundamentalsSocket.send(encodeTVWireFrame(json));
  } catch {
    // Ignore transient send failures.
  }
}

function sendReferenceSubscriptionRequest(current: {
  id: string;
  request: ReferenceSessionSubscribeRequest;
}): void {
  const normalizedSession = normalizeTVSessionValue(current.request.session);
  const tvSymbols = current.request.symbols.map(normalizeTVWireSymbol).filter((v) => v.length > 0);
  if (tvSymbols.length === 0) return;

  sendFundamentalsTVCommand({
    m: "quote_add_symbols",
    p: [normalizedSession, ...tvSymbols]
  });
  sendFundamentalsTVCommand({
    m: "quote_fast_symbols",
    p: [normalizedSession, ...tvSymbols]
  });
}

export function setStockFundamentalsLevel(level: "L1" | "L2" | "L3" | "L4" | "L5"): void {
  sendFundamentals({ action: "set_level", level });
}

export function syncStockFundamentalsClock(subscriptionId = "default"): void {
  sendFundamentals({ action: "sync_clock", subscription_id: subscriptionId });
}

export function replayStockFundamentals(subscriptionId = "default"): void {
  sendFundamentals({ action: "replay", subscription_id: subscriptionId });
}

function clearFundamentalsReconnect() {
  if (!fundamentalsReconnectTimer) return;
  clearTimeout(fundamentalsReconnectTimer);
  fundamentalsReconnectTimer = null;
}

function scheduleFundamentalsReconnect() {
  if (fundamentalsReconnectTimer || !fundamentalsCurrent) return;
  const baseDelay = 1000;
  const maxDelay = 30000;
  const delay = Math.min(maxDelay, baseDelay * Math.pow(2, fundamentalsReconnectAttempt));
  fundamentalsReconnectTimer = setTimeout(() => {
    fundamentalsReconnectTimer = null;
    fundamentalsReconnectAttempt += 1;
    ensureFundamentalsSocket();
  }, delay);
}

function ensureFundamentalsSocket() {
  if (!fundamentalsCurrent) return;
  if (fundamentalsSocket && (fundamentalsSocket.readyState === WebSocket.OPEN || fundamentalsSocket.readyState === WebSocket.CONNECTING)) {
    return;
  }

  const path = fundamentalsCurrent.activePath;
  fundamentalsCurrent.handlers.onState?.("connecting");

  try {
    fundamentalsSocket = new WebSocket(`${WS_BASE}${path}`);
    fundamentalsSocketPath = path;
  } catch {
    fundamentalsCurrent.handlers.onState?.("error");
    scheduleFundamentalsReconnect();
    return;
  }

  const active = fundamentalsSocket;

  active.onopen = () => {
    if (!fundamentalsCurrent || fundamentalsSocket !== active) return;
    fundamentalsReconnectAttempt = 0;
    fundamentalsCurrent.handlers.onState?.("open");
    sendReferenceSubscriptionRequest(fundamentalsCurrent);
    
  };

  active.onmessage = (event) => {
    if (!fundamentalsCurrent || fundamentalsSocket !== active) return;
    const parsedPayloads = parseFundamentalsSocketPayload(event.data);
    if (parsedPayloads.length === 0) return;
    for (const parsed of parsedPayloads) {
      const data = asRecord(parsed?.data) ?? {};
      const subId = String(data?.subscription_id ?? "").trim();
      if (subId && subId !== fundamentalsCurrent.id && !subId.startsWith(`${fundamentalsCurrent.id}#`)) {
        continue;
      }
      fundamentalsCurrent.handlers.onMessage(parsed);
    }
  };

  active.onerror = () => {
    if (!fundamentalsCurrent || fundamentalsSocket !== active) return;
    fundamentalsCurrent.handlers.onState?.("error");
  };

  active.onclose = () => {
    if (fundamentalsSocket === active) {
      fundamentalsSocket = null;
      fundamentalsSocketPath = null;
    }
    if (!fundamentalsCurrent) return;
    fundamentalsCurrent.handlers.onState?.("closed");
    scheduleFundamentalsReconnect();
  };
}

export function subscribeReferenceSessionSocket<T = unknown>(
  request: ReferenceSessionSubscribeRequest,
  handlers: AppSocketHandlers<T>
): () => void {
  const normalized: ReferenceSessionSubscribeRequest = {
    symbols: normalizeReferenceSymbols(request.symbols),
    clientId: String(request.clientId ?? "").trim(),
    level: normalizeFundamentalsLevel(String(request.level ?? "L1")),
    session: ensureTVMultiplexerSession(request.session),
    fields: normalizeReferenceFields(request.fields),
    tab: normalizeReferenceTab(request.tab),
    page: normalizeReferencePage(request.page),
    usePageBootstrap: Boolean(request.usePageBootstrap),
    wireMode: "tv"
  };

  const next = {
    id: randomSubId(),
    request: normalized,
    handlers: handlers as AppSocketHandlers<unknown>,
    activePath: fundamentalsPath(normalized.clientId ?? "", normalized.level, normalized.session, normalized.wireMode, normalized.tab, normalized.page, normalized.symbols)
  };

  const previous = fundamentalsCurrent;
  fundamentalsCurrent = next;

  const mustReconnect = Boolean(
    fundamentalsSocket &&
      (fundamentalsSocket.readyState === WebSocket.OPEN || fundamentalsSocket.readyState === WebSocket.CONNECTING) &&
      fundamentalsSocketPath !== next.activePath
  );

  if (mustReconnect) {
    const old = fundamentalsSocket;
    fundamentalsSocket = null;
    fundamentalsSocketPath = null;
    old?.close();
  }

  clearFundamentalsReconnect();
  ensureFundamentalsSocket();

  if (previous && fundamentalsSocket && fundamentalsSocket.readyState === WebSocket.OPEN) {
    const prevSession = normalizeTVSessionValue(previous.request.session);
    const prevSymbols = previous.request.symbols.map(normalizeTVWireSymbol).filter((v) => v.length > 0);
    if (prevSymbols.length > 0) {
      sendFundamentalsTVCommand({
        m: "quote_remove_symbols",
        p: [prevSession, ...prevSymbols]
      });
    }
    sendReferenceSubscriptionRequest(next);
  }

  return () => {
    if (!fundamentalsCurrent || fundamentalsCurrent.id !== next.id) return;
    const session = normalizeTVSessionValue(next.request.session);
    const tvSymbols = next.request.symbols.map(normalizeTVWireSymbol).filter((v) => v.length > 0);
    if (tvSymbols.length > 0) {
      sendFundamentalsTVCommand({
        m: "quote_remove_symbols",
        p: [session, ...tvSymbols]
      });
    }
    fundamentalsCurrent = null;
    clearFundamentalsReconnect();
  };
}
export function subscribeJsonSocket<T = unknown>(
  path: string,
  handlers: AppSocketHandlers<T>,
  options?: AppSocketOptions
): () => void {
  if (activeAppSocketTeardown) {
    activeAppSocketTeardown();
    activeAppSocketTeardown = null;
  }

  const reconnectMs = options?.reconnectMs ?? 1000;
  const maxReconnectMs = Math.max(reconnectMs, options?.maxReconnectMs ?? 30_000);
  const staleMs = Math.max(10_000, options?.staleMs ?? 45_000);
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  const socketUrl = `${WS_BASE}${normalizedPath}`;

  let socket: WebSocket | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let staleTimer: ReturnType<typeof setTimeout> | null = null;
  let disposed = false;
  let reconnectAttempt = 0;
  let waitingForOnline = false;

  const clearReconnect = () => {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  };

  const clearStaleTimer = () => {
    if (staleTimer) {
      clearTimeout(staleTimer);
      staleTimer = null;
    }
  };

  const armStaleTimer = () => {
    if (disposed) return;
    clearStaleTimer();
    staleTimer = setTimeout(() => {
      if (disposed) return;
      const current = socket;
      if (!current) return;
      if (current.readyState === WebSocket.OPEN || current.readyState === WebSocket.CONNECTING) {
        current.close();
      }
    }, staleMs);
  };

  const scheduleReconnect = () => {
    if (disposed || reconnectTimer) return;
    const exponential = Math.min(maxReconnectMs, reconnectMs * Math.pow(2, reconnectAttempt));
    const jitter = Math.floor(Math.random() * Math.min(500, Math.floor(exponential * 0.25)));
    const delay = exponential + jitter;

    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      reconnectAttempt += 1;
      connect();
    }, delay);
  };

  const connect = () => {
    if (disposed) return;
    if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) {
      return;
    }

    clearReconnect();
    handlers.onState?.("connecting");

    try {
      socket = new WebSocket(socketUrl);
    } catch {
      handlers.onState?.("error");
      scheduleReconnect();
      return;
    }

    const active = socket;

    active.onopen = () => {
      if (disposed || socket !== active) return;
      reconnectAttempt = 0;
      armStaleTimer();
      handlers.onState?.("open");
    };

    active.onmessage = (event) => {
      if (disposed || socket !== active) return;
      armStaleTimer();
      try {
        handlers.onMessage(JSON.parse(String(event.data)) as T);
      } catch {
        // Ignore malformed payloads.
      }
    };

    active.onerror = () => {
      if (disposed || socket !== active) return;
      handlers.onState?.("error");
    };

    active.onclose = () => {
      if (socket === active) {
        socket = null;
      }
      clearStaleTimer();
      if (disposed) return;
      handlers.onState?.("closed");
      scheduleReconnect();
    };
  };

  connect();

  const teardown = () => {
    disposed = true;
    clearReconnect();
    clearStaleTimer();

    const current = socket;
    socket = null;
    if (!current) return;

    current.onopen = null;
    current.onmessage = null;
    current.onerror = null;
    current.onclose = null;

    if (current.readyState === WebSocket.OPEN || current.readyState === WebSocket.CONNECTING) {
      current.close();
    }
  };

  activeAppSocketTeardown = teardown;

  return () => {
    teardown();
    if (activeAppSocketTeardown === teardown) {
      activeAppSocketTeardown = null;
    }
  };
}




























