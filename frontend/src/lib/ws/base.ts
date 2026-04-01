export function deriveWsBase(): string {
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
      // Fall through to safe hosted default.
    }
  }

  return "wss://backend.trackeatfit.me";
}

const WS_SESSION_COOKIE_NAME = "sessionid";
const WS_SESSION_COOKIE_MAX_AGE_SECONDS = 60 * 60 * 24 * 30; // 30 days

function getCookie(name: string): string | null {
  if (typeof document === "undefined") return null;
  const escapedName = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = document.cookie.match(new RegExp(`(?:^|; )${escapedName}=([^;]*)`));
  return match ? decodeURIComponent(match[1]) : null;
}

function generateSessionId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  const rand = Math.random().toString(36).slice(2);
  return `sid_${Date.now()}_${rand}`;
}

function ensureSessionIdCookie(): string {
  const existing = getCookie(WS_SESSION_COOKIE_NAME);
  if (existing && existing.trim()) {
    return existing.trim();
  }

  const sessionId = generateSessionId();
  if (typeof document !== "undefined") {
    const secure = typeof window !== "undefined" && window.location.protocol === "https:" ? "; Secure" : "";
    document.cookie =
      `${WS_SESSION_COOKIE_NAME}=${encodeURIComponent(sessionId)}; ` +
      `Max-Age=${WS_SESSION_COOKIE_MAX_AGE_SECONDS}; Path=/; SameSite=Lax${secure}`;
  }
  return sessionId;
}

function formatWsHandshakeDate(date: Date): string {
  const yyyy = date.getFullYear().toString().padStart(4, "0");
  const mm = (date.getMonth() + 1).toString().padStart(2, "0");
  const dd = date.getDate().toString().padStart(2, "0");
  const hh = date.getHours().toString().padStart(2, "0");
  const min = date.getMinutes().toString().padStart(2, "0");
  const ss = date.getSeconds().toString().padStart(2, "0");
  return `${yyyy}-${mm}-${dd}T${hh}:${min}:${ss}`;
}

function readStoredExchange(symbol: string): string | undefined {
  if (typeof window === "undefined") return undefined;
  try {
    const bySymbol = sessionStorage.getItem(`ml:exchange:${symbol}`)?.trim().toUpperCase();
    if (bySymbol) return bySymbol;
    const globalExchange = sessionStorage.getItem("ml:lastExchange")?.trim().toUpperCase();
    if (globalExchange) return globalExchange;
  } catch {
    // ignore storage access failures
  }
  return undefined;
}

function sanitizeExchange(value?: string): string {
  const normalized = (value ?? "").trim().toUpperCase();
  if (!normalized) return "NSE";
  return normalized.replace(/[^A-Z0-9_-]/g, "");
}

function deriveHandshakeFromPath(pathname: string): string {
  const cleaned = pathname.replace(/^\/+/, "").replace(/\/+$/, "");
  if (!cleaned) return "app/";

  const parts = cleaned.split("/").filter(Boolean);
  if (parts[0] === "stocks" && parts[1]) {
    const symbol = parts[1].trim().toUpperCase();
    if (symbol) {
      const exchange = sanitizeExchange(readStoredExchange(symbol));
      return `symbols/${exchange}-${symbol}/`;
    }
  }

  if (parts[0] === "market") {
    const section = parts[1]?.trim().toLowerCase() || "desk";
    return `markets/${section}/`;
  }
  if (parts[0] === "overview") return "markets/overview/";
  if (parts[0] === "research") return "research/";

  return `${cleaned}/`;
}

export function buildAppCommandWsUrl(): string {
  const base = deriveWsBase();
  const url = new URL(`${base}/socket.io/websocket`);
  const pathname = typeof window !== "undefined" ? window.location.pathname : "/";
  const sessionId = ensureSessionIdCookie();

  url.searchParams.set("from", deriveHandshakeFromPath(pathname));
  url.searchParams.set("date", formatWsHandshakeDate(new Date()));
  url.searchParams.set("auth", sessionId);

  return url.toString();
}

export function buildMarketStreamWsUrl(provider: string, stream: string): string {
  const safeProvider = encodeURIComponent(provider.trim().toLowerCase());
  const safeStream = encodeURIComponent(stream.trim().toLowerCase());
  return `${deriveWsBase()}/v1/ws/market/stream?provider=${safeProvider}&stream=${safeStream}`;
}
