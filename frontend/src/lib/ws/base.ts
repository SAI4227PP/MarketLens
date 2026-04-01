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

export function buildMarketStreamWsUrl(provider: string, stream: string): string {
  const safeProvider = encodeURIComponent(provider.trim().toLowerCase());
  const safeStream = encodeURIComponent(stream.trim().toLowerCase());
  return `${deriveWsBase()}/v1/ws/market/stream?provider=${safeProvider}&stream=${safeStream}`;
}
