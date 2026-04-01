"use client";

import { useEffect, useState } from "react";
import type { StreamTick } from "@/lib/types/api";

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
      // Fall through to safe hosted default.
    }
  }

  return "wss://backend.trackeatfit.me";
}

const WS_BASE = deriveWsBase();

export function useMarketStream(path = "/v1/ws/market/stream") {
  const [latest, setLatest] = useState<StreamTick | null>(null);
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    const ws = new WebSocket(`${WS_BASE}${normalizedPath}`);

    ws.onopen = () => setConnected(true);
    ws.onclose = () => setConnected(false);
    ws.onerror = () => setConnected(false);
    ws.onmessage = (event) => {
      try {
        const payload = JSON.parse(event.data) as StreamTick;
        setLatest(payload);
      } catch {
        setLatest({ raw: event.data });
      }
    };

    return () => ws.close();
  }, [path]);

  return { latest, connected };
}
