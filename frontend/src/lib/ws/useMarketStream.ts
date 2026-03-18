"use client";

import { useEffect, useState } from "react";
import type { StreamTick } from "@/lib/types/api";

const WS_BASE = process.env.NEXT_PUBLIC_WS_BASE_URL ?? "ws://localhost:8080";

export function useMarketStream(path = "/v1/ws/market/stream") {
  const [latest, setLatest] = useState<StreamTick | null>(null);
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    const ws = new WebSocket(`${WS_BASE}${path}`);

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
