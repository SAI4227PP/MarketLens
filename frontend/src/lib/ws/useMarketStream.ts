"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import type { StreamTick } from "@/lib/types/api";
import { appSocketSubscribeMarketStream } from "@/lib/ws/appSocketClient";

function parseStreamOptions(path: string): { stream: string; provider?: string } {
  const normalized = path.startsWith("/") ? path : `/${path}`;
  const queryStart = normalized.indexOf("?");
  if (queryStart < 0) {
    return { stream: "ticks" };
  }

  const query = normalized.slice(queryStart + 1);
  const params = new URLSearchParams(query);
  const stream = (params.get("stream") ?? "ticks").trim().toLowerCase() || "ticks";
  const providerRaw = params.get("provider");
  const provider = providerRaw ? providerRaw.trim().toLowerCase() : undefined;

  return { stream, provider };
}

function normalizeTickPayload(data: unknown): StreamTick {
  if (!data || typeof data !== "object" || Array.isArray(data)) {
    return { raw: data } as StreamTick;
  }

  const envelope = data as Record<string, unknown>;
  const nested = envelope.data;
  if (nested && typeof nested === "object" && !Array.isArray(nested)) {
    return nested as StreamTick;
  }
  return envelope as StreamTick;
}

export function useMarketStream(path = "/v1/ws/market/stream") {
  const [latest, setLatest] = useState<StreamTick | null>(null);
  const [connected, setConnected] = useState(false);
  const [isVisible, setIsVisible] = useState(
    typeof document === "undefined" ? true : document.visibilityState === "visible"
  );
  const unsubscribeRef = useRef<(() => void) | null>(null);
  const options = useMemo(() => parseStreamOptions(path), [path]);

  useEffect(() => {
    if (typeof document === "undefined") return;
    const onVisibility = () => {
      setIsVisible(document.visibilityState === "visible");
    };
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, []);

  useEffect(() => {
    let closed = false;

    if (!isVisible) {
      setConnected(false);
      if (unsubscribeRef.current) {
        unsubscribeRef.current();
        unsubscribeRef.current = null;
      }
      return;
    }

    setConnected(false);

    const run = async () => {
      try {
        const unsubscribe = await appSocketSubscribeMarketStream(options, (data) => {
          if (closed) return;
          setLatest(normalizeTickPayload(data));
        });

        if (closed) {
          unsubscribe();
          return;
        }

        unsubscribeRef.current = unsubscribe;
        setConnected(true);
      } catch {
        if (closed) return;
        setConnected(false);
      }
    };

    void run();

    return () => {
      closed = true;
      setConnected(false);
      if (unsubscribeRef.current) {
        unsubscribeRef.current();
        unsubscribeRef.current = null;
      }
    };
  }, [options, isVisible]);

  return { latest, connected };
}
