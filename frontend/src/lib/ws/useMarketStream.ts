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

type SharedState = "connecting" | "open" | "error" | "closed";

type StreamSubscriber = {
  onState: (state: SharedState) => void;
  onMessage: (raw: string) => void;
};

type SharedStreamEntry = {
  path: string;
  socket: WebSocket | null;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  subscribers: Set<StreamSubscriber>;
};

const sharedStreams = new Map<string, SharedStreamEntry>();

function getOrCreateEntry(path: string): SharedStreamEntry {
  const existing = sharedStreams.get(path);
  if (existing) return existing;

  const created: SharedStreamEntry = {
    path,
    socket: null,
    reconnectTimer: null,
    subscribers: new Set()
  };
  sharedStreams.set(path, created);
  return created;
}

function clearReconnect(entry: SharedStreamEntry): void {
  if (entry.reconnectTimer) {
    clearTimeout(entry.reconnectTimer);
    entry.reconnectTimer = null;
  }
}

function emitState(entry: SharedStreamEntry, state: SharedState): void {
  entry.subscribers.forEach((subscriber) => subscriber.onState(state));
}

function emitMessage(entry: SharedStreamEntry, raw: string): void {
  entry.subscribers.forEach((subscriber) => subscriber.onMessage(raw));
}

function closeEntrySocket(entry: SharedStreamEntry): void {
  const socket = entry.socket;
  entry.socket = null;
  clearReconnect(entry);
  if (!socket) return;

  socket.onopen = null;
  socket.onmessage = null;
  socket.onerror = null;
  socket.onclose = null;

  if (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING) {
    socket.close();
  }
}

function connectEntry(entry: SharedStreamEntry): void {
  if (entry.subscribers.size === 0) return;

  if (
    entry.socket &&
    (entry.socket.readyState === WebSocket.OPEN || entry.socket.readyState === WebSocket.CONNECTING)
  ) {
    return;
  }

  clearReconnect(entry);
  emitState(entry, "connecting");

  let socket: WebSocket;
  try {
    socket = new WebSocket(`${WS_BASE}${entry.path}`);
  } catch {
    emitState(entry, "error");
    scheduleReconnect(entry);
    return;
  }

  entry.socket = socket;

  socket.onopen = () => {
    if (entry.socket !== socket) return;
    emitState(entry, "open");
  };

  socket.onmessage = (event) => {
    if (entry.socket !== socket) return;
    emitMessage(entry, String(event.data));
  };

  socket.onerror = () => {
    if (entry.socket !== socket) return;
    emitState(entry, "error");
  };

  socket.onclose = () => {
    if (entry.socket === socket) {
      entry.socket = null;
    }
    emitState(entry, "closed");
    scheduleReconnect(entry);
  };
}

function scheduleReconnect(entry: SharedStreamEntry): void {
  if (entry.subscribers.size === 0 || entry.reconnectTimer) return;

  entry.reconnectTimer = setTimeout(() => {
    entry.reconnectTimer = null;
    connectEntry(entry);
  }, 3000);
}

function subscribeToPath(path: string, subscriber: StreamSubscriber): () => void {
  const entry = getOrCreateEntry(path);
  entry.subscribers.add(subscriber);
  connectEntry(entry);

  return () => {
    entry.subscribers.delete(subscriber);
    if (entry.subscribers.size === 0) {
      closeEntrySocket(entry);
      sharedStreams.delete(path);
    }
  };
}

export function useMarketStream(path = "/v1/ws/market/stream") {
  const [latest, setLatest] = useState<StreamTick | null>(null);
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;

    const unsubscribe = subscribeToPath(normalizedPath, {
      onState: (state) => {
        setConnected(state === "open");
      },
      onMessage: (raw) => {
        try {
          const payload = JSON.parse(raw) as StreamTick;
          setLatest(payload);
        } catch {
          setLatest({ raw });
        }
      }
    });

    return () => {
      unsubscribe();
    };
  }, [path]);

  return { latest, connected };
}
