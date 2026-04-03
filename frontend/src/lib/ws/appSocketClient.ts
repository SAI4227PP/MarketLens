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
let activeAppSocketTeardown: (() => void) | null = null;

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

    if (typeof navigator !== "undefined" && !navigator.onLine) {
      waitingForOnline = true;
      return;
    }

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
      waitingForOnline = false;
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

  const onOnline = () => {
    if (disposed) return;
    waitingForOnline = false;
    clearReconnect();
    connect();
  };

  const onVisibilityChange = () => {
    if (disposed) return;
    if (typeof document === "undefined") return;
    if (document.visibilityState === "visible") {
      armStaleTimer();
      if (!socket || socket.readyState === WebSocket.CLOSED) {
        clearReconnect();
        connect();
      }
    }
  };

  if (typeof window !== "undefined") {
    window.addEventListener("online", onOnline);
  }
  if (typeof document !== "undefined") {
    document.addEventListener("visibilitychange", onVisibilityChange);
  }

  const teardown = () => {
    disposed = true;
    clearReconnect();
    clearStaleTimer();

    if (typeof window !== "undefined") {
      window.removeEventListener("online", onOnline);
    }
    if (typeof document !== "undefined") {
      document.removeEventListener("visibilitychange", onVisibilityChange);
    }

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




