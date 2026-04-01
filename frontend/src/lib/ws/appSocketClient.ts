"use client";

import {
  decodeAppWSInboundFrame,
  encodeAppWSRequestFrame
} from "@/lib/ws/protocol";
import { buildAppCommandWsUrl } from "@/lib/ws/base";

const APP_WS_CONNECT_TIMEOUT_MS = 6000;
const APP_WS_CONNECT_ATTEMPTS = 3;
const APP_WS_RETRY_BASE_MS = 250;
const APP_WS_RETRY_MAX_MS = 2000;
const APP_WS_RECONNECT_BASE_MS = 500;
const APP_WS_RECONNECT_MAX_MS = 5000;
const APP_WS_HEARTBEAT_INTERVAL_MS = 20000;
const APP_WS_HEARTBEAT_TIMEOUT_MS = 5000;
const APP_WS_INVALID_FRAME_LIMIT = 5;
const APP_WS_MAX_PENDING_REQUESTS = 250;
const APP_WS_IDLE_CLOSE_MS = 30000;

interface PendingRequest {
  resolve: (value: unknown) => void;
  reject: (reason?: unknown) => void;
  timeoutId: ReturnType<typeof setTimeout>;
}

type StreamHandler = (data: unknown) => void;

export interface AppWSStreamSubscriptionOptions {
  stream?: string;
  provider?: string;
  topic?: string;
  index?: string;
}

type NormalizedStreamOptions = {
  stream: string;
  provider?: string;
  topic?: string;
  index?: string;
};

type StreamGroup = {
  key: string;
  subscriptionId: string;
  options: NormalizedStreamOptions;
  listeners: Map<string, StreamHandler>;
  active: boolean;
};

function normalizeStreamOptions(options: AppWSStreamSubscriptionOptions): NormalizedStreamOptions {
  const stream = (options.stream ?? "ticks").trim().toLowerCase() || "ticks";
  const provider = options.provider?.trim().toLowerCase() || undefined;
  const topic = options.topic?.trim() || undefined;
  const index = options.index?.trim() || undefined;
  return { stream, provider, topic, index };
}

function streamGroupKey(options: NormalizedStreamOptions): string {
  return `${options.stream}|${options.provider ?? ""}|${options.topic ?? ""}|${options.index ?? ""}`;
}

class AppSocketClient {
  private socket: WebSocket | null = null;
  private connectPromise: Promise<WebSocket> | null = null;
  private pending = new Map<string, PendingRequest>();
  private requestSeq = 0;
  private subscriptionSeq = 0;
  private listenerSeq = 0;
  private connectingSocket: WebSocket | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatInFlight = false;
  private invalidFrameCount = 0;
  private keepAlive = false;
  private idleCloseTimer: ReturnType<typeof setTimeout> | null = null;
  private activeConnectUrl: string | null = null;
  private streamGroupsByKey = new Map<string, StreamGroup>();
  private streamGroupKeyBySubscriptionId = new Map<string, string>();

  private nextReqId(): string {
    this.requestSeq += 1;
    return `req_${Date.now()}_${this.requestSeq}`;
  }

  private nextSubscriptionId(): string {
    this.subscriptionSeq += 1;
    return `sub_${Date.now()}_${this.subscriptionSeq}`;
  }

  private nextListenerId(): string {
    this.listenerSeq += 1;
    return `lst_${Date.now()}_${this.listenerSeq}`;
  }

  private hasActiveStreams(): boolean {
    return this.streamGroupsByKey.size > 0;
  }

  private shouldStayConnected(): boolean {
    return this.keepAlive || this.hasActiveStreams();
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  private closeSocket(socket: WebSocket | null) {
    if (!socket) return;
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
    if (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING) {
      socket.close();
    }
  }

  private clearReconnectTimer() {
    if (!this.reconnectTimer) return;
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
  }

  private clearIdleCloseTimer() {
    if (!this.idleCloseTimer) return;
    clearTimeout(this.idleCloseTimer);
    this.idleCloseTimer = null;
  }

  private scheduleIdleCloseIfNeeded() {
    if (this.hasActiveStreams()) return;
    if (this.pending.size > 0) return;
    this.clearIdleCloseTimer();

    this.idleCloseTimer = setTimeout(() => {
      this.idleCloseTimer = null;
      if (this.hasActiveStreams()) return;
      if (this.pending.size > 0) return;
      this.keepAlive = false;
      this.resetConnection(false);
    }, APP_WS_IDLE_CLOSE_MS);
  }

  private stopHeartbeat() {
    if (!this.heartbeatTimer) return;
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.heartbeatInFlight = false;
  }

  private startHeartbeat() {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      void this.heartbeatTick();
    }, APP_WS_HEARTBEAT_INTERVAL_MS);
  }

  private async heartbeatTick() {
    if (this.heartbeatInFlight) return;
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) return;

    this.heartbeatInFlight = true;
    try {
      await this.requestInternal("ping", {}, APP_WS_HEARTBEAT_TIMEOUT_MS, false, true);
    } catch {
      this.resetConnection();
      this.scheduleReconnect();
    } finally {
      this.heartbeatInFlight = false;
    }
  }

  private resolveConnectUrl(): string {
    if (this.activeConnectUrl) return this.activeConnectUrl;
    this.activeConnectUrl = buildAppCommandWsUrl();
    return this.activeConnectUrl;
  }

  private resetConnection(keepUrl = true) {
    this.stopHeartbeat();
    this.clearReconnectTimer();
    this.clearIdleCloseTimer();
    this.closeSocket(this.socket);
    this.closeSocket(this.connectingSocket);
    this.socket = null;
    this.connectingSocket = null;
    this.connectPromise = null;
    if (!keepUrl) {
      this.activeConnectUrl = null;
    }
    for (const group of this.streamGroupsByKey.values()) {
      group.active = false;
    }
  }

  private scheduleReconnect() {
    if (!this.shouldStayConnected()) return;
    if (typeof window === "undefined") return;
    if (this.reconnectTimer) return;
    if (this.connectPromise) return;
    if (this.socket && this.socket.readyState === WebSocket.OPEN) return;

    this.reconnectAttempt += 1;
    const base = Math.min(
      APP_WS_RECONNECT_BASE_MS * 2 ** Math.max(this.reconnectAttempt - 1, 0),
      APP_WS_RECONNECT_MAX_MS
    );
    const jitter = Math.floor(Math.random() * 200);
    const waitMs = base + jitter;

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.ensureSocket().catch(() => {
        this.scheduleReconnect();
      });
    }, waitMs);
  }

  private clearPending(reqId: string): PendingRequest | undefined {
    const pending = this.pending.get(reqId);
    if (!pending) return undefined;
    clearTimeout(pending.timeoutId);
    this.pending.delete(reqId);
    this.scheduleIdleCloseIfNeeded();
    return pending;
  }

  private async connectOnce(): Promise<WebSocket> {
    return new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(this.resolveConnectUrl());
      this.connectingSocket = ws;

      let settled = false;
      const timeoutId = setTimeout(() => {
        if (settled) return;
        settled = true;
        this.connectingSocket = null;
        this.closeSocket(ws);
        reject(new Error("App websocket connect timeout"));
      }, APP_WS_CONNECT_TIMEOUT_MS);

      const finish = (fn: () => void) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutId);
        fn();
      };

      ws.onopen = () => {
        finish(() => {
          this.connectingSocket = null;
          this.socket = ws;
          this.reconnectAttempt = 0;
          this.invalidFrameCount = 0;
          this.startHeartbeat();
          void this.restoreMarketSubscriptions();

          ws.onmessage = (event) => {
            this.handleMessage(event.data);
          };
          ws.onerror = () => {
            if (this.socket === ws) {
              this.socket = null;
            }
          };
          ws.onclose = () => {
            if (this.socket === ws) {
              this.socket = null;
            }
            this.stopHeartbeat();
            this.rejectAllPending(new Error("App websocket disconnected"));
            this.scheduleReconnect();
          };
          resolve(ws);
        });
      };

      ws.onerror = () => {
        finish(() => {
          this.connectingSocket = null;
          this.closeSocket(ws);
          reject(new Error("App websocket connection failed"));
        });
      };

      ws.onclose = () => {
        finish(() => {
          this.connectingSocket = null;
          if (this.socket === ws) {
            this.socket = null;
          }
          this.stopHeartbeat();
          reject(new Error("App websocket closed before open"));
        });
      };
    });
  }

  private ensureSocket(): Promise<WebSocket> {
    if (typeof window === "undefined") {
      return Promise.reject(new Error("WebSocket client is browser-only"));
    }

    if (this.socket && this.socket.readyState === WebSocket.OPEN) {
      return Promise.resolve(this.socket);
    }

    if (this.connectPromise) {
      return this.connectPromise;
    }

    this.connectPromise = (async () => {
      let lastError: unknown = null;
      for (let attempt = 1; attempt <= APP_WS_CONNECT_ATTEMPTS; attempt += 1) {
        try {
          const ws = await this.connectOnce();
          return ws;
        } catch (error) {
          lastError = error;
          if (attempt >= APP_WS_CONNECT_ATTEMPTS) break;
          const backoff = Math.min(APP_WS_RETRY_BASE_MS * 2 ** (attempt - 1), APP_WS_RETRY_MAX_MS);
          await this.sleep(backoff);
        }
      }
      throw lastError ?? new Error("App websocket connection failed");
    })().finally(() => {
      this.connectPromise = null;
    });

    return this.connectPromise;
  }

  private rejectAllPending(error: Error) {
    for (const [reqId, pending] of this.pending) {
      clearTimeout(pending.timeoutId);
      pending.reject(error);
      this.pending.delete(reqId);
    }
    this.scheduleIdleCloseIfNeeded();
  }

  private handleMessage(raw: unknown) {
    const inbound = decodeAppWSInboundFrame(raw);
    if (inbound.kind === "invalid") {
      this.invalidFrameCount += 1;
      if (this.invalidFrameCount >= APP_WS_INVALID_FRAME_LIMIT) {
        this.resetConnection();
        this.scheduleReconnect();
      }
      return;
    }

    this.invalidFrameCount = 0;

    if (inbound.kind === "stream") {
      const key = this.streamGroupKeyBySubscriptionId.get(inbound.subscriptionId);
      if (!key) return;
      const group = this.streamGroupsByKey.get(key);
      if (!group) return;
      for (const handler of group.listeners.values()) {
        try {
          handler(inbound.data);
        } catch {
          // listener errors should not break websocket dispatch
        }
      }
      return;
    }

    const pending = this.pending.get(inbound.reqId);
    if (!pending) {
      return;
    }

    if (inbound.kind === "snapshot") {
      this.clearPending(inbound.reqId);
      pending.resolve(inbound.data);
      return;
    }

    if (inbound.kind === "error") {
      this.clearPending(inbound.reqId);
      pending.reject(new Error(`${inbound.error.code}: ${inbound.error.message}`));
      return;
    }
  }

  private async requestInternal<T>(
    command: string,
    payload: Record<string, unknown>,
    timeoutMs: number,
    allowRetry: boolean,
    internal: boolean
  ): Promise<T> {
    if (!internal) {
      this.keepAlive = true;
      this.clearIdleCloseTimer();
    }

    if (this.pending.size >= APP_WS_MAX_PENDING_REQUESTS) {
      throw new Error("Websocket client is busy, too many pending requests");
    }

    const reqId = this.nextReqId();
    const body = encodeAppWSRequestFrame(command, reqId, payload);

    const createResponsePromise = () =>
      new Promise<T>((resolve, reject) => {
        const timeoutId = setTimeout(() => {
          this.pending.delete(reqId);
          this.scheduleIdleCloseIfNeeded();
          reject(new Error(`Websocket timeout for ${command}`));
        }, timeoutMs);
        this.pending.set(reqId, { resolve: (value) => resolve(value as T), reject, timeoutId });
      });

    let responsePromise = createResponsePromise();
    try {
      const ws = await this.ensureSocket();
      ws.send(body);
      return responsePromise;
    } catch (firstError) {
      this.clearPending(reqId);
      if (!allowRetry) {
        throw firstError;
      }

      this.resetConnection();
      this.scheduleReconnect();

      responsePromise = createResponsePromise();
      try {
        const ws = await this.ensureSocket();
        ws.send(body);
        return responsePromise;
      } catch (retryError) {
        this.clearPending(reqId);
        throw retryError ?? firstError;
      }
    }
  }

  async request<T>(command: string, payload: Record<string, unknown>, timeoutMs = 8000): Promise<T> {
    return this.requestInternal<T>(command, payload, timeoutMs, true, false);
  }

  private async restoreMarketSubscriptions() {
    const groups = Array.from(this.streamGroupsByKey.values());
    for (const group of groups) {
      if (group.listeners.size === 0) continue;
      try {
        await this.requestInternal(
          "market_stream_subscribe",
          {
            subscription_id: group.subscriptionId,
            stream: group.options.stream,
            ...(group.options.provider ? { provider: group.options.provider } : {}),
            ...(group.options.topic ? { topic: group.options.topic } : {}),
            ...(group.options.index ? { index: group.options.index } : {})
          },
          8000,
          false,
          true
        );
        group.active = true;
      } catch {
        group.active = false;
      }
    }
  }

  async subscribeMarketStream(
    options: AppWSStreamSubscriptionOptions,
    onData: StreamHandler
  ): Promise<() => void> {
    const normalized = normalizeStreamOptions(options);
    const key = streamGroupKey(normalized);
    const listenerId = this.nextListenerId();

    this.keepAlive = true;
    this.clearIdleCloseTimer();

    let group = this.streamGroupsByKey.get(key);
    if (!group) {
      group = {
        key,
        subscriptionId: this.nextSubscriptionId(),
        options: normalized,
        listeners: new Map<string, StreamHandler>(),
        active: false
      };
      this.streamGroupsByKey.set(key, group);
      this.streamGroupKeyBySubscriptionId.set(group.subscriptionId, key);
    }

    group.listeners.set(listenerId, onData);

    if (!group.active) {
      try {
        await this.requestInternal(
          "market_stream_subscribe",
          {
            subscription_id: group.subscriptionId,
            stream: group.options.stream,
            ...(group.options.provider ? { provider: group.options.provider } : {}),
            ...(group.options.topic ? { topic: group.options.topic } : {}),
            ...(group.options.index ? { index: group.options.index } : {})
          },
          10000,
          true,
          false
        );
        group.active = true;
      } catch (error) {
        group.listeners.delete(listenerId);
        if (group.listeners.size === 0) {
          this.streamGroupsByKey.delete(key);
          this.streamGroupKeyBySubscriptionId.delete(group.subscriptionId);
        }
        this.scheduleIdleCloseIfNeeded();
        throw error;
      }
    }

    let closed = false;
    return () => {
      if (closed) return;
      closed = true;

      const current = this.streamGroupsByKey.get(key);
      if (!current) {
        this.scheduleIdleCloseIfNeeded();
        return;
      }

      current.listeners.delete(listenerId);
      if (current.listeners.size > 0) {
        return;
      }

      this.streamGroupsByKey.delete(key);
      this.streamGroupKeyBySubscriptionId.delete(current.subscriptionId);
      const wasActive = current.active;
      current.active = false;

      if (wasActive) {
        void this.requestInternal(
          "market_stream_unsubscribe",
          { subscription_id: current.subscriptionId },
          5000,
          false,
          true
        ).catch(() => {
          // best effort cleanup
        });
      }

      this.scheduleIdleCloseIfNeeded();
    };
  }
}

type AppWSGlobal = typeof globalThis & {
  __marketlensAppSocketClient__?: AppSocketClient;
};

const appWSGlobal = globalThis as AppWSGlobal;
const appSocketClient = appWSGlobal.__marketlensAppSocketClient__ ?? new AppSocketClient();
appWSGlobal.__marketlensAppSocketClient__ = appSocketClient;

export async function appSocketRequest<T>(
  command: string,
  payload: Record<string, unknown>,
  options?: { timeoutMs?: number }
): Promise<T> {
  const timeoutMs = options?.timeoutMs ?? 8000;
  return appSocketClient.request<T>(command, payload, timeoutMs);
}

export async function appSocketSubscribeMarketStream(
  options: AppWSStreamSubscriptionOptions,
  onData: (data: unknown) => void
): Promise<() => void> {
  return appSocketClient.subscribeMarketStream(options, onData);
}














