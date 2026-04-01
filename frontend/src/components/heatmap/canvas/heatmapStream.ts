"use client";

import { useEffect, useMemo, useRef, useState } from "react";

const NSE_HEATMAP_WS =
  "wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=heatmap";

export type ColorBucket =
  | "deep_green"
  | "green"
  | "light_green"
  | "light_red"
  | "red"
  | string;

export type ConnectionState = "connecting" | "live" | "disconnected";

export interface IndianStockHeatmapPoint {
  symbol: string;
  instrumentId?: string;
  name: string;
  sector: string;
  industry?: string;
  marketCap?: number;
  sizeWeight?: number;
  last: number;
  changePct: number;
  colorBucket?: ColorBucket;
  updatedAt?: number;
  sectorWeight?: number;
  sectorOrder?: number;
  sectorAdvances?: number;
  sectorDeclines?: number;
  sectorAvgChange?: number;
}

type WsTile = {
  symbol?: string;
  instrument_id?: string;
  instrumentId?: string;
  industry?: string;
  last_price?: number;
  p_change?: number;
  market_cap?: number;
  size_weight?: number;
  color_bucket?: ColorBucket;
  updated_at?: number;
};

type WsSector = {
  sector?: string;
  tiles?: WsTile[];
  weight?: number;
  advances?: number;
  declines?: number;
  avg_change?: number;
};

type WsDeltaTile = {
  symbol?: string;
  instrument_id?: string;
  instrumentId?: string;
  last_price?: number;
  p_change?: number;
  color_bucket?: ColorBucket;
  updated_at?: number;
  deleted?: boolean;
};

type WsDeltaBatch = {
  data?: WsDeltaTile[];
  updated_at?: number;
  timestamp?: number;
  seq?: number;
  scope?: string;
  changed_index?: string;
  index_key?: string;
  index?: string;
  index_name?: string;
};

type WsEnvelope = {
  type?: string;
  stream?: string;
  provider?: string;
  updated_at?: number;
  timestamp?: number;
  sectors?: WsSector[];
  payload?: {
    sectors?: WsSector[];
    sector_names?: string[];
  };
  data?:
    | {
        sectors?: WsSector[];
        payload?: {
          sectors?: WsSector[];
          sector_names?: string[];
        };
        data?: WsDeltaTile[];
        updated_at?: number;
        timestamp?: number;
        seq?: number;
        scope?: string;
        changed_index?: string;
        index_key?: string;
        index?: string;
        index_name?: string;
        sector_names?: string[];
      }
    | Array<{
        type?: string;
        stream?: string;
        provider?: string;
        data?: WsDeltaBatch;
      }>;
};

type WsDeltaChunk = {
  rows: WsDeltaTile[];
  updatedAt: number;
  seq?: number;
  scopeKey: string;
};

const TILE_COLOR_BY_BUCKET: Record<string, string> = {
  deep_green: "#22ab94",
  green: "#1f9d85",
  light_green: "#146c5c",
  light_red: "#8c2f39",
  red: "#d64b5a"
};

function clamp(value: number, min: number, max: number): number {
  return Math.min(Math.max(value, min), max);
}

function hexToRgb(hex: string): [number, number, number] {
  const normalized = hex.replace("#", "").trim();
  if (normalized.length !== 6) return [0, 0, 0];

  const r = Number.parseInt(normalized.slice(0, 2), 16);
  const g = Number.parseInt(normalized.slice(2, 4), 16);
  const b = Number.parseInt(normalized.slice(4, 6), 16);
  return [r, g, b];
}

function rgbToHex(r: number, g: number, b: number): string {
  const toHex = (channel: number) => clamp(Math.round(channel), 0, 255).toString(16).padStart(2, "0");
  return `#${toHex(r)}${toHex(g)}${toHex(b)}`;
}

function mixHex(a: string, b: string, t: number): string {
  const [ar, ag, ab] = hexToRgb(a);
  const [br, bg, bb] = hexToRgb(b);
  const ratio = clamp(t, 0, 1);
  return rgbToHex(
    ar + (br - ar) * ratio,
    ag + (bg - ag) * ratio,
    ab + (bb - ab) * ratio
  );
}

export function resolveSizeWeight(point: IndianStockHeatmapPoint): number {
  const explicitWeight = Number(point.sizeWeight);
  if (Number.isFinite(explicitWeight) && explicitWeight > 0) return explicitWeight;
  return 0;
}

export function getTileFill(
  changePct: number,
  bucket?: ColorBucket,
  neutral = "#2a2e39",
  minScale?: number,
  maxScale?: number
): string {
  const value = Number(changePct);
  if (!Number.isFinite(value)) {
    if (bucket && TILE_COLOR_BY_BUCKET[bucket]) return TILE_COLOR_BY_BUCKET[bucket];
    return neutral;
  }

  if (value === 0) {
    return neutral;
  }

  // Use symmetric discrete bins when scale is provided (legend/tile parity mode).
  if (Number.isFinite(minScale) && Number.isFinite(maxScale)) {
    const bins = 7;
    const minValue = Number(minScale);
    const maxValue = Number(maxScale);
    const absMax = Math.max(Math.abs(minValue), Math.abs(maxValue));
    const safeAbsMax = Number.isFinite(absMax) && absMax > 0 ? absMax : 1;
    const step = (safeAbsMax * 2) / (bins - 1);

    const values = Array.from({ length: bins }, (_, i) => -safeAbsMax + i * step);
    const palette = [
      "#f23645",
      "#d64b5a",
      "#8c2f39",
      neutral,
      "#146c5c",
      "#1f9d85",
      "#22ab94"
    ];

    let closestIndex = 0;
    for (let i = 1; i < values.length; i += 1) {
      if (Math.abs(value - values[i]) < Math.abs(value - values[closestIndex])) {
        closestIndex = i;
      }
    }

    // Keep neutral color only for exact zero.
    if (value > 0 && closestIndex <= 3) {
      closestIndex = 4;
    } else if (value < 0 && closestIndex >= 3) {
      closestIndex = 2;
    }

    return palette[closestIndex];
  }

  const NEG_EXTREME = "#f23645";
  const POS_EXTREME = "#22ab94";
  const GRADIENT_LIMIT = 6;

  const normalized = clamp(value / GRADIENT_LIMIT, -1, 1);
  if (normalized >= 0) {
    return mixHex(neutral, POS_EXTREME, normalized);
  }
  return mixHex(neutral, NEG_EXTREME, Math.abs(normalized));
}

function normalizeSectorName(raw?: string): string {
  const cleaned = (raw ?? "").replace(/\s+/g, " ").trim();
  return cleaned.length > 0 ? cleaned : "Others";
}

function extractWsSectors(payload: WsEnvelope): WsSector[] {
  const directData =
    payload.data && !Array.isArray(payload.data)
      ? payload.data
      : undefined;

  const candidates: unknown[] = [
    directData?.sectors,
    payload.payload?.sectors,
    directData?.payload?.sectors,
    payload.sectors
  ];

  for (const candidate of candidates) {
    if (Array.isArray(candidate)) return candidate as WsSector[];
  }

  return [];
}

function extractSectorNames(payload: WsEnvelope): string[] {
  const directData = payload.data && !Array.isArray(payload.data) ? payload.data : undefined;
  const candidates: unknown[] = [
    directData?.sector_names,
    payload.payload?.sector_names,
    directData?.payload?.sector_names
  ];

  for (const candidate of candidates) {
    if (Array.isArray(candidate)) {
      return candidate
        .map((entry) => normalizeSectorName(String(entry ?? "")))
        .filter((entry) => entry.length > 0);
    }
  }

  return [];
}

function resolveDeltaScopeKey(batch: WsDeltaBatch | undefined): string {
  const scope = String(batch?.scope ?? "global").trim().toLowerCase() || "global";
  const changedIndex = String(batch?.changed_index ?? "")
    .trim()
    .toUpperCase();
  const indexKey = String(batch?.index_key ?? batch?.index ?? batch?.index_name ?? "")
    .trim()
    .toUpperCase();

  // Some delta batches publish index_key=GLOBAL while changed_index carries the actual index scope.
  const key =
    (changedIndex && (!indexKey || indexKey === "GLOBAL") ? changedIndex : indexKey) ||
    changedIndex ||
    "GLOBAL";
  return `${scope}:${key}`;
}

function extractWsDeltaChunks(payload: WsEnvelope): WsDeltaChunk[] {
  const chunks: WsDeltaChunk[] = [];

  if (payload.data && !Array.isArray(payload.data) && Array.isArray(payload.data.data)) {
    const batch = payload.data as WsDeltaBatch;
    const rows = Array.isArray(batch.data) ? batch.data : [];
    const seq = Number(batch.seq);
    chunks.push({
      rows,
      updatedAt: resolveEnvelopeUpdatedAt(payload),
      seq: Number.isFinite(seq) ? seq : undefined,
      scopeKey: resolveDeltaScopeKey(batch)
    });
  }

  if (Array.isArray(payload.data)) {
    for (const item of payload.data) {
      const batch = item?.data;
      if (!Array.isArray(batch?.data)) continue;
      const seq = Number(batch.seq);
      chunks.push({
        rows: batch.data,
        updatedAt: resolveEnvelopeUpdatedAt({ data: batch }),
        seq: Number.isFinite(seq) ? seq : undefined,
        scopeKey: resolveDeltaScopeKey(batch)
      });
    }
  }

  return chunks;
}

function resolveEnvelopeUpdatedAt(payload: WsEnvelope): number {
  const directData =
    payload.data && !Array.isArray(payload.data)
      ? payload.data
      : undefined;

  const value =
    directData?.updated_at ??
    directData?.timestamp ??
    payload.updated_at ??
    payload.timestamp ??
    Date.now();

  return Number.isFinite(Number(value)) ? Number(value) : Date.now();
}

function toPointsFromWs(payload: WsEnvelope): IndianStockHeatmapPoint[] {
  const sectors = extractWsSectors(payload);
  if (sectors.length === 0) return [];

  const sectorNames = extractSectorNames(payload);
  const sectorOrder = new Map(sectorNames.map((name, index) => [name, index] as const));

  const points: IndianStockHeatmapPoint[] = [];

  for (let sectorIndex = 0; sectorIndex < sectors.length; sectorIndex += 1) {
    const sectorRow = sectors[sectorIndex];
    const sectorName = normalizeSectorName(sectorRow.sector ?? "Others");
    if (!Array.isArray(sectorRow.tiles)) continue;

    const resolvedSectorOrder = sectorOrder.get(sectorName) ?? sectorIndex;
    const sectorWeight = Number.isFinite(Number(sectorRow.weight)) ? Number(sectorRow.weight) : undefined;
    const sectorAdvances = Number.isFinite(Number(sectorRow.advances)) ? Number(sectorRow.advances) : undefined;
    const sectorDeclines = Number.isFinite(Number(sectorRow.declines)) ? Number(sectorRow.declines) : undefined;
    const sectorAvgChange = Number.isFinite(Number(sectorRow.avg_change)) ? Number(sectorRow.avg_change) : undefined;

    for (const tile of sectorRow.tiles) {
      points.push({
        symbol: tile.symbol ?? "UNKNOWN",
        instrumentId: tile.instrument_id ?? tile.instrumentId,
        name: tile.symbol ?? "UNKNOWN",
        sector: sectorName,
        industry: tile.industry,
        marketCap: Number.isFinite(Number(tile.market_cap)) ? Number(tile.market_cap) : undefined,
        sizeWeight: Number.isFinite(Number(tile.size_weight)) ? Number(tile.size_weight) : undefined,
        last: Number(tile.last_price ?? 0),
        changePct: Number(tile.p_change ?? 0),
        colorBucket: tile.color_bucket,
        updatedAt: tile.updated_at,
        sectorWeight,
        sectorOrder: resolvedSectorOrder,
        sectorAdvances,
        sectorDeclines,
        sectorAvgChange
      });
    }
  }

  return points;
}

function mergeDeltaIntoPoints(
  current: IndianStockHeatmapPoint[],
  deltas: WsDeltaTile[],
  fallbackUpdatedAt: number
): IndianStockHeatmapPoint[] {
  if (current.length === 0 || deltas.length === 0) return current;

  const bySymbol = new Map(current.map((p) => [p.symbol, p] as const));
  let changed = false;

  for (const delta of deltas) {
    const symbol = delta.symbol;
    if (!symbol) continue;

    if (delta.deleted) {
      if (bySymbol.delete(symbol)) {
        changed = true;
      }
      continue;
    }

    const prev = bySymbol.get(symbol);
    if (!prev) continue;

    const next: IndianStockHeatmapPoint = { ...prev };
    let localChanged = false;

    const deltaInstrumentId = delta.instrument_id ?? delta.instrumentId;
    if (typeof deltaInstrumentId === "string" && deltaInstrumentId.length > 0 && next.instrumentId !== deltaInstrumentId) {
      next.instrumentId = deltaInstrumentId;
      localChanged = true;
    }

    if (Number.isFinite(Number(delta.last_price))) {
      const last = Number(delta.last_price);
      if (next.last !== last) {
        next.last = last;
        localChanged = true;
      }
    }

    if (Number.isFinite(Number(delta.p_change))) {
      const changePct = Number(delta.p_change);
      if (next.changePct !== changePct) {
        next.changePct = changePct;
        localChanged = true;
      }
    }

    if (typeof delta.color_bucket === "string" && next.colorBucket !== delta.color_bucket) {
      next.colorBucket = delta.color_bucket;
      localChanged = true;
    }

    const updatedAt = Number(delta.updated_at ?? fallbackUpdatedAt);
    if (Number.isFinite(updatedAt) && next.updatedAt !== updatedAt) {
      next.updatedAt = updatedAt;
      localChanged = true;
    }

    if (localChanged) {
      bySymbol.set(symbol, next);
      changed = true;
    }
  }

  if (!changed) return current;
  return current
    .filter((row) => bySymbol.has(row.symbol))
    .map((row) => bySymbol.get(row.symbol) ?? row);
}

type SharedHeatmapState = "connecting" | "open" | "error" | "closed";

type HeatmapSubscriber = {
  onState: (state: SharedHeatmapState) => void;
  onMessage: (raw: string) => void;
};

const heatmapSubscribers = new Set<HeatmapSubscriber>();
let sharedHeatmapSocket: WebSocket | null = null;
let sharedHeatmapReconnectTimer: ReturnType<typeof setTimeout> | null = null;

function emitHeatmapState(state: SharedHeatmapState): void {
  heatmapSubscribers.forEach((subscriber) => subscriber.onState(state));
}

function emitHeatmapMessage(raw: string): void {
  heatmapSubscribers.forEach((subscriber) => subscriber.onMessage(raw));
}

function clearHeatmapReconnectTimer(): void {
  if (sharedHeatmapReconnectTimer) {
    clearTimeout(sharedHeatmapReconnectTimer);
    sharedHeatmapReconnectTimer = null;
  }
}

function closeSharedHeatmapSocket(): void {
  const socket = sharedHeatmapSocket;
  sharedHeatmapSocket = null;
  clearHeatmapReconnectTimer();
  if (!socket) return;

  socket.onopen = null;
  socket.onmessage = null;
  socket.onerror = null;
  socket.onclose = null;

  if (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING) {
    socket.close();
  }
}

function scheduleSharedHeatmapReconnect(): void {
  if (heatmapSubscribers.size === 0 || sharedHeatmapReconnectTimer) return;

  sharedHeatmapReconnectTimer = setTimeout(() => {
    sharedHeatmapReconnectTimer = null;
    connectSharedHeatmapSocket();
  }, 3000);
}

function connectSharedHeatmapSocket(): void {
  if (heatmapSubscribers.size === 0) return;

  if (
    sharedHeatmapSocket &&
    (sharedHeatmapSocket.readyState === WebSocket.OPEN ||
      sharedHeatmapSocket.readyState === WebSocket.CONNECTING)
  ) {
    return;
  }

  clearHeatmapReconnectTimer();
  emitHeatmapState("connecting");

  let socket: WebSocket;
  try {
    socket = new WebSocket(NSE_HEATMAP_WS);
  } catch {
    emitHeatmapState("error");
    scheduleSharedHeatmapReconnect();
    return;
  }

  sharedHeatmapSocket = socket;

  socket.onopen = () => {
    if (sharedHeatmapSocket !== socket) return;
    emitHeatmapState("open");
  };

  socket.onmessage = (event) => {
    if (sharedHeatmapSocket !== socket) return;
    emitHeatmapMessage(String(event.data));
  };

  socket.onerror = () => {
    if (sharedHeatmapSocket !== socket) return;
    emitHeatmapState("error");
  };

  socket.onclose = () => {
    if (sharedHeatmapSocket === socket) {
      sharedHeatmapSocket = null;
    }
    emitHeatmapState("closed");
    scheduleSharedHeatmapReconnect();
  };
}

function subscribeSharedHeatmap(subscriber: HeatmapSubscriber): () => void {
  heatmapSubscribers.add(subscriber);
  connectSharedHeatmapSocket();

  return () => {
    heatmapSubscribers.delete(subscriber);
    if (heatmapSubscribers.size === 0) {
      closeSharedHeatmapSocket();
    }
  };
}

export function useNseHeatmapStream(enabled: boolean): {
  livePoints: IndianStockHeatmapPoint[];
  connState: ConnectionState;
} {
  const [livePoints, setLivePoints] = useState<IndianStockHeatmapPoint[]>([]);
  const [connState, setConnState] = useState<ConnectionState>("connecting");

  const hasLiveDataRef = useRef(false);
  const bufferRef = useRef<IndianStockHeatmapPoint[]>([]);
  const lastSeqByScopeRef = useRef<Map<string, number>>(new Map());
  const rafRef = useRef<number | null>(null);

  useEffect(() => {
    if (!enabled) {
      setConnState("disconnected");
      setLivePoints([]);
      bufferRef.current = [];
      hasLiveDataRef.current = false;
      lastSeqByScopeRef.current.clear();
      return;
    }

    setConnState("connecting");

    const flushBuffered = () => {
      if (rafRef.current !== null) return;
      rafRef.current = requestAnimationFrame(() => {
        rafRef.current = null;
        setLivePoints(bufferRef.current);
      });
    };

    const unsubscribe = subscribeSharedHeatmap({
      onState: (state) => {
        if (state === "connecting") {
          setConnState("connecting");
          return;
        }

        if (state === "open") {
          setConnState(hasLiveDataRef.current ? "live" : "connecting");
          return;
        }

        setConnState((prev) => (prev === "live" ? prev : "disconnected"));
      },
      onMessage: (raw) => {
        try {
          const payload = JSON.parse(raw) as WsEnvelope;

          const snapshotRows = toPointsFromWs(payload);
          if (snapshotRows.length > 0) {
            bufferRef.current = snapshotRows;
            lastSeqByScopeRef.current.clear();
            flushBuffered();
            hasLiveDataRef.current = true;
            setConnState("live");
            return;
          }

          const chunks = extractWsDeltaChunks(payload);
          if (chunks.length > 0 && bufferRef.current.length > 0) {
            let nextPoints = bufferRef.current;
            let appliedAny = false;

            for (const chunk of chunks) {
              const { rows, updatedAt, seq, scopeKey } = chunk;
              if (rows.length === 0) continue;

              const parsedSeq = typeof seq === "number" && Number.isFinite(seq) ? seq : null;
              if (parsedSeq !== null) {
                const previousSeq = lastSeqByScopeRef.current.get(scopeKey) ?? -1;
                if (parsedSeq <= previousSeq) continue;
                lastSeqByScopeRef.current.set(scopeKey, parsedSeq);
              }

              const merged = mergeDeltaIntoPoints(nextPoints, rows, updatedAt);
              if (merged !== nextPoints) {
                nextPoints = merged;
                appliedAny = true;
              }
            }

            if (appliedAny) {
              bufferRef.current = nextPoints;
              flushBuffered();
            }
            hasLiveDataRef.current = true;
            setConnState("live");
          }
        } catch {
          setConnState((prev) => (prev === "live" ? prev : "disconnected"));
        }
      }
    });

    return () => {
      unsubscribe();
      if (rafRef.current !== null) {
        cancelAnimationFrame(rafRef.current);
        rafRef.current = null;
      }
    };
  }, [enabled]);

  const stablePoints = useMemo(() => livePoints, [livePoints]);
  return { livePoints: stablePoints, connState };
}

