"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import * as echarts from "echarts";
import type { EChartsOption } from "echarts";
import { ArrowLeft } from "lucide-react";
import { useTheme } from "@/components/theme/ThemeProvider";

const NSE_HEATMAP_WS =
  "wss://backend.trackeatfit.me/v1/ws/market/stream?provider=nse&stream=heatmap";

type ColorBucket =
  | "deep_green"
  | "green"
  | "light_green"
  | "light_red"
  | "red"
  | string;

type ConnectionState = "connecting" | "live" | "disconnected";

export interface IndianStockHeatmapPoint {
  symbol: string;
  name: string;
  sector: string;
  industry?: string;
  marketCap?: number;
  sizeWeight?: number;
  last: number;
  changePct: number;
  colorBucket?: ColorBucket;
  updatedAt?: number;
}

interface IndianHeatmapProps {
  height?: number;
  data?: IndianStockHeatmapPoint[];
}

type WsTile = {
  symbol?: string;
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
};

type WsDeltaTile = {
  symbol?: string;
  last_price?: number;
  p_change?: number;
  color_bucket?: ColorBucket;
  updated_at?: number;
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
  };
  data?:
    | {
        sectors?: WsSector[];
        payload?: {
          sectors?: WsSector[];
        };
        data?: WsDeltaTile[];
        updated_at?: number;
        timestamp?: number;
      }
    | Array<{
        type?: string;
        stream?: string;
        provider?: string;
        data?: {
          data?: WsDeltaTile[];
          updated_at?: number;
          timestamp?: number;
        };
      }>;
};

type HeatmapLeafNode = {
  name: string;
  value: number;
  symbol: string;
  sector: string;
  industry?: string;
  last: number;
  changePct: number;
  colorBucket?: ColorBucket;
  updatedAt?: number;
  label?: any;
  itemStyle: {
    color: string;
    borderColor: string;
    borderWidth: number;
    gapWidth: number;
    borderRadius: number;
  };
};
type HeatmapSectorNode = {
  name: string;
  value: number;
  children: HeatmapLeafNode[];
  itemStyle: {
    color?: string;
    borderColor: string;
    borderWidth: number;
    gapWidth: number;
    borderRadius: number;
  };
};

const TILE_COLOR_BY_BUCKET: Record<string, string> = {
  deep_green: "#22ab94",
  green: "#1f9d85",
  light_green: "#146c5c",
  light_red: "#8c2f39",
  red: "#d64b5a"
};

type HeatmapTheme = "light" | "dark";

const getLogoUrl = (symbol: string, theme: HeatmapTheme = "light") => {
  return `https://trackeatfit.me/logos/${encodeURIComponent(symbol)}-${theme}.png`;
};
type HeatmapThemeTokens = {
  chartBackground: string;
  containerBackground: string;
  containerBorder: string;
  emptyText: string;
  legendBorder: string;
  legendText: string;
  neutralTileColor: string;
  leafBorderDefault: string;
  leafBorderSameSector: string;
  leafBorderActive: string;
  sectorBorderDefault: string;
  sectorBorderActive: string;
  upperLabelColor: string;
  leafLabelColor: string;
  leafPctColor: string;
  tooltipBackground: string;
  tooltipBorder: string;
  tooltipText: string;
  tooltipMuted: string;
  tooltipAvatarBackground: string;
  footerBorder: string;
  footerBackground: string;
  linkColor: string;
  linkHoverColor: string;
};

const HEATMAP_THEME: Record<HeatmapTheme, HeatmapThemeTokens> = {
  dark: {
    chartBackground: "#131722",
    containerBackground: "#131722",
    containerBorder: "#2A2E39",
    emptyText: "#9AA4B2",
    legendBorder: "#2A2E39",
    legendText: "#B2B5BE",
    neutralTileColor: "#2A2E39",
    leafBorderDefault: "#131722",
    leafBorderSameSector: "#60a5fa",
    leafBorderActive: "#d1d4dc",
    sectorBorderDefault: "#000000",
    sectorBorderActive: "#60a5fa",
    upperLabelColor: "#B2B5BE",
    leafLabelColor: "#ffffff",
    leafPctColor: "#b7ebc6",
    tooltipBackground: "#1e222d",
    tooltipBorder: "#2A2E39",
    tooltipText: "#d1d4dc",
    tooltipMuted: "rgba(209,212,220,0.7)",
    tooltipAvatarBackground: "#2A2E39",
    footerBorder: "#2A2E39",
    footerBackground: "#131722",
    linkColor: "#2962ff",
    linkHoverColor: "#5b8cff"
  },
  light: {
    chartBackground: "#ffffff",
    containerBackground: "#ffffff",
    containerBorder: "#e0e3eb",
    emptyText: "#6b7280",
    legendBorder: "#e0e3eb",
    legendText: "#787b86",
    neutralTileColor: "#e9ecef",
    leafBorderDefault: "#ffffff",
    leafBorderSameSector: "#60a5fa",
    leafBorderActive: "#131722",
    sectorBorderDefault: "#ffffff",
    sectorBorderActive: "#60a5fa",
    upperLabelColor: "#787b86",
    leafLabelColor: "#131722",
    leafPctColor: "#089981",
    tooltipBackground: "#ffffff",
    tooltipBorder: "#e0e3eb",
    tooltipText: "#131722",
    tooltipMuted: "rgba(120,123,134,0.9)",
    tooltipAvatarBackground: "#f3f4f6",
    footerBorder: "#e0e3eb",
    footerBackground: "#ffffff",
    linkColor: "#2962ff",
    linkHoverColor: "#1f4ed8"
  }
};

function resolveSizeWeight(point: IndianStockHeatmapPoint): number {
  const explicitWeight = Number(point.sizeWeight);
  if (Number.isFinite(explicitWeight) && explicitWeight > 0) return explicitWeight;

  const fallbackMarketCap = Number(point.marketCap);
  if (Number.isFinite(fallbackMarketCap) && fallbackMarketCap > 0) return fallbackMarketCap;

  return 1;
}

function normalizeSectorName(raw?: string): string {
  const cleaned = (raw ?? "").replace(/\s+/g, " ").trim();
  return cleaned.length > 0 ? cleaned : "Others";
}

function formatPct(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

type TileLabelTier = "large" | "medium" | "small" | "tiny" | "nano" | "hidden";

function getTileLabelTierByArea(area: number): TileLabelTier {
  if (!Number.isFinite(area) || area <= 0) return "hidden";
  if (area < 120) return "hidden";
  if (area < 300) return "nano";
  if (area < 850) return "tiny";
  if (area < 1800) return "small";
  if (area < 3800) return "medium";
  return "large";
}

function getTileLabelTier(value: number, rect?: { width?: number; height?: number }): TileLabelTier {
  const width = Number(rect?.width ?? 0);
  const height = Number(rect?.height ?? 0);
  const area = width * height;

  if (Number.isFinite(width) && Number.isFinite(height) && width > 0 && height > 0) {
    return getTileLabelTierByArea(area);
  }

  if (!Number.isFinite(value) || value < 0.0005) return "hidden";
  if (value < 0.002) return "nano";
  if (value < 0.006) return "tiny";
  if (value < 0.015) return "small";
  if (value < 0.06) return "medium";
  return "large";
}

function formatTieredTileLabel(
  symbol: string,
  changePct: number,
  value: number,
  withLogo: boolean,
  tierOverride?: TileLabelTier
): string {
  const tier = tierOverride ?? getTileLabelTier(value);
  if (tier === "hidden") return "";

  const symbolText = symbol.toUpperCase();
  const pctText = formatPct(changePct);

  if (withLogo) {
    if (tier === "large") return `{logoLg| }\n{name|${symbolText}}\n{pct|${pctText}}`;
    if (tier === "medium") return `{logoMd| }\n{name|${symbolText}}\n{pct|${pctText}}`;
    if (tier === "small") return `{logoSm| }\n{name|${symbolText}}\n{pct|${pctText}}`;
    if (tier === "tiny") return `{logoXs| }\n{pctTiny|${pctText}}`;
    return `{logoXs| }`;
  }

  if (tier === "large" || tier === "medium") return `{name|${symbolText}}\n{pct|${pctText}}`;
  if (tier === "small" || tier === "tiny") return `{pctTiny|${pctText}}`;
  return "";
}
function getTileFill(changePct: number, bucket?: ColorBucket, neutral = "#2a2e39"): string {
  if (bucket && TILE_COLOR_BY_BUCKET[bucket]) {
    return TILE_COLOR_BY_BUCKET[bucket];
  }

  if (changePct >= 3) return "#22ab94";
  if (changePct >= 1) return "#1f9d85";
  if (changePct >= 0.2) return "#146c5c";

  if (changePct > -0.2) return neutral;

  if (changePct > -1) return "#8c2f39";
  if (changePct > -3) return "#d64b5a";

  return "#f23645";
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

function extractWsDeltaTiles(payload: WsEnvelope): WsDeltaTile[] {
  const rows: WsDeltaTile[] = [];

  if (payload.data && !Array.isArray(payload.data) && Array.isArray(payload.data.data)) {
    rows.push(...payload.data.data);
  }

  if (Array.isArray(payload.data)) {
    for (const item of payload.data) {
      if (Array.isArray(item?.data?.data)) {
        rows.push(...item.data.data);
      }
    }
  }

  return rows;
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

  const points: IndianStockHeatmapPoint[] = [];

  for (const sectorRow of sectors) {
    const sectorName = normalizeSectorName(sectorRow.sector ?? "Others");
    if (!Array.isArray(sectorRow.tiles)) continue;

    for (const tile of sectorRow.tiles) {
      points.push({
        symbol: tile.symbol ?? "UNKNOWN",
        name: tile.symbol ?? "UNKNOWN",
        sector: sectorName,
        industry: tile.industry,
        marketCap: Number.isFinite(Number(tile.market_cap)) ? Number(tile.market_cap) : undefined,
        sizeWeight: Math.max(Number(tile.size_weight ?? 0), 0.00001),
        last: Number(tile.last_price ?? 0),
        changePct: Number(tile.p_change ?? 0),
        colorBucket: tile.color_bucket,
        updatedAt: tile.updated_at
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

    const prev = bySymbol.get(symbol);
    if (!prev) continue;

    const next: IndianStockHeatmapPoint = { ...prev };
    let localChanged = false;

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
  return current.map((row) => bySymbol.get(row.symbol) ?? row);
}

function buildTreemapData(
  points: IndianStockHeatmapPoint[],
  hoveredSector: string | null,
  hoveredSymbol: string | null,
  tokens: HeatmapThemeTokens,
  focusedSector: string | null,
  theme: HeatmapTheme,
  isLogoReady: (symbol: string) => boolean
): HeatmapSectorNode[] {
  const grouped = new Map<string, IndianStockHeatmapPoint[]>();

  for (const point of points) {
    const arr = grouped.get(point.sector);
    if (arr) arr.push(point);
    else grouped.set(point.sector, [point]);
  }

  const MIN_WEIGHT = 0.001;

  const scopedEntries = focusedSector
    ? Array.from(grouped.entries()).filter(([sector]) => sector === focusedSector)
    : Array.from(grouped.entries());

  return scopedEntries
    .map(([sector, items]) => {
      const filtered = items.filter((i) => resolveSizeWeight(i) > MIN_WEIGHT);
      const sorted = [...filtered].sort((a, b) => resolveSizeWeight(b) - resolveSizeWeight(a));
      const children: HeatmapLeafNode[] = sorted.map((item) => {
        const isActive = item.symbol === hoveredSymbol;
        const tileValue = resolveSizeWeight(item);
        const showLogoInTile = isLogoReady(item.symbol);

        return {
          name: item.symbol,
          symbol: item.symbol,
          sector: item.sector,
          industry: item.industry,
          last: item.last,
          changePct: item.changePct,
          colorBucket: item.colorBucket,
          updatedAt: item.updatedAt,
          value: tileValue,
          label: {
            position: "inside",
            align: "center",
            verticalAlign: "middle",
            padding: [0, 0],
            formatter: (params: any) => {
              const d = params?.data as HeatmapLeafNode | undefined;
              if (!d?.symbol) return "";

              const value = Number(d.value ?? 0);
              const tier = getTileLabelTier(value, params?.rect);
              return formatTieredTileLabel(d.symbol, d.changePct, value, showLogoInTile, tier);
            },
            rich: {
              logoLg: {
                width: 30,
                height: 30,
                lineHeight: 30,
                borderRadius: 15,
                align: "center",
                verticalAlign: "middle",
                padding: [0, 0, 0, 0],
                backgroundColor: { image: getLogoUrl(item.symbol, theme) }
              },
              logoMd: {
                width: 22,
                height: 22,
                lineHeight: 22,
                borderRadius: 11,
                align: "center",
                verticalAlign: "middle",
                padding: [0, 0, 0, 0],
                backgroundColor: { image: getLogoUrl(item.symbol, theme) }
              },
              logoSm: {
                width: 16,
                height: 16,
                lineHeight: 16,
                borderRadius: 8,
                align: "center",
                verticalAlign: "middle",
                padding: [0, 0, 0, 0],
                backgroundColor: { image: getLogoUrl(item.symbol, theme) }
              },
              logoXs: {
                width: 12,
                height: 12,
                lineHeight: 12,
                borderRadius: 6,
                align: "center",
                verticalAlign: "middle",
                padding: [0, 0, 0, 0],
                backgroundColor: { image: getLogoUrl(item.symbol, theme) }
              },
              tiny: {
                fontSize: 9,
                fontWeight: 600,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 11
              },
              small: {
                fontSize: 11,
                fontWeight: 600,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 13
              },
              name: {
                fontSize: 14,
                fontWeight: 700,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 18,
                textBorderColor: "rgba(0,0,0,0.2)",
                textBorderWidth: 0.5
              },
              pct: {
                fontSize: 11,
                fontWeight: 600,
                align: "center",
                verticalAlign: "middle",
                lineHeight: 14,
                color: (params: any) => {
                  const val = params?.data?.changePct ?? 0;
                  return val >= 0 ? "#22ab94" : "#f23645";
                }
              },
              pctTiny: {
                fontSize: 8,
                fontWeight: 600,
                align: "center",
                verticalAlign: "middle",
                lineHeight: 10,
                color: (params: any) => {
                  const val = params?.data?.changePct ?? 0;
                  return val >= 0 ? "#22ab94" : "#f23645";
                }
              }
            }
          },
          itemStyle: {
            color: getTileFill(item.changePct, item.colorBucket, tokens.neutralTileColor),
            borderColor: isActive ? "#2962ff" : tokens.leafBorderDefault,
            borderWidth: isActive ? 1.8 : 1,
            gapWidth: 1,
            borderRadius: 0
          }
        };
      });

      const total = children.reduce((sum, row) => sum + row.value, 0);
      const isSectorActive = hoveredSector === sector;

      return {
        name: sector,
        value: total,
        children,
        itemStyle: {
          borderColor: isSectorActive ? "#2962ff" : tokens.sectorBorderDefault,
          borderWidth: isSectorActive ? 2 : 1,
          gapWidth: 0,
          borderRadius: isSectorActive ? 6 : 0
        }
      };
    })
    .filter((group) => group.children.length > 0);
}

function HeatLegend({ tokens }: { tokens: HeatmapThemeTokens }) {
  return (
    <div className="border-t px-3 pb-2 pt-2" style={{ borderColor: tokens.legendBorder, background: tokens.containerBackground }}>
      <div
        style={{
          height: 10,
          borderRadius: 3,
          background:
            `linear-gradient(90deg, #f23645 0%, #d64b5a 20%, #8c2f39 40%, ${tokens.neutralTileColor} 50%, #146c5c 65%, #1f9d85 80%, #22ab94 100%)`
        }}
      />
      <div className="mt-1.5 flex justify-between text-[11px]" style={{ color: tokens.legendText }}>
        <span>-3%</span>
        <span>-2%</span>
        <span>-1%</span>
        <span>0%</span>
        <span>1%</span>
        <span>2%</span>
        <span>3%</span>
      </div>
    </div>
  );
}

function StockLogo({
  symbol,
  theme,
  background
}: {
  symbol: string;
  theme: HeatmapTheme;
  background: string;
}) {
  const [logoError, setLogoError] = useState(false);

  useEffect(() => {
    setLogoError(false);
  }, [symbol, theme]);

  if (logoError) {
    return (
      <div
        className="flex h-8 w-8 items-center justify-center rounded-full text-xs font-bold"
        style={{ background }}
      >
        {symbol.slice(0, 2)}
      </div>
    );
  }

  return (
    <img
      src={getLogoUrl(symbol, theme)}
      alt={`${symbol} logo`}
      className="h-8 w-8 rounded-full object-cover"
      onError={() => setLogoError(true)}
    />
  );
}
function useNseHeatmapStream(enabled: boolean) {
  const [livePoints, setLivePoints] = useState<IndianStockHeatmapPoint[]>([]);
  const [connState, setConnState] = useState<ConnectionState>("connecting");
  const hasLiveDataRef = useRef(false);
  const bufferRef = useRef<IndianStockHeatmapPoint[]>([]);
  const rafRef = useRef<number | null>(null);

  useEffect(() => {
    if (!enabled) {
      setConnState("live");
      return;
    }

    let ws: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let closedByUnmount = false;

    const connect = () => {
      setConnState("connecting");
      ws = new WebSocket(NSE_HEATMAP_WS);

            ws.onmessage = (event) => {
        try {
          const payload = JSON.parse(String(event.data)) as WsEnvelope;

          const flushBuffered = () => {
            if (rafRef.current === null) {
              rafRef.current = requestAnimationFrame(() => {
                setLivePoints(bufferRef.current);
                rafRef.current = null;
              });
            }
          };

          const snapshotPoints = toPointsFromWs(payload);
          if (snapshotPoints.length > 0) {
            bufferRef.current = snapshotPoints;
            flushBuffered();
            hasLiveDataRef.current = true;
            setConnState("live");
            return;
          }

          const deltas = extractWsDeltaTiles(payload);
          if (deltas.length > 0 && bufferRef.current.length > 0) {
            const merged = mergeDeltaIntoPoints(
              bufferRef.current,
              deltas,
              resolveEnvelopeUpdatedAt(payload)
            );
            if (merged !== bufferRef.current) {
              bufferRef.current = merged;
              flushBuffered();
            }
            hasLiveDataRef.current = true;
            setConnState("live");
          }
        } catch {
          setConnState((prev) => (prev === "live" ? prev : "disconnected"));
        }
      };

      ws.onerror = () => {
        setConnState((prev) => (prev === "live" ? prev : "disconnected"));
      };

      ws.onclose = () => {
        if (closedByUnmount) return;
        setConnState((prev) =>
          prev === "live" && hasLiveDataRef.current ? "live" : "disconnected"
        );
        reconnectTimer = setTimeout(connect, 3000);
      };
    };

    connect();

    return () => {
      closedByUnmount = true;
      if (rafRef.current !== null) {
        cancelAnimationFrame(rafRef.current);
        rafRef.current = null;
      }
      if (reconnectTimer) clearTimeout(reconnectTimer);
      if (ws) {
        const socket = ws;
        socket.onmessage = null;
        socket.onerror = null;
        socket.onclose = null;

        if (socket.readyState === WebSocket.OPEN) {
          socket.close();
        } else if (socket.readyState === WebSocket.CONNECTING) {
          socket.addEventListener(
            "open",
            () => {
              if (socket.readyState === WebSocket.OPEN) socket.close();
            },
            { once: true }
          );
        }
      }
    };
  }, [enabled]);

  return { livePoints, connState };
}

export function IndianHeatmap({ height = 590, data }: IndianHeatmapProps) {
  const chartHostRef = useRef<HTMLDivElement | null>(null);
  const { theme } = useTheme();
  const tokens = HEATMAP_THEME[theme];
  const chartRef = useRef<echarts.ECharts | null>(null);
  const [hoverData, setHoverData] = useState<{
    x: number;
    y: number;
    data: HeatmapLeafNode;
  } | null>(null);
  const [hoveredSector, setHoveredSector] = useState<string | null>(null);
  const [hoveredSymbol, setHoveredSymbol] = useState<string | null>(null);
  const [selectedSector, setSelectedSector] = useState<string | null>(null);

  const useExternalData = !!(data && data.length > 0);
  const { livePoints } = useNseHeatmapStream(!useExternalData);

  const points = useMemo(() => {
    return useExternalData ? (data as IndianStockHeatmapPoint[]) : livePoints;
  }, [data, livePoints, useExternalData]);

  const loadedLogosRef = useRef<Set<string>>(new Set());
  const [logoVersion, setLogoVersion] = useState(0);

  const isLogoReady = useCallback(
    (symbol: string) => loadedLogosRef.current.has(`${theme}:${symbol}`),
    [theme]
  );

  useEffect(() => {
    const symbols = Array.from(new Set(points.map((p) => p.symbol).filter(Boolean)));
    let cancelled = false;

    for (const symbol of symbols) {
      const key = `${theme}:${symbol}`;
      if (loadedLogosRef.current.has(key)) continue;

      const img = new Image();
      img.onload = () => {
        if (cancelled) return;
        loadedLogosRef.current.add(key);
        setLogoVersion((v) => v + 1);
      };
      img.onerror = () => {
        if (cancelled) return;
        loadedLogosRef.current.add(key);
      };
      img.src = getLogoUrl(symbol, theme);
    }

    return () => {
      cancelled = true;
    };
  }, [points, theme]);

  const treeData = useMemo(() => {
    return buildTreemapData(
      points,
      hoveredSector,
      hoveredSymbol,
      tokens,
      selectedSector,
      theme,
      isLogoReady
    );
  }, [points, hoveredSector, hoveredSymbol, selectedSector, theme, tokens, isLogoReady, logoVersion]);

  useEffect(() => {
    if (!selectedSector) return;
    if (points.some((point) => point.sector === selectedSector)) return;
    setSelectedSector(null);
  }, [points, selectedSector]);

  const leafLabelFormatter = useCallback((params: any) => {
    const d = params?.data as HeatmapLeafNode | undefined;
    if (!d?.symbol) return "";

    const value = Number(d.value ?? 0);
    const tier = getTileLabelTier(value, params?.rect);
    return formatTieredTileLabel(d.symbol, d.changePct, value, false, tier);
  }, []);

  const option = useMemo(() => {
    return {
      backgroundColor: tokens.chartBackground,
      animation: false,
      tooltip: {
        show: false
      },
      series: [
        {
          type: "treemap",
          data: treeData,
          roam: false,
          nodeClick: false,
          breadcrumb: { show: false },
          animation: false,
          animationDurationUpdate: 200,
          animationEasingUpdate: "linear",
          sort: "desc",
          leafDepth: 2,
          squareRatio: 1,
          nodeGap: 1,
          top: 0,
          left: 0,
          right: 0,
          bottom: 0,
          upperLabel: {
            show: !selectedSector,
            height: 18,
            padding: [2, 4],
            color: tokens.upperLabelColor,
            fontSize: 11,
            fontWeight: 600,
            formatter: (params: any) => {
              if (selectedSector) return "";
              const value = Number(params?.value ?? 0);
              if (!Number.isFinite(value)) return "";
              return params.name;
            }
          },
          label: {
            show: true,
            position: "inside",
            distance: 0,
            align: "center",
            verticalAlign: "middle",
            padding: [0, 0],
            color: tokens.leafLabelColor,
            formatter: leafLabelFormatter,
            rich: {
              tiny: {
                fontSize: 9,
                fontWeight: 600,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 11
              },
              small: {
                fontSize: 11,
                fontWeight: 600,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 13
              },
              name: {
                fontSize: 14,
                fontWeight: 700,
                color: "#ffffff",
                align: "center",
                verticalAlign: "middle",
                lineHeight: 18,
                textBorderColor: "rgba(0,0,0,0.2)",
                textBorderWidth: 0.5
              },
              pct: {
                fontSize: 11,
                fontWeight: 600,
                align: "center",
                verticalAlign: "middle",
                lineHeight: 14,
                color: (params: any) => {
                  const val = params?.data?.changePct ?? 0;
                  return val >= 0 ? "#22ab94" : "#f23645";
                }
              },
              pctTiny: {
                fontSize: 8,
                fontWeight: 600,
                align: "center",
                verticalAlign: "middle",
                lineHeight: 10,
                color: (params: any) => {
                  const val = params?.data?.changePct ?? 0;
                  return val >= 0 ? "#22ab94" : "#f23645";
                }
              }
            }
          },
          labelLayout: (params: any) => {
            const data = params?.data as Partial<HeatmapLeafNode> | undefined;
            if (!data?.symbol) return {};

            const rect = params?.rect;
            const labelRect = params?.labelRect;
            if (!rect || !labelRect) return {};

            return {
              x: rect.x + (rect.width - labelRect.width) / 2,
              y: rect.y + (rect.height - labelRect.height) / 2,
              align: "center",
              verticalAlign: "middle",
              hideOverlap: true
            };
          },
          emphasis: {
            disabled: true
          },
          select: {
            disabled: true
          },
          levels: [
            {
              itemStyle: {
                borderColor: tokens.sectorBorderDefault,
                borderWidth: 1,
                gapWidth: 0,
                borderRadius: 0
              },
              upperLabel: {
                show: !selectedSector,
                height: 12,
                padding: [0, 2],
                lineHeight: 12,
                color: tokens.upperLabelColor,
                fontSize: 11,
                fontWeight: 600,
                formatter: (params: any) => {
                  if (selectedSector) return "";
                  const value = Number(params?.value ?? 0);
                  if (!Number.isFinite(value)) return "";
                  return params.name;
                }
              }
            },
            {
              itemStyle: {
                borderColor: tokens.leafBorderDefault,
                borderWidth: 1,
                gapWidth: 1,
                borderRadius: 0
              }
            }
          ]
        }
      ]
    };
  }, [treeData, leafLabelFormatter, selectedSector, tokens]);

  useEffect(() => {
    const host = chartHostRef.current;
    if (!host) return;

    if (!chartRef.current) {
      chartRef.current = echarts.init(host, undefined, { renderer: "canvas" });
    }

    chartRef.current.setOption(option as EChartsOption, {
      notMerge: false,
      lazyUpdate: true
    });

    const chart = chartRef.current;
    let hoverTimeout: ReturnType<typeof setTimeout> | null = null;

    const onMouseMove = (params: any) => {
      const d = params?.data as HeatmapLeafNode | undefined;
      if (!d?.symbol) return;

      if (hoverTimeout) clearTimeout(hoverTimeout);
      hoverTimeout = setTimeout(() => {
        const event = params?.event?.event;
        const x = Number(event?.clientX ?? 0);
        const y = Number(event?.clientY ?? 0);

        setHoverData({
          x: Number.isFinite(x) ? x : 0,
          y: Number.isFinite(y) ? y : 0,
          data: d
        });
        setHoveredSector(d.sector ?? null);
        setHoveredSymbol(d.symbol ?? null);
      }, 10);
    };

    const onMouseOut = () => {
      if (hoverTimeout) {
        clearTimeout(hoverTimeout);
        hoverTimeout = null;
      }
      setHoverData(null);
      setHoveredSector(null);
      setHoveredSymbol(null);
    };

    const onClick = (params: any) => {
      const node = params?.data as Partial<HeatmapSectorNode & HeatmapLeafNode> | undefined;
      if (!node) return;

      const isSectorNode = Array.isArray((node as HeatmapSectorNode).children) && !node.symbol;
      if (!isSectorNode) return;

      const sectorName = typeof params?.name === "string" ? params.name.trim() : "";
      if (!sectorName) return;

      setSelectedSector(sectorName);
      setHoverData(null);
      setHoveredSector(null);
      setHoveredSymbol(null);
    };

    chart.off("mousemove");
    chart.off("mouseout");
    chart.off("globalout");
    chart.off("click");
    chart.on("mousemove", onMouseMove);
    chart.on("mouseout", onMouseOut);
    chart.on("globalout", onMouseOut);
    chart.on("click", onClick);

    const resizeObserver = new ResizeObserver(() => {
      chartRef.current?.resize();
    });
    resizeObserver.observe(host);

    return () => {
      if (hoverTimeout) clearTimeout(hoverTimeout);
      chart.off("mousemove", onMouseMove);
      chart.off("mouseout", onMouseOut);
      chart.off("globalout", onMouseOut);
      chart.off("click", onClick);
      resizeObserver.disconnect();
    };
  }, [option]);

  useEffect(() => {
    return () => {
      chartRef.current?.dispose();
      chartRef.current = null;
    };
  }, []);

  const chartAreaHeight = selectedSector ? Math.max(height - 32, 120) : height;
  const sectorHeaderTextColor = theme === "dark" ? "#ffffff" : "#000000";

  return (
    <section
      aria-label="Indian stocks custom heatmap"
      className="mx-auto w-full max-w-[1600px] overflow-hidden rounded-lg border"
      style={{ borderColor: tokens.containerBorder, background: tokens.containerBackground }}
    >
      {selectedSector && (
        <div
          className="sticky top-0 z-10 flex items-center gap-2 px-3 py-2 text-sm font-semibold"
          style={{
            background: tokens.chartBackground,
            color: sectorHeaderTextColor,
            borderBottom: `1px solid ${tokens.containerBorder}`
          }}
        >
          <button
            type="button"
            onClick={() => {
              setSelectedSector(null);
              setHoverData(null);
              setHoveredSector(null);
              setHoveredSymbol(null);
            }}
            className="inline-flex items-center gap-1 text-inherit transition-colors hover:text-blue-700"
          >
            <ArrowLeft size={14} aria-hidden="true" />
            <span>All</span>
          </button>

          <span style={{ opacity: 0.6 }}>&middot;</span>
          <span>{selectedSector}</span>
        </div>
      )}

      <div className="w-full flex justify-center">
        <div className="w-full max-w-[1400px]" style={{ height: chartAreaHeight }}>
        {treeData.length === 0 ? (
          <div className="grid h-full place-items-center text-[13px]" style={{ color: tokens.emptyText }}>
            Waiting for live NSE heatmap data...
          </div>
        ) : (
          <div className="relative h-full w-full">
            <div ref={chartHostRef} className="h-full w-full" />

            {hoverData && (
              <div
                className="pointer-events-none absolute bottom-5 left-1/2 z-[1000] flex items-center gap-6 rounded-xl border px-5 py-3 shadow-[0_6px_30px_rgba(0,0,0,0.35)]"
                style={{ transform: "translateX(-50%)", borderColor: tokens.tooltipBorder, background: tokens.tooltipBackground, color: tokens.tooltipText }}
              >
                <div className="flex items-center gap-3">
                  <StockLogo
                    symbol={hoverData.data.symbol}
                    theme={theme}
                    background={tokens.tooltipAvatarBackground}
                  />
                  <div className="text-sm font-semibold">{hoverData.data.symbol}</div>
                </div>

                <div className="text-sm">
                  <div className="font-semibold">
                    &#8377; {Number.isFinite(hoverData.data.last) ? hoverData.data.last.toFixed(2) : "-"}
                  </div>
                  <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>PRICE</div>
                </div>

                <div className="text-sm">
                  <div className="font-semibold">
                    {Number.isFinite(hoverData.data.value) ? hoverData.data.value.toFixed(2) : "-"}
                  </div>
                  <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>SIZE WEIGHT</div>
                </div>

                <div className="text-sm">
                  <div
                    className={
                      hoverData.data.changePct >= 0
                        ? "text-green-500 font-semibold"
                        : "text-red-500 font-semibold"
                    }
                  >
                    {formatPct(hoverData.data.changePct)}
                  </div>
                  <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>CHANGE %</div>
                </div>
              </div>
            )}
          </div>
        )}
      </div>
      </div>

      <HeatLegend tokens={tokens} />
      <div className="border-t py-2 text-center" style={{ borderColor: tokens.footerBorder, background: tokens.footerBackground }}>
        <a
          href="https://www.tradingview.com/"
          target="_blank"
          rel="noopener noreferrer nofollow"
          className="text-sm"
          style={{ color: tokens.linkColor }}
          onMouseEnter={(e) => (e.currentTarget.style.color = tokens.linkHoverColor)}
          onMouseLeave={(e) => (e.currentTarget.style.color = tokens.linkColor)}
        >
          Track all markets on TradingView
        </a>
      </div>
    </section>
  );
}










