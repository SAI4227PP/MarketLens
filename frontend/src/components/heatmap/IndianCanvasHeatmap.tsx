"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";
import {
  type IndianStockHeatmapPoint,
  resolveSizeWeight,
  getTileFill,
  useNseHeatmapStream
} from "./canvas/heatmapStream";
import {
  buildTreemap,
  type HeatmapCanvasNode,
  type HeatmapCanvasPoint,
  type HeatmapSectorNode
} from "./canvas/treemap";
import { drawHeatmap, drawSkeleton, type DrawCache } from "./canvas/draw";
import { BarChart3, ChevronLeft, FilterX, SignalHigh } from "lucide-react";

interface IndianCanvasHeatmapProps {
  height?: number;
  data?: IndianStockHeatmapPoint[];
}

type ZoomTransform = {
  x: number;
  y: number;
  scale: number;
};

type ThemeTokens = {
  containerBackground: string;
  containerBorder: string;
  emptyText: string;
  tooltipBackground: string;
  tooltipBorder: string;
  tooltipText: string;
  tooltipMuted: string;
  tooltipAvatarBackground: string;
  chartBackground: string;
  neutralTileColor: string;
  textColor: string;
  sectorHeaderBg: string;
  sectorHeaderHoverBg: string;
  sectorBorderColor: string;
  sectorTextColor: string;
  tileBorderColor: string;
  hoverOutlineColor: string;
  sectorHoverFillColor: string;
  emptyCardBackground: string;
  emptyCardBorder: string;
  emptyCardGlow: string;
  emptyMutedText: string;
  emptyIconBackground: string;
  emptyIconColor: string;
  emptyActionBackground: string;
  emptyActionText: string;
};

const TOKENS: Record<"dark" | "light", ThemeTokens> = {
  dark: {
    containerBackground: "#131722",
    containerBorder: "#2A2E39",
    emptyText: "#9AA4B2",
    tooltipBackground: "#1e222d",
    tooltipBorder: "#2A2E39",
    tooltipText: "#d1d4dc",
    tooltipMuted: "rgba(209,212,220,0.7)",
    tooltipAvatarBackground: "#2A2E39",
    chartBackground: "#131722",
    neutralTileColor: "#2A2E39",
    textColor: "#ffffff",
    sectorHeaderBg: "#0d111a",
    sectorHeaderHoverBg: "#3b82f6",
    sectorBorderColor: "#1e293b",
    sectorTextColor: "#d1d4dc",
    tileBorderColor: "#1e293b",
    hoverOutlineColor: "#3b82f6",
    sectorHoverFillColor: "rgba(59,130,246,0.08)",
    emptyCardBackground: "rgba(13, 19, 34, 0.84)",
    emptyCardBorder: "rgba(59, 130, 246, 0.26)",
    emptyCardGlow: "rgba(59, 130, 246, 0.14)",
    emptyMutedText: "#8f9bad",
    emptyIconBackground: "rgba(59, 130, 246, 0.14)",
    emptyIconColor: "#7fb0ff",
    emptyActionBackground: "rgba(59, 130, 246, 0.22)",
    emptyActionText: "#dbeafe"
  },
  light: {
    containerBackground: "#ffffff",
    containerBorder: "#e0e3eb",
    emptyText: "#6b7280",
    tooltipBackground: "#ffffff",
    tooltipBorder: "#e0e3eb",
    tooltipText: "#131722",
    tooltipMuted: "rgba(120,123,134,0.9)",
    tooltipAvatarBackground: "#f3f4f6",
    chartBackground: "#ffffff",
    neutralTileColor: "#e9ecef",
    textColor: "#131722",
    sectorHeaderBg: "#f3f4f6",
    sectorHeaderHoverBg: "#2563eb",
    sectorBorderColor: "#ffffff",
    sectorTextColor: "#111827",
    tileBorderColor: "#ffffff",
    hoverOutlineColor: "#2563eb",
    sectorHoverFillColor: "rgba(37,99,235,0.08)",
    emptyCardBackground: "rgba(255, 255, 255, 0.92)",
    emptyCardBorder: "rgba(37, 99, 235, 0.24)",
    emptyCardGlow: "rgba(37, 99, 235, 0.12)",
    emptyMutedText: "#5f6d80",
    emptyIconBackground: "rgba(37, 99, 235, 0.12)",
    emptyIconColor: "#1d4ed8",
    emptyActionBackground: "rgba(37, 99, 235, 0.14)",
    emptyActionText: "#1e3a8a"
  }
};

const MIN_SCALE = 1;
const MAX_SCALE = 8;
const SCALE_EPSILON = 0.0001;

function formatPct(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}


function createColorScale(min: number, max: number) {
  const bins = 7;

  // Ensure symmetric scale around 0
  const absMax = Math.max(Math.abs(min), Math.abs(max));
  const step = (absMax * 2) / (bins - 1);

  const values = Array.from({ length: bins }, (_, i) => {
    return -absMax + i * step;
  });

  return { bins, values, absMax };
}


function getLogoUrls(instrumentId: string | undefined, symbol: string, theme: "light" | "dark"): string[] {
  const id = String(instrumentId ?? "").trim();
  const sym = String(symbol ?? "").trim();
  if (!id || !sym) return [];
  const encodedId = encodeURIComponent(id);
  const encodedSym = encodeURIComponent(sym);
  const urls: string[] = [];
  urls.push(`https://logo.trackeatfit.me/${encodedId}/${encodedSym}_${theme}.webp`);
  return urls;
}

function StockLogo({
  symbol,
  instrumentId,
  theme,
  background
}: {
  symbol: string;
  instrumentId?: string;
  theme: "dark" | "light";
  background: string;
}) {
  const [logoError, setLogoError] = useState(false);
  const [urlIndex, setUrlIndex] = useState(0);
  const logoUrls = useMemo(() => getLogoUrls(instrumentId, symbol, theme), [instrumentId, symbol, theme]);

  useEffect(() => {
    setLogoError(false);
    setUrlIndex(0);
  }, [symbol, instrumentId, theme]);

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
      src={logoUrls[urlIndex] ?? ""}
      alt={`${symbol} logo`}
      className="h-8 w-8 rounded-full object-cover"
      onError={() => {
        if (urlIndex < logoUrls.length - 1) {
          setUrlIndex((value) => value + 1);
          return;
        }
        setLogoError(true);
      }}
    />
  );
}


function HeatmapEmptyState({
  title,
  description,
  tokens,
  icon,
  actionLabel,
  onAction
}: {
  title: string;
  description: string;
  tokens: ThemeTokens;
  icon: "waiting" | "filtered";
  actionLabel?: string;
  onAction?: () => void;
}) {
  const IconMain = icon === "filtered" ? FilterX : BarChart3;
  const AccentIcon = icon === "filtered" ? SignalHigh : BarChart3;

  return (
    <div className="absolute inset-0 flex items-center justify-center p-5 sm:p-6">
      <div
        className="relative w-full max-w-2xl overflow-hidden rounded-2xl border px-6 py-6 text-center shadow-[0_18px_48px_rgba(0,0,0,0.36)] sm:px-8 sm:py-8"
        style={{
          background: tokens.emptyCardBackground,
          borderColor: tokens.emptyCardBorder,
          backdropFilter: "blur(8px)"
        }}
      >
        <div
          className="pointer-events-none absolute -left-20 -top-20 h-44 w-44 animate-pulse rounded-full"
          style={{ background: tokens.emptyCardGlow, filter: "blur(10px)" }}
          aria-hidden="true"
        />

        <div className="relative mx-auto mb-4 flex h-16 w-16 items-center justify-center rounded-2xl" style={{ background: tokens.emptyIconBackground }}>
          <IconMain size={28} strokeWidth={2.2} color={tokens.emptyIconColor} />
          <div
            className="absolute -right-1 -top-1 flex h-6 w-6 items-center justify-center rounded-full border"
            style={{ background: tokens.emptyCardBackground, borderColor: tokens.emptyCardBorder }}
          >
            <AccentIcon size={12} strokeWidth={2.4} color={tokens.emptyIconColor} />
          </div>
        </div>

        <h3 className="text-base font-semibold" style={{ color: tokens.textColor }}>{title}</h3>
        <p className="mx-auto mt-2 max-w-[54ch] text-sm leading-6" style={{ color: tokens.emptyMutedText }}>
          {description}
        </p>

        {actionLabel && onAction && (
          <button
            type="button"
            onClick={onAction}
            className="mx-auto mt-5 inline-flex h-9 items-center justify-center rounded-lg px-4 text-sm font-medium transition-opacity hover:opacity-100"
            style={{ background: tokens.emptyActionBackground, color: tokens.emptyActionText, opacity: 0.95 }}
          >
            {actionLabel}
          </button>
        )}
      </div>
    </div>
  );
}

export function IndianCanvasHeatmap({ height = 590, data }: IndianCanvasHeatmapProps) {
  const { theme } = useTheme();
  const tokens = TOKENS[theme];

  const useExternalData = !!(data && data.length > 0);
  const { livePoints, connState } = useNseHeatmapStream(!useExternalData);
  const points = useMemo(() => (useExternalData ? data ?? [] : livePoints), [data, livePoints, useExternalData]);

  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);
  const nodesRef = useRef<HeatmapCanvasNode[]>([]);
  const sectorsRef = useRef<HeatmapSectorNode[]>([]);
  const nodeGridRef = useRef<Map<string, HeatmapCanvasNode[]>>(new Map());
  const sectorGridRef = useRef<Map<string, HeatmapSectorNode[]>>(new Map());
  const hoveredNodeRef = useRef<HeatmapCanvasNode | null>(null);
  const hoveredSectorRef = useRef<string | null>(null);
  const drawCacheRef = useRef<DrawCache>(new Map());
  const rafRef = useRef<number | null>(null);
  const skeletonRafRef = useRef<number | null>(null);

  const [size, setSize] = useState({ width: 0, height });
  const [hoverInfo, setHoverInfo] = useState<{ x: number; y: number; data: HeatmapCanvasPoint } | null>(null);
  const [selectedSector, setSelectedSector] = useState<string | null>(null);
  const [excludedLegendBins, setExcludedLegendBins] = useState<Set<number>>(new Set());
  const [isAllHover, setIsAllHover] = useState(false);
  const [zoomTransform, setZoomTransform] = useState<ZoomTransform>({ x: 0, y: 0, scale: 1 });
  const zoomTransformRef = useRef<ZoomTransform>({ x: 0, y: 0, scale: 1 });
  const dragRef = useRef({ active: false, moved: false, lastX: 0, lastY: 0 });

  const logoImagesRef = useRef<Map<string, HTMLImageElement>>(new Map());
  const failedLogosRef = useRef<Set<string>>(new Set());
  const [logoVersion, setLogoVersion] = useState(0);

  const renderRows = useMemo(() => {
    return points
      .filter((row) => !!row.symbol)
      .map((row) => ({
        ...row,
        value: Math.max(resolveSizeWeight(row), 0.00001)
      }));
  }, [points]);

  const displayRows = useMemo(() => {
    if (!selectedSector) return renderRows;
    const key = selectedSector.trim().toLowerCase();
    const filtered = renderRows.filter((row) => (row.sector ?? "").trim().toLowerCase() === key);
    return filtered.length > 0 ? filtered : renderRows;
  }, [renderRows, selectedSector]);

  const absScale = useMemo(() => {
    const changes = displayRows
      .map((row) => row.changePct)
      .filter((value) => Number.isFinite(value))
      .sort((a, b) => a - b);

    if (changes.length === 0) return 1;

    const atPercentile = (p: number) => {
      const index = (changes.length - 1) * p;
      const lo = Math.floor(index);
      const hi = Math.ceil(index);
      if (lo === hi) return changes[lo];
      const t = index - lo;
      return changes[lo] + (changes[hi] - changes[lo]) * t;
    };

    // Ignore extreme outliers so one spike does not stretch the entire legend.
    const low = atPercentile(0.05);
    const high = atPercentile(0.95);
    const robustAbs = Math.max(Math.abs(low), Math.abs(high));
    const clampedAbs = Math.min(Math.max(robustAbs, 1), 10);
    return Number.isFinite(clampedAbs) && clampedAbs > 0 ? clampedAbs : 1;
  }, [displayRows]);

  const minScale = -absScale;
  const maxScale = absScale;

  const { bins, values } = useMemo(() => {
    return createColorScale(minScale, maxScale);
  }, [minScale, maxScale]);

  const isValueInLegendSegment = useCallback((changePct: number, segmentIndex: number): boolean => {
    if (!Number.isFinite(changePct)) return false;
    if (segmentIndex < 0 || segmentIndex >= values.length) return false;

    const lowerBound = segmentIndex === 0
      ? Number.NEGATIVE_INFINITY
      : (values[segmentIndex - 1] + values[segmentIndex]) / 2;
    const upperBound = segmentIndex === values.length - 1
      ? Number.POSITIVE_INFINITY
      : (values[segmentIndex] + values[segmentIndex + 1]) / 2;

    if (segmentIndex === values.length - 1) {
      return changePct >= lowerBound && changePct <= upperBound;
    }

    return changePct >= lowerBound && changePct < upperBound;
  }, [values]);

  const visibleRows = useMemo(() => {
    if (excludedLegendBins.size === 0) return displayRows;
    return displayRows.filter((row) => {
      for (const segmentIndex of excludedLegendBins) {
        if (isValueInLegendSegment(row.changePct, segmentIndex)) {
          return false;
        }
      }
      return true;
    });
  }, [displayRows, excludedLegendBins, isValueInLegendSegment]);

  const showSkeleton = !useExternalData && connState !== "live";

  const skeletonRows = useMemo<HeatmapCanvasPoint[]>(() => {
    if (displayRows.length === 0) return [];

    return displayRows.map((row) => ({
      ...row,
      value: Math.max(Number.isFinite(row.value) ? row.value : resolveSizeWeight(row), 0.00001),
      last: 0,
      changePct: 0,
      colorBucket: undefined
    }));
  }, [displayRows]);

  const toggleLegendBin = useCallback((binIndex: number) => {
    setExcludedLegendBins((prev) => {
      const next = new Set(prev);
      if (next.has(binIndex)) next.delete(binIndex);
      else next.add(binIndex);
      return next;
    });
  }, []);

  const formatLegendValue = useCallback((val: number) => {
    const decimals = absScale < 1 ? 2 : absScale < 5 ? 1 : 0;
    return `${val > 0 ? "+" : ""}${val.toFixed(decimals)}%`;
  }, [absScale]);


  useEffect(() => {
    const logoTargets = renderRows.map((row) => ({
      symbol: String(row.symbol ?? "").trim(),
      instrumentId: String(row.instrumentId ?? "").trim()
    }));
    let cancelled = false;

    for (const row of logoTargets) {
      const symbol = row.symbol;
      if (!symbol) continue;
      const key = `${theme}:${symbol}`;
      if (logoImagesRef.current.has(key) || failedLogosRef.current.has(key)) continue;

      const img = new Image();
      img.onload = () => {
        if (cancelled) return;
        logoImagesRef.current.set(key, img);
        setLogoVersion((value) => value + 1);
      };
      img.onerror = () => {
        if (cancelled) return;
        failedLogosRef.current.add(key);
      };
      const logoUrls = getLogoUrls(row.instrumentId, symbol, theme);
      if (logoUrls.length === 0) {
        failedLogosRef.current.add(key);
        continue;
      }
      const tryLoadAt = (index: number) => {
        const logoUrl = logoUrls[index];
        if (!logoUrl) {
          failedLogosRef.current.add(key);
          return;
        }
        const img = new Image();
        img.onload = () => {
          if (cancelled) return;
          logoImagesRef.current.set(key, img);
          setLogoVersion((value) => value + 1);
        };
        img.onerror = () => {
          if (cancelled) return;
          if (index < logoUrls.length - 1) {
            tryLoadAt(index + 1);
            return;
          }
          failedLogosRef.current.add(key);
        };
        img.src = logoUrl;
      };
      tryLoadAt(0);
    }

    return () => {
      cancelled = true;
    };
  }, [renderRows, theme]);

  const syncCanvasSize = useCallback((width: number, nextHeight: number) => {
    const canvas = canvasRef.current;
    if (!canvas || width <= 0 || nextHeight <= 0) return null;

    const dpr = Math.max(window.devicePixelRatio || 1, 1);
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(nextHeight * dpr);
    canvas.style.width = `${width}px`;
    canvas.style.height = `${nextHeight}px`;

    const ctx = canvas.getContext("2d");
    if (!ctx) return null;

    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.imageSmoothingEnabled = true;
    return ctx;
  }, []);

  const GRID_CELL_SIZE = 24;
  const gridKey = useCallback((x: number, y: number) => `${x}:${y}`, []);

  const buildGrid = useCallback(
    <T extends { x0: number; y0: number; x1: number; y1: number }>(items: T[]) => {
      const map = new Map<string, T[]>();
      for (const item of items) {
        const minX = Math.floor(item.x0 / GRID_CELL_SIZE);
        const maxX = Math.floor(Math.max(item.x1 - 1, item.x0) / GRID_CELL_SIZE);
        const minY = Math.floor(item.y0 / GRID_CELL_SIZE);
        const maxY = Math.floor(Math.max(item.y1 - 1, item.y0) / GRID_CELL_SIZE);

        for (let cx = minX; cx <= maxX; cx += 1) {
          for (let cy = minY; cy <= maxY; cy += 1) {
            const key = gridKey(cx, cy);
            const bucket = map.get(key);
            if (bucket) bucket.push(item);
            else map.set(key, [item]);
          }
        }
      }
      return map;
    },
    [gridKey]
  );

  const hitTestGrid = useCallback(
    <T extends { x0: number; y0: number; x1: number; y1: number }>(grid: Map<string, T[]>, x: number, y: number) => {
      const key = gridKey(Math.floor(x / GRID_CELL_SIZE), Math.floor(y / GRID_CELL_SIZE));
      const bucket = grid.get(key);
      if (!bucket) return null;
      return bucket.find((node) => x >= node.x0 && x <= node.x1 && y >= node.y0 && y <= node.y1) ?? null;
    },
    [gridKey]
  );

  const setZoomInstant = useCallback((next: ZoomTransform) => {
    zoomTransformRef.current = next;
    setZoomTransform(next);
  }, []);

  const getSectorZoomTarget = useCallback(
    (sectorName: string | null): ZoomTransform => {
      if (!sectorName) return { x: 0, y: 0, scale: 1 };

      const key = sectorName.trim().toLowerCase();
      const sectorNode = sectorsRef.current.find(
        (sector) => (sector.data.name ?? "").trim().toLowerCase() === key
      );
      if (!sectorNode) return { x: 0, y: 0, scale: 1 };

      const sectorWidth = Math.max(sectorNode.x1 - sectorNode.x0, 1);
      const sectorHeight = Math.max(sectorNode.y1 - sectorNode.y0, 1);
      const scale = Math.min(size.width / sectorWidth, size.height / sectorHeight);
      const safeScale = Number.isFinite(scale)
        ? Math.max(MIN_SCALE, Math.min(scale, MAX_SCALE))
        : MIN_SCALE;
      const centerX = (sectorNode.x0 + sectorNode.x1) / 2;
      const centerY = (sectorNode.y0 + sectorNode.y1) / 2;

      return {
        x: size.width / 2 - centerX * safeScale,
        y: size.height / 2 - centerY * safeScale,
        scale: safeScale
      };
    },
    [size.height, size.width]
  );

  const rebuildLayout = useCallback(() => {
    if (size.width <= 0 || size.height <= 0) return;
    const tree = buildTreemap(visibleRows, size.width, size.height);
    nodesRef.current = tree.leafNodes;
    sectorsRef.current = tree.sectorNodes;
    nodeGridRef.current = buildGrid(tree.leafNodes);
    sectorGridRef.current = buildGrid(tree.sectorNodes);
  }, [buildGrid, size.height, size.width, visibleRows]);

  const redraw = useCallback(() => {
    if (showSkeleton) return;
    const ctx = syncCanvasSize(size.width, size.height);
    if (!ctx) return;

    if (nodesRef.current.length === 0 && visibleRows.length > 0) {
      rebuildLayout();
    }

    ctx.fillStyle = tokens.chartBackground;
    ctx.fillRect(0, 0, size.width, size.height);

    const z = zoomTransformRef.current;
    ctx.save();
    ctx.translate(z.x, z.y);
    ctx.scale(z.scale, z.scale);

    drawCacheRef.current = drawHeatmap(ctx, nodesRef.current, {
      hoveredSymbol: hoveredNodeRef.current?.data.symbol ?? null,
      hoveredSector: hoveredSectorRef.current,
      previousCache: drawCacheRef.current,
      forceFullRedraw: true,
      textColor: tokens.textColor,
      neutralColor: tokens.neutralTileColor,
      logoImages: logoImagesRef.current,
      logoTheme: theme,
      sectorNodes: sectorsRef.current,
      sectorHeaderBg: tokens.sectorHeaderBg,
      sectorHeaderHoverBg: tokens.sectorHeaderHoverBg,
      sectorBorderColor: tokens.sectorBorderColor,
      sectorTextColor: tokens.sectorTextColor,
      tileBorderColor: tokens.tileBorderColor,
      hoverOutlineColor: tokens.hoverOutlineColor,
      sectorHoverFillColor: tokens.sectorHoverFillColor,
      backgroundColor: tokens.chartBackground,
      minScale,
      maxScale
    });

    ctx.restore();
  }, [
    rebuildLayout,
    visibleRows.length,
    size.height,
    size.width,
    syncCanvasSize,
    theme,
    tokens.chartBackground,
    tokens.neutralTileColor,
    tokens.sectorBorderColor,
    tokens.sectorHeaderBg,
    tokens.sectorHeaderHoverBg,
    tokens.sectorTextColor,
    tokens.textColor,
    tokens.tileBorderColor,
    tokens.hoverOutlineColor,
    tokens.sectorHoverFillColor,
    minScale,
    maxScale,
    showSkeleton
  ]);

  useEffect(() => {
    if (!selectedSector) return;
    const key = selectedSector.trim().toLowerCase();
    const exists = renderRows.some((row) => (row.sector ?? "").trim().toLowerCase() === key);
    if (!exists) setSelectedSector(null);
  }, [renderRows, selectedSector]);

  useEffect(() => {
    setExcludedLegendBins(new Set());
  }, [selectedSector]);

  useEffect(() => {
    setExcludedLegendBins(new Set());
  }, [absScale]);

  useEffect(() => {
    const host = containerRef.current;
    if (!host) return;

    const updateSize = () => {
      const width = Math.max(Math.floor(host.clientWidth), 1);
      const nextHeight = Math.max(Math.floor(host.clientHeight), 1);
      setSize({ width, height: nextHeight });
    };

    updateSize();
    const observer = new ResizeObserver(updateSize);
    observer.observe(host);

    return () => observer.disconnect();
  }, [height]);

  useEffect(() => {
    if (!showSkeleton) {
      if (skeletonRafRef.current !== null) {
        cancelAnimationFrame(skeletonRafRef.current);
        skeletonRafRef.current = null;
      }
      return;
    }

    const tree = buildTreemap(skeletonRows, size.width, size.height);
    const ctx = syncCanvasSize(size.width, size.height);
    if (!ctx) return;

    nodesRef.current = tree.leafNodes;
    sectorsRef.current = tree.sectorNodes;
    nodeGridRef.current = new Map();
    sectorGridRef.current = new Map();
    hoveredNodeRef.current = null;
    hoveredSectorRef.current = null;

    const renderFrame = (now: number) => {
      drawSkeleton(ctx, tree.leafNodes, tree.sectorNodes, {
        chartBackground: tokens.chartBackground,
        neutralTileColor: tokens.neutralTileColor
      }, size.width, size.height, now);
      skeletonRafRef.current = requestAnimationFrame(renderFrame);
    };

    skeletonRafRef.current = requestAnimationFrame(renderFrame);

    return () => {
      if (skeletonRafRef.current !== null) {
        cancelAnimationFrame(skeletonRafRef.current);
        skeletonRafRef.current = null;
      }
    };
  }, [showSkeleton, skeletonRows, size.width, size.height, syncCanvasSize, tokens.chartBackground, tokens.neutralTileColor]);

  useEffect(() => {
    if (showSkeleton) return;

    rebuildLayout();
    if (rafRef.current !== null) cancelAnimationFrame(rafRef.current);
    rafRef.current = requestAnimationFrame(() => {
      redraw();
      rafRef.current = null;
    });

    return () => {
      if (rafRef.current !== null) {
        cancelAnimationFrame(rafRef.current);
        rafRef.current = null;
      }
    };
  }, [rebuildLayout, redraw, logoVersion, showSkeleton]);

  useEffect(() => {
    if (showSkeleton) return;
    redraw();
  }, [redraw, zoomTransform, showSkeleton]);

  useEffect(() => {
    const target = getSectorZoomTarget(selectedSector);
    setZoomInstant(target);
  }, [getSectorZoomTarget, selectedSector, size.width, size.height, setZoomInstant]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas || showSkeleton) return;

    const onWheel = (event: WheelEvent) => {
      event.preventDefault();

      const rect = canvas.getBoundingClientRect();
      const mouseX = event.clientX - rect.left;
      const mouseY = event.clientY - rect.top;

      const cam = zoomTransformRef.current;
      const zoomFactor = event.deltaY < 0 ? 1.1 : 0.9;
      const worldX = (mouseX - cam.x) / cam.scale;
      const worldY = (mouseY - cam.y) / cam.scale;

      const newScale = Math.max(MIN_SCALE, Math.min(cam.scale * zoomFactor, MAX_SCALE));
      const newX = mouseX - worldX * newScale;
      const newY = mouseY - worldY * newScale;
      const next = newScale <= MIN_SCALE + SCALE_EPSILON
        ? { x: 0, y: 0, scale: MIN_SCALE }
        : { x: newX, y: newY, scale: newScale };

      zoomTransformRef.current = next;
      setZoomTransform(next);
    };

    const onMouseDown = (event: MouseEvent) => {
      const cam = zoomTransformRef.current;
      if (cam.scale <= MIN_SCALE + SCALE_EPSILON) return;
      dragRef.current.active = true;
      dragRef.current.moved = false;
      dragRef.current.lastX = event.clientX;
      dragRef.current.lastY = event.clientY;
    };

    const onMouseUp = () => {
      dragRef.current.active = false;
    };

    const onMouseMove = (event: MouseEvent) => {
      if (dragRef.current.active) {
        const dx = event.clientX - dragRef.current.lastX;
        const dy = event.clientY - dragRef.current.lastY;

        if (Math.abs(dx) > 0 || Math.abs(dy) > 0) {
          dragRef.current.moved = true;
        }

        dragRef.current.lastX = event.clientX;
        dragRef.current.lastY = event.clientY;

        const cam = zoomTransformRef.current;
        const next = { x: cam.x + dx, y: cam.y + dy, scale: cam.scale };
        zoomTransformRef.current = next;
        setZoomTransform(next);
        return;
      }

      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;
      const z = zoomTransformRef.current;
      const tx = (x - z.x) / z.scale;
      const ty = (y - z.y) / z.scale;

      if (!nodesRef.current.length) return;

      const hovered = hitTestGrid(nodeGridRef.current, tx, ty);
      if (hovered) {
        const changed =
          hoveredNodeRef.current?.data.symbol !== hovered.data.symbol ||
          hoveredSectorRef.current !== ((hovered.data.sector ?? "").trim() || null);

        hoveredNodeRef.current = hovered;
        hoveredSectorRef.current = ((hovered.data.sector ?? "").trim() || null);
        setHoverInfo({ x: event.clientX, y: event.clientY, data: hovered.data });
        if (changed) redraw();
        return;
      }

      const hoveredSectorNode = hitTestGrid(sectorGridRef.current, tx, ty);
      if (hoveredSectorNode) {
        const changed = hoveredNodeRef.current !== null || hoveredSectorRef.current !== hoveredSectorNode.data.name;
        hoveredNodeRef.current = null;
        hoveredSectorRef.current = hoveredSectorNode.data.name;
        setHoverInfo(null);
        if (changed) redraw();
        return;
      }

      const changed = hoveredNodeRef.current !== null || hoveredSectorRef.current !== null;
      hoveredNodeRef.current = null;
      hoveredSectorRef.current = null;
      setHoverInfo(null);
      if (changed) redraw();
    };

    const onMouseLeave = () => {
      dragRef.current.active = false;
      const changed = hoveredNodeRef.current !== null || hoveredSectorRef.current !== null;
      hoveredNodeRef.current = null;
      hoveredSectorRef.current = null;
      setHoverInfo(null);
      if (changed) redraw();
    };

    const onClick = (event: MouseEvent) => {
      if (dragRef.current.moved) {
        dragRef.current.moved = false;
        return;
      }

      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;
      const z = zoomTransformRef.current;
      const tx = (x - z.x) / z.scale;
      const ty = (y - z.y) / z.scale;
      const sectorNode = hitTestGrid(sectorGridRef.current, tx, ty);
      if (!sectorNode) return;
      if (ty > sectorNode.y0 + 18) return;

      const next = sectorNode.data.name;
      setSelectedSector((prev) => (
        prev && prev.trim().toLowerCase() === next.trim().toLowerCase() ? null : next
      ));
      hoveredNodeRef.current = null;
      hoveredSectorRef.current = next;
      setHoverInfo(null);
    };

    canvas.addEventListener("wheel", onWheel, { passive: false });
    canvas.addEventListener("mousedown", onMouseDown);
    window.addEventListener("mouseup", onMouseUp);
    canvas.addEventListener("mousemove", onMouseMove);
    canvas.addEventListener("click", onClick);
    canvas.addEventListener("mouseleave", onMouseLeave);

    return () => {
      canvas.removeEventListener("wheel", onWheel);
      canvas.removeEventListener("mousedown", onMouseDown);
      window.removeEventListener("mouseup", onMouseUp);
      canvas.removeEventListener("mousemove", onMouseMove);
      canvas.removeEventListener("mouseleave", onMouseLeave);
      canvas.removeEventListener("click", onClick);
    };
  }, [hitTestGrid, redraw, showSkeleton]);
  const LEGEND_HEIGHT = 44;
  const SECTOR_HEADER_HEIGHT = 34;
  const panelHeight = Math.max(height - (selectedSector ? SECTOR_HEADER_HEIGHT : 0), 120);

  return (
    <section
      aria-label="Indian stocks canvas heatmap"
      className="mx-auto w-full max-w-[1600px] overflow-hidden rounded-lg border"
      style={{ borderColor: tokens.containerBorder, background: tokens.containerBackground }}
    >
      {selectedSector && (
        <div
          className="flex h-[34px] items-center gap-2 px-3 text-sm"
          style={{
            borderBottom: `1px solid ${tokens.containerBorder}`,
            color: tokens.textColor,
            background: tokens.chartBackground
          }}
        >
          <button
            type="button"
            className="inline-flex items-center gap-1 opacity-90 transition-colors hover:opacity-100"
            onClick={() => {
              setSelectedSector(null);
              hoveredNodeRef.current = null;
              hoveredSectorRef.current = null;
              setHoverInfo(null);
            }}
            onMouseEnter={() => setIsAllHover(true)}
            onMouseLeave={() => setIsAllHover(false)}
            style={{ color: isAllHover ? tokens.hoverOutlineColor : tokens.textColor }}
            aria-label="Back to all sectors"
          >
            <ChevronLeft size={16} strokeWidth={2.5} aria-hidden="true" />
            <span>All</span>
          </button>
          <span className="opacity-60">&bull;</span>
          <span className="font-medium">{selectedSector}</span>
        </div>
      )}
      <div className="flex w-full flex-col h-full">
        <div className="flex flex-col w-full" style={{ height: panelHeight }}>

          {/* HEATMAP AREA */}
          <div
            ref={containerRef}
            className="relative w-full flex-1 overflow-hidden"
          >
            {showSkeleton ? (
              <canvas
                ref={canvasRef}
                className="block h-full w-full transition-opacity duration-300"
                style={{ cursor: "default" }}
              />
            ) : displayRows.length === 0 ? (
              <HeatmapEmptyState
                title="Heatmap data is loading"
                description="Live NSE snapshots have not arrived yet. The chart will appear automatically once the first batch is received."
                icon="waiting"
                tokens={tokens}
              />
            ) : visibleRows.length === 0 ? (
              <HeatmapEmptyState
                title="No stocks match current filters"
                description="Your legend selections are hiding all tiles. Clear filters to restore the full market view."
                icon="filtered"
                tokens={tokens}
                actionLabel="Clear filters"
                onAction={() => setExcludedLegendBins(new Set())}
              />
            ) : (
              <canvas
                ref={canvasRef}
                className="block w-full h-full"
                style={{ cursor: "pointer" }}
              />
            )}

            {/* Tooltip stays above */}
            {hoverInfo && !showSkeleton && visibleRows.length > 0 && (
              <div className="pointer-events-none absolute bottom-5 left-1/2 z-[1000] -translate-x-1/2">
                <div
                  className="flex items-center gap-6 rounded-xl border px-6 py-4 shadow-[0_8px_24px_rgba(0,0,0,0.4)]"
                  style={{
                    minWidth: 280,
                    borderColor: tokens.tooltipBorder,
                    background: tokens.tooltipBackground,
                    color: tokens.tooltipText
                  }}
                >
                  <div className="flex items-center gap-3">
                    <StockLogo symbol={hoverInfo.data.symbol} instrumentId={hoverInfo.data.instrumentId} theme={theme} background={tokens.tooltipAvatarBackground} />
                    <div className="text-sm font-semibold">{hoverInfo.data.symbol}</div>
                  </div>
                  <div className="text-sm">
                    <div className="font-semibold">
                      &#8377; {Number.isFinite(hoverInfo.data.last) ? hoverInfo.data.last.toFixed(2) : "-"}
                    </div>
                    <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>PRICE</div>
                  </div>
                  <div className="text-sm">
                    <div className="font-semibold">{Number.isFinite(hoverInfo.data.value) ? hoverInfo.data.value.toFixed(2) : "-"}</div>
                    <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>SIZE WEIGHT</div>
                  </div>
                  <div className="text-sm">
                    <div className={hoverInfo.data.changePct >= 0 ? "text-green-500 font-semibold" : "text-red-500 font-semibold"}>
                      {formatPct(hoverInfo.data.changePct)}
                    </div>
                    <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>CHANGE %</div>
                  </div>
                </div>
              </div>
            )}
          </div>

          {/* FIXED LEGEND */}
          <div
            className="w-full shrink-0 px-3 py-2 border-t"
            style={{
              height: LEGEND_HEIGHT,
              background: tokens.chartBackground,
              borderColor: tokens.containerBorder
            }}
          >
            {showSkeleton ? (
              <div className="w-[360px] max-w-[62%] animate-pulse" data-bins={bins}>
                <div className="flex justify-between">
                  {values.map((_, i) => (
                    <span
                      key={i}
                      className="h-[11px] w-[32px] rounded"
                      style={{ background: theme === "dark" ? "#2A2E39" : "#d1d5db" }}
                    />
                  ))}
                </div>

                <div className="mt-[6px] flex h-[6px] w-full gap-[2px]">
                  {values.map((_, i) => (
                    <span
                      key={i}
                      className={i === 0 ? "flex-1 rounded-l-[2px]" : i === values.length - 1 ? "flex-1 rounded-r-[2px]" : "flex-1"}
                      style={{
                        background: tokens.neutralTileColor,
                        opacity: 0.55
                      }}
                    />
                  ))}
                </div>
              </div>
            ) : (
              <div className="w-[360px] max-w-[62%]" data-bins={bins}>
                <div
                  className="flex justify-between text-[11px]"
                  style={{ color: theme === "dark" ? "#B2B5BE" : "#787b86" }}
                >
                  {values.map((val, i) => (
                    <button
                      key={i}
                      type="button"
                      onClick={() => toggleLegendBin(i)}
                      className="transition-opacity"
                      style={{ opacity: excludedLegendBins.has(i) ? 0.35 : 1 }}
                    >
                      {formatLegendValue(val)}
                    </button>
                  ))}
                </div>

                <div className="mt-[6px] flex h-[6px] w-full gap-[2px]">
                  {values.map((val, i) => (
                    <button
                      key={i}
                      type="button"
                      onClick={() => toggleLegendBin(i)}
                      className={i === 0 ? "flex-1 rounded-l-[2px] transition-opacity" : i === values.length - 1 ? "flex-1 rounded-r-[2px] transition-opacity" : "flex-1 transition-opacity"}
                      style={{
                        background: getTileFill(val, undefined, "#2A2E39", minScale, maxScale),
                        opacity: excludedLegendBins.has(i) ? 0.35 : 1
                      }}
                      aria-label={`Toggle legend segment ${formatLegendValue(val)}`}
                    />
                  ))}
                </div>
              </div>
            )}
          </div>
        </div>
      </div>
    </section>
  );
}












