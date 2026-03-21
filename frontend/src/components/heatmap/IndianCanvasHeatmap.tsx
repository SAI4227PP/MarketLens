"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";
import {
  type IndianStockHeatmapPoint,
  resolveSizeWeight,
  useNseHeatmapStream
} from "./canvas/heatmapStream";
import {
  buildTreemap,
  type HeatmapCanvasNode,
  type HeatmapCanvasPoint,
  type HeatmapSectorNode
} from "./canvas/treemap";
import { drawHeatmap, type DrawCache } from "./canvas/draw";
import { ChevronLeft } from "lucide-react";

interface IndianCanvasHeatmapProps {
  height?: number;
  data?: IndianStockHeatmapPoint[];
}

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
    sectorHoverFillColor: "rgba(59,130,246,0.08)"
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
    sectorHoverFillColor: "rgba(37,99,235,0.08)"
  }
};

function formatPct(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function getLogoUrl(symbol: string, theme: "light" | "dark") {
  return `https://trackeatfit.me/logos/${encodeURIComponent(symbol)}-${theme}.png`;
}

function StockLogo({
  symbol,
  theme,
  background
}: {
  symbol: string;
  theme: "dark" | "light";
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

export function IndianCanvasHeatmap({ height = 590, data }: IndianCanvasHeatmapProps) {
  const { theme } = useTheme();
  const tokens = TOKENS[theme];

  const useExternalData = !!(data && data.length > 0);
  const { livePoints } = useNseHeatmapStream(!useExternalData);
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

  const previousSizeRef = useRef<{ width: number; height: number }>({ width: 0, height: 0 });
  const previousSymbolsRef = useRef<string>("");

  const [size, setSize] = useState({ width: 0, height });
  const [hoverInfo, setHoverInfo] = useState<{ x: number; y: number; data: HeatmapCanvasPoint } | null>(null);
  const [selectedSector, setSelectedSector] = useState<string | null>(null);
  const [isAllHover, setIsAllHover] = useState(false);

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

  const focusedRows = useMemo(() => {
    if (!selectedSector) return renderRows;
    const key = selectedSector.trim().toLowerCase();
    return renderRows.filter((row) => (row.sector ?? "").trim().toLowerCase() === key);
  }, [renderRows, selectedSector]);

  useEffect(() => {
    const symbols = Array.from(new Set(renderRows.map((row) => row.symbol).filter(Boolean)));
    let cancelled = false;

    for (const symbol of symbols) {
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
      img.src = getLogoUrl(symbol, theme);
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
  const rebuildLayout = useCallback(() => {
    if (size.width <= 0 || size.height <= 0) return;
    const tree = buildTreemap(focusedRows, size.width, size.height);
    nodesRef.current = tree.leafNodes;
    sectorsRef.current = tree.sectorNodes;
    nodeGridRef.current = buildGrid(tree.leafNodes);
    sectorGridRef.current = buildGrid(tree.sectorNodes);
    previousSizeRef.current = { width: size.width, height: size.height };
    previousSymbolsRef.current = focusedRows.map((row) => row.symbol).join("|");
  }, [buildGrid, focusedRows, size.height, size.width]);

  const redraw = useCallback(() => {
    const ctx = syncCanvasSize(size.width, size.height);
    if (!ctx) return;

    if (nodesRef.current.length === 0 && focusedRows.length > 0) {
      rebuildLayout();
    }

    const forceFullRedraw = true;
    ctx.fillStyle = tokens.chartBackground;
    ctx.fillRect(0, 0, size.width, size.height);

    drawCacheRef.current = drawHeatmap(ctx, nodesRef.current, {
      hoveredSymbol: hoveredNodeRef.current?.data.symbol ?? null,
      hoveredSector: hoveredSectorRef.current,
      previousCache: drawCacheRef.current,
      forceFullRedraw,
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
      backgroundColor: tokens.chartBackground
    });
  }, [
    rebuildLayout,
    focusedRows.length,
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
    tokens.sectorHoverFillColor
  ]);

  useEffect(() => {
    if (!selectedSector) return;
    const key = selectedSector.trim().toLowerCase();
    const exists = renderRows.some((row) => (row.sector ?? "").trim().toLowerCase() === key);
    if (!exists) setSelectedSector(null);
  }, [renderRows, selectedSector]);

  useEffect(() => {
    const host = containerRef.current;
    if (!host) return;

    const updateSize = () => {
      const width = Math.max(Math.floor(host.clientWidth), 1);
      setSize({ width, height });
    };

    updateSize();
    const observer = new ResizeObserver(updateSize);
    observer.observe(host);

    return () => observer.disconnect();
  }, [height]);

  useEffect(() => {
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
  }, [rebuildLayout, redraw, logoVersion]);
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const onMouseMove = (event: MouseEvent) => {
      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;

      if (!nodesRef.current.length) return;

      const hovered = hitTestGrid(nodeGridRef.current, x, y);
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

      const hoveredSectorNode = hitTestGrid(sectorGridRef.current, x, y);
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
      const changed = hoveredNodeRef.current !== null || hoveredSectorRef.current !== null;
      hoveredNodeRef.current = null;
      hoveredSectorRef.current = null;
      setHoverInfo(null);
      if (changed) redraw();
    };

    const onClick = (event: MouseEvent) => {
      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;
      const sectorNode = hitTestGrid(sectorGridRef.current, x, y);
      if (!sectorNode) return;
      if (y > sectorNode.y0 + 18) return;

      const next = sectorNode.data.name;
      setSelectedSector((prev) => (
        prev && prev.trim().toLowerCase() === next.trim().toLowerCase() ? null : next
      ));
      hoveredNodeRef.current = null;
      hoveredSectorRef.current = next;
      setHoverInfo(null);
    };

    canvas.addEventListener("mousemove", onMouseMove);
    canvas.addEventListener("click", onClick);
    canvas.addEventListener("mouseleave", onMouseLeave);

    return () => {
      canvas.removeEventListener("mousemove", onMouseMove);
      canvas.removeEventListener("mouseleave", onMouseLeave);
      canvas.removeEventListener("click", onClick);
    };
  }, [hitTestGrid, redraw]);

  const hoverCardPosition = useMemo(() => {
    if (!hoverInfo) return null;

    const CARD_WIDTH = 200;
    const CARD_HEIGHT = 120;
    const OFFSET = 12;

    let left = hoverInfo.x + OFFSET;
    let top = hoverInfo.y + OFFSET;

    if (typeof window !== "undefined") {
      if (left + CARD_WIDTH > window.innerWidth) left = hoverInfo.x - CARD_WIDTH;
      if (top + CARD_HEIGHT > window.innerHeight) top = hoverInfo.y - CARD_HEIGHT;
      left = Math.max(8, left);
      top = Math.max(8, top);
    }

    return { left, top };
  }, [hoverInfo]);

  const chartAreaHeight = selectedSector ? Math.max(height - 34, 120) : height;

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
            onClick={() => setSelectedSector(null)}
            onMouseEnter={() => setIsAllHover(true)}
            onMouseLeave={() => setIsAllHover(false)}
            style={{ color: isAllHover ? tokens.hoverOutlineColor : tokens.textColor }}
            aria-label="Back to all sectors"
          >
            <ChevronLeft size={16} strokeWidth={2.5} aria-hidden="true" />
            <span>All</span>
          </button>
          <span className="opacity-60">•</span>
          <span className="font-medium">{selectedSector}</span>
        </div>
      )}


      <div ref={containerRef} className="relative w-full" style={{ height: chartAreaHeight }}>
        {focusedRows.length === 0 ? (
          <div className="grid h-full place-items-center text-[13px]" style={{ color: tokens.emptyText }}>
            Waiting for live NSE heatmap data...
          </div>
        ) : (
          <canvas ref={canvasRef} className="block h-full w-full" style={{ cursor: "pointer" }} />
        )}

        {hoverInfo && (
          <div
            className="pointer-events-none absolute bottom-5 left-1/2 z-[1000] flex items-center gap-6 rounded-xl border px-6 py-4 shadow-[0_8px_24px_rgba(0,0,0,0.4)]"
            style={{
              transform: "translateX(-50%)",
              minWidth: 280,
              borderColor: tokens.tooltipBorder,
              background: tokens.tooltipBackground,
              color: tokens.tooltipText
            }}
          >
            <div className="flex items-center gap-3">
              <StockLogo symbol={hoverInfo.data.symbol} theme={theme} background={tokens.tooltipAvatarBackground} />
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
        )}
      </div>
    </section>
  );
}






