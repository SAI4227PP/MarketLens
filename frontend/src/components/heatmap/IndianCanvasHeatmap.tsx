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
  sectorBorderColor: string;
  sectorTextColor: string;
  tileBorderColor: string;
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
    sectorBorderColor: "#000000",
    sectorTextColor: "#d1d4dc",
    tileBorderColor: "#1e293b"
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
    sectorBorderColor: "#d1d5db",
    sectorTextColor: "#111827",
    tileBorderColor: "#1e293b"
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
  const drawCacheRef = useRef<DrawCache>(new Map());
  const rafRef = useRef<number | null>(null);
  const hoverMoveRafRef = useRef<number | null>(null);

  const previousSizeRef = useRef<{ width: number; height: number }>({ width: 0, height: 0 });
  const previousSymbolsRef = useRef<string>("");

  const [size, setSize] = useState({ width: 0, height });
  const [hoveredSymbol, setHoveredSymbol] = useState<string | null>(null);
  const [hoveredSector, setHoveredSector] = useState<string | null>(null);
  const [hoverInfo, setHoverInfo] = useState<{ x: number; y: number; data: HeatmapCanvasPoint } | null>(null);
  const hoveredDataRef = useRef<HeatmapCanvasPoint | null>(null);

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

  const redraw = useCallback(() => {
    const ctx = syncCanvasSize(size.width, size.height);
    if (!ctx) return;

    const tree = buildTreemap(renderRows, size.width, size.height);
    nodesRef.current = tree.leafNodes;
    sectorsRef.current = tree.sectorNodes;

    const currentSymbols = renderRows.map((row) => row.symbol).join("|");

    // Full redraw avoids tile-hole artifacts from incremental clearRect updates.
    const forceFullRedraw = true;
    ctx.fillStyle = tokens.chartBackground;
    ctx.fillRect(0, 0, size.width, size.height);

    drawCacheRef.current = drawHeatmap(ctx, tree.leafNodes, {
      hoveredSymbol,
      hoveredSector,
      previousCache: drawCacheRef.current,
      forceFullRedraw,
      textColor: tokens.textColor,
      neutralColor: tokens.neutralTileColor,
      logoImages: logoImagesRef.current,
      logoTheme: theme,
      sectorNodes: tree.sectorNodes,
      sectorHeaderBg: tokens.sectorHeaderBg,
      sectorBorderColor: tokens.sectorBorderColor,
      sectorTextColor: tokens.sectorTextColor,
      tileBorderColor: tokens.tileBorderColor
    });

    previousSizeRef.current = { width: size.width, height: size.height };
    previousSymbolsRef.current = currentSymbols;
  }, [
    hoveredSymbol,
    hoveredSector,
    renderRows,
    size.height,
    size.width,
    syncCanvasSize,
    theme,
    tokens.chartBackground,
    tokens.neutralTileColor,
    tokens.sectorBorderColor,
    tokens.sectorHeaderBg,
    tokens.sectorTextColor,
    tokens.textColor,
    tokens.tileBorderColor
  ]);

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
  }, [redraw, logoVersion]);
  useEffect(() => {
    redraw();
  }, [hoveredSymbol, hoveredSector, redraw]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const onMouseMove = (event: MouseEvent) => {
      const rect = canvas.getBoundingClientRect();

      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;

      console.log("nodes:", nodesRef.current.length);
      if (!nodesRef.current.length) return;

      if (hoverMoveRafRef.current !== null) {
        cancelAnimationFrame(hoverMoveRafRef.current);
      }

      hoverMoveRafRef.current = requestAnimationFrame(() => {
        hoverMoveRafRef.current = null;

        const hovered = nodesRef.current.find(
          (node) => x >= node.x0 && x <= node.x1 && y >= node.y0 && y <= node.y1
        );

        if (hovered) {
          setHoveredSymbol(hovered.data.symbol);
          setHoveredSector(hovered.data.sector ?? null);
          hoveredDataRef.current = hovered.data;

          setHoverInfo({
            x: event.clientX,
            y: event.clientY,
            data: hovered.data
          });

          return;
        }

        // sector hover ONLY if no stock hover
        const hoveredSectorNode = sectorsRef.current.find(
          (sector) =>
            x >= sector.x0 &&
            x <= sector.x1 &&
            y >= sector.y0 &&
            y <= sector.y1
        );

        if (hoveredSectorNode) {
          setHoveredSymbol(null);
          setHoveredSector(hoveredSectorNode.data.name);
          hoveredDataRef.current = null;
          setHoverInfo(null);
          return;
        }

        // reset
        setHoveredSymbol(null);
        setHoveredSector(null);
        hoveredDataRef.current = null;
        setHoverInfo(null);
      });
    };
    const onMouseLeave = () => {
      if (hoverMoveRafRef.current !== null) {
        cancelAnimationFrame(hoverMoveRafRef.current);
        hoverMoveRafRef.current = null;
      }
      setHoveredSymbol(null);
      setHoveredSector(null);
      hoveredDataRef.current = null;
      setHoverInfo(null);
    };

    canvas.addEventListener("mousemove", onMouseMove);
    canvas.addEventListener("mouseleave", onMouseLeave);

    return () => {
      if (hoverMoveRafRef.current !== null) {
        cancelAnimationFrame(hoverMoveRafRef.current);
        hoverMoveRafRef.current = null;
      }
      canvas.removeEventListener("mousemove", onMouseMove);
      canvas.removeEventListener("mouseleave", onMouseLeave);
    };
  }, []);

  useEffect(() => {
    if (!hoveredSymbol) return;

    const exists = renderRows.some((row) => row.symbol === hoveredSymbol);
    if (!exists) {
      setHoveredSymbol(null);
      hoveredDataRef.current = null;
      setHoverInfo(null);
      setHoveredSector(null);
    }
  }, [hoveredSymbol, renderRows]);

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

  return (
    <section
      aria-label="Indian stocks canvas heatmap"
      className="mx-auto w-full max-w-[1600px] overflow-hidden rounded-lg border"
      style={{ borderColor: tokens.containerBorder, background: tokens.containerBackground }}
    >
      <div ref={containerRef} className="relative w-full" style={{ height }}>
        {renderRows.length === 0 ? (
          <div className="grid h-full place-items-center text-[13px]" style={{ color: tokens.emptyText }}>
            Waiting for live NSE heatmap data...
          </div>
        ) : (
          <canvas ref={canvasRef} className="block h-full w-full" style={{ cursor: "pointer" }} />
        )}

        {hoverInfo && hoverCardPosition && (
          <div
            className="pointer-events-none fixed z-[1000] flex items-center gap-6 rounded-xl border px-5 py-3 shadow-[0_8px_24px_rgba(0,0,0,0.4)]"
            style={{
              left: hoverCardPosition.left,
              top: hoverCardPosition.top,
              minWidth: 180,
              transition: "transform 0.08s ease-out",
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

