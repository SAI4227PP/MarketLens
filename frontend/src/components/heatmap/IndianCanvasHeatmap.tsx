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
    chartBackground: "#131722",
    neutralTileColor: "#2A2E39",
    textColor: "#ffffff",
    sectorHeaderBg: "#0d111a",
    sectorBorderColor: "#000000",
    sectorTextColor: "#d1d4dc",
    tileBorderColor: "#000000"
  },
  light: {
    containerBackground: "#ffffff",
    containerBorder: "#e0e3eb",
    emptyText: "#6b7280",
    tooltipBackground: "#ffffff",
    tooltipBorder: "#e0e3eb",
    tooltipText: "#131722",
    tooltipMuted: "rgba(120,123,134,0.9)",
    chartBackground: "#ffffff",
    neutralTileColor: "#e9ecef",
    textColor: "#131722",
    sectorHeaderBg: "#f3f4f6",
    sectorBorderColor: "#d1d5db",
    sectorTextColor: "#111827",
    tileBorderColor: "#ffffff"
  }
};

function formatPct(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function getLogoUrl(symbol: string, theme: "light" | "dark") {
  return `https://trackeatfit.me/logos/${encodeURIComponent(symbol)}-${theme}.png`;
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

  const previousSizeRef = useRef<{ width: number; height: number }>({ width: 0, height: 0 });
  const previousSymbolsRef = useRef<string>("");

  const [size, setSize] = useState({ width: 0, height });
  const [hoveredSymbol, setHoveredSymbol] = useState<string | null>(null);
  const [hoveredData, setHoveredData] = useState<HeatmapCanvasPoint | null>(null);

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
    const canvas = canvasRef.current;
    if (!canvas) return;

    const onMouseMove = (event: MouseEvent) => {
      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const y = event.clientY - rect.top;

      const hovered = nodesRef.current.find(
        (node) => x >= node.x0 && x <= node.x1 && y >= node.y0 && y <= node.y1
      );

      if (!hovered) {
        if (hoveredSymbol !== null) {
          setHoveredSymbol(null);
          setHoveredData(null);
        }
        return;
      }

      const nextSymbol = hovered.data.symbol;
      if (nextSymbol !== hoveredSymbol) {
        setHoveredSymbol(nextSymbol);
        setHoveredData(hovered.data);
      }
    };

    const onMouseLeave = () => {
      setHoveredSymbol(null);
      setHoveredData(null);
    };

    canvas.addEventListener("mousemove", onMouseMove);
    canvas.addEventListener("mouseleave", onMouseLeave);

    return () => {
      canvas.removeEventListener("mousemove", onMouseMove);
      canvas.removeEventListener("mouseleave", onMouseLeave);
    };
  }, [hoveredSymbol]);

  useEffect(() => {
    const exists = hoveredSymbol && renderRows.some((row) => row.symbol === hoveredSymbol);
    if (!exists) {
      setHoveredSymbol(null);
      setHoveredData(null);
    }
  }, [hoveredSymbol, renderRows]);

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
          <canvas ref={canvasRef} className="block h-full w-full" />
        )}

        {hoveredData && (
          <div
            className="pointer-events-none absolute bottom-5 left-1/2 z-[1000] flex items-center gap-5 rounded-xl border px-4 py-2 shadow-[0_6px_30px_rgba(0,0,0,0.35)]"
            style={{
              transform: "translateX(-50%)",
              borderColor: tokens.tooltipBorder,
              background: tokens.tooltipBackground,
              color: tokens.tooltipText
            }}
          >
            <div className="text-sm font-semibold">{hoveredData.symbol}</div>
            <div className="text-sm">
              <div className="font-semibold">INR {Number.isFinite(hoveredData.last) ? hoveredData.last.toFixed(2) : "-"}</div>
              <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>PRICE</div>
            </div>
            <div className="text-sm">
              <div className="font-semibold">{Number.isFinite(hoveredData.value) ? hoveredData.value.toFixed(2) : "-"}</div>
              <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>SIZE WEIGHT</div>
            </div>
            <div className="text-sm">
              <div className={hoveredData.changePct >= 0 ? "text-green-500 font-semibold" : "text-red-500 font-semibold"}>
                {formatPct(hoveredData.changePct)}
              </div>
              <div className="text-[10px]" style={{ color: tokens.tooltipMuted }}>CHANGE %</div>
            </div>
          </div>
        )}
      </div>
    </section>
  );
}


