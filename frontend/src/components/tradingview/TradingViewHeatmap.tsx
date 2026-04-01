"use client";

import { useEffect, useMemo, useRef } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";

type HeatmapMarket = "US" | "INDIA";

interface TradingViewHeatmapProps {
  market?: HeatmapMarket;
  height?: number;
}

const baseHeatmapConfig: Record<HeatmapMarket, Record<string, unknown>> = {
  US: {
    exchanges: ["NASDAQ", "NYSE"],
    dataSource: "SPX500",
    grouping: "sector",
    blockSize: "market_cap_basic",
    blockColor: "change",
    locale: "en",
    symbolUrl: "",
    hasTopBar: false,
    isDataSetEnabled: false,
    isZoomEnabled: true,
    hasSymbolTooltip: true,
    width: "100%",
    height: "100%"
  },
  INDIA: {
    exchanges: ["BSE", "NSE"],
    dataSource: "NIFTY",
    grouping: "sector",
    blockSize: "market_cap_basic",
    blockColor: "change",
    locale: "en",
    symbolUrl: "",
    hasTopBar: false,
    isDataSetEnabled: false,
    isZoomEnabled: true,
    hasSymbolTooltip: true,
    width: "100%",
    height: "100%"
  }
};

type IdleApi = typeof globalThis & {
  requestIdleCallback?: (cb: IdleRequestCallback, options?: IdleRequestOptions) => number;
  cancelIdleCallback?: (id: number) => void;
};

export function TradingViewHeatmap({ market = "US", height = 560 }: TradingViewHeatmapProps) {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const { theme } = useTheme();

  const widgetConfig = useMemo(
    () => ({ ...baseHeatmapConfig[market], colorTheme: theme }),
    [market, theme]
  );

  useEffect(() => {
    const host = hostRef.current;
    if (!host) return;

    let idleId: number | null = null;
    let timeoutId: ReturnType<typeof setTimeout> | null = null;
    let cancelled = false;

    const mountWidget = () => {
      if (cancelled) return;

      host.innerHTML = "";

      const container = document.createElement("div");
      container.className = "tradingview-widget-container";
      container.style.height = "100%";
      container.style.width = "100%";

      const widgetNode = document.createElement("div");
      widgetNode.className = "tradingview-widget-container__widget";
      widgetNode.style.height = "calc(100% - 32px)";
      widgetNode.style.width = "100%";

      const copyright = document.createElement("div");
      copyright.className = "tradingview-widget-copyright";
      copyright.innerHTML =
        '<a href="https://www.tradingview.com/" rel="noopener nofollow" target="_blank"><span class="blue-text">Track all markets on TradingView</span></a>';

      const script = document.createElement("script");
      script.type = "text/javascript";
      script.async = true;
      script.src = "https://s3.tradingview.com/external-embedding/embed-widget-stock-heatmap.js";
      script.innerHTML = JSON.stringify(widgetConfig);

      container.appendChild(widgetNode);
      container.appendChild(copyright);
      container.appendChild(script);
      host.appendChild(container);
    };

    const g = globalThis as IdleApi;
    if (typeof g.requestIdleCallback === "function") {
      idleId = g.requestIdleCallback(() => mountWidget(), { timeout: 700 });
    } else {
      timeoutId = setTimeout(mountWidget, 0);
    }

    return () => {
      cancelled = true;
      if (idleId !== null && typeof g.cancelIdleCallback === "function") {
        g.cancelIdleCallback(idleId);
      }
      if (timeoutId !== null) {
        clearTimeout(timeoutId);
      }
      host.innerHTML = "";
    };
  }, [widgetConfig]);

  return <div ref={hostRef} style={{ width: "100%", height }} />;
}