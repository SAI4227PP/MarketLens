"use client";

import { useEffect, useId, useMemo, useRef } from "react";
import { useTheme } from "@/components/theme/ThemeProvider";

declare global {
  interface Window {
    TradingView?: {
      widget: new (config: Record<string, unknown>) => unknown;
    };
  }
}

export type TradingMarket = "US" | "INDIA_NSE" | "INDIA_BSE" | "CRYPTO";

interface TradingViewWidgetProps {
  symbol: string;
  market?: TradingMarket;
  interval?: string;
  cryptoExchange?: string;
  watchlist?: string[];
  height?: number;
  hideTopToolbar?: boolean;
  hideLegend?: boolean;
}

function normalizeSymbol(symbol: string, market: TradingMarket, cryptoExchange: string) {
  const raw = symbol.trim().toUpperCase().replaceAll(" ", "");
  if (!raw) return "NASDAQ:AAPL";
  if (raw.includes(":")) return raw;

  if (market === "INDIA_NSE") return `NSE:${raw}`;
  if (market === "INDIA_BSE") return `BSE:${raw}`;

  if (market === "CRYPTO") {
    const compact = raw.replaceAll("/", "").replaceAll("-", "");
    return `${cryptoExchange.toUpperCase()}:${compact}`;
  }

  return `NASDAQ:${raw}`;
}

export function TradingViewWidget({
  symbol,
  market = "US",
  interval = "60",
  cryptoExchange = "BINANCE",
  watchlist,
  height = 420,
  hideTopToolbar = false,
  hideLegend = false
}: TradingViewWidgetProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const uid = useId().replaceAll(":", "_");
  const containerId = `tv_chart_container_${uid}`;
  const { theme } = useTheme();

  const resolvedSymbol = useMemo(
    () => normalizeSymbol(symbol, market, cryptoExchange),
    [symbol, market, cryptoExchange]
  );

  useEffect(() => {
    const element = containerRef.current;
    if (!element) return;

    const renderWidget = () => {
      if (!window.TradingView) return;
      element.innerHTML = "";
      new window.TradingView.widget({
        autosize: true,
        symbol: resolvedSymbol,
        interval,
        timezone: "Etc/UTC",
        theme,
        style: "1",
        locale: "en",
        toolbar_bg: theme === "dark" ? "#121b27" : "#f1f6f4",
        enable_publishing: false,
        hide_top_toolbar: hideTopToolbar,
        hide_legend: hideLegend,
        save_image: false,
        watchlist,
        container_id: containerId
      });
    };

    if (!document.getElementById("tradingview-widget-script")) {
      const script = document.createElement("script");
      script.id = "tradingview-widget-script";
      script.src = "https://s3.tradingview.com/tv.js";
      script.async = true;
      script.onload = renderWidget;
      document.body.appendChild(script);
    } else {
      renderWidget();
    }
  }, [resolvedSymbol, interval, watchlist, containerId, hideTopToolbar, hideLegend, theme]);

  return <div id={containerId} ref={containerRef} style={{ height, width: "100%" }} />;
}
