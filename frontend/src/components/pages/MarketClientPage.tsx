"use client";

import { useMemo, useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { TradingViewWidget, type TradingMarket } from "@/components/tradingview/TradingViewWidget";
import { MultiChartGrid } from "@/components/charts/MultiChartGrid";
import { endpoints } from "@/lib/api/endpoints";
import { toChartData } from "@/lib/utils/format";

const marketDefaults: Record<TradingMarket, { symbol: string; note: string; exchange: string }> = {
  US: { symbol: "AAPL", note: "US cash equity routing", exchange: "NASDAQ" },
  INDIA_NSE: { symbol: "RELIANCE", note: "India NSE routing", exchange: "NSE" },
  INDIA_BSE: { symbol: "500325", note: "India BSE routing", exchange: "BSE" },
  CRYPTO: { symbol: "BTCUSDT", note: "Crypto venue routing", exchange: "CRYPTO" }
};

const mixedWatchlist = [
  "NASDAQ:AAPL",
  "NASDAQ:MSFT",
  "NSE:RELIANCE",
  "NSE:TCS",
  "BSE:500325",
  "BINANCE:BTCUSDT",
  "BINANCE:ETHUSDT"
];

const presets: Array<{ market: TradingMarket; symbol: string; label: string }> = [
  { market: "US", symbol: "NVDA", label: "US Momentum" },
  { market: "INDIA_NSE", symbol: "RELIANCE", label: "India Large Cap" },
  { market: "CRYPTO", symbol: "BTCUSDT", label: "Crypto Benchmark" }
];

export function MarketClientPage() {
  const [market, setMarket] = useState<TradingMarket>("US");
  const [symbol, setSymbol] = useState("AAPL");
  const [cryptoExchange, setCryptoExchange] = useState("BINANCE");
  const [interval, setInterval] = useState("60");
  const [alpha, setAlpha] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const chartData = useMemo(() => {
    if (Array.isArray(alpha)) return toChartData(alpha);
    if (alpha && typeof alpha === "object") {
      const rec = alpha as Record<string, unknown>;
      const list = Array.isArray(rec.signals) ? rec.signals : Array.isArray(rec.data) ? rec.data : null;
      return toChartData(list);
    }
    return toChartData(null);
  }, [alpha]);

  const switchMarket = (nextMarket: TradingMarket, nextSymbol?: string) => {
    setMarket(nextMarket);
    setSymbol(nextSymbol ?? marketDefaults[nextMarket].symbol);
    setError("");
    setAlpha(null);
  };

  const runAlpha = async () => {
    setLoading(true);
    setError("");

    try {
      if (market === "CRYPTO") {
        setError("Alpha engine is equity-focused currently. Terminal remains fully active for crypto.");
        setAlpha(null);
        return;
      }

      const exchange = marketDefaults[market].exchange;
      const data = await endpoints.alphaSignals(symbol.trim().toUpperCase(), exchange);
      setAlpha(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load alpha signals");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="page-stack">
      <Topbar
        title="Execution Terminal"
        subtitle="Institutional chart + signal surface for cross-market trade workflow"
        right={<span className="badge"><span className="badge-dot live" /> Execution Ready</span>}
      />

      <section className="market-terminal-ribbon">
        <div className="market-terminal-chip"><span>Market</span><strong>{market.replace("_", " ")}</strong></div>
        <div className="market-terminal-chip"><span>Symbol</span><strong>{symbol.toUpperCase()}</strong></div>
        <div className="market-terminal-chip"><span>Interval</span><strong>{interval}</strong></div>
        <div className="market-terminal-chip"><span>Venue</span><strong>{market === "CRYPTO" ? cryptoExchange : marketDefaults[market].exchange}</strong></div>
      </section>

      <div className="grid">
        <section className="col-12 panel market-control-panel">
          <div className="market-control-head">
            <h3>Terminal Controls</h3>
            <span className="badge">{marketDefaults[market].note}</span>
          </div>

          <div className="control-row">
            <select className="select" value={market} onChange={(e) => switchMarket(e.target.value as TradingMarket)}>
              <option value="US">US</option>
              <option value="INDIA_NSE">India NSE</option>
              <option value="INDIA_BSE">India BSE</option>
              <option value="CRYPTO">Crypto</option>
            </select>

            <input className="input" value={symbol} onChange={(e) => setSymbol(e.target.value)} placeholder={marketDefaults[market].symbol} />

            {market === "CRYPTO" ? (
              <select className="select" value={cryptoExchange} onChange={(e) => setCryptoExchange(e.target.value)}>
                <option value="BINANCE">BINANCE</option>
                <option value="BYBIT">BYBIT</option>
                <option value="COINBASE">COINBASE</option>
                <option value="KRAKEN">KRAKEN</option>
              </select>
            ) : null}

            <select className="select" value={interval} onChange={(e) => setInterval(e.target.value)}>
              <option value="5">5m</option>
              <option value="15">15m</option>
              <option value="60">1h</option>
              <option value="240">4h</option>
              <option value="D">1D</option>
              <option value="W">1W</option>
            </select>

            <button className="button" onClick={runAlpha} disabled={loading}>
              {loading ? "Running" : "Run Alpha"}
            </button>

            {error ? <span className="badge">{error}</span> : null}
          </div>

          <div className="market-preset-row">
            {presets.map((preset) => (
              <button
                key={preset.label}
                className="market-preset"
                onClick={() => switchMarket(preset.market, preset.symbol)}
              >
                {preset.label}
              </button>
            ))}
          </div>
        </section>

        <section className="col-9 panel">
          <h3>Primary Chart</h3>
          <TradingViewWidget
            symbol={symbol}
            market={market}
            interval={interval}
            cryptoExchange={cryptoExchange}
            watchlist={mixedWatchlist}
          />
        </section>

        <section className="col-3 panel market-watchlist-panel">
          <h3>Desk Watchlist</h3>
          <div className="market-watchlist-scroll">
            {mixedWatchlist.map((item) => (
              <div key={item} className="market-watch-row">{item}</div>
            ))}
          </div>
        </section>
      </div>

      <MultiChartGrid data={chartData} />

      <Panel title="Alpha Engine Output">
        <JsonPreview data={alpha} />
      </Panel>
    </div>
  );
}
