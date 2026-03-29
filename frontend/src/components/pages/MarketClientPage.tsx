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
    <div className="flex flex-col gap-3.5">
      <Topbar
        title="Execution Terminal"
        subtitle="Institutional chart + signal surface for cross-market trade workflow"
        right={<span className="inline-flex items-center gap-1.5 rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)"><span className="h-2 w-2 rounded-full bg-(--primary) animate-pulse" /> Execution Ready</span>}
      />

      <section className="mb-3 grid grid-cols-2 gap-2.5 rounded-xl border border-[#cfe0d8] bg-linear-to-br from-[#f5faf7] to-white p-2.5 lg:grid-cols-4">
        <div className="rounded-[10px] border border-[#d9e5df] bg-white p-2.5">
          <span className="text-[0.7rem] uppercase tracking-[0.04em] text-[#607a73]">Market</span>
          <strong className="mt-0.5 block text-[0.95rem] text-[#183d34]">{market.replace("_", " ")}</strong>
        </div>
        <div className="rounded-[10px] border border-[#d9e5df] bg-white p-2.5">
          <span className="text-[0.7rem] uppercase tracking-[0.04em] text-[#607a73]">Symbol</span>
          <strong className="mt-0.5 block text-[0.95rem] text-[#183d34]">{symbol.toUpperCase()}</strong>
        </div>
        <div className="rounded-[10px] border border-[#d9e5df] bg-white p-2.5">
          <span className="text-[0.7rem] uppercase tracking-[0.04em] text-[#607a73]">Interval</span>
          <strong className="mt-0.5 block text-[0.95rem] text-[#183d34]">{interval}</strong>
        </div>
        <div className="rounded-[10px] border border-[#d9e5df] bg-white p-2.5">
          <span className="text-[0.7rem] uppercase tracking-[0.04em] text-[#607a73]">Venue</span>
          <strong className="mt-0.5 block text-[0.95rem] text-[#183d34]">{market === "CRYPTO" ? cryptoExchange : marketDefaults[market].exchange}</strong>
        </div>
      </section>

      <div className="grid grid-cols-12 gap-3.5">
        <section className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow)">
          <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
            <h3 className="font-['Space_Grotesk',sans-serif] text-[1.02rem] font-bold">Terminal Controls</h3>
            <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{marketDefaults[market].note}</span>
          </div>

          <div className="mb-2.5 flex flex-wrap gap-2">
            <select className="rounded-md border border-(--border) bg-white px-2.5 py-2" value={market} onChange={(e) => switchMarket(e.target.value as TradingMarket)}>
              <option value="US">US</option>
              <option value="INDIA_NSE">India NSE</option>
              <option value="INDIA_BSE">India BSE</option>
              <option value="CRYPTO">Crypto</option>
            </select>

            <input className="rounded-md border border-(--border) bg-white px-2.5 py-2" value={symbol} onChange={(e) => setSymbol(e.target.value)} placeholder={marketDefaults[market].symbol} />

            {market === "CRYPTO" ? (
              <select className="rounded-md border border-(--border) bg-white px-2.5 py-2" value={cryptoExchange} onChange={(e) => setCryptoExchange(e.target.value)}>
                <option value="BINANCE">BINANCE</option>
                <option value="BYBIT">BYBIT</option>
                <option value="COINBASE">COINBASE</option>
                <option value="KRAKEN">KRAKEN</option>
              </select>
            ) : null}

            <select className="rounded-md border border-(--border) bg-white px-2.5 py-2" value={interval} onChange={(e) => setInterval(e.target.value)}>
              <option value="5">5m</option>
              <option value="15">15m</option>
              <option value="60">1h</option>
              <option value="240">4h</option>
              <option value="D">1D</option>
              <option value="W">1W</option>
            </select>

            <button className="rounded-md bg-(--primary) px-3 py-2 text-white transition hover:brightness-105 disabled:cursor-not-allowed disabled:opacity-60" onClick={runAlpha} disabled={loading}>
              {loading ? "Running" : "Run Alpha"}
            </button>

            {error ? <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</span> : null}
          </div>

          <div className="flex flex-wrap gap-2">
            {presets.map((preset) => (
              <button
                key={preset.label}
                className="rounded-full border border-[#c6d8d0] bg-white px-2.5 py-1.5 text-[0.8rem] text-[#1c5548] transition hover:bg-[#ebf5f1]"
                onClick={() => switchMarket(preset.market, preset.symbol)}
              >
                {preset.label}
              </button>
            ))}
          </div>
        </section>

        <section className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-9">
          <h3 className="mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.02rem] font-bold">Primary Chart</h3>
          <TradingViewWidget
            symbol={symbol}
            market={market}
            interval={interval}
            cryptoExchange={cryptoExchange}
            watchlist={mixedWatchlist}
          />
        </section>

        <section className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-3">
          <h3 className="mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.02rem] font-bold">Desk Watchlist</h3>
          <div className="max-h-[400px] overflow-auto rounded-[10px] border border-[#d9e6e1] bg-[#f9fcfb]">
            {mixedWatchlist.map((item) => (
              <div key={item} className="border-b border-[#e4eeea] px-2.5 py-[9px] font-mono text-[0.78rem] text-[#30584f] last:border-b-0">{item}</div>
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
