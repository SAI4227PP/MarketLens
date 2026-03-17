"use client";

import { useMemo, useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { TradingViewWidget } from "@/components/tradingview/TradingViewWidget";
import { TradingViewHeatmap } from "@/components/tradingview/TradingViewHeatmap";

type Sector = "Financial" | "Technology" | "Services";
type HeatmapMarket = "US" | "INDIA";

interface Quote {
  symbol: string;
  name: string;
  price: number;
  change: number;
  pct: number;
  open: number;
  high: number;
  low: number;
  prev: number;
}

const tabSymbols: Record<Sector, string> = {
  Financial: "NYSE:JPM",
  Technology: "NASDAQ:AAPL",
  Services: "NASDAQ:AMZN"
};

const quotesBySector: Record<Sector, Quote[]> = {
  Financial: [
    { symbol: "JPM", name: "JPMorgan Chase", price: 301.42, change: 0.35, pct: 0.12, open: 302.04, high: 302.95, low: 299.73, prev: 301.07 },
    { symbol: "WFC", name: "Wells Fargo", price: 82.18, change: 0.2, pct: 0.24, open: 81.52, high: 82.46, low: 80.9, prev: 81.98 },
    { symbol: "BAC", name: "Bank of America", price: 50.74, change: 0.25, pct: 0.5, open: 50.1, high: 51.02, low: 49.88, prev: 50.49 },
    { symbol: "HSBC", name: "HSBC Holdings", price: 64.47, change: -0.35, pct: -0.54, open: 65.0, high: 65.2, low: 64.2, prev: 64.82 },
    { symbol: "C", name: "Citigroup", price: 96.57, change: -0.25, pct: -0.26, open: 97.1, high: 97.44, low: 96.23, prev: 96.82 },
    { symbol: "MA", name: "Mastercard", price: 595.29, change: 4.81, pct: 0.81, open: 588.7, high: 596.21, low: 587.95, prev: 590.48 }
  ],
  Technology: [
    { symbol: "AAPL", name: "Apple", price: 223.2, change: -0.4, pct: -0.18, open: 224.1, high: 225.0, low: 221.9, prev: 223.6 },
    { symbol: "MSFT", name: "Microsoft", price: 420.17, change: -2.42, pct: -0.58, open: 423.1, high: 424.0, low: 419.2, prev: 422.59 },
    { symbol: "NVDA", name: "NVIDIA", price: 118.4, change: -4.06, pct: -3.32, open: 121.6, high: 122.2, low: 117.3, prev: 122.46 },
    { symbol: "GOOGL", name: "Alphabet", price: 182.7, change: 1.09, pct: 0.6, open: 181.2, high: 183.2, low: 180.8, prev: 181.61 },
    { symbol: "META", name: "Meta", price: 512.3, change: -8.58, pct: -1.65, open: 518.0, high: 520.2, low: 510.1, prev: 520.88 },
    { symbol: "ORCL", name: "Oracle", price: 136.8, change: -8.74, pct: -5.99, open: 140.3, high: 141.0, low: 136.2, prev: 145.54 }
  ],
  Services: [
    { symbol: "AMZN", name: "Amazon", price: 189.2, change: -2.13, pct: -1.12, open: 191.1, high: 191.5, low: 188.6, prev: 191.33 },
    { symbol: "WMT", name: "Walmart", price: 74.85, change: 0.68, pct: 0.91, open: 74.1, high: 75.1, low: 73.9, prev: 74.17 },
    { symbol: "COST", name: "Costco", price: 885.1, change: -1.52, pct: -0.17, open: 887.6, high: 891.0, low: 882.5, prev: 886.62 },
    { symbol: "HD", name: "Home Depot", price: 387.3, change: -0.66, pct: -0.17, open: 388.4, high: 390.8, low: 386.1, prev: 387.96 },
    { symbol: "MCD", name: "McDonalds", price: 296.4, change: 1.42, pct: 0.48, open: 294.2, high: 297.1, low: 293.7, prev: 294.98 },
    { symbol: "DIS", name: "Disney", price: 112.7, change: -0.33, pct: -0.29, open: 113.0, high: 113.6, low: 112.3, prev: 113.03 }
  ]
};

const topStories = [
  "CRM: Salesforce stock steady ahead of earnings season setup.",
  "US index breadth narrows as mega-cap divergence extends.",
  "India banks lead risk-on tone after strong institutional flows.",
  "Bitcoin volatility cools while ETH/BTC spread stabilizes."
];

function fmt(num: number) {
  return num.toFixed(2);
}

function cls(value: number) {
  return value >= 0 ? "pos" : "neg";
}

export function OverviewProfessionalPage() {
  const [sector, setSector] = useState<Sector>("Financial");
  const [heatmapMarket, setHeatmapMarket] = useState<HeatmapMarket>("US");

  const quotes = useMemo(() => quotesBySector[sector], [sector]);

  return (
    <div className="page-stack">
      <Topbar
        title="Overview Dashboard"
        subtitle="Unified market board with sector pulse, heatmap, and stories"
        right={<span className="badge"><span className="badge-dot live" /> Live Board</span>}
      />

      <div className="overview-pro">
        <section className="overview-pro-row main">
          <div className="overview-panel left">
            <div className="overview-panel-title">Market Overview</div>

            <div className="overview-tabs">
              {(["Financial", "Technology", "Services"] as Sector[]).map((item) => (
                <button
                  key={item}
                  className={`overview-tab ${sector === item ? "active" : ""}`}
                  onClick={() => setSector(item)}
                >
                  {item}
                </button>
              ))}
            </div>

            <div className="overview-mini-chart">
              <TradingViewWidget
                symbol={tabSymbols[sector]}
                market="US"
                interval="D"
                height={220}
                hideTopToolbar={true}
                hideLegend={true}
              />
            </div>

            <div className="overview-quote-list">
              {quotes.map((q) => (
                <div key={q.symbol} className="overview-quote-row">
                  <div>
                    <div className="sym">{q.symbol}</div>
                    <div className="name">{q.name}</div>
                  </div>
                  <div className="quote-right">
                    <div className="price">{fmt(q.price)}</div>
                    <div className={`delta ${cls(q.change)}`}>{q.change >= 0 ? "+" : ""}{fmt(q.change)} {q.pct >= 0 ? "+" : ""}{fmt(q.pct)}%</div>
                  </div>
                </div>
              ))}
            </div>
          </div>

          <div className="overview-panel right">
            <div className="overview-panel-head">
              <div className="overview-panel-title">Stock Heatmap</div>
              <div className="overview-tabs slim">
                {(["US", "INDIA"] as HeatmapMarket[]).map((m) => (
                  <button
                    key={m}
                    className={`overview-tab ${heatmapMarket === m ? "active" : ""}`}
                    onClick={() => setHeatmapMarket(m)}
                  >
                    {m}
                  </button>
                ))}
              </div>
            </div>

            <TradingViewHeatmap market={heatmapMarket} height={590} />
          </div>
        </section>

        <section className="overview-pro-row bottom">
          <div className="overview-panel stories">
            <div className="overview-panel-title">Top Stories</div>
            <div className="stories-list">
              {topStories.map((story) => (
                <div key={story} className="story-row">{story}</div>
              ))}
            </div>
          </div>

          <div className="overview-panel table">
            <div className="overview-panel-title">{sector.toUpperCase()} Quotes</div>
            <div className="overview-table-wrap">
              <table className="overview-table">
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Value</th>
                    <th>Change</th>
                    <th>Chg%</th>
                    <th>Open</th>
                    <th>High</th>
                    <th>Low</th>
                    <th>Prev</th>
                  </tr>
                </thead>
                <tbody>
                  {quotes.map((q) => (
                    <tr key={`tbl-${q.symbol}`}>
                      <td>{q.symbol} {q.name}</td>
                      <td>{fmt(q.price)}</td>
                      <td className={cls(q.change)}>{q.change >= 0 ? "+" : ""}{fmt(q.change)}</td>
                      <td className={cls(q.pct)}>{q.pct >= 0 ? "+" : ""}{fmt(q.pct)}%</td>
                      <td>{fmt(q.open)}</td>
                      <td>{fmt(q.high)}</td>
                      <td>{fmt(q.low)}</td>
                      <td>{fmt(q.prev)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </section>
      </div>
    </div>
  );
}
