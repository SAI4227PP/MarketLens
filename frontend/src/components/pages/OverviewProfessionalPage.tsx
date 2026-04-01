"use client";

import { useMemo, useState } from "react";
import { IndianCanvasHeatmap } from "@/components/heatmap/IndianCanvasHeatmap";
import { TradingViewHeatmap } from "@/components/tradingview/TradingViewHeatmap";
import { useTheme } from "@/components/theme/ThemeProvider";

type Sector = "Financial" | "Technology" | "Services";
type HeatmapMarket = "US" | "INDIA";
type ChartRange = "1D" | "1M" | "3M" | "1Y" | "5Y" | "All";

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
  icon: string;
  iconTone: "amber" | "red" | "blue" | "white" | "cyan" | "orange" | "green";
}

const chartRanges: ChartRange[] = ["1D", "1M", "3M", "1Y", "5Y", "All"];

const chartSeries: Record<Sector, Record<ChartRange, number[]>> = {
  Financial: {
    "1D": [42, 43, 41, 44, 45, 47, 46, 48, 50, 49, 51, 53, 52, 54, 55, 56, 57, 58],
    "1M": [35, 37, 39, 38, 41, 43, 42, 44, 46, 45, 47, 49, 48, 51, 53, 52, 54, 56, 55, 57],
    "3M": [30, 33, 32, 35, 37, 40, 38, 41, 43, 45, 42, 44, 47, 49, 46, 50, 53, 55, 54, 56],
    "1Y": [20, 22, 21, 24, 26, 28, 27, 25, 29, 31, 30, 32, 34, 33, 35, 37, 39, 36, 40, 43, 42, 44, 45, 47],
    "5Y": [10, 11, 13, 14, 13, 15, 16, 18, 17, 20, 22, 21, 24, 26, 25, 27, 30, 29, 32, 34, 36, 38, 40, 42],
    All: [8, 9, 10, 11, 12, 13, 14, 16, 15, 17, 19, 18, 21, 23, 22, 25, 27, 26, 30, 32, 34, 36, 38, 41]
  },
  Technology: {
    "1D": [55, 54, 56, 58, 57, 59, 61, 60, 62, 63, 61, 64, 66, 65, 67, 68, 70, 69],
    "1M": [48, 50, 52, 51, 53, 55, 54, 56, 58, 57, 60, 61, 59, 62, 64, 63, 65, 67, 66, 68],
    "3M": [42, 44, 43, 46, 48, 47, 50, 52, 51, 53, 55, 54, 57, 59, 58, 60, 62, 61, 64, 66],
    "1Y": [30, 32, 34, 33, 36, 38, 37, 35, 39, 41, 40, 43, 45, 44, 46, 48, 50, 49, 52, 54, 53, 56, 58, 60],
    "5Y": [14, 16, 18, 17, 19, 21, 23, 22, 24, 26, 28, 27, 30, 32, 31, 34, 36, 38, 40, 42, 44, 46, 48, 50],
    All: [11, 12, 14, 15, 16, 18, 17, 19, 21, 23, 22, 25, 27, 29, 28, 31, 33, 35, 37, 39, 41, 43, 45, 47]
  },
  Services: {
    "1D": [32, 33, 34, 33, 35, 36, 37, 36, 38, 39, 40, 39, 41, 42, 41, 43, 44, 45],
    "1M": [28, 30, 29, 31, 33, 32, 34, 35, 37, 36, 38, 40, 39, 41, 42, 44, 43, 45, 46, 47],
    "3M": [22, 24, 25, 24, 26, 28, 29, 27, 30, 32, 31, 33, 35, 34, 36, 38, 39, 37, 40, 42],
    "1Y": [16, 18, 17, 19, 21, 22, 20, 23, 25, 24, 26, 28, 27, 29, 31, 30, 33, 35, 34, 36, 38, 37, 39, 41],
    "5Y": [9, 10, 12, 11, 13, 15, 14, 16, 18, 17, 19, 21, 20, 22, 24, 23, 26, 28, 30, 29, 31, 33, 35, 37],
    All: [7, 8, 9, 10, 11, 12, 11, 13, 15, 14, 16, 18, 17, 19, 21, 20, 23, 25, 27, 29, 28, 30, 32, 34]
  }
};

const chartAxisLabels: Record<ChartRange, string[]> = {
  "1D": ["9:30", "11:00", "12:30", "14:00", "15:30"],
  "1M": ["Week 1", "Week 2", "Week 3", "Week 4", "Now"],
  "3M": ["Jan", "Feb", "Mar", "Apr", "Now"],
  "1Y": ["Oct", "2025", "Apr", "Jul", "Now"],
  "5Y": ["2021", "2022", "2023", "2024", "Now"],
  All: ["Start", "2018", "2020", "2023", "Now"]
};

const quotesBySector: Record<Sector, Quote[]> = {
  Financial: [
    { symbol: "JPM", name: "JPMorgan Chase", price: 306.91, change: 1.35, pct: 0.44, open: 302.04, high: 307.15, low: 299.73, prev: 305.56, icon: "JP", iconTone: "amber" },
    { symbol: "WFC", name: "Wells Fargo Co New", price: 81.46, change: 0.21, pct: 0.26, open: 81.52, high: 82.46, low: 80.9, prev: 81.25, icon: "WF", iconTone: "red" },
    { symbol: "BAC", name: "Bank Amer Corp", price: 50.58, change: -0.17, pct: -0.33, open: 50.1, high: 51.02, low: 49.88, prev: 50.75, icon: "BA", iconTone: "blue" },
    { symbol: "HSBC", name: "Hsbc Hldgs Plc", price: 68.65, change: -0.51, pct: -0.74, open: 65.0, high: 69.2, low: 64.2, prev: 69.16, icon: "HS", iconTone: "white" },
    { symbol: "C", name: "Citigroup Inc", price: 99.44, change: 0.62, pct: 0.63, open: 97.1, high: 100.05, low: 96.23, prev: 98.82, icon: "CI", iconTone: "cyan" },
    { symbol: "MA", name: "Mastercard Incorporated", price: 580.41, change: -8.32, pct: -1.41, open: 588.7, high: 596.21, low: 579.95, prev: 588.73, icon: "MA", iconTone: "orange" }
  ],
  Technology: [
    { symbol: "AAPL", name: "Apple", price: 223.2, change: -0.4, pct: -0.18, open: 224.1, high: 225.0, low: 221.9, prev: 223.6, icon: "AP", iconTone: "white" },
    { symbol: "MSFT", name: "Microsoft", price: 420.17, change: -2.42, pct: -0.58, open: 423.1, high: 424.0, low: 419.2, prev: 422.59, icon: "MS", iconTone: "blue" },
    { symbol: "NVDA", name: "NVIDIA", price: 118.4, change: -4.06, pct: -3.32, open: 121.6, high: 122.2, low: 117.3, prev: 122.46, icon: "NV", iconTone: "green" },
    { symbol: "GOOGL", name: "Alphabet", price: 182.7, change: 1.09, pct: 0.6, open: 181.2, high: 183.2, low: 180.8, prev: 181.61, icon: "GO", iconTone: "amber" },
    { symbol: "META", name: "Meta", price: 512.3, change: -8.58, pct: -1.65, open: 518.0, high: 520.2, low: 510.1, prev: 520.88, icon: "ME", iconTone: "cyan" },
    { symbol: "ORCL", name: "Oracle", price: 136.8, change: -8.74, pct: -5.99, open: 140.3, high: 141.0, low: 136.2, prev: 145.54, icon: "OR", iconTone: "red" }
  ],
  Services: [
    { symbol: "AMZN", name: "Amazon", price: 189.2, change: -2.13, pct: -1.12, open: 191.1, high: 191.5, low: 188.6, prev: 191.33, icon: "AM", iconTone: "amber" },
    { symbol: "WMT", name: "Walmart", price: 74.85, change: 0.68, pct: 0.91, open: 74.1, high: 75.1, low: 73.9, prev: 74.17, icon: "WM", iconTone: "blue" },
    { symbol: "COST", name: "Costco", price: 885.1, change: -1.52, pct: -0.17, open: 887.6, high: 891.0, low: 882.5, prev: 886.62, icon: "CO", iconTone: "red" },
    { symbol: "HD", name: "Home Depot", price: 387.3, change: -0.66, pct: -0.17, open: 388.4, high: 390.8, low: 386.1, prev: 387.96, icon: "HD", iconTone: "orange" },
    { symbol: "MCD", name: "McDonalds", price: 296.4, change: 1.42, pct: 0.48, open: 294.2, high: 297.1, low: 293.7, prev: 294.98, icon: "MC", iconTone: "amber" },
    { symbol: "DIS", name: "Disney", price: 112.7, change: -0.33, pct: -0.29, open: 113.0, high: 113.6, low: 112.3, prev: 113.03, icon: "DI", iconTone: "cyan" }
  ]
};

const topStories = [
  "CRM: Salesforce stock steady ahead of earnings season setup.",
  "US index breadth narrows as mega-cap divergence extends.",
  "Bitcoin volatility cools while ETH/BTC spread stabilizes."
];

const toneToClass: Record<Quote["iconTone"], string> = {
  amber: "bg-[#f2b645]",
  red: "bg-[#e55757]",
  blue: "bg-[#4fa2e6]",
  white: "bg-[#e9edf3]",
  cyan: "bg-[#4ad1d8]",
  orange: "bg-[#f18a4a]",
  green: "bg-[#6dcf78]"
};

function fmt(num: number) {
  return num.toFixed(2);
}

function cls(value: number) {
  return value >= 0 ? "text-[#22c07f]" : "text-[#ff5d78]";
}

function linePath(points: number[], width: number, height: number, pad: number) {
  const max = Math.max(...points);
  const min = Math.min(...points);
  const span = max - min || 1;
  const step = (width - pad * 2) / Math.max(points.length - 1, 1);

  return points
    .map((point, index) => {
      const x = pad + index * step;
      const y = height - pad - ((point - min) / span) * (height - pad * 2);
      return `${index === 0 ? "M" : "L"} ${x.toFixed(2)} ${y.toFixed(2)}`;
    })
    .join(" ");
}

export function OverviewProfessionalPage() {
  const { theme } = useTheme();
  const isLight = theme === "light";
  const [sector, setSector] = useState<Sector>("Financial");
  const [heatmapMarket, setHeatmapMarket] = useState<HeatmapMarket>("US");
  const [range, setRange] = useState<ChartRange>("1Y");

  const quotes = useMemo(() => quotesBySector[sector], [sector]);
  const points = chartSeries[sector][range];

  const width = 620;
  const height = 205;
  const pad = 14;
  const chartLine = linePath(points, width, height, pad);
  const chartArea = `${chartLine} L ${width - pad} ${height - pad} L ${pad} ${height - pad} Z`;

  return (
    <div className="flex flex-col gap-3.5">
      <div className={`rounded-2xl border p-3.5 ${isLight ? "border-[#d5deea] bg-[#f6f9ff] text-[#1f2937]" : "border-[#1c222b] bg-[#070a0f] text-[#e8eef7]"}`}>
        <section className="mb-3 grid gap-3 xl:grid-cols-[1.1fr_2.3fr]">
          <div className={`rounded-xl border p-2.5 ${isLight ? "border-[#d5deea] bg-white" : "border-[#242c38] bg-[#0f141c]"}`}>
            <div className={`mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.75rem] ${isLight ? "text-[#0f172a]" : "text-[#f3f6fb]"}`}>Market Overview</div>

            <div className="mb-2 flex gap-2">
              {(["Financial", "Technology", "Services"] as Sector[]).map((item) => (
                <button
                  key={item}
                  className={`rounded-lg border px-2.5 py-1.5 ${sector === item ? (isLight ? "border-[#b7c7df] bg-[#dbeafe] text-[#0f172a]" : "border-[#3f4b5f] bg-[#2a3342] text-white") : (isLight ? "border-[#d0d9e8] bg-[#f7f9fc] text-[#475569]" : "border-[#2b3441] bg-[#161d28] text-[#c6d4e9]")}`}
                  onClick={() => setSector(item)}
                >
                  {item}
                </button>
              ))}
            </div>

            <div className={`mb-2 overflow-hidden rounded-xl border px-2.5 pb-1.5 pt-2.5 ${isLight ? "border-[#d7dfeb] bg-gradient-to-b from-[#f8fbff] to-[#eef4ff]" : "border-[#27303d] bg-gradient-to-b from-[#0f151f] to-[#0c1118]"}`}>
              <svg className="block h-[165px] w-full" viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none" aria-hidden="true">
                <defs>
                  <linearGradient id="overview-chart-fill" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stopColor="#2be0c6" stopOpacity="0.32" />
                    <stop offset="100%" stopColor="#2be0c6" stopOpacity="0.02" />
                  </linearGradient>
                </defs>
                <path d={chartArea} fill="url(#overview-chart-fill)" />
                <path d={chartLine} fill="none" stroke="#2be0c6" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round" />
              </svg>
              <div className={`flex justify-between px-0.5 pb-1 pt-0.5 text-[0.78rem] ${isLight ? "text-[#64748b]" : "text-[#9aa8be]"}`}>
                {chartAxisLabels[range].map((label) => (
                  <span key={label}>{label}</span>
                ))}
              </div>
            </div>

            <div className="mb-2.5 flex gap-2.5" role="tablist" aria-label="Chart range">
              {chartRanges.map((item) => (
                <button
                  key={item}
                  type="button"
                  className={`rounded-md border px-2 py-1 text-[0.84rem] ${range === item ? (isLight ? "border-[#b7c7df] bg-[#dbeafe] text-[#0f172a]" : "border-[#3f4c61] bg-[#252f3e] text-[#f4f8ff]") : (isLight ? "border-transparent bg-transparent text-[#64748b]" : "border-transparent bg-transparent text-[#aab8cb]")}`}
                  onClick={() => setRange(item)}
                >
                  {item}
                </button>
              ))}
            </div>

            <div className={`overflow-hidden rounded-xl border ${isLight ? "border-[#d8e0eb]" : "border-[#252d39]"}`}>
              {quotes.map((q, index) => (
                <div
                  key={q.symbol}
                  className={`flex items-center justify-between gap-2 border-b px-2.5 py-[9px] ${isLight ? "border-[#e2e8f0]" : "border-[#222b36]"} ${index === 0 ? (isLight ? "bg-[#f8fafc]" : "bg-gradient-to-r from-[rgba(33,47,43,0.7)] to-[rgba(17,26,23,0.3)]") : ""}`}
                >
                  <div className="flex items-center gap-[9px]">
                    <span className={`inline-flex h-[26px] w-[26px] items-center justify-center rounded-full border border-white/20 text-[0.7rem] font-bold tracking-[0.02em] text-[#0d121a] ${toneToClass[q.iconTone]}`}>{q.icon}</span>
                    <div>
                      <div className={`font-bold ${isLight ? "text-[#0f172a]" : "text-[#f2f5fb]"}`}>{q.symbol}<span className={`ml-px ${isLight ? "text-[#64748b]" : "text-[#b4c2d5]"}`}>.</span></div>
                      <div className={`text-[0.85rem] ${isLight ? "text-[#64748b]" : "text-[#8fa0b8]"}`}>{q.name}</div>
                    </div>
                  </div>
                  <div className="text-right">
                    <div className={`font-bold ${isLight ? "text-[#0f172a]" : "text-[#f3f6fb]"}`}>{fmt(q.price)}</div>
                    <div className={`text-[0.85rem] ${cls(q.change)}`}>{q.change >= 0 ? "+" : ""}{fmt(q.change)} {q.pct >= 0 ? "+" : ""}{fmt(q.pct)}%</div>
                  </div>
                </div>
              ))}
            </div>
          </div>

          <div className={`rounded-xl border p-2.5 ${isLight ? "border-[#d5deea] bg-white" : "border-[#242c38] bg-[#0f141c]"}`}>
            <div className={`mb-2 flex items-center justify-between gap-2.5 rounded-xl border px-2.5 py-2 ${isLight ? "border-[#d5deea] bg-[#f8fafc]" : "border-[#273446] bg-[#111a26]"}`}>
              <div className={`font-['Space_Grotesk',sans-serif] text-[1.3rem] ${isLight ? "text-[#0f172a]" : "text-[#f3f6fb]"}`}>Stock Heatmap</div>
              <div className="flex gap-2">
                {(["US", "INDIA"] as HeatmapMarket[]).map((m) => (
                  <button
                    key={m}
                    className={`rounded-lg border px-2.5 py-1.5 ${heatmapMarket === m ? (isLight ? "border-[#b7c7df] bg-[#dbeafe] text-[#0f172a]" : "border-[#5f7896] bg-gradient-to-b from-[#2d3e56] to-[#223144] text-white") : (isLight ? "border-[#d0d9e8] bg-[#f8fafc] text-[#475569]" : "border-[#334154] bg-gradient-to-b from-[#1a2330] to-[#131c28] text-[#c7d6ea]")}`}
                    onClick={() => setHeatmapMarket(m)}
                  >
                    {m}
                  </button>
                ))}
              </div>
            </div>

            {heatmapMarket === "INDIA" ? <IndianCanvasHeatmap height={700} /> : <TradingViewHeatmap market="US" height={700} />}
          </div>
        </section>

        <section className="grid gap-3 xl:grid-cols-[1.1fr_2.3fr]">
          <div className={`rounded-xl border p-2.5 ${isLight ? "border-[#d5deea] bg-white" : "border-[#242c38] bg-[#0f141c]"}`}>
            <div className={`mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.3rem] ${isLight ? "text-[#0f172a]" : "text-[#f3f6fb]"}`}>Top Stories</div>
            <div className={`overflow-hidden rounded-xl border ${isLight ? "border-[#d8e0eb]" : "border-[#252d39]"}`}>
              {topStories.map((story) => (
                <div key={story} className={`border-b px-2.5 py-2.5 leading-[1.45] last:border-b-0 ${isLight ? "border-[#e2e8f0] text-[#475569]" : "border-[#222b36] text-[#c4d1e4]"}`}>{story}</div>
              ))}
            </div>
          </div>

          <div className={`rounded-xl border p-2.5 ${isLight ? "border-[#d5deea] bg-white" : "border-[#242c38] bg-[#0f141c]"}`}>
            <div className={`mb-2.5 font-['Space_Grotesk',sans-serif] text-[1.3rem] ${isLight ? "text-[#0f172a]" : "text-[#f3f6fb]"}`}>{sector.toUpperCase()} Quotes</div>
            <div className={`overflow-auto rounded-xl border ${isLight ? "border-[#d8e0eb]" : "border-[#252d39]"}`}>
              <table className="min-w-[760px] w-full border-collapse">
                <thead>
                  <tr>
                    {["Name", "Value", "Change", "Chg%", "Open", "High", "Low", "Prev"].map((head) => (
                      <th key={head} className={`sticky top-0 px-2.5 py-[9px] text-left text-[0.86rem] ${isLight ? "bg-[#f1f5f9] text-[#64748b]" : "bg-[#141b25] text-[#90a0b7]"}`}>{head}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {quotes.map((q) => (
                    <tr key={`tbl-${q.symbol}`}>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{q.symbol} {q.name}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{fmt(q.price)}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0]" : "border-[#222b36]"} ${cls(q.change)}`}>{q.change >= 0 ? "+" : ""}{fmt(q.change)}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0]" : "border-[#222b36]"} ${cls(q.pct)}`}>{q.pct >= 0 ? "+" : ""}{fmt(q.pct)}%</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{fmt(q.open)}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{fmt(q.high)}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{fmt(q.low)}</td>
                      <td className={`border-b px-2.5 py-[9px] text-[0.86rem] ${isLight ? "border-[#e2e8f0] text-[#334155]" : "border-[#222b36] text-[#d3deef]"}`}>{fmt(q.prev)}</td>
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

