"use client";

import { CircleHelp, Search, Share2, ExternalLink, ChevronRight } from "lucide-react";

type Slice = { label: string; value: number; color: string };

interface FinancialsTabViewProps {
  marketCap: number | null;
  dividendYield: number | null;
  peTtm: number | null;
  epsTtm: number | null;
  founded: string;
  ceo: string;
  website: string;
  description: string;
  nextReportDate: string;
  revenueFy: number | null;
  netIncomeFy: number | null;
  performanceRows: Array<{ q: string; revenue: number; net: number; margin: number }>;
  conversionBars: number[];
  debtCoverage: Array<{ debt: number; fcf: number; cash: number }>;
  earningsDots: Array<{ actual: number | null; estimate: number | null }>;
}

function donutSegments(data: Slice[]): Array<Slice & { dash: string; offset: string }> {
  const total = Math.max(data.reduce((sum, s) => sum + s.value, 0), 1);
  const c = 2 * Math.PI * 15.915;
  let progress = 0;
  return data.map((s) => {
    const frac = s.value / total;
    const len = frac * c;
    const out = { ...s, dash: `${len} ${c - len}`, offset: `${-progress * c}` };
    progress += frac;
    return out;
  });
}

function Donut({ data, centerText }: { data: Slice[]; centerText: string }) {
  const segments = donutSegments(data);
  return (
    <svg viewBox="0 0 42 42" className="h-24 w-24">
      <circle cx="21" cy="21" r="15.915" fill="none" stroke="#e5e7eb" strokeWidth="5" />
      {segments.map((s) => (
        <circle
          key={s.label}
          cx="21"
          cy="21"
          r="15.915"
          fill="none"
          stroke={s.color}
          strokeWidth="5"
          strokeDasharray={s.dash}
          strokeDashoffset={s.offset}
          transform="rotate(-90 21 21)"
        />
      ))}
      <text x="21" y="22" textAnchor="middle" className="fill-(--text) text-[4px]">{centerText}</text>
    </svg>
  );
}

function linePoints(values: number[], top = 18, bottom = 86): string {
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(max - min, 0.001);
  return values
    .map((v, i) => {
      const x = ((i + 0.5) / values.length) * 100;
      const y = bottom - (((v - min) / span) * (bottom - top));
      return `${x.toFixed(2)},${y.toFixed(2)}`;
    })
    .join(" ");
}

function compactNumber(value: number | null, digits = 2): string {
  if (value === null || !Number.isFinite(value)) return "--";
  return new Intl.NumberFormat("en-IN", {
    notation: "compact",
    maximumFractionDigits: digits
  }).format(value);
}

function percentValue(value: number | null, digits = 2): string {
  if (value === null || !Number.isFinite(value)) return "--";
  return `${value.toFixed(digits)}%`;
}

export function FinancialsTabView(_props: FinancialsTabViewProps) {
  const keyFacts = {
    marketCap: _props.marketCap ?? 9.04e12,
    dividendYield: _props.dividendYield ?? 1.56,
    peTtm: _props.peTtm ?? 10.68,
    epsTtm: _props.epsTtm ?? 91.71,
    founded: _props.founded || "1921",
    ceo: _props.ceo || "Rana Ashutosh Kumar Singh",
    website: _props.website || "sbi.co.in"
  };

  const aboutText =
    _props.description ||
    "State Bank of India provides a range of products and services to personal, commercial enterprises, large corporates, public bodies and institutional customers.";

  const ownershipSplit: Slice[] = [
    { label: "Closely held shares", value: 5.08, color: "#5a95e7" },
    { label: "Free Float shares", value: 4.15, color: "#f59e0b" }
  ];

  const capitalStructure = [
    { label: "Market cap", value: 9.04, color: "#2fb8a6" },
    { label: "Debt", value: 6.85, color: "#f59e0b" },
    { label: "Minority interest", value: 0.192, color: "#22b8cf" },
    { label: "Cash & equivalents", value: 3.13, color: "#ef476f" },
    { label: "Enterprise value", value: 12.96, color: "#3b82f6" }
  ];

  const marketCapValue = capitalStructure[0].value;
  const debtValue = capitalStructure[1].value;
  const minorityValue = capitalStructure[2].value;
  const cashValue = capitalStructure[3].value;
  const enterpriseValue = capitalStructure[4].value;
  const chartMaxHeight = 78;
  const capitalScale = chartMaxHeight / Math.max(enterpriseValue, 1);
  const marketCapHeight = Math.max(marketCapValue * capitalScale, 12);
  const debtHeight = Math.max(debtValue * capitalScale, 10);
  const minorityHeight = Math.max(minorityValue * capitalScale, 3);
  const cashHeight = Math.max(cashValue * capitalScale, 7);
  const enterpriseHeight = chartMaxHeight;

  const quarters = ["Q3 '24", "Q4 '24", "Q1 '25", "Q2 '25", "Q3 '25"];
  const perf = [
    { q: quarters[0], revenue: 1.84, net: 0.21, margin: 10.9 },
    { q: quarters[1], revenue: 1.92, net: 0.205, margin: 10.8 },
    { q: quarters[2], revenue: 1.86, net: 0.22, margin: 12.6 },
    { q: quarters[3], revenue: 1.9, net: 0.215, margin: 11.9 },
    { q: quarters[4], revenue: 1.95, net: 0.22, margin: 11.2 }
  ];

  const perfRevenueMax = Math.max(...perf.map((r) => r.revenue), 1);
  const perfNetMax = Math.max(...perf.map((r) => r.net), 1);

  const conversion = [1.8, -1.1, -0.75, 0.34, -0.04, 0.32, -0.08, 0.26];
  const convMax = Math.max(...conversion.map((v) => Math.abs(v)), 1);

  const valuationSummary: Slice[] = [
    { label: "Market Cap", value: 72, color: "#3f7ee8" },
    { label: "Net income", value: 18, color: "#22b8cf" },
    { label: "Revenue", value: 10, color: "#60a5fa" }
  ];

  const businessSplit: Slice[] = [
    { label: "Retail Banking - Other Retail Banking", value: 34, color: "#3b82f6" },
    { label: "Corporate/Wholesale Banking", value: 18, color: "#22b8cf" },
    { label: "Treasury", value: 20, color: "#f97316" },
    { label: "Insurance", value: 15, color: "#a855f7" },
    { label: "Other Banking Operations", value: 6, color: "#eab308" },
    { label: "Retail Banking - Digital Banking", value: 7, color: "#60a5fa" }
  ];

  const countrySplit: Slice[] = [
    { label: "India", value: 88, color: "#3b82f6" },
    { label: "Foreign", value: 12, color: "#22b8cf" }
  ];

  const estimateQuarters = ["Q4 '24", "Q1 '25", "Q2 '25", "Q3 '25", "Q4 '25"];
  const estRevenueActual = [58, 47, 46, 51, null];
  const estRevenueEstimate = [50, 45, 44, 47, 58];
  const estEarningsActual = [20, 21, 21.5, 22.5, null];
  const estEarningsEstimate = [19, 18.2, 18.8, 19.3, 17];

  const dividendHistoryYears = ["2020", "2021", "2022", "2023", "2024"];
  const dividendPerShare = [4.8, 7.1, 10.6, 12.8, 15.3];
  const dividendYieldTrend = [1.1, 1.45, 2.1, 1.78, 1.98];

  const loansRows = [
    { q: "Q3 '24", netLoans: 36, deposits: 45, allowance: 0.9 },
    { q: "Q4 '24", netLoans: 38, deposits: 47, allowance: 1.0 },
    { q: "Q1 '25", netLoans: 38, deposits: 48, allowance: 1.0 },
    { q: "Q2 '25", netLoans: 40, deposits: 49, allowance: 1.1 },
    { q: "Q3 '25", netLoans: 42, deposits: 50, allowance: 1.2 }
  ];
  const loansMax = Math.max(...loansRows.map((r) => Math.max(r.netLoans, r.deposits)), 1);

  const capitalAdequacy = {
    commonEquityTier1: [12.0, 12.1, 12.2, 12.3, 12.1],
    tier1: [11.6, 12.8, 13.0, 13.1, 12.8],
    total: [13.4, 14.9, 15.2, 15.1, 14.6]
  };

  return (
    <div className="mt-6 space-y-12 text-(--text)">
      

      <section>
        <h2 className="text-[30px] font-semibold leading-none">Fundamentals and stats</h2>

        <div className="mt-5 flex items-center justify-between">
          <div className="flex items-center gap-2 text-[12px]">
            <button type="button" className="flex h-7 w-7 items-center justify-center rounded-full border border-[#d1d5db] text-[#6b7280]">
              <Search size={14} />
            </button>
            <button type="button" className="rounded-full bg-[#111827] px-3 py-1 text-white">Overview</button>
            <button type="button" className="rounded-full bg-[#f3f4f6] px-3 py-1">Statements</button>
            <button type="button" className="rounded-full bg-[#f3f4f6] px-3 py-1">Statistics</button>
            <button type="button" className="rounded-full bg-[#f3f4f6] px-3 py-1">Dividends</button>
            <button type="button" className="rounded-full bg-[#f3f4f6] px-3 py-1">Earnings</button>
            <button type="button" className="rounded-full bg-[#f3f4f6] px-3 py-1">Revenue</button>
          </div>
          <button type="button" className="text-[#6b7280]"><Share2 size={14} /></button>
        </div>

        <div>
          <h2 className="text-[16px] mt-5 font-semibold leading-none">Key facts</h2>
          <div className="mt-4 grid gap-x-10 gap-y-6 text-[13px] md:grid-cols-2 xl:grid-cols-4">
            <div>
              <div className="text-[#6b7280]">Market capitalization</div>
              <div className="mt-0.5 font-semibold">{compactNumber(keyFacts.marketCap)} INR</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Dividend yield (indicated)</div>
              <div className="mt-0.5 font-semibold">{percentValue(keyFacts.dividendYield)}</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Price to earnings Ratio (TTM)</div>
              <div className="mt-0.5 font-semibold">{keyFacts.peTtm?.toFixed(2) ?? "--"}</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Basic EPS (TTM)</div>
              <div className="mt-0.5 font-semibold">{keyFacts.epsTtm?.toFixed(2) ?? "--"} INR</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Founded</div>
              <div className="mt-0.5 font-semibold">{keyFacts.founded}</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Employees (FY)</div>
              <div className="mt-0.5 font-semibold">236.23K</div>
            </div>
            <div>
              <div className="text-[#6b7280]">CEO</div>
              <div className="mt-0.5 font-semibold">{keyFacts.ceo}</div>
            </div>
            <div>
              <div className="text-[#6b7280]">Website</div>
              <a href={`https://${keyFacts.website.replace(/^https?:\/\//, "")}`} target="_blank" rel="noreferrer" className="mt-0.5 inline-flex items-center gap-1 font-semibold text-[#1f2937] hover:underline">
                {keyFacts.website.replace(/^https?:\/\//, "")}
                <ExternalLink size={12} className="text-[#6b7280]" />
              </a>
            </div>
          </div>
        </div>

        <div>
          <div className="text-[16px] font-semibold">About</div>
          <p className="mt-2 max-w-[110ch] text-[13px] leading-relaxed text-[#374151]">{aboutText}</p>
        </div>

        <div className="grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[15px] font-semibold">Ownership <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="flex items-center gap-5">
              <Donut data={ownershipSplit} centerText="9.23 B" />
              <div className="space-y-2 text-[12px] text-[#374151]">
                <div className="flex items-center gap-2">
                  <span className="h-2 w-2 rounded-full bg-[#5a95e7]" />
                  <span>Closely held shares</span>
                  <span className="ml-5 font-semibold">5.08B (55.03%)</span>
                </div>
                <div className="flex items-center gap-2">
                  <span className="h-2 w-2 rounded-full bg-[#f59e0b]" />
                  <span>Free Float shares</span>
                  <span className="ml-9 font-semibold">4.15B (44.97%)</span>
                </div>
              </div>
            </div>
          </div>

          <div>
            <div className="mb-2 text-[15px] font-semibold">Capital structure</div>
            <div className="flex items-start gap-5">
              <div className="relative h-36 flex-1 border-y border-[#e5e7eb]">
                <div className="absolute left-0 right-0 top-4 border-t border-dashed border-[#c9ced6]" />
                <div className="absolute bottom-5 left-0 right-0 border-t border-[#6b7280]" />

                <div className="absolute bottom-5 left-14 w-7" style={{ height: `${marketCapHeight}px`, backgroundColor: capitalStructure[0].color }} />
                <div className="absolute left-14 w-7" style={{ bottom: `${20 + marketCapHeight}px`, height: `${debtHeight}px`, backgroundColor: capitalStructure[1].color }} />

                <div className="absolute left-1/2 w-7 -translate-x-1/2" style={{ top: "14px", height: `${cashHeight}px`, backgroundColor: capitalStructure[3].color }} />
                <div className="absolute left-1/2 w-7 -translate-x-1/2" style={{ top: `${14 + cashHeight + 4}px`, height: `${minorityHeight}px`, backgroundColor: capitalStructure[2].color }} />

                <div className="absolute bottom-5 right-14 w-7" style={{ height: `${enterpriseHeight}px`, backgroundColor: capitalStructure[4].color }} />
              </div>

              <div className="w-56 space-y-2 pt-1 text-[13px] text-[#334155]">
                {capitalStructure.map((item) => (
                  <div key={`cs-legend-${item.label}`} className="flex items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-1.5"><span className="h-2.5 w-2.5 rounded-full" style={{ backgroundColor: item.color }} />{item.label}</span>
                    <span className="font-semibold text-[#111827]">{item.value.toFixed(item.value >= 1 ? 2 : 3)}T</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </div>

        <div className="mt-8 text-[24px] font-semibold">Valuation <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Fundamental metrics to determine fair value of the stock</div>

        <div className="mt-4 grid gap-14 lg:grid-cols-2">
          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[15px] font-semibold">Summary <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="flex items-center gap-7">
              <Donut data={valuationSummary} centerText="9.04T" />
              <div className="space-y-2 text-[14px]">
                <div>Price to earning ratio (P/E) <span className="ml-7 font-semibold">10.68x</span></div>
                <div>Price to sales ratio (P/S) <span className="ml-10 font-semibold">1.28x</span></div>
              </div>
            </div>
            <div className="mt-2 flex gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#9ca3af]" />Market Cap</span><span className="inlin
            e-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#22b8cf]" />Net income</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#3b82f6]" />Revenue</span></div>
          </div>

          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]"><span className="inline-flex items-center gap-1 font-semibold">Valuation ratios <CircleHelp size={13} className="text-[#9ca3af]" /></span><span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span></div>
            <svg viewBox="0 0 100 86" preserveAspectRatio="none" className="h-32 w-full border-y border-[#e5e7eb]">
              <line x1="0" y1="74" x2="100" y2="74" stroke="#d1d5db" strokeWidth="0.6" />
              <polyline points="10,46 30,47 50,46 70,43 90,37" fill="none" stroke="#f59e0b" strokeWidth="1.4" />
              <polyline points="10,48 30,47 50,46 70,44 90,38" fill="none" stroke="#3b82f6" strokeWidth="1.4" />
              {[10, 30, 50, 70, 90].map((x) => <circle key={`a-${x}`} cx={x} cy={46} r="1" fill="#f59e0b" />)}
              {[10, 30, 50, 70, 90].map((x) => <circle key={`b-${x}`} cx={x} cy={47} r="1" fill="#3b82f6" />)}
            </svg>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{quarters.map((q) => <span key={q}>{q}</span>)}</div>
            <div className="mt-1 flex gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#f59e0b]" />P / E</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#3b82f6]" />P / S</span></div>
          </div>
        </div>
      </section>

      <section>
        <div className="text-[30px] font-semibold">Growth and Profitability <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Company's recent performance and margins</div>

        <div className="mt-4 grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]"><span className="inline-flex items-center gap-1 font-semibold">Performance <CircleHelp size={13} className="text-[#9ca3af]" /></span><span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span></div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              <div className="grid h-full grid-cols-5 items-end gap-3 px-1 pb-1">
                {perf.map((r) => (
                  <div key={r.q} className="grid h-full grid-cols-2 items-end gap-1">
                    <div className="rounded-sm bg-[#4f86f7]" style={{ height: `${Math.max((r.revenue / perfRevenueMax) * 86, 5)}%` }} />
                    <div className="rounded-sm bg-[#5bcad4]" style={{ height: `${Math.max((r.net / perfNetMax) * 70, 5)}%` }} />
                  </div>
                ))}
              </div>
              <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 h-full w-full">
                <polyline points={linePoints(perf.map((r) => r.margin), 16, 86)} fill="none" stroke="#f97316" strokeWidth="1.4" />
              </svg>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{quarters.map((q) => <span key={`p-${q}`}>{q}</span>)}</div>
            <div className="mt-1 flex gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#4f86f7]" />Total revenue</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#5bcad4]" />Net income</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#f97316]" />Net margin %</span></div>
          </div>

          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]"><span className="inline-flex items-center gap-1 font-semibold">Revenue to profit conversion <CircleHelp size={13} className="text-[#9ca3af]" /></span><span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span></div>
            <div className="grid h-32 grid-cols-8 items-center gap-2 border-y border-[#e5e7eb]">
              {conversion.map((v, idx) => (
                <div key={`cv-${idx}`} className="relative h-full">
                  <div className="absolute left-1/2 top-1/2 h-px w-8 -translate-x-1/2 bg-[#d1d5db]" />
                  <div className={v >= 0 ? "absolute bottom-1/2 left-1/2 w-5 -translate-x-1/2 rounded-sm bg-[#3b82f6]" : "absolute left-1/2 top-1/2 w-5 -translate-x-1/2 rounded-sm bg-[#f43f87]"} style={{ height: `${Math.max((Math.abs(v) / convMax) * 88, 3)}%` }} />
                </div>
              ))}
            </div>
            <div className="mt-1 grid grid-cols-8 text-center text-[10px] text-[#6b7280]"><span>Total revenue</span><span>Int. expense &amp; P&amp;L</span><span>Non-int. expense</span><span>Op income</span><span>Unusual income/ expense</span><span>Pretax income</span><span>Taxes &amp; Other</span><span>Net income</span></div>
          </div>
        </div>
      </section>

      <section>
        <div className="text-[30px] font-semibold">Revenue breakdown <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Revenue streams and regions a business earns money from</div>

        <div className="mt-4 grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[14px] font-semibold">By source/business <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="text-right text-[11px] text-[#6b7280]">Period: 2024</div>
            <div className="mt-1 flex items-center justify-center">
              <Donut data={businessSplit} centerText="" />
            </div>
            <div className="mt-2 flex flex-wrap justify-center gap-x-3 gap-y-1 text-[10px] text-[#6b7280]">
              {businessSplit.map((s) => <span key={s.label} className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full" style={{ backgroundColor: s.color }} />{s.label}</span>)}
            </div>
          </div>

          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[14px] font-semibold">By country <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="text-right text-[11px] text-[#6b7280]">Period: 2024</div>
            <div className="mt-1 flex items-center justify-center">
              <Donut data={countrySplit} centerText="" />
            </div>
            <div className="mt-2 flex justify-center gap-4 text-[10px] text-[#6b7280]">
              {countrySplit.map((s) => <span key={s.label} className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full" style={{ backgroundColor: s.color }} />{s.label}</span>)}
            </div>
          </div>
        </div>
      </section>

      <section>
        <div className="text-[30px] font-semibold">Estimates <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Revenue and Earnings forecasts and estimates accuracy</div>

        <div className="mt-4 grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]">
              <span className="inline-flex items-center gap-1 font-semibold">Revenue <CircleHelp size={13} className="text-[#9ca3af]" /></span>
              <span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span>
            </div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              {[1, 2, 3].map((n) => (
                <div key={`er-grid-${n}`} className="absolute left-0 right-0 border-t border-[#eef0f2]" style={{ top: `${(n * 100) / 4}%` }} />
              ))}
              <div className="absolute inset-0 grid grid-cols-5">
                {estimateQuarters.map((q, idx) => (
                  <div key={`er-dot-${q}`} className="relative">
                    {estRevenueActual[idx] !== null && (
                      <span
                        className="absolute left-1/2 h-3 w-3 -translate-x-1/2 rounded-full border border-[#1ea893] bg-[#2bbfad]"
                        style={{ top: `${85 - ((estRevenueActual[idx] as number) / 60) * 70}%` }}
                      />
                    )}
                    <span
                      className="absolute left-1/2 h-3 w-3 -translate-x-1/2 rounded-full border border-[#8d96a4] bg-white"
                      style={{ top: `${85 - (estRevenueEstimate[idx] / 60) * 70}%` }}
                    />
                  </div>
                ))}
              </div>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{estimateQuarters.map((q) => <span key={`rq-${q}`}>{q}</span>)}</div>
            <div className="mt-1 flex justify-center gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#1ea893]" />Actual</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full border border-[#8d96a4] bg-white" />Estimate</span></div>
          </div>

          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]">
              <span className="inline-flex items-center gap-1 font-semibold">Earnings <CircleHelp size={13} className="text-[#9ca3af]" /> <span className="text-[11px] text-[#6b7280]">Next: May 15, 2026</span></span>
              <span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span>
            </div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              {[1, 2, 3].map((n) => (
                <div key={`ee-grid-${n}`} className="absolute left-0 right-0 border-t border-[#eef0f2]" style={{ top: `${(n * 100) / 4}%` }} />
              ))}
              <div className="absolute inset-0 grid grid-cols-5">
                {estimateQuarters.map((q, idx) => (
                  <div key={`ee-dot-${q}`} className="relative">
                    {estEarningsActual[idx] !== null && (
                      <span
                        className="absolute left-1/2 h-3 w-3 -translate-x-1/2 rounded-full border border-[#1ea893] bg-[#2bbfad]"
                        style={{ top: `${85 - ((estEarningsActual[idx] as number) / 24) * 70}%` }}
                      />
                    )}
                    <span
                      className="absolute left-1/2 h-3 w-3 -translate-x-1/2 rounded-full border border-[#8d96a4] bg-white"
                      style={{ top: `${85 - (estEarningsEstimate[idx] / 24) * 70}%` }}
                    />
                  </div>
                ))}
              </div>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{estimateQuarters.map((q) => <span key={`eq-${q}`}>{q}</span>)}</div>
            <div className="mt-1 flex justify-center gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#1ea893]" />Actual</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full border border-[#8d96a4] bg-white" />Estimate</span></div>
          </div>
        </div>
      </section>

      <section>
        <div className="text-[30px] font-semibold">Dividends <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Dividend yield, history and sustainability</div>

        <div className="mt-4 grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[14px] font-semibold">Dividend summary <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="flex items-center gap-6">
              <svg viewBox="0 0 42 42" className="h-24 w-24">
                <circle cx="21" cy="21" r="15.915" fill="none" stroke="#e5e7eb" strokeWidth="5" />
                <text x="21" y="22" textAnchor="middle" className="fill-[#ef4444] text-[4px]">0.00%</text>
              </svg>
              <div className="space-y-1 text-[13px]">
                <div>Dividend yield TTM <span className="ml-8 font-semibold">1.56%</span></div>
                <div>Last payment <span className="ml-20 font-semibold">15.90</span></div>
                <div>Last ex-dividend date <span className="ml-7 font-semibold">May 16, 2025</span></div>
                <div>Last payment date <span className="ml-10 font-semibold">May 30, 2025</span></div>
              </div>
            </div>
            <div className="mt-2 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#ef4444]" />Payout ratio (TTM)</span></div>
          </div>

          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[14px] font-semibold">Dividend history <CircleHelp size={13} className="text-[#9ca3af]" /></div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              <div className="grid h-full grid-cols-5 items-end gap-6 px-4 pb-1">
                {dividendPerShare.map((v, i) => (
                  <div key={`div-bar-${dividendHistoryYears[i]}`} className="rounded-sm bg-[#4cb9a8]" style={{ height: `${(v / 16) * 84}%` }} />
                ))}
              </div>
              <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="absolute inset-0 h-full w-full">
                <polyline points={linePoints(dividendYieldTrend, 18, 86)} fill="none" stroke="#f59e0b" strokeWidth="1.4" />
                {dividendYieldTrend.map((v, i) => {
                  const x = ((i + 0.5) / dividendYieldTrend.length) * 100;
                  const min = Math.min(...dividendYieldTrend);
                  const max = Math.max(...dividendYieldTrend);
                  const y = 86 - (((v - min) / Math.max(max - min, 0.001)) * (86 - 18));
                  return <circle key={`div-line-${i}`} cx={x} cy={y} r="1" fill="#f59e0b" />;
                })}
              </svg>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{dividendHistoryYears.map((y) => <span key={`dy-${y}`}>{y}</span>)}</div>
            <div className="mt-1 flex justify-center gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#4cb9a8]" />Dividends per share (FY)</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#f59e0b]" />Dividend yield (FY) %</span></div>
          </div>
        </div>
      </section>

      <section>
        <div className="text-[30px] font-semibold">Financial health <ChevronRight className="inline" size={16} /></div>
        <div className="text-[13px] text-[#4b5563]">Financial position and solvency of the company</div>

        <div className="mt-4 grid gap-8 lg:grid-cols-2">
          <div>
            <div className="mb-2 inline-flex items-center gap-1 text-[14px] font-semibold">Loans and customer deposits</div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              <div className="grid h-full grid-cols-5 items-end gap-4 px-3 pb-1">
                {loansRows.map((r) => (
                  <div key={`ln-${r.q}`} className="grid h-full grid-cols-2 items-end gap-1">
                    <div className="rounded-sm bg-[#e55d92]" style={{ height: `${(r.netLoans / loansMax) * 86}%` }} />
                    <div className="rounded-sm bg-[#1fb0c4]" style={{ height: `${(r.deposits / loansMax) * 86}%` }} />
                  </div>
                ))}
              </div>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{loansRows.map((r) => <span key={`lq-${r.q}`}>{r.q}</span>)}</div>
            <div className="mt-1 flex justify-center gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#e55d92]" />Net loans</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#1fb0c4]" />Total deposits</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#60a5fa]" />Loan loss allowances</span></div>
          </div>

          <div>
            <div className="mb-2 flex items-center justify-between text-[14px]">
              <span className="inline-flex items-center gap-1 font-semibold">Capital adequacy analysis <CircleHelp size={13} className="text-[#9ca3af]" /></span>
              <span>Annual <span className="rounded bg-[#f3f4f6] px-1.5 py-0.5 font-semibold">Quarterly</span></span>
            </div>
            <div className="relative h-32 border-y border-[#e5e7eb]">
              <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="h-full w-full">
                <polyline points={linePoints(capitalAdequacy.commonEquityTier1, 20, 84)} fill="none" stroke="#f59e0b" strokeWidth="1.3" />
                <polyline points={linePoints(capitalAdequacy.tier1, 20, 84)} fill="none" stroke="#3b82f6" strokeWidth="1.3" />
                <polyline points={linePoints(capitalAdequacy.total, 20, 84)} fill="none" stroke="#d946ef" strokeWidth="1.3" />
              </svg>
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-[#6b7280]">{quarters.map((q) => <span key={`ca-${q}`}>{q}</span>)}</div>
            <div className="mt-1 flex justify-center gap-3 text-[11px] text-[#6b7280]"><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#f59e0b]" />Common equity Tier 1 ratio</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#3b82f6]" />Tier 1 capital ratio</span><span className="inline-flex items-center gap-1"><span className="h-2 w-2 rounded-full bg-[#d946ef]" />Total capital ratio</span></div>
          </div>
        </div>
      </section>

      <section className="sr-only"><ExternalLink size={12} /></section>
    </div>
  );
}
