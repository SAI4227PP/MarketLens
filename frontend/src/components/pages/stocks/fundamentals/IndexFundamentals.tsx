import { Area, AreaChart, Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Panel } from "@/components/ui/Panel";
import { formatList, formatMetric } from "./format";

interface IndexChartPoint {
  label: string;
  value: number;
}

interface IndexFundamentalsProps {
  indexSessionData: IndexChartPoint[];
  indexBreadthData: IndexChartPoint[];
  indexMarket: Record<string, unknown>;
  indexRange: Record<string, unknown>;
  indexPerformance: Record<string, unknown>;
  indexAdvanceDecline: Record<string, unknown>;
  indexLiquidity: Record<string, unknown>;
  indexMarketCap: Record<string, unknown>;
  indexProvider: string;
  indexConstituentsCount: number;
  indexProximity: Record<string, unknown>;
  indexConstituents: unknown[];
  recordId: unknown;
  instrumentId: string;
  profileName: string;
  profileTicker: string;
  profileCountry: string;
  profileCurrency: string;
  profileExchange: string;
  profileSector: string;
  profileIndustry: string;
  profileLogo: unknown;
  profilePhone: unknown;
  profileWebsite: unknown;
  updatedAt: unknown;
}

export function IndexFundamentalsChart({ indexSessionData, indexBreadthData }: Pick<IndexFundamentalsProps, "indexSessionData" | "indexBreadthData">) {
  return (
    <div className="grid gap-3.5 lg:grid-cols-2">
      <ResponsiveContainer width="100%" height={220}>
        <AreaChart data={indexSessionData}>
          <defs>
            <linearGradient id="idxArea" x1="0" y1="0" x2="0" y2="1">
              <stop offset="5%" stopColor="#1f8a70" stopOpacity={0.35} />
              <stop offset="95%" stopColor="#1f8a70" stopOpacity={0.02} />
            </linearGradient>
          </defs>
          <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.2)" />
          <XAxis dataKey="label" />
          <YAxis width={64} />
          <Tooltip />
          <Area type="monotone" dataKey="value" stroke="#1f8a70" fill="url(#idxArea)" />
        </AreaChart>
      </ResponsiveContainer>
      <ResponsiveContainer width="100%" height={220}>
        <BarChart data={indexBreadthData}>
          <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.2)" />
          <XAxis dataKey="label" />
          <YAxis width={44} />
          <Tooltip />
          <Bar dataKey="value" fill="#f39c12" radius={[6, 6, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}

export function IndexFundamentalsDetails({
  indexMarket,
  indexRange,
  indexPerformance,
  indexAdvanceDecline,
  indexLiquidity,
  indexMarketCap,
  indexProvider,
  indexConstituentsCount,
  indexProximity,
  indexConstituents,
  recordId,
  instrumentId,
  profileName,
  profileTicker,
  profileCountry,
  profileCurrency,
  profileExchange,
  profileSector,
  profileIndustry,
  profileLogo,
  profilePhone,
  profileWebsite,
  updatedAt
}: Omit<IndexFundamentalsProps, "indexSessionData" | "indexBreadthData">) {
  return (
    <Panel title="Index Overview">
      <div className="grid grid-cols-12 gap-3.5">
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Record ID</strong><div>{formatMetric(recordId)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Instrument ID</strong><div>{formatMetric(instrumentId)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Name</strong><div>{formatMetric(profileName)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Ticker</strong><div>{formatMetric(profileTicker)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Country</strong><div>{formatMetric(profileCountry)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Currency</strong><div>{formatMetric(profileCurrency)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Exchange</strong><div>{formatMetric(profileExchange)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Sector</strong><div>{formatMetric(profileSector)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Industry</strong><div>{formatMetric(profileIndustry)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Index Provider</strong><div>{formatMetric(indexProvider)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Website</strong><div>{formatMetric(profileWebsite)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Updated At</strong><div>{formatMetric(updatedAt)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Logo</strong><div>{formatMetric(profileLogo)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Phone</strong><div>{formatMetric(profilePhone)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Last Value</strong><div>{formatMetric(indexMarket.last_value)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Open</strong><div>{formatMetric(indexMarket.open)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Change</strong><div>{formatMetric(indexMarket.change)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>% Change</strong><div>{formatMetric(indexMarket.percent_change)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Previous Close</strong><div>{formatMetric(indexMarket.previous_close)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Day High</strong><div>{formatMetric(indexMarket.day_high)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Day Low</strong><div>{formatMetric(indexMarket.day_low)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year High</strong><div>{formatMetric(indexRange.year_high)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year Low</strong><div>{formatMetric(indexRange.year_low)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Return 30D</strong><div>{formatMetric(indexPerformance.return_30d)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>As Of 30D Date</strong><div>{formatMetric(indexPerformance.date_30d_ago)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Return 365D</strong><div>{formatMetric(indexPerformance.return_365d)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>As Of 365D Date</strong><div>{formatMetric(indexPerformance.date_365d_ago)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Advances</strong><div>{formatMetric(indexAdvanceDecline.advances)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Declines</strong><div>{formatMetric(indexAdvanceDecline.declines)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Unchanged</strong><div>{formatMetric(indexAdvanceDecline.unchanged)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Traded Volume</strong><div>{formatMetric(indexLiquidity.total_traded_volume)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Traded Value</strong><div>{formatMetric(indexLiquidity.total_traded_value)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Free Float MCap</strong><div>{formatMetric(indexMarketCap.free_float_market_cap)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Constituents</strong><div>{formatMetric(indexConstituentsCount)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Dist From Year High %</strong><div>{formatMetric(indexProximity.distance_from_year_high_percent)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Dist From Year Low %</strong><div>{formatMetric(indexProximity.distance_from_year_low_percent)}</div></div>

        <div className="col-span-12"><strong>Constituents (All)</strong><div>{formatList(indexConstituents, 200)}</div></div>
      </div>
    </Panel>
  );
}

