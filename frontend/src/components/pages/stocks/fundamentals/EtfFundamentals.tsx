import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Panel } from "@/components/ui/Panel";
import { formatMetric } from "./format";

interface EtfChartPoint {
  label: string;
  value: number;
}

interface EtfFundamentalsProps {
  etfPriceData: EtfChartPoint[];
  etfClassification: Record<string, unknown>;
  etfMarket: Record<string, unknown>;
  etfRange: Record<string, unknown>;
  etfLiquidity: Record<string, unknown>;
  etfTracking: Record<string, unknown>;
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
  profileIpoDate: unknown;
  profileSharesOutstanding: unknown;
  profileMarketCap: unknown;
  updatedAt: unknown;
}

export function EtfFundamentalsChart({ etfPriceData }: Pick<EtfFundamentalsProps, "etfPriceData">) {
  return (
    <ResponsiveContainer width="100%" height={250}>
      <AreaChart data={etfPriceData}>
        <defs>
          <linearGradient id="etfArea" x1="0" y1="0" x2="0" y2="1">
            <stop offset="5%" stopColor="#1f8a70" stopOpacity={0.35} />
            <stop offset="95%" stopColor="#1f8a70" stopOpacity={0.02} />
          </linearGradient>
        </defs>
        <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.2)" />
        <XAxis dataKey="label" />
        <YAxis width={64} />
        <Tooltip />
        <Area type="monotone" dataKey="value" stroke="#1f8a70" fill="url(#etfArea)" />
      </AreaChart>
    </ResponsiveContainer>
  );
}

export function EtfFundamentalsDetails({
  etfClassification,
  etfMarket,
  etfRange,
  etfLiquidity,
  etfTracking,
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
  profileIpoDate,
  profileSharesOutstanding,
  profileMarketCap,
  updatedAt
}: Omit<EtfFundamentalsProps, "etfPriceData">) {
  return (
    <Panel title="ETF Overview">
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
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>IPO Date</strong><div>{formatMetric(profileIpoDate)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Profile Shares Out</strong><div>{formatMetric(profileSharesOutstanding)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Profile Market Cap</strong><div>{formatMetric(profileMarketCap)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Logo</strong><div>{formatMetric(profileLogo)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Phone</strong><div>{formatMetric(profilePhone)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Website</strong><div>{formatMetric(profileWebsite)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Updated At</strong><div>{formatMetric(updatedAt)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Is ETF</strong><div>{formatMetric(etfClassification.is_etf)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Segment</strong><div>{formatMetric(etfClassification.segment)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Series</strong><div>{formatMetric(etfClassification.series)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Is Delisted</strong><div>{formatMetric(etfClassification.is_delisted)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Class Industry</strong><div>{formatMetric(etfClassification.industry)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Last Price</strong><div>{formatMetric(etfMarket.last_price)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>NAV</strong><div>{formatMetric(etfMarket.nav ?? etfTracking.nav)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Price Change</strong><div>{formatMetric(etfMarket.price_change)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>% Change</strong><div>{formatMetric(etfMarket.percent_change)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Open</strong><div>{formatMetric(etfMarket.open)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Previous Close</strong><div>{formatMetric(etfMarket.previous_close)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>VWAP</strong><div>{formatMetric(etfMarket.vwap)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tick Size</strong><div>{formatMetric(etfMarket.tick_size)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Upper Circuit</strong><div>{formatMetric(etfMarket.upper_circuit)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Lower Circuit</strong><div>{formatMetric(etfMarket.lower_circuit)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Day High</strong><div>{formatMetric(etfRange.day_high)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Day Low</strong><div>{formatMetric(etfRange.day_low)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year High</strong><div>{formatMetric(etfRange.year_high)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year High Date</strong><div>{formatMetric(etfRange.year_high_date)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year Low</strong><div>{formatMetric(etfRange.year_low)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Year Low Date</strong><div>{formatMetric(etfRange.year_low_date)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Liq Shares Out</strong><div>{formatMetric(etfLiquidity.shares_outstanding)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Face Value</strong><div>{formatMetric(etfLiquidity.face_value)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Derivatives Enabled</strong><div>{formatMetric(etfLiquidity.derivatives_enabled)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Trading Status</strong><div>{formatMetric(etfLiquidity.trading_status)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Trading Segment</strong><div>{formatMetric(etfLiquidity.trading_segment)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>SLB Enabled</strong><div>{formatMetric(etfLiquidity.slb_enabled)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tracking NAV</strong><div>{formatMetric(etfTracking.nav)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tracking Price</strong><div>{formatMetric(etfTracking.price)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>NAV Discount</strong><div>{formatMetric(etfTracking.nav_discount)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tracking MCap</strong><div>{formatMetric(etfTracking.market_cap)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tracking Index</strong><div>{formatMetric(etfTracking.tracking_index)}</div></div>
      </div>
    </Panel>
  );
}

