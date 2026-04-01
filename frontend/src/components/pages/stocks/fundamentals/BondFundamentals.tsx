import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Panel } from "@/components/ui/Panel";
import { formatMetric } from "./format";

interface BondChartPoint {
  label: string;
  value: number;
}

interface BondFundamentalsProps {
  bondSnapshotData: BondChartPoint[];
  bondSpec: Record<string, unknown>;
  bondMarket: Record<string, unknown>;
  bondLiquidity: Record<string, unknown>;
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

export function BondFundamentalsChart({ bondSnapshotData }: Pick<BondFundamentalsProps, "bondSnapshotData">) {
  return (
    <ResponsiveContainer width="100%" height={250}>
      <BarChart data={bondSnapshotData}>
        <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.2)" />
        <XAxis dataKey="label" />
        <YAxis width={44} />
        <Tooltip />
        <Bar dataKey="value" fill="#1f8a70" radius={[6, 6, 0, 0]} />
      </BarChart>
    </ResponsiveContainer>
  );
}

export function BondFundamentalsDetails({
  bondSpec,
  bondMarket,
  bondLiquidity,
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
}: Omit<BondFundamentalsProps, "bondSnapshotData">) {
  return (
    <Panel title="Bond Overview">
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
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Logo</strong><div>{formatMetric(profileLogo)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Phone</strong><div>{formatMetric(profilePhone)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Website</strong><div>{formatMetric(profileWebsite)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Updated At</strong><div>{formatMetric(updatedAt)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Issuer</strong><div>{formatMetric(bondSpec.issuer)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Coupon Type</strong><div>{formatMetric(bondSpec.coupon_type)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Coupon Rate</strong><div>{formatMetric(bondSpec.coupon_rate)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Interest Frequency</strong><div>{formatMetric(bondSpec.interest_frequency)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Maturity Date</strong><div>{formatMetric(bondSpec.maturity_date)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Tenor Years</strong><div>{formatMetric(bondSpec.tenor_years)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Face Value</strong><div>{formatMetric(bondSpec.face_value)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Clean Price</strong><div>{formatMetric(bondMarket.clean_price)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Dirty Price</strong><div>{formatMetric(bondMarket.dirty_price)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Yield To Maturity</strong><div>{formatMetric(bondMarket.yield_to_maturity)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Accrued Interest</strong><div>{formatMetric(bondMarket.accrued_interest)}</div></div>

        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Issue Size</strong><div>{formatMetric(bondLiquidity.issue_size)}</div></div>
        <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Outstanding Amount</strong><div>{formatMetric(bondLiquidity.outstanding_amount)}</div></div>
      </div>
    </Panel>
  );
}

