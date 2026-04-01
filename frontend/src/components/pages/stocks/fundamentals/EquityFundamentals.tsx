import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Panel } from "@/components/ui/Panel";
import { asRecord, formatMetric } from "./format";

interface EquityChartPoint {
  label: string;
  eps: number;
  de: number;
}

interface EquityFundamentalsProps {
  equityRatioTrendData: EquityChartPoint[];
  ratios: Record<string, unknown>[];
  financials: Record<string, unknown>[];
  earnings: Record<string, unknown>[];
}

export function EquityFundamentalsChart({ equityRatioTrendData }: Pick<EquityFundamentalsProps, "equityRatioTrendData">) {
  return (
    <ResponsiveContainer width="100%" height={250}>
      <LineChart data={equityRatioTrendData}>
        <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.2)" />
        <XAxis dataKey="label" />
        <YAxis width={44} />
        <Tooltip />
        <Line type="monotone" dataKey="eps" stroke="#1f8a70" strokeWidth={2.5} dot={false} />
        <Line type="monotone" dataKey="de" stroke="#f39c12" strokeWidth={2.2} dot={false} />
      </LineChart>
    </ResponsiveContainer>
  );
}

export function EquityFundamentalsDetails({ ratios, financials, earnings }: Omit<EquityFundamentalsProps, "equityRatioTrendData">) {
  const latestRatioRow = ratios.length > 0 ? ratios[0] : {};
  const latestRatioMetric = asRecord(latestRatioRow.metric ?? latestRatioRow.metrics) ?? {};

  return (
    <>
      <Panel title="Latest Ratio Snapshot">
        <div className="grid grid-cols-12 gap-3.5">
          <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Revenue TTM</strong><div>{formatMetric(latestRatioMetric.revenueTTM)}</div></div>
          <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Net Income TTM</strong><div>{formatMetric(latestRatioMetric.netIncomeTTM)}</div></div>
          <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>EPS TTM</strong><div>{formatMetric(latestRatioMetric.epsTTM)}</div></div>
          <div className="col-span-12 sm:col-span-6 xl:col-span-3"><strong>Debt/Equity</strong><div>{formatMetric(latestRatioMetric.debtToEquity)}</div></div>
        </div>
      </Panel>

      <Panel title="All Financial Statement Rows">
        {financials.length > 0 ? (
          <div>
            {financials.map((row, idx) => (
              <div key={`${String(row.endDate ?? row.period ?? "row")}-${idx}`} className="mb-2 rounded-[10px] border border-dashed border-[#c8d9d1] bg-[#fbfdfc] p-2.5 text-[#3f5953] last:mb-0">
                {`${String(row.endDate ?? "n/a")} | Period: ${String(row.period ?? "n/a")} | Year: ${String(row.year ?? "n/a")} | Quarter: ${String(row.quarter ?? "n/a")}`}
              </div>
            ))}
          </div>
        ) : (
          <div className="m-0 leading-[1.55] text-(--text-muted)">No financial statement rows available.</div>
        )}
      </Panel>

      <Panel title="All Ratios Rows">
        {ratios.length > 0 ? (
          <div>
            {ratios.map((row, idx) => {
              const metric = asRecord(row.metric ?? row.metrics) ?? {};
              return (
                <div key={`${String(row.date ?? "date")}-${idx}`} className="mb-2 rounded-[10px] border border-dashed border-[#c8d9d1] bg-[#fbfdfc] p-2.5 text-[#3f5953] last:mb-0">
                  {`${String(row.date ?? "n/a")} | Revenue TTM: ${formatMetric(metric.revenueTTM)} | Net Income TTM: ${formatMetric(metric.netIncomeTTM)} | EPS TTM: ${formatMetric(metric.epsTTM)}`}
                </div>
              );
            })}
          </div>
        ) : (
          <div className="m-0 leading-[1.55] text-(--text-muted)">No ratios rows available.</div>
        )}
      </Panel>

      <Panel title="All Earnings Rows">
        {earnings.length > 0 ? (
          <div>
            {earnings.map((row, idx) => (
              <div key={`${String(row.period ?? "period")}-${idx}`} className="mb-2 rounded-[10px] border border-dashed border-[#c8d9d1] bg-[#fbfdfc] p-2.5 text-[#3f5953] last:mb-0">
                {`${String(row.period ?? row.endDate ?? "n/a")} | Actual: ${formatMetric(row.actual)} | Estimate: ${formatMetric(row.estimate)} | Surprise: ${formatMetric(row.surprisePercent)}`}
              </div>
            ))}
          </div>
        ) : (
          <div className="m-0 leading-[1.55] text-(--text-muted)">No earnings rows available.</div>
        )}
      </Panel>
    </>
  );
}


