"use client";

import Link from "next/link";
import { useEffect, useMemo, useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

interface MarketStockFundamentalsPageProps {
  symbol: string;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" ? (value as Record<string, unknown>) : null;
}

function formatMetric(value: unknown): string {
  if (typeof value === "number") {
    return Number.isFinite(value) ? value.toLocaleString(undefined, { maximumFractionDigits: 2 }) : "-";
  }
  if (typeof value === "string" && value.trim()) return value;
  return "-";
}

export function MarketStockFundamentalsPage({ symbol }: MarketStockFundamentalsPageProps) {
  const [profile, setProfile] = useState<unknown>(null);
  const [ratios, setRatios] = useState<unknown>(null);
  const [earnings, setEarnings] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    const normalized = symbol.trim().toUpperCase();
    if (!normalized) return;

    let cancelled = false;
    const load = async () => {
      setLoading(true);
      setError("");
      try {
        const [profileData, ratioData, earningsData] = await Promise.all([
          endpoints.secCompanyProfile(normalized),
          endpoints.secRatios(normalized),
          endpoints.secEarnings(normalized, 8)
        ]);
        if (cancelled) return;
        setProfile(profileData);
        setRatios(ratioData);
        setEarnings(earningsData);
      } catch (err) {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to fetch fundamentals");
      } finally {
        if (!cancelled) setLoading(false);
      }
    };

    void load();
    return () => {
      cancelled = true;
    };
  }, [symbol]);

  const profileRec = asRecord(profile) ?? {};
  const ratioRec = asRecord(ratios) ?? {};
  const metricRec = asRecord(ratioRec.metric) ?? {};
  const earningsRec = asRecord(earnings) ?? {};
  const earningsList = useMemo(() => {
    const rows = earningsRec.data;
    return Array.isArray(rows) ? rows.slice(0, 5) : [];
  }, [earningsRec.data]);

  return (
    <div className="page-stack">
      <Topbar
        title={`${symbol.toUpperCase()} Fundamentals`}
        subtitle="SEC profile, financial ratios, and recent earnings snapshots"
        right={<span className="badge"><span className="badge-dot live" /> Fundamentals</span>}
      />

      <section className="market-brief">
        <div className="market-brief-item">
          <div className="market-brief-label">Company</div>
          <div className="market-brief-value">{formatMetric(profileRec.name)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">Exchange</div>
          <div className="market-brief-value">{formatMetric(profileRec.exchange)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">Market Cap</div>
          <div className="market-brief-value">{formatMetric(profileRec.marketCapitalization)}</div>
        </div>
        <div className="market-brief-item">
          <div className="market-brief-label">ROE %</div>
          <div className="market-brief-value">{formatMetric(metricRec.roeTTMPercent)}</div>
        </div>
      </section>

      <Panel title="Key Metrics">
        <div className="grid">
          <div className="col-3"><strong>Revenue TTM</strong><div>{formatMetric(metricRec.revenueTTM)}</div></div>
          <div className="col-3"><strong>Net Income TTM</strong><div>{formatMetric(metricRec.netIncomeTTM)}</div></div>
          <div className="col-3"><strong>EPS TTM</strong><div>{formatMetric(metricRec.epsTTM)}</div></div>
          <div className="col-3"><strong>Debt/Equity</strong><div>{formatMetric(metricRec.debtToEquity)}</div></div>
        </div>
        {loading ? <div className="section-muted">Loading fundamentals...</div> : null}
        {error ? <div className="badge">{error}</div> : null}
      </Panel>

      <Panel title="Recent Earnings">
        {earningsList.length > 0 ? (
          <div>
            {earningsList.map((item, idx) => {
              const row = asRecord(item) ?? {};
              return (
                <div key={`${String(row.period ?? "period")}-${idx}`} className="market-run-item">
                  {`${String(row.period ?? row.endDate ?? "n/a")} | Actual: ${formatMetric(row.actual)} | Estimate: ${formatMetric(row.estimate)} | Surprise: ${formatMetric(row.surprisePercent)}`}
                </div>
              );
            })}
          </div>
        ) : (
          <div className="section-muted">No recent earnings rows available.</div>
        )}
      </Panel>

      <div className="grid">
        <Panel title="Company Profile Raw" className="col-6">
          <JsonPreview data={profile} />
        </Panel>
        <Panel title="Ratios Raw" className="col-6">
          <JsonPreview data={ratios} />
        </Panel>
      </div>

      <Panel title="Earnings Raw">
        <JsonPreview data={earnings} />
      </Panel>

      <Link href="/market" className="button">Back to Market Desk</Link>
    </div>
  );
}
