"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function ResearchClientPage() {
  const [symbolA, setSymbolA] = useState("AAPL");
  const [symbolB, setSymbolB] = useState("MSFT");
  const [symbols, setSymbols] = useState("AAPL,MSFT,NVDA");
  const [factor, setFactor] = useState("quality");

  const [correlation, setCorrelation] = useState<unknown>(null);
  const [risk, setRisk] = useState<unknown>(null);
  const [decay, setDecay] = useState<unknown>(null);
  const [loading, setLoading] = useState<"" | "correlation" | "risk" | "decay">("");
  const [error, setError] = useState("");

  const runCorrelation = async () => {
    setLoading("correlation");
    setError("");
    try {
      setCorrelation(await endpoints.correlation(symbolA, symbolB, "NASDAQ"));
    } catch (err) {
      setError(err instanceof Error ? err.message : "Correlation request failed");
    } finally {
      setLoading("");
    }
  };

  const runRisk = async () => {
    setLoading("risk");
    setError("");
    try {
      setRisk(await endpoints.portfolioRisk(symbols));
    } catch (err) {
      setError(err instanceof Error ? err.message : "Risk request failed");
    } finally {
      setLoading("");
    }
  };

  const runDecay = async () => {
    setLoading("decay");
    setError("");
    try {
      setDecay(await endpoints.backtestDecay(factor));
    } catch (err) {
      setError(err instanceof Error ? err.message : "Decay request failed");
    } finally {
      setLoading("");
    }
  };

  return (
    <div className="flex flex-col gap-3.5">
      <Topbar
        title="Research Workbench"
        subtitle="Correlation, portfolio risk, and factor decay diagnostics"
        right={error ? <span className="inline-flex items-center rounded-full border border-(--border) bg-white px-2.5 py-1 text-[0.75rem] text-(--text-muted)">{error}</span> : null}
      />

      <div className="grid grid-cols-12 gap-3.5">
        <div className="col-span-12 lg:col-span-4">
          <Panel title="Correlation Engine">
            <div className="mb-2.5 flex flex-wrap gap-2">
              <input className="rounded-lg border border-(--border) bg-white px-2.5 py-2" value={symbolA} onChange={(e) => setSymbolA(e.target.value.toUpperCase())} />
              <input className="rounded-lg border border-(--border) bg-white px-2.5 py-2" value={symbolB} onChange={(e) => setSymbolB(e.target.value.toUpperCase())} />
              <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105" onClick={runCorrelation}>
                {loading === "correlation" ? "Running" : "Run"}
              </button>
            </div>
            <JsonPreview data={correlation} />
          </Panel>
        </div>

        <div className="col-span-12 lg:col-span-4">
          <Panel title="Portfolio Risk Engine">
            <div className="mb-2.5 flex flex-wrap gap-2">
              <input className="min-w-[220px] flex-1 rounded-lg border border-(--border) bg-white px-2.5 py-2" value={symbols} onChange={(e) => setSymbols(e.target.value.toUpperCase())} />
              <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105" onClick={runRisk}>
                {loading === "risk" ? "Running" : "Run"}
              </button>
            </div>
            <JsonPreview data={risk} />
          </Panel>
        </div>

        <div className="col-span-12 lg:col-span-4">
          <Panel title="Backtest Decay">
            <div className="mb-2.5 flex flex-wrap gap-2">
              <input className="rounded-lg border border-(--border) bg-white px-2.5 py-2" value={factor} onChange={(e) => setFactor(e.target.value)} />
              <button className="rounded-lg bg-(--primary) px-3 py-2 text-white transition hover:brightness-105" onClick={runDecay}>
                {loading === "decay" ? "Running" : "Run"}
              </button>
            </div>
            <JsonPreview data={decay} />
          </Panel>
        </div>
      </div>
    </div>
  );
}
