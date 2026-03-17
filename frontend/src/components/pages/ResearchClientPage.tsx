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
    <div className="page-stack">
      <Topbar title="Research Workbench" subtitle="Correlation, portfolio risk, and factor decay diagnostics" right={error ? <span className="badge">{error}</span> : null} />

      <div className="grid">
        <div className="col-4">
          <Panel title="Correlation Engine">
            <div className="control-row">
              <input className="input" value={symbolA} onChange={(e) => setSymbolA(e.target.value.toUpperCase())} />
              <input className="input" value={symbolB} onChange={(e) => setSymbolB(e.target.value.toUpperCase())} />
              <button className="button" onClick={runCorrelation}>
                {loading === "correlation" ? "Running" : "Run"}
              </button>
            </div>
            <JsonPreview data={correlation} />
          </Panel>
        </div>

        <div className="col-4">
          <Panel title="Portfolio Risk Engine">
            <div className="control-row">
              <input className="input workbench-wide-input" value={symbols} onChange={(e) => setSymbols(e.target.value.toUpperCase())} />
              <button className="button" onClick={runRisk}>
                {loading === "risk" ? "Running" : "Run"}
              </button>
            </div>
            <JsonPreview data={risk} />
          </Panel>
        </div>

        <div className="col-4">
          <Panel title="Backtest Decay">
            <div className="control-row">
              <input className="input" value={factor} onChange={(e) => setFactor(e.target.value)} />
              <button className="button" onClick={runDecay}>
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
