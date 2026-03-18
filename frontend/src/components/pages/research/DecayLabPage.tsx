"use client";

import { useState } from "react";
import { Topbar } from "@/components/layout/Topbar";
import { Panel } from "@/components/ui/Panel";
import { JsonPreview } from "@/components/ui/JsonPreview";
import { endpoints } from "@/lib/api/endpoints";

export function DecayLabPage() {
  const [factor, setFactor] = useState("quality");
  const [payload, setPayload] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const run = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await endpoints.backtestDecay(factor);
      setPayload(data);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Decay request failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="page-stack">
      <Topbar title="Decay Lab" subtitle="Factor persistence and alpha durability analysis" right={error ? <span className="badge">{error}</span> : null} />
      <Panel title="Run Decay Analysis">
        <div className="control-row">
          <input className="input" value={factor} onChange={(e) => setFactor(e.target.value)} />
          <button className="button" onClick={run} disabled={loading}>{loading ? "Running" : "Run"}</button>
        </div>
        <JsonPreview data={payload} />
      </Panel>
    </div>
  );
}
