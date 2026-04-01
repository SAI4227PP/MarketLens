import React, { useEffect, useState, useRef, useCallback } from "react";

const CLIENT_ID = "1idL738w7mnPlddEovV";
const WORKERS = 5;
const API_BASE_URL = (process.env.REACT_APP_API_BASE_URL || "http://localhost:3001").replace(/\/$/, "");

const normalizeCryptoSymbol = (sym = "") => {
  return sym
    .replace(/^1000/, "")
    .replace(/[0-9]+$/, "")
    .toUpperCase();
};

const normalizeTickerSymbol = (sym = "") => {
  return String(sym || "")
    .replace(/[^a-zA-Z0-9]/g, "")
    .toUpperCase();
};

const apiUrl = (path) => `${API_BASE_URL}${path}`;

const apiFetch = async (path, options = {}) => {
  const response = await fetch(apiUrl(path), options);
  if (!response.ok) {
    throw new Error(`API ${path} failed with ${response.status}`);
  }
  return response;
};

const fetchLogo = async (task, theme, format) => {
  try {
    const { isin, symbol, clean_symbol, security_type } = task;
    const fetchFromUrl = async (url) => {
      const res = await fetch(url);
      if (!res.ok) return null;

      const blob = await res.blob();
      if (!blob.type.startsWith("image")) return null;
      if (blob.size < 1000 || (blob.type.includes("svg") && blob.size < 800)) return null;
      return blob;
    };

    if (security_type === "Crypto") {
      const finalSymbol = normalizeCryptoSymbol(clean_symbol || symbol);
      const cryptoUrl = `https://cdn.brandfetch.io/crypto/${finalSymbol}?c=${CLIENT_ID}&theme=${theme}&format=${format}`;
      return fetchFromUrl(cryptoUrl);
    }

    const isinUrl = `https://cdn.brandfetch.io/isin/${isin}?c=${CLIENT_ID}&theme=${theme}&format=${format}`;
    const byIsin = await fetchFromUrl(isinUrl);
    if (byIsin) return byIsin;

    const fallbackSymbol = normalizeTickerSymbol(clean_symbol || symbol);
    if (!fallbackSymbol) return null;

    const tickerUrl = `https://cdn.brandfetch.io/ticker/${fallbackSymbol}?c=${CLIENT_ID}&theme=${theme}&format=${format}`;
    return fetchFromUrl(tickerUrl);
  } catch {
    return null;
  }
};

const fetchBestLogo = async (task, theme) => {
  let res = await fetchLogo(task, theme, "svg");
  if (res && res.type.includes("svg")) return res;

  res = await fetchLogo(task, theme, "png");
  if (res && (res.type.includes("png") || res.type.includes("webp"))) return res;

  return fetchLogo(task, theme, "webp");
};

const getFormat = (blob) => {
  if (!blob) return null;
  if (blob.type.includes("svg")) return "svg";
  if (blob.type.includes("png")) return "png";
  if (blob.type.includes("webp")) return "webp";
  return null;
};

export default function LogoProcessor() {
  const [logs, setLogs] = useState([]);
  const [stats, setStats] = useState({ total: 0, done: 0, failed: 0 });

  const isRunning = useRef(true);
  const hasStarted = useRef(false);
  const workersStarted = useRef(false);
  const failureCount = useRef(0);
  const isCoolingDown = useRef(false);

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  const addLog = (msg) => {
    setLogs((prev) => [...prev.slice(-200), msg]);
  };

  const upload = async (isin, symbol, blob, theme, format) => {
    if (!blob || !format) return;

    const fd = new FormData();
    fd.append("file", blob);
    fd.append("isin", isin);
    fd.append("symbol", symbol);
    fd.append("theme", theme);
    fd.append("format", format);

    await apiFetch("/upload-logo", {
      method: "POST",
      body: fd
    });
  };

  const processOne = useCallback(async (task) => {
    const { isin, symbol } = task;
    addLog(`Processing ${symbol}`);

    try {
      const [light, dark] = await Promise.all([
        fetchBestLogo(task, "light"),
        fetchBestLogo(task, "dark")
      ]);

      if (!light || !dark) {
        await apiFetch("/error", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ isin, error: "NO_LOGO_AVAILABLE" })
        });

        addLog(`No logo available: ${symbol}`);
        return;
      }

      const fmtLight = getFormat(light);
      const fmtDark = getFormat(dark);

      await Promise.all([
        upload(isin, symbol, light, "light", fmtLight),
        upload(isin, symbol, dark, "dark", fmtDark)
      ]);

      await apiFetch("/done", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ isin })
      });

      failureCount.current = 0;
      addLog(`Done: ${symbol}`);
    } catch (err) {
      failureCount.current += 1;
      addLog(`Failed: ${symbol} (${err.message})`);

      try {
        await apiFetch("/error", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ isin, error: err.message })
        });
      } catch {
        addLog("Could not report error to backend");
      }

      if (failureCount.current >= 10 && !isCoolingDown.current) {
        isCoolingDown.current = true;
        addLog("Too many failures, cooling down for 5 minutes...");

        setTimeout(() => {
          failureCount.current = 0;
          isCoolingDown.current = false;
          addLog("Resuming workers...");
        }, 5 * 60 * 1000);
      }
    }
  }, []);

  const updateStats = useCallback(async () => {
    try {
      const res = await apiFetch("/stats");
      const data = await res.json();
      setStats(data);
    } catch {
      addLog("Stats request failed");
    }
  }, []);

  const worker = useCallback(async (id) => {
    addLog(`Worker ${id} started`);

    while (isRunning.current) {
      try {
        if (isCoolingDown.current) {
          await sleep(5000);
          continue;
        }

        const res = await apiFetch("/next");
        const task = await res.json();

        if (task) {
          await processOne(task);
          continue;
        }

        await sleep(500);
      } catch {
        addLog(`Worker ${id} error`);
        await sleep(1000);
      }
    }
  }, [processOne]);

  const startWorkers = useCallback(() => {
    if (workersStarted.current) return;
    workersStarted.current = true;
    addLog("Starting workers...");
    for (let i = 0; i < WORKERS; i++) {
      worker(i + 1);
    }
  }, [worker]);

  useEffect(() => {
    if (hasStarted.current) return;
    hasStarted.current = true;
    isRunning.current = true;

    addLog("Initializing...");

    const start = async () => {
      try {
        addLog(`Calling init at ${apiUrl("/init")}`);
        const initRes = await fetch(apiUrl("/init"));
        if (!(initRes.ok || initRes.status === 202)) {
          throw new Error(`init failed with ${initRes.status}`);
        }

        let lastInitRetryAt = Date.now();
        while (isRunning.current && !workersStarted.current) {
          const statusRes = await apiFetch("/init/status");
          const status = await statusRes.json();
          const counts = status?.counts || {};
          const progress = status?.initState?.progress || {};
          const running = Boolean(status?.initState?.running);
          const eligible = counts.eligibleInstrumentCount || 0;
          const progressDocs = counts.progressCount || 0;

          addLog(
            `Init progress: ${progress.processed || 0}/${progress.total || 0} | done=${progress.done || 0} pending=${progress.pending || 0} | running=${running} | progressDocs=${progressDocs}/${eligible}`
          );

          if (!running && eligible > 0 && progressDocs >= eligible) {
            addLog("Init completed");
            startWorkers();
            break;
          }

          if (!running && eligible > 0 && progressDocs < eligible) {
            const now = Date.now();
            if (now - lastInitRetryAt >= 10000) {
              addLog("Init not running but progress is incomplete. Re-triggering init...");
              const retryRes = await fetch(apiUrl("/init"));
              if (!(retryRes.ok || retryRes.status === 202)) {
                addLog(`Init re-trigger failed with ${retryRes.status}`);
              }
              lastInitRetryAt = now;
            }
          }

          await sleep(3000);
        }
      } catch (err) {
        addLog(`Init request failed: ${err.message}. Retrying in 5s...`);
        if (isRunning.current && !workersStarted.current) {
          await sleep(5000);
          await start();
        }
      }
    };

    start();

    return () => {
      isRunning.current = false;
    };
  }, [startWorkers]);

  useEffect(() => {
    updateStats();
    const interval = setInterval(updateStats, 10000);
    return () => clearInterval(interval);
  }, [updateStats]);

  const completed = (stats.done || 0) + (stats.failed || 0) + (stats.skipped || 0);
  const percent = stats.total > 0 ? ((completed / stats.total) * 100).toFixed(1) : 0;

  return (
    <div style={{ padding: 20 }}>
      <h2>Logo Processor</h2>

      <div style={{ background: "#eee", height: 25 }}>
        <div
          style={{
            width: `${percent}%`,
            background: "green",
            height: "100%",
            color: "white",
            textAlign: "center"
          }}
        >
          {percent}%
        </div>
      </div>

      <p>
        API: {API_BASE_URL}<br />
        Done: {stats.done || 0} | Failed: {stats.failed || 0} | Skipped: {stats.skipped || 0} | Pending: {stats.pending || 0} | Processing: {stats.processing || 0} | Total: {stats.total || 0}
      </p>

      <div
        style={{
          height: 300,
          overflowY: "scroll",
          background: "#111",
          color: "#0f0",
          padding: 10
        }}
      >
        {logs.map((l, i) => (
          <div key={i}>{l}</div>
        ))}
      </div>
    </div>
  );
}
