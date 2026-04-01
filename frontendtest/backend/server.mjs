import express from "express";
import multer from "multer";
import {
  S3Client,
  PutObjectCommand,
  HeadObjectCommand,
  DeleteObjectCommand
} from "@aws-sdk/client-s3";
import { NodeHttpHandler } from "@smithy/node-http-handler";
import https from "https";
import cors from "cors";
import mongoose from "mongoose";

const app = express();
const PORT = Number(process.env.PORT) || 3001;
const FRONTEND_ORIGIN = process.env.FRONTEND_ORIGIN || "http://localhost:3000";
const MONGO_URI = process.env.MONGO_URI || "mongodb+srv://TrackEatFit:TrackEatFit2004@cluster0.k3klhct.mongodb.net/production";
const R2_ENDPOINT = process.env.R2_ENDPOINT || "https://7a2f9de559ccb68ba8ca0eab954ff17c.r2.cloudflarestorage.com";
const R2_ACCESS_KEY_ID = process.env.R2_ACCESS_KEY_ID || "56d5df7a5552868d72805018578024f8";
const R2_SECRET_ACCESS_KEY = process.env.R2_SECRET_ACCESS_KEY || "1bde9d877435fd9daa21eec77e31ef74743f2b3b8a0a0ae7d1fd8dac1eb03278";
const DEBUG = process.env.DEBUG === "true";
const REQUEST_LOGS = process.env.REQUEST_LOGS !== "false";
const INIT_BATCH_SIZE = Number(process.env.INIT_BATCH_SIZE) || 50;
const INIT_CONCURRENCY = Number(process.env.INIT_CONCURRENCY) || 40;
const R2_CHECK_CONCURRENCY = Number(process.env.R2_CHECK_CONCURRENCY) || 6;
const MAX_RETRIES = Number(process.env.MAX_RETRIES) || 3;
const PROCESSING_TTL_MS = Number(process.env.PROCESSING_TTL_MS) || 5 * 60 * 1000;
const MIN_IMAGE_SIZE = Number(process.env.MIN_IMAGE_SIZE) || 1000;
const MIN_SVG_SIZE = Number(process.env.MIN_SVG_SIZE) || 800;
const VERIFY_CLEANUP = process.env.VERIFY_CLEANUP !== "false";
const R2_SOCKET_TIMEOUT_MS = Number(process.env.R2_SOCKET_TIMEOUT_MS) || 15000;
const R2_CONNECT_TIMEOUT_MS = Number(process.env.R2_CONNECT_TIMEOUT_MS) || 5000;
const R2_OP_TIMEOUT_MS = Number(process.env.R2_OP_TIMEOUT_MS) || 12000;
const R2_OP_RETRIES = Number(process.env.R2_OP_RETRIES) || 1;
const R2_MAX_ATTEMPTS = Number(process.env.R2_MAX_ATTEMPTS) || 3;
const R2_HEAD_CACHE_TTL_MS = Number(process.env.R2_HEAD_CACHE_TTL_MS) || 15000;
const STATS_CACHE_TTL_MS = Number(process.env.STATS_CACHE_TTL_MS) || 3000;
const SKIP_UPLOAD_HEAD_CHECK = process.env.SKIP_UPLOAD_HEAD_CHECK !== "false";

app.use(cors({ origin: FRONTEND_ORIGIN }));
app.use(express.json());

if (REQUEST_LOGS) {
  app.use((req, res, next) => {
    if (req.path === "/stats") {
      return next();
    }

    const startedAt = Date.now();
    console.log(`[REQ] ${req.method} ${req.originalUrl}`);

    res.on("finish", () => {
      const tookMs = Date.now() - startedAt;
      console.log(`[RES] ${req.method} ${req.originalUrl} -> ${res.statusCode} (${tookMs}ms)`);
    });

    next();
  });
}

// ================= DB =================
mongoose.connect(MONGO_URI, {
  maxPoolSize: 50,
  minPoolSize: 10
})
  .then(() => console.log("MongoDB Connected"))
  .catch(err => console.error("Mongo Error:", err));

// ================= MODELS =================
const Instrument = mongoose.model("Instrument", new mongoose.Schema({}, { strict: false }), "instruments");

const Progress = mongoose.model("Progress", new mongoose.Schema({
  isin: String,
  symbol: String,
  clean_symbol: String,
  security_type: String,
  status: String,
  error: String,
  attempts: { type: Number, default: 0 },
  logoUploaded: Boolean,
  completedAt: Date,
  updatedAt: Date
}), "progress");
Progress.schema.index({ isin: 1 }, { unique: true });
Progress.schema.index({ status: 1, error: 1, updatedAt: 1 });

let initPromise = null;
const initState = {
  running: false,
  lastStartedAt: null,
  lastFinishedAt: null,
  lastError: null,
  lastSummary: null,
  progress: {
    total: 0,
    processed: 0,
    done: 0,
    pending: 0
  }
};
const statsCache = {
  value: null,
  expiresAt: 0
};
const r2HeadCache = new Map();
const r2HeadInflight = new Map();

app.get("/health", (req, res) => {
  res.json({ ok: true });
});

// ================= R2 =================
const agent = new https.Agent({
  maxSockets: 200
});

const s3 = new S3Client({
  endpoint: R2_ENDPOINT,
  region: "auto",
  maxAttempts: R2_MAX_ATTEMPTS,
  retryMode: "adaptive",
  credentials: {
    accessKeyId: R2_ACCESS_KEY_ID,
    secretAccessKey: R2_SECRET_ACCESS_KEY
  },
  forcePathStyle: true,
  requestHandler: new NodeHttpHandler({
    httpsAgent: agent,
    connectionTimeout: R2_CONNECT_TIMEOUT_MS,
    socketTimeout: R2_SOCKET_TIMEOUT_MS
  })
});

const BUCKET = "logos";

// ================= MULTER =================
const upload = multer({ limits: { fileSize: 2 * 1024 * 1024 } });

// ================= HELPERS =================
const cleanSymbol = (s = "") => s.replace(/[^a-zA-Z0-9]/g, "").toUpperCase();

const getCleanCryptoSymbol = (s = "") =>
  s.replace(/USDT$/, "").replace(/USDC$/, "").replace(/FDUSD$/, "").toUpperCase();

const normalizeIsin = (isin) => String(isin ?? "").trim();

const buildIsinFilter = (isin) => {
  const normalized = normalizeIsin(isin);
  const num = Number(normalized);
  if (normalized === "") return null;
  if (Number.isFinite(num)) {
    return { isin: { $in: [normalized, num] } };
  }
  return { isin: normalized };
};

const mapLimit = async (arr, limit, fn) => {
  const results = [];
  const executing = [];

  for (const item of arr) {
    const p = Promise.resolve().then(() => fn(item));
    results.push(p);

    if (limit <= arr.length) {
      const e = p.then(() => executing.splice(executing.indexOf(e), 1));
      executing.push(e);

      if (executing.length >= limit) {
        await Promise.race(executing);
      }
    }
  }

  return Promise.all(results);
};

const withTimeout = async (promise, timeoutMs, label) => {
  let timeoutId;
  try {
    const timeoutPromise = new Promise((_, reject) => {
      timeoutId = setTimeout(() => reject(new Error(`${label}_TIMEOUT`)), timeoutMs);
    });
    return await Promise.race([promise, timeoutPromise]);
  } finally {
    clearTimeout(timeoutId);
  }
};

const sendS3 = async (command, label) => {
  let lastError;
  for (let attempt = 0; attempt <= R2_OP_RETRIES; attempt++) {
    try {
      return await withTimeout(s3.send(command), R2_OP_TIMEOUT_MS, label);
    } catch (err) {
      lastError = err;
      if (DEBUG) console.log(`[R2] ${label} failed attempt=${attempt + 1} reason=${err.message}`);
    }
  }
  throw lastError;
};

const getHeadCacheKey = (key) => `${BUCKET}:${key}`;

const invalidateHeadCache = (key) => {
  r2HeadCache.delete(getHeadCacheKey(key));
};

const getHeadMeta = async (key) => {
  const cacheKey = getHeadCacheKey(key);
  const now = Date.now();
  const cached = r2HeadCache.get(cacheKey);
  if (cached && cached.expiresAt > now) return cached.value;

  if (r2HeadInflight.has(cacheKey)) {
    return r2HeadInflight.get(cacheKey);
  }

  const pending = (async () => {
    try {
      const res = await sendS3(new HeadObjectCommand({ Bucket: BUCKET, Key: key }), "HEAD_OBJECT");
      const value = { exists: true, size: res.ContentLength || 0 };
      r2HeadCache.set(cacheKey, { value, expiresAt: now + R2_HEAD_CACHE_TTL_MS });
      return value;
    } catch {
      const value = { exists: false, size: 0 };
      r2HeadCache.set(cacheKey, { value, expiresAt: now + Math.min(R2_HEAD_CACHE_TTL_MS, 3000) });
      return value;
    } finally {
      r2HeadInflight.delete(cacheKey);
    }
  })();

  r2HeadInflight.set(cacheKey, pending);
  return pending;
};

const ELIGIBLE_INSTRUMENT_FILTER = {
  instrument_id: { $exists: true, $ne: null },
  symbol: { $exists: true, $nin: [null, ""] }
};

const isValidAsset = (key, size) => {
  if (typeof size !== "number") return false;
  if (key.endsWith(".svg")) return size >= MIN_SVG_SIZE;
  return size >= MIN_IMAGE_SIZE;
};

const inspectThemeAssets = async (isin, base, theme) => {
  const keys = [
    `${isin}/${base}_${theme}.svg`,
    `${isin}/${base}_${theme}.png`,
    `${isin}/${base}_${theme}.webp`
  ];

  const checks = await mapLimit(keys, R2_CHECK_CONCURRENCY, async (key) => {
    try {
      const meta = await getHeadMeta(key);
      if (!meta.exists) return { key, exists: false, valid: false, size: 0 };
      const size = meta.size || 0;

      if (isValidAsset(key, size)) {
        if (DEBUG) console.log(`Valid ${theme}: ${key} (${size})`);
        return { key, exists: true, valid: true, size };
      }

      if (VERIFY_CLEANUP) {
        if (DEBUG) console.log(`Deleting small ${theme}: ${key} (${size})`);
        await sendS3(new DeleteObjectCommand({ Bucket: BUCKET, Key: key }), "DELETE_OBJECT");
        invalidateHeadCache(key);
      }
      return { key, exists: true, valid: false, size };
    } catch {
      return { key, exists: false, valid: false, size: 0 };
    }
  });

  const valid = checks.filter((c) => c.valid);
  const best = valid[0] || null; // preference order: svg > png > webp
  const duplicates = valid.slice(1);

  if (VERIFY_CLEANUP && duplicates.length) {
    try {
      await Promise.all(duplicates.map((d) =>
        sendS3(new DeleteObjectCommand({ Bucket: BUCKET, Key: d.key }), "DELETE_OBJECT")
      ));
      duplicates.forEach((d) => invalidateHeadCache(d.key));
      if (DEBUG) console.log(`Deduped ${theme} for ${isin}: removed ${duplicates.length} extra file(s)`);
    } catch (err) {
      if (DEBUG) console.log(`[R2] Dedup delete failed for ${isin} theme=${theme} reason=${err.message}`);
    }
  }

  return {
    hasValid: Boolean(best),
    keptKey: best?.key || null,
    keptSize: best?.size || 0
  };
};

const checkIfLogoExists = async (isin, symbol) => {
  const base = cleanSymbol(symbol);
  const [light, dark] = await Promise.all([
    inspectThemeAssets(isin, base, "light"),
    inspectThemeAssets(isin, base, "dark")
  ]);

  return light.hasValid && dark.hasValid;
};

const getCounts = async () => {
  const [instrumentCount, eligibleInstrumentCount, progressCount] = await Promise.all([
    Instrument.countDocuments(),
    Instrument.countDocuments(ELIGIBLE_INSTRUMENT_FILTER),
    Progress.countDocuments()
  ]);
  return { instrumentCount, eligibleInstrumentCount, progressCount };
};

const runInit = async () => {
  if (initPromise) return initPromise;

  initState.running = true;
  initState.lastStartedAt = new Date();
  initState.lastError = null;

  initPromise = (async () => {
    console.log("[INIT] Started");
    const beforeCounts = await getCounts();
    console.log(
      `[INIT] Counts before | instruments=${beforeCounts.instrumentCount} eligible=${beforeCounts.eligibleInstrumentCount} progress=${beforeCounts.progressCount}`
    );

    const totalEligible = beforeCounts.eligibleInstrumentCount;
    if (totalEligible === 0) {
      const emptySummary = {
        total: 0,
        done: 0,
        pending: 0,
        beforeCounts,
        afterCounts: beforeCounts
      };
      initState.lastSummary = emptySummary;
      return emptySummary;
    }
    let done = 0;
    let pending = 0;
    initState.progress = {
      total: totalEligible,
      processed: 0,
      done: 0,
      pending: 0
    };

    const processBatch = async (batch) => {
      const ops = [];

      await mapLimit(batch, INIT_CONCURRENCY, async (inst) => {
        try {
          if (!inst.instrument_id || !inst.symbol) return;

          const normalizedIsin = String(inst.instrument_id);
          const sym = inst.security_type === "Crypto"
            ? getCleanCryptoSymbol(inst.symbol)
            : inst.symbol;

          if (DEBUG) console.log(`Checking: ${sym}`);
          const exists = await checkIfLogoExists(inst.instrument_id, sym);

          if (exists) {
            done += 1;
            if (DEBUG) console.log(`Exists: ${sym}`);
          } else {
            pending += 1;
          }

          initState.progress.processed += 1;
          initState.progress.done = done;
          initState.progress.pending = pending;

          ops.push({
            updateOne: {
              filter: { isin: normalizedIsin },
              update: {
                $set: {
                  isin: normalizedIsin,
                  symbol: inst.symbol,
                  clean_symbol: sym,
                  security_type: inst.security_type || "Equity",
                  status: exists ? "done" : "pending",
                  logoUploaded: exists,
                  attempts: 0,
                  completedAt: exists ? new Date() : null,
                  updatedAt: new Date()
                }
              },
              upsert: true
            }
          });
        } catch (err) {
          pending += 1;
          initState.progress.processed += 1;
          initState.progress.done = done;
          initState.progress.pending = pending;
          if (DEBUG) console.log(`[INIT] Instrument failed isin=${inst.instrument_id} reason=${err.message}`);
          ops.push({
            updateOne: {
              filter: { isin: String(inst.instrument_id) },
              update: {
                $set: {
                  isin: String(inst.instrument_id),
                  symbol: inst.symbol,
                  clean_symbol: inst.symbol,
                  security_type: inst.security_type || "Equity",
                  status: "pending",
                  logoUploaded: false,
                  attempts: 0,
                  completedAt: null,
                  error: "INIT_CHECK_FAILED",
                  updatedAt: new Date()
                }
              },
              upsert: true
            }
          });
        }
      });

      if (ops.length) {
        await Progress.bulkWrite(ops, { ordered: false });
      }
    };

    const cursor = Instrument.find(ELIGIBLE_INSTRUMENT_FILTER, {
      instrument_id: 1,
      symbol: 1,
      security_type: 1
    })
      .sort({ _id: 1 })
      .lean()
      .cursor({ batchSize: INIT_BATCH_SIZE });

    let batch = [];
    for await (const inst of cursor) {
      batch.push(inst);
      if (batch.length >= INIT_BATCH_SIZE) {
        await processBatch(batch);
        batch = [];
        console.log(`${initState.progress.processed}/${totalEligible} | Done: ${done} | Pending: ${pending}`);
      }
    }

    if (batch.length) {
      await processBatch(batch);
      console.log(`${initState.progress.processed}/${totalEligible} | Done: ${done} | Pending: ${pending}`);
    }

    const afterCounts = await getCounts();
    const summary = {
      total: totalEligible,
      done,
      pending,
      beforeCounts,
      afterCounts
    };
    initState.lastSummary = summary;
    statsCache.value = null;
    statsCache.expiresAt = 0;
    console.log(`[INIT] Completed | total=${totalEligible} done=${done} pending=${pending}`);
    console.log(
      `[INIT] Counts after  | instruments=${afterCounts.instrumentCount} eligible=${afterCounts.eligibleInstrumentCount} progress=${afterCounts.progressCount}`
    );
    return summary;
  })()
    .catch((err) => {
      initState.lastError = err?.message || "INIT_FAILED";
      throw err;
    })
    .finally(() => {
      initState.running = false;
      initState.lastFinishedAt = new Date();
      initPromise = null;
    });

  return initPromise;
};

const ensureProgressBootstrapped = async () => {
  const { instrumentCount, eligibleInstrumentCount, progressCount } = await getCounts();
  const aligned = progressCount >= eligibleInstrumentCount && eligibleInstrumentCount > 0;
  if (aligned) return true;

  if (!initPromise) {
    console.log(
      `[BOOT] Progress not ready (instruments=${instrumentCount}, eligible=${eligibleInstrumentCount}, progress=${progressCount}). Triggering init in background.`
    );
    runInit().catch((err) => {
      console.error("[BOOT] Init failed:", err?.message || err);
    });
  }

  return false;
};

// ================= INIT =================
app.get("/init", async (req, res) => {
  try {
    const force = req.query.force === "1" || req.query.force === "true";
    if (initState.running) {
      return res.status(202).json({
        message: "INIT_ALREADY_RUNNING",
        initState
      });
    }

    if (!force) {
      const counts = await getCounts();
      if (counts.eligibleInstrumentCount > 0 && counts.progressCount >= counts.eligibleInstrumentCount) {
        return res.json({
          message: "INIT_SKIPPED_ALREADY_ALIGNED",
          initState,
          counts
        });
      }
    }

    const summary = await runInit();
    res.json({
      ...summary,
      initState
    });
  } catch (err) {
    console.error("Init Error:", err);
    res.status(500).send("Init failed");
  }
});

app.get("/init/status", async (req, res) => {
  try {
    const counts = await getCounts();
    res.json({
      counts,
      initState
    });
  } catch (err) {
    res.status(500).json({ error: "INIT_STATUS_FAILED" });
  }
});

// ================= NEXT =================
app.get("/next", async (req, res) => {
  try {
    const ready = await ensureProgressBootstrapped();
    if (!ready) return res.json(null);

    const staleCutoff = new Date(Date.now() - PROCESSING_TTL_MS);
    const item = await Progress.findOneAndUpdate(
      {
        attempts: { $lt: MAX_RETRIES },
        $or: [
          { status: "pending" },
          {
            status: "failed",
            $or: [
              { error: { $exists: false } },
              { error: null },
              { error: { $ne: "NO_LOGO_AVAILABLE" } }
            ]
          },
          {
            status: "processing",
            updatedAt: { $lt: staleCutoff }
          }
        ]
      },
      {
        $set: { status: "processing", updatedAt: new Date() },
        $inc: { attempts: 1 }
      },
      { new: true, sort: { updatedAt: 1, _id: 1 } }
    );

    if (!item) {
      if (DEBUG) console.log("[NEXT] No pending item");
      return res.json(null);
    }

    let symbol = item.symbol;
    let cleanSymbolValue = item.clean_symbol;
    let securityType = item.security_type || "Equity";

    if (!symbol) {
      const inst = await Instrument.findOne({ instrument_id: item.isin }, {
        symbol: 1,
        security_type: 1
      }).lean();
      if (!inst?.symbol) return res.json(null);

      symbol = inst.symbol;
      securityType = inst.security_type || "Equity";
      cleanSymbolValue = securityType === "Crypto"
        ? getCleanCryptoSymbol(symbol)
        : symbol;

      await Progress.updateOne({ isin: item.isin }, {
        $set: {
          symbol,
          security_type: securityType,
          clean_symbol: cleanSymbolValue,
          updatedAt: new Date()
        }
      });
    }

    if (DEBUG) console.log(`[NEXT] Returning task isin=${item.isin} symbol=${symbol}`);
    res.json({
      isin: item.isin,
      symbol,
      clean_symbol: cleanSymbolValue,
      security_type: securityType,
      attempts: item.attempts
    });
  } catch (err) {
    console.error("Next Error:", err);
    res.status(500).json({ error: "NEXT_FAILED" });
  }
});

app.post("/done", async (req, res) => {
  const { isin } = req.body || {};
  const normalizedIsin = normalizeIsin(isin);
  const isinFilter = buildIsinFilter(isin);
  if (!isinFilter) return res.status(400).json({ error: "isin is required" });

  try {
    const result = await Progress.updateOne(isinFilter, {
      $set: {
        isin: normalizedIsin,
        status: "done",
        logoUploaded: true,
        attempts: 0,
        completedAt: new Date(),
        updatedAt: new Date(),
        error: null
      }
    }, { upsert: true });

    if (DEBUG) {
      console.log(
        `[DONE] Marked complete for isin=${normalizedIsin} matched=${result.matchedCount} modified=${result.modifiedCount} upserted=${result.upsertedCount}`
      );
    }
    statsCache.value = null;
    statsCache.expiresAt = 0;
    res.sendStatus(200);
  } catch (err) {
    console.error("Done Error:", err);
    res.status(500).json({ error: "DONE_FAILED" });
  }
});

app.post("/error", async (req, res) => {
  const { isin, error } = req.body || {};
  const normalizedIsin = normalizeIsin(isin);
  const isinFilter = buildIsinFilter(isin);
  if (!isinFilter) return res.status(400).json({ error: "isin is required" });

  try {
    const terminalNoLogo = error === "NO_LOGO_AVAILABLE";

    const result = await Progress.updateOne(isinFilter, {
      $set: {
        isin: normalizedIsin,
        status: terminalNoLogo ? "skipped" : "failed",
        logoUploaded: false,
        error: error || "UNKNOWN_ERROR",
        updatedAt: new Date()
      }
    }, { upsert: true });

    if (DEBUG) {
      console.log(
        `[ERROR] Updated isin=${normalizedIsin} status=${terminalNoLogo ? "skipped" : "failed"} matched=${result.matchedCount} modified=${result.modifiedCount} upserted=${result.upsertedCount} reason=${error || "UNKNOWN_ERROR"}`
      );
    }
    statsCache.value = null;
    statsCache.expiresAt = 0;
    res.sendStatus(200);
  } catch (err) {
    console.error("Error Route Failed:", err);
    res.status(500).json({ error: "ERROR_UPDATE_FAILED" });
  }
});

// ================= UPLOAD =================
app.post("/upload-logo", upload.single("file"), async (req, res) => {
  if (!req.file) return res.sendStatus(400);

  const { isin, symbol, theme, format } = req.body || {};
  if (!isin || !symbol || !theme || !format) {
    return res.status(400).json({ error: "isin, symbol, theme, format are required" });
  }

  const size = req.file.buffer.length;

  if (size < 1000) {
    if (DEBUG) console.log("Small image rejected");
    return res.sendStatus(400);
  }

  const key = `${isin}/${cleanSymbol(symbol)}_${theme}.${format}`;

  if (DEBUG) console.log(`[UPLOAD] key=${key} size=${size}`);

  if (!SKIP_UPLOAD_HEAD_CHECK) {
    try {
      const existing = await getHeadMeta(key);

      if (existing.exists && (existing.size || 0) > 1000) {
        if (DEBUG) console.log(`Skip upload: ${key}`);
        return res.sendStatus(200);
      }

      await sendS3(new DeleteObjectCommand({ Bucket: BUCKET, Key: key }), "DELETE_OBJECT");
      invalidateHeadCache(key);
    } catch {
      // no-op
    }
  }

  await sendS3(new PutObjectCommand({
    Bucket: BUCKET,
    Key: key,
    Body: req.file.buffer,
    ContentType: req.file.mimetype
  }), "PUT_OBJECT");
  r2HeadCache.set(getHeadCacheKey(key), {
    value: { exists: true, size },
    expiresAt: Date.now() + R2_HEAD_CACHE_TTL_MS
  });

  if (DEBUG) console.log(`Uploaded: ${key}`);

  res.sendStatus(200);
});

app.get("/stats", async (req, res) => {
  try {
    const now = Date.now();
    if (statsCache.value && now < statsCache.expiresAt) {
      return res.json(statsCache.value);
    }

    const grouped = await Progress.aggregate([
      {
        $group: {
          _id: "$status",
          count: { $sum: 1 }
        }
      }
    ]);

    const counts = grouped.reduce((acc, row) => {
      acc[row._id] = row.count;
      return acc;
    }, {});

    const total = Object.values(counts).reduce((sum, c) => sum + c, 0);
    const done = counts.done || 0;
    const failed = counts.failed || 0;
    const pending = counts.pending || 0;
    const processing = counts.processing || 0;
    const skipped = counts.skipped || 0;

    const payload = {
      total,
      done,
      failed,
      pending,
      processing,
      skipped
    };

    statsCache.value = payload;
    statsCache.expiresAt = now + STATS_CACHE_TTL_MS;
    res.json(payload);
  } catch (err) {
    console.error("Stats Error:", err);
    res.status(500).send("Stats failed");
  }
});

// ================= START =================
app.listen(PORT, () => {
  console.log(`Advanced Backend Running on port ${PORT}`);
  console.log(`Allowed frontend origin: ${FRONTEND_ORIGIN}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
});
