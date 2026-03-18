package routes

import (
	"context"
	"errors"
	"fmt"
	"log"
	"marketlens/data/engines/sec"
	companyfundamentals "marketlens/data/engines/company_fundamentals"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	secEngineOnce sync.Once
	secEngineInst *secengine.SECFinancialEngine
	secUniverseJob = &secUniverseLoaderRuntime{}
	secAutoIngestOnce sync.Once
	companyFundEngineOnce sync.Once
	companyFundEngineInst *companyfundamentals.Engine
	companyFundEngineErr error
)

type secUniverseLoaderRuntime struct {
	mu          sync.Mutex
	running     bool
	startedAt   time.Time
	completedAt time.Time
	lastError   string
	summary     secengine.IngestSummary
	cancel      context.CancelFunc
}

func getSECEngine() *secengine.SECFinancialEngine {
	secEngineOnce.Do(func() {
		latestPriceKey := os.Getenv("SEC_LATEST_PRICE_KEY")
		if latestPriceKey == "" {
			latestPriceKey = envOrDefault("SEC_TRADE_STREAM_KEY", "market.price.latest")
		}
		cfg := secengine.SECFinancialEngineConfig{
			BaseURL:             envOrDefault("SEC_BASE_URL", "https://data.sec.gov"),
			UserAgent:           envOrDefault("SEC_USER_AGENT", "MarketLens/1.0 (ops@marketlens.local)"),
			RedisAddr:           envOrDefault("SEC_REDIS_ADDR", "localhost:6379"),
			RedisTTL:            durationSecondsEnvOrDefault("SEC_REDIS_TTL_SECONDS", 21600),
			FactsCacheTTL:       durationSecondsEnvOrDefault("SEC_FACTS_CACHE_TTL_SECONDS", 43200),
			TradeStreamKey:      latestPriceKey,
			RealtimeFactorMinInterval: durationSecondsEnvOrDefault("SEC_REALTIME_FACTOR_MIN_INTERVAL_SECONDS", 30),
			PostgresDSN:         envOrDefault("SEC_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")),
			ClickHouseEndpoint:  envOrDefault("SEC_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("SEC_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data")),
			ClickHouseRestTable: envOrDefault("SEC_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			ClickHouseTicksDB:   envOrDefault("SEC_CLICKHOUSE_TICKS_DATABASE", envOrDefault("CLICKHOUSE_DATABASE", "market_stream")),
			ClickHouseTicksTable: envOrDefault("SEC_CLICKHOUSE_TICKS_TABLE", envOrDefault("CLICKHOUSE_TICKS_TABLE", "ticks")),
			TimeseriesTable:     envOrDefault("SEC_CLICKHOUSE_TIMESERIES_TABLE", "fundamentals_timeseries"),
			FactorsTable:        envOrDefault("SEC_CLICKHOUSE_FACTORS_TABLE", "fundamental_factors"),
			FactorTimeseriesTable: envOrDefault("SEC_CLICKHOUSE_FACTOR_TIMESERIES_TABLE", "factor_timeseries"),
			KafkaBrokers:        envOrDefault("SEC_KAFKA_BROKERS", envOrDefault("KAFKA_BROKERS", "")),
			FilingsTopic:        envOrDefault("SEC_FILINGS_TOPIC", "market.sec.filings"),
		}
		secEngineInst = secengine.NewSECFinancialEngineWithConfig(cfg)
		startSECAutoIngestIfEnabled(secEngineInst)
	})
	return secEngineInst
}

func startSECAutoIngestIfEnabled(engine *secengine.SECFinancialEngine) {
	secAutoIngestOnce.Do(func() {
		if strings.ToLower(strings.TrimSpace(os.Getenv("SEC_AUTO_INGEST_ENABLED"))) != "true" {
			return
		}
		workers := intEnvWithFallback(os.Getenv("SEC_AUTO_INGEST_WORKERS"), 20)
		limit := intEnvWithFallback(os.Getenv("SEC_AUTO_INGEST_LIMIT"), 0)
		interval := durationSecondsEnvOrDefault("SEC_AUTO_INGEST_INTERVAL_SECONDS", 86400)
		if interval <= 0 {
			interval = 86400
		}
		go func() {
			ingestor := secengine.NewDailyFundamentalIngestor(engine)
			ticker := time.NewTicker(interval * time.Second)
			defer ticker.Stop()
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour)
				summary, err := ingestor.Run(ctx, workers, limit)
				cancel()
				if err != nil {
					log.Printf("sec auto-ingest failed: %v", err)
				} else {
					log.Printf("sec auto-ingest complete: total=%d succeeded=%d failed=%d rows=%d factors=%d",
						summary.TotalSymbols, summary.Succeeded, summary.Failed, summary.RowsInserted, summary.FactorRowsInserted)
				}
				<-ticker.C
			}
		}()
	})
}

func useSECFundamentalsEngine() bool {
	v := os.Getenv("FINANCIALS_ENGINE")
	return v == "sec" || v == "SEC"
}

func withSECEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *secengine.SECFinancialEngine) (any, error),
) {
	engine := getSECEngine()
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	payload, err := fn(ctx, engine)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func getCompanyFundamentalsEngine() (*companyfundamentals.Engine, error) {
	companyFundEngineOnce.Do(func() {
		cfg := companyfundamentals.EngineConfig{
			BaseURL:             envOrDefault("SEC_BASE_URL", "https://data.sec.gov"),
			UserAgent:           envOrDefault("SEC_USER_AGENT", "MarketLens/1.0 (ops@marketlens.local)"),
			RedisAddr:           envOrDefault("SEC_REDIS_ADDR", "localhost:6379"),
			RedisTTL:            durationSecondsEnvOrDefault("SEC_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("SEC_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")),
			ClickHouseEndpoint:  envOrDefault("SEC_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("SEC_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data")),
			ClickHouseRestTable: envOrDefault("SEC_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			TimeseriesTable:     envOrDefault("SEC_CLICKHOUSE_TIMESERIES_TABLE", "fundamentals_timeseries"),
			FactorsTable:        envOrDefault("SEC_CLICKHOUSE_FACTORS_TABLE", "fundamental_factors"),
			RequestTimeout:      durationSecondsEnvOrDefault("SEC_QUERY_TIMEOUT_SECONDS", 10),
		}
		if strings.TrimSpace(cfg.PostgresDSN) == "" {
			companyFundEngineErr = errors.New("company fundamentals backend is not configured")
			return
		}
		companyFundEngineInst = companyfundamentals.NewEngineWithConfig(cfg)
	})
	return companyFundEngineInst, companyFundEngineErr
}

func withCompanyFundamentalsEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *companyfundamentals.Engine) (any, error),
) {
	engine, err := getCompanyFundamentalsEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		if companyfundamentals.IsNotFound(callErr) {
			writeError(w, http.StatusNotFound, callErr.Error())
			return
		}
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func CompanyFundamentalsFinancialsReportedHandler(w http.ResponseWriter, r *http.Request) {
	SECFinancialsReportedHandler(w, r)
}

func CompanyFundamentalsCompanyProfileHandler(w http.ResponseWriter, r *http.Request) {
	SECCompanyProfileHandler(w, r)
}

func CompanyFundamentalsRatiosHandler(w http.ResponseWriter, r *http.Request) {
	SECRatiosHandler(w, r)
}

func CompanyFundamentalsEarningsHandler(w http.ResponseWriter, r *http.Request) {
	SECEarningsHandler(w, r)
}

func SECFinancialsReportedHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	page := intEnvWithFallback(r.URL.Query().Get("page"), 1)
	limit := intEnvWithFallback(r.URL.Query().Get("limit"), 100)
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.FinancialsReported(ctx, instrumentID, from, to, page, limit)
	})
}

func SECMetricHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	page := intEnvWithFallback(r.URL.Query().Get("page"), 1)
	limit := intEnvWithFallback(r.URL.Query().Get("limit"), 1)
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.Metric(ctx, instrumentID, page, limit)
	})
}

func SECEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	page := intEnvWithFallback(r.URL.Query().Get("page"), 1)
	limit := intEnvWithFallback(r.URL.Query().Get("limit"), 100)
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.Earnings(ctx, instrumentID, page, limit)
	})
}

func SECCompanyProfileHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.CompanyProfile(ctx, instrumentID)
	})
}

func SECRatiosHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	page := intEnvWithFallback(r.URL.Query().Get("page"), 1)
	limit := intEnvWithFallback(r.URL.Query().Get("limit"), 100)
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.Ratios(ctx, instrumentID, page, limit)
	})
}

func SECFundamentalsTimeseriesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID, err := requireFundamentalsQueryID(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	concept, err := requireQuery(r, "concept")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	limit := intEnvWithFallback(r.URL.Query().Get("limit"), 40)
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.FundamentalTimeseries(ctx, instrumentID, concept, limit)
	})
}

func requireFundamentalsQueryID(r *http.Request) (string, error) {
	if id := strings.TrimSpace(r.URL.Query().Get("instrument_id")); id != "" {
		return id, nil
	}
	return requireQuery(r, "symbol")
}

func SECInsiderTransactionsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchInsiderTransactions(ctx, symbol, from, to)
	})
}

func SECInsiderSentimentHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchInsiderSentiment(ctx, symbol, from, to)
	})
}

func SECFilingsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	limitRaw := strings.TrimSpace(r.URL.Query().Get("limit"))
	limit := 0
	if limitRaw != "" {
		parsed, perr := strconv.Atoi(limitRaw)
		if perr != nil || parsed < 0 {
			writeError(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = parsed
	}
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchAllFilings(ctx, symbol, from, to, limit)
	})
}

func SECFactorsScreenerHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	filter := companyfundamentals.FactorScreenFilter{
		ROEGTE:          queryFloatPtr(r, "roe_gte"),
		DebtToEquityLTE: firstFloatPtr(queryFloatPtr(r, "debt_to_equity_lte"), queryFloatPtr(r, "debt_ratio_lte")),
		PEGTE:           queryFloatPtr(r, "pe_gte"),
		PBLTE:           queryFloatPtr(r, "pb_lte"),
		ROAGTE:          queryFloatPtr(r, "roa_gte"),
		Limit:           intEnvWithFallback(r.URL.Query().Get("limit"), 100),
	}
	withCompanyFundamentalsEngine(w, r, func(ctx context.Context, e *companyfundamentals.Engine) (any, error) {
		return e.FactorsScreener(ctx, filter)
	})
}

func SECUniverseLoadStartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	workers := intEnvWithFallback(r.URL.Query().Get("workers"), 20)
	limit := 0
	if strings.TrimSpace(r.URL.Query().Get("limit")) != "" {
		limit = intEnvWithFallback(r.URL.Query().Get("limit"), 0)
	}
	engine := getSECEngine()
	ingestor := secengine.NewDailyFundamentalIngestor(engine)
	if err := secUniverseJob.start(ingestor, workers, limit); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":  "started",
		"workers": workers,
		"limit":   limit,
	})
}

func SECUniverseLoadStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	secUniverseJob.stop()
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped"})
}

func SECUniverseLoadStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, secUniverseJob.status())
}

func intEnvWithFallback(raw string, fallback int) int {
	if strings.TrimSpace(raw) == "" {
		return fallback
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func queryFloatPtr(r *http.Request, key string) *float64 {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil
	}
	return &v
}

func firstFloatPtr(values ...*float64) *float64 {
	for _, v := range values {
		if v != nil {
			return v
		}
	}
	return nil
}

func (j *secUniverseLoaderRuntime) start(ingestor *secengine.DailyFundamentalIngestor, workers, limit int) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.running {
		return fmt.Errorf("sec universe loader is already running")
	}

	ctx, cancel := context.WithCancel(context.Background())
	j.running = true
	j.startedAt = time.Now().UTC()
	j.completedAt = time.Time{}
	j.lastError = ""
	j.summary = secengine.IngestSummary{}
	j.cancel = cancel

	go func() {
		summary, err := ingestor.Run(ctx, workers, limit)
		j.mu.Lock()
		defer j.mu.Unlock()
		if err != nil && !errors.Is(err, context.Canceled) {
			j.lastError = err.Error()
		}
		j.summary = summary
		j.completedAt = time.Now().UTC()
		j.running = false
		j.cancel = nil
	}()
	return nil
}

func (j *secUniverseLoaderRuntime) stop() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.cancel != nil {
		j.cancel()
	}
	j.running = false
	j.cancel = nil
}

func (j *secUniverseLoaderRuntime) status() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	uptime := int64(0)
	if j.running {
		uptime = int64(time.Since(j.startedAt).Seconds())
	}
	return map[string]any{
		"running":        j.running,
		"started_at":     j.startedAt,
		"completed_at":   j.completedAt,
		"uptime_seconds": uptime,
		"last_error":     j.lastError,
		"summary":        j.summary,
	}
}



