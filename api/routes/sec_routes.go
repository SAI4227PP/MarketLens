package routes

import (
	"context"
	"marketlens/data/engines/sec"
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
)

func getSECEngine() *secengine.SECFinancialEngine {
	secEngineOnce.Do(func() {
		latestPriceKey := os.Getenv("SEC_LATEST_PRICE_KEY")
		if latestPriceKey == "" {
			latestPriceKey = envOrDefault("SEC_TRADE_STREAM_KEY", "market.finnhub.latest_price")
		}
		cfg := secengine.SECFinancialEngineConfig{
			BaseURL:             envOrDefault("SEC_BASE_URL", "https://data.sec.gov"),
			UserAgent:           envOrDefault("SEC_USER_AGENT", "MarketLens/1.0 (ops@marketlens.local)"),
			RedisAddr:           envOrDefault("SEC_REDIS_ADDR", "localhost:6379"),
			RedisTTL:            durationSecondsEnvOrDefault("SEC_REDIS_TTL_SECONDS", 21600),
			FactsCacheTTL:       durationSecondsEnvOrDefault("SEC_FACTS_CACHE_TTL_SECONDS", 43200),
			TradeStreamKey:      latestPriceKey,
			PostgresDSN:         envOrDefault("SEC_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/finnhub_market?sslmode=disable")),
			ClickHouseEndpoint:  envOrDefault("SEC_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("SEC_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			ClickHouseRestTable: envOrDefault("SEC_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			TimeseriesTable:     envOrDefault("SEC_CLICKHOUSE_TIMESERIES_TABLE", "fundamentals_timeseries"),
			FactorsTable:        envOrDefault("SEC_CLICKHOUSE_FACTORS_TABLE", "fundamental_factors"),
		}
		secEngineInst = secengine.NewSECFinancialEngineWithConfig(cfg)
	})
	return secEngineInst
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

func SECFinancialsReportedHandler(w http.ResponseWriter, r *http.Request) {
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
		return e.FetchFinancialsReported(ctx, symbol, from, to)
	})
}

func SECMetricHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchStockMetric(ctx, symbol)
	})
}

func SECCompanyProfileHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchCompanyProfile(ctx, symbol)
	})
}

func SECBasicFinancialsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchBasicFinancials(ctx, symbol)
	})
}

func SECFundamentalsTimeseriesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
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
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.FetchFundamentalTimeseries(ctx, symbol, concept, limit)
	})
}

func SECFactorsScreenerHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	filter := secengine.FactorScreenFilter{
		ROEGTE:       queryFloatPtr(r, "roe_gte"),
		DebtRatioLTE: queryFloatPtr(r, "debt_ratio_lte"),
		PEGTE:        queryFloatPtr(r, "pe_gte"),
		PBLTE:        queryFloatPtr(r, "pb_lte"),
		ROAGTE:       queryFloatPtr(r, "roa_gte"),
		Limit:        intEnvWithFallback(r.URL.Query().Get("limit"), 100),
	}
	withSECEngine(w, r, func(ctx context.Context, e *secengine.SECFinancialEngine) (any, error) {
		return e.ScreenFactors(ctx, filter)
	})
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
