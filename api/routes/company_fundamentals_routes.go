package routes

import (
	"context"
	"errors"
	companyfundamentals "marketlens/data/engines/company_fundamentals"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

var (
	companyFundEngineOnce sync.Once
	companyFundEngineInst *companyfundamentals.Engine
	companyFundEngineErr error
)

func getCompanyFundamentalsEngine() (*companyfundamentals.Engine, error) {
	companyFundEngineOnce.Do(func() {
		cfg := companyfundamentals.EngineConfig{
			PostgresDSN:        envOrDefault("COMPANY_FUNDAMENTALS_POSTGRES_DSN", envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")),
			RedisAddr:          envOrDefault("COMPANY_FUNDAMENTALS_REDIS_ADDR", "localhost:6379"),
			RedisTTL:           durationSecondsEnvOrDefault("COMPANY_FUNDAMENTALS_REDIS_TTL_SECONDS", 21600),
			ClickHouseEndpoint: envOrDefault("COMPANY_FUNDAMENTALS_CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
			ClickHouseDatabase: envOrDefault("COMPANY_FUNDAMENTALS_CLICKHOUSE_DATABASE", "market_data"),
			TimeseriesTable:    envOrDefault("COMPANY_FUNDAMENTALS_TIMESERIES_TABLE", "fundamentals_timeseries"),
			FactorsTable:       envOrDefault("COMPANY_FUNDAMENTALS_FACTORS_TABLE", "fundamental_factors"),
			RequestTimeout:     durationSecondsEnvOrDefault("COMPANY_FUNDAMENTALS_QUERY_TIMEOUT_SECONDS", 10),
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
	// Engine methods already apply cfg.RequestTimeout internally.
	payload, callErr := fn(r.Context(), engine)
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

func CompanyFundamentalsCompanyProfileHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsCompanyProfileInternalHandler(w, r)
}

func CompanyFundamentalsRatiosHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsRatiosInternalHandler(w, r)
}

func CompanyFundamentalsEarningsHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsEarningsInternalHandler(w, r)
}

func CompanyFundamentalsTimeseriesHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsTimeseriesInternalHandler(w, r)
}

func CompanyFundamentalsScreenerHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsScreenerInternalHandler(w, r)
}

func CompanyFundamentalsMetricHandler(w http.ResponseWriter, r *http.Request) {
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

func CompanyFundamentalsEarningsInternalHandler(w http.ResponseWriter, r *http.Request) {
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

func CompanyFundamentalsCompanyProfileInternalHandler(w http.ResponseWriter, r *http.Request) {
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

func CompanyFundamentalsRatiosInternalHandler(w http.ResponseWriter, r *http.Request) {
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

func CompanyFundamentalsTimeseriesInternalHandler(w http.ResponseWriter, r *http.Request) {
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

func CompanyFundamentalsScreenerInternalHandler(w http.ResponseWriter, r *http.Request) {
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



