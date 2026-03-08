package routes

import (
	"context"
	"errors"
	fredengine "marketlens/data/engines/fred"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

var (
	fredEngineOnce sync.Once
	fredEngineInst *fredengine.FREDEngine
	fredEngineErr  error
)

func getFREDEngine() (*fredengine.FREDEngine, error) {
	fredEngineOnce.Do(func() {
		apiKey := os.Getenv("FRED_API_KEY")
		if apiKey == "" {
			fredEngineErr = errors.New("FRED_API_KEY is not set")
			return
		}
		cfg := fredengine.FREDEngineConfig{
			BaseURL:             envOrDefault("FRED_BASE_URL", "https://api.stlouisfed.org/fred"),
			APIKey:              apiKey,
			RedisAddr:           envOrDefault("FRED_REDIS_ADDR", envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379")),
			RedisTTL:            durationSecondsEnvOrDefault("FRED_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("FRED_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/finnhub_market?sslmode=disable")),
			ClickHouseEndpoint:  envOrDefault("FRED_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("FRED_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			ClickHouseRestTable: envOrDefault("FRED_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			RequestTimeout:      durationSecondsEnvOrDefault("FRED_TIMEOUT_SECONDS", 20),
			CacheTTL:            durationSecondsEnvOrDefault("FRED_CACHE_TTL_SECONDS", 21600),
		}
		fredEngineInst = fredengine.NewFREDEngineWithConfig(cfg)
	})
	return fredEngineInst, fredEngineErr
}

func withFREDEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *fredengine.FREDEngine) (any, error),
) {
	engine, err := getFREDEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()

	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func FREDEconomicHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	series, err := requireQuery(r, "series")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	limit := 500
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if v, pErr := strconv.Atoi(raw); pErr == nil {
			limit = v
		}
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchEconomic(ctx, series, from, to, limit)
	})
}

func MacroIndicatorsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchMacroIndicators(ctx)
	})
}

func MacroSignalsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchMacroSignals(ctx)
	})
}

func MacroRegimeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchMacroRegime(ctx)
	})
}

func MacroHMMRegimeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchMacroHMMRegime(ctx)
	})
}

func MacroCrashProbabilityHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withFREDEngine(w, r, func(ctx context.Context, e *fredengine.FREDEngine) (any, error) {
		return e.FetchMacroCrashProbability(ctx)
	})
}
