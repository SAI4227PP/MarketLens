package routes

import (
	"context"
	"errors"
	economicengine "marketlens/data/engines/economic"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

var (
	economicEngineOnce sync.Once
	economicEngineInst *economicengine.EconomicEngine
	economicEngineErr  error
)

func getEconomicEngine() (*economicengine.EconomicEngine, error) {
	economicEngineOnce.Do(func() {
		apiKey := os.Getenv("ECONOMIC_API_KEY")
		if apiKey == "" {
			economicEngineErr = errors.New("ECONOMIC_API_KEY is not set")
			return
		}
		cfg := economicengine.EconomicEngineConfig{
			BaseURL:             envOrDefault("ECONOMIC_BASE_URL", "https://api.stlouisfed.org/fred"),
			APIKey:              apiKey,
			RedisAddr:           envOrDefault("ECONOMIC_REDIS_ADDR", envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379")),
			RedisTTL:            durationSecondsEnvOrDefault("ECONOMIC_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("ECONOMIC_POSTGRES_DSN", envOrDefault("MARKET_DATA_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"))),
			ClickHouseEndpoint:  envOrDefault("ECONOMIC_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("ECONOMIC_CLICKHOUSE_DATABASE", envOrDefault("MARKET_DATA_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data"))),
			ClickHouseRestTable: envOrDefault("ECONOMIC_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			RequestTimeout:      durationSecondsEnvOrDefault("ECONOMIC_TIMEOUT_SECONDS", 20),
			CacheTTL:            durationSecondsEnvOrDefault("ECONOMIC_CACHE_TTL_SECONDS", 21600),
		}
		economicEngineInst = economicengine.NewEconomicEngineWithConfig(cfg)
	})
	return economicEngineInst, economicEngineErr
}

func withEconomicEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *economicengine.EconomicEngine) (any, error),
) {
	engine, err := getEconomicEngine()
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

func EconomicHandler(w http.ResponseWriter, r *http.Request) {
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
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchEconomic(ctx, series, from, to, limit)
	})
}

func MacroIndicatorsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchMacroIndicators(ctx)
	})
}

func MacroSignalsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchMacroSignals(ctx)
	})
}

func MacroRegimeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchMacroRegime(ctx)
	})
}

func MacroHMMRegimeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchMacroHMMRegime(ctx)
	})
}

func MacroCrashProbabilityHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withEconomicEngine(w, r, func(ctx context.Context, e *economicengine.EconomicEngine) (any, error) {
		return e.FetchMacroCrashProbability(ctx)
	})
}

