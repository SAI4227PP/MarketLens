package routes

import (
	"context"
	"errors"
	searchengine "marketlens/data/engines/search"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

var (
	searchEngineOnce sync.Once
	searchEngineInst *searchengine.SearchEngine
	searchEngineErr  error
)

func getSearchEngine() (*searchengine.SearchEngine, error) {
	searchEngineOnce.Do(func() {
		cfg := searchengine.SearchEngineConfig{
			ClickHouseEndpoint: envOrDefault("SEARCH_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("SEARCH_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data")),
			PostgresDSN: envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
			RequestTimeout: durationSecondsEnvOrDefault("SEARCH_TIMEOUT_SECONDS", 10),
			RedisAddr: envOrDefault("SEARCH_REDIS_ADDR", envOrDefault("REDIS_ADDR", "localhost:6379")),
			RedisPassword: envOrDefault("SEARCH_REDIS_PASSWORD", envOrDefault("REDIS_PASSWORD", "")),
			RedisDB: intEnvOrDefault("SEARCH_REDIS_DB", 0),
			SearchCacheTTL: durationSecondsEnvOrDefault("SEARCH_CACHE_TTL_SECONDS", 30),
			BloomExpectedItems: intEnvOrDefault("SEARCH_BLOOM_EXPECTED_ITEMS", 1000000),
			BloomFalsePositive: 0.01,
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" && strings.TrimSpace(cfg.PostgresDSN) == "" {
			searchEngineErr = errors.New("search backend is not configured")
			return
		}
		searchEngineInst = searchengine.NewSearchEngineWithConfig(cfg)
	})
	return searchEngineInst, searchEngineErr
}

func withSearchEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *searchengine.SearchEngine) (any, error),
) {
	engine, err := getSearchEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), engine.RequestTimeout())
	defer cancel()

	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func parseLimitOffset(r *http.Request) (int, int) {
	limit := 20
	offset := 0

	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 100 {
			limit = n
		}
	}

	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}

	return limit, offset
}

func SearchHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeError(w, http.StatusBadRequest, "q is required")
		return
	}
	limit, offset := parseLimitOffset(r)
	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.Search(ctx, q, limit, offset)
	})
}

func InstrumentsIntradayHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	limit, offset := parseLimitOffset(r)

	activeOnly := true
	rawActiveOnly := strings.TrimSpace(r.URL.Query().Get("active_only"))
	if rawActiveOnly == "" {
		rawActiveOnly = strings.TrimSpace(r.URL.Query().Get("activeOnly"))
	}
	if rawActiveOnly != "" {
		switch strings.ToLower(rawActiveOnly) {
		case "0", "false", "no", "n", "off":
			activeOnly = false
		}
	}

	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: strings.TrimSpace(r.URL.Query().Get("instrument_id")),
		Symbol:       strings.TrimSpace(r.URL.Query().Get("symbol")),
		Exchange:     strings.TrimSpace(r.URL.Query().Get("exchange")),
		Country:      strings.TrimSpace(r.URL.Query().Get("country")),
		Query:        strings.TrimSpace(r.URL.Query().Get("q")),
		Interval:     strings.TrimSpace(r.URL.Query().Get("interval")),
		Limit:        limit,
		Offset:       offset,
		ActiveOnly:   activeOnly,
	}

	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.InstrumentsIntraday(ctx, filter)
	})
}
