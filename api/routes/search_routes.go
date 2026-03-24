package routes

import (
	"context"
	"errors"
	searchengine "marketlens/data/engines/search"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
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
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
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
	limit := 20
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			limit = n
		}
	}
	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.Search(ctx, q, limit)
	})
}

func InstrumentsIntradayHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	limit := 20
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			limit = n
		}
	}

	activeOnly := true
	if raw := strings.TrimSpace(r.URL.Query().Get("active_only")); raw != "" {
		switch strings.ToLower(raw) {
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
		ActiveOnly:   activeOnly,
	}

	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.InstrumentsIntraday(ctx, filter)
	})
}
