package routes

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	calendareventsengine "marketlens/data/engines/calendar_events"
)

var (
	nasdaqEngineOnce sync.Once
	nasdaqEngineInst *calendareventsengine.NasdaqEarningsEngine

	nseCalendarEngineOnce sync.Once
	nseCalendarEngineInst *calendareventsengine.NSECalendarEngine
)

func getNasdaqEngine() *calendareventsengine.NasdaqEarningsEngine {
	nasdaqEngineOnce.Do(func() {
		cfg := calendareventsengine.NasdaqEarningsEngineConfig{
			BaseURL:             envOrDefault("NASDAQ_BASE_URL", "https://api.nasdaq.com"),
			UserAgent:           envOrDefault("NASDAQ_USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"),
			RedisAddr:           envOrDefault("NASDAQ_REDIS_ADDR", envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379")),
			RedisTTL:            durationSecondsEnvOrDefault("NASDAQ_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("NASDAQ_POSTGRES_DSN", envOrDefault("MARKET_DATA_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"))),
			ClickHouseEndpoint:  envOrDefault("NASDAQ_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("NASDAQ_CLICKHOUSE_DATABASE", envOrDefault("MARKET_DATA_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data"))),
			ClickHouseRestTable: envOrDefault("NASDAQ_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			RequestTimeout:      durationSecondsEnvOrDefault("NASDAQ_TIMEOUT_SECONDS", 20),
		}
		nasdaqEngineInst = calendareventsengine.NewNasdaqEarningsEngineWithConfig(cfg)
	})
	return nasdaqEngineInst
}

func getNSECalendarEngine() *calendareventsengine.NSECalendarEngine {
	nseCalendarEngineOnce.Do(func() {
		cfg := calendareventsengine.NSECalendarEngineConfig{
			BaseURL:             envOrDefault("NSE_CALENDAR_BASE_URL", "https://www.nseindia.com/api"),
			SiteURL:             envOrDefault("NSE_CALENDAR_SITE_URL", "https://www.nseindia.com"),
			UserAgent:           envOrDefault("NSE_CALENDAR_USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"),
			RedisAddr:           envOrDefault("NSE_CALENDAR_REDIS_ADDR", envOrDefault("NSE_REDIS_ADDR", "localhost:6379")),
			RedisTTL:            durationSecondsEnvOrDefault("NSE_CALENDAR_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("NSE_CALENDAR_POSTGRES_DSN", envOrDefault("MARKET_DATA_POSTGRES_DSN", envOrDefault("NSE_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"))),
			ClickHouseEndpoint:  envOrDefault("NSE_CALENDAR_CLICKHOUSE_ENDPOINT", envOrDefault("NSE_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("NSE_CALENDAR_CLICKHOUSE_DATABASE", envOrDefault("MARKET_DATA_CLICKHOUSE_DATABASE", envOrDefault("NSE_CLICKHOUSE_DATABASE", "market_data"))),
			ClickHouseRestTable: envOrDefault("NSE_CALENDAR_CLICKHOUSE_REST_TABLE", envOrDefault("NSE_CLICKHOUSE_REST_TABLE", "rest_data")),
			RequestTimeout:      durationSecondsEnvOrDefault("NSE_CALENDAR_TIMEOUT_SECONDS", 20),
			RequestInterval:     durationSecondsEnvOrDefault("NSE_CALENDAR_REQUEST_INTERVAL_SECONDS", 1),
			CacheTTL:            durationSecondsEnvOrDefault("NSE_CALENDAR_CACHE_TTL_SECONDS", 21600),
		}
		nseCalendarEngineInst = calendareventsengine.NewNSECalendarEngineWithConfig(cfg)
	})
	return nseCalendarEngineInst
}

func withNasdaqEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *calendareventsengine.NasdaqEarningsEngine) (any, error),
) {
	engine := getNasdaqEngine()
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	payload, err := fn(ctx, engine)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func withNSECalendarEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *calendareventsengine.NSECalendarEngine) (any, error),
) {
	engine := getNSECalendarEngine()
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()

	payload, err := fn(ctx, engine)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func normalizedExchange(r *http.Request) string {
	raw := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("exchange")))
	if raw == "" {
		raw = strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("market")))
	}
	switch raw {
	case "", "NASDAQ", "US", "USA":
		return "NASDAQ"
	case "NSE", "INDIA", "IN":
		return "NSE"
	default:
		return raw
	}
}

func NasdaqCalendarEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	date := r.URL.Query().Get("date")
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	symbol := strings.TrimSpace(r.URL.Query().Get("symbol"))
	if symbol == "" {
		symbol = strings.TrimSpace(r.URL.Query().Get("name"))
	}

	switch normalizedExchange(r) {
	case "NSE":
		withNSECalendarEngine(w, r, func(ctx context.Context, e *calendareventsengine.NSECalendarEngine) (any, error) {
			return e.FetchCorporateCalendar(ctx, date, from, to, symbol)
		})
	default:
		withNasdaqEngine(w, r, func(ctx context.Context, e *calendareventsengine.NasdaqEarningsEngine) (any, error) {
			if from != "" || to != "" {
				return e.FetchEarningsCalendarRange(ctx, from, to, symbol)
			}
			return e.FetchEarningsCalendar(ctx, date, symbol)
		})
	}
}

func NasdaqStockEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	raw := strings.TrimSpace(r.URL.Query().Get("symbol"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("name"))
	}
	if raw == "" {
		writeError(w, http.StatusBadRequest, "query parameter is required: symbol or name")
		return
	}
	if normalizedExchange(r) == "NSE" {
		withNSECalendarEngine(w, r, func(ctx context.Context, e *calendareventsengine.NSECalendarEngine) (any, error) {
			symbol, err := e.ResolveSymbol(ctx, raw)
			if err != nil {
				return nil, err
			}
			return e.FetchStockEarnings(ctx, symbol)
		})
		return
	}
	withNasdaqEngine(w, r, func(ctx context.Context, e *calendareventsengine.NasdaqEarningsEngine) (any, error) {
		symbol, err := e.ResolveSymbol(ctx, raw)
		if err != nil {
			return nil, err
		}
		return e.FetchStockEarnings(ctx, symbol)
	})
}

func NasdaqEarningsEstimateHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	raw := strings.TrimSpace(r.URL.Query().Get("symbol"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("name"))
	}
	if raw == "" {
		writeError(w, http.StatusBadRequest, "query parameter is required: symbol or name")
		return
	}
	if normalizedExchange(r) == "NSE" {
		withNSECalendarEngine(w, r, func(ctx context.Context, e *calendareventsengine.NSECalendarEngine) (any, error) {
			symbol, err := e.ResolveSymbol(ctx, raw)
			if err != nil {
				return nil, err
			}
			return e.FetchEarningsEstimate(ctx, symbol)
		})
		return
	}
	withNasdaqEngine(w, r, func(ctx context.Context, e *calendareventsengine.NasdaqEarningsEngine) (any, error) {
		symbol, err := e.ResolveSymbol(ctx, raw)
		if err != nil {
			return nil, err
		}
		return e.FetchEarningsEstimate(ctx, symbol)
	})
}
