package routes

import (
	"context"
	"marketlens/data/engines/nasdaq"
	"net/http"
	"sync"
	"time"
)

var (
	nasdaqEngineOnce sync.Once
	nasdaqEngineInst *nasdaqengine.NasdaqEarningsEngine
)

func getNasdaqEngine() *nasdaqengine.NasdaqEarningsEngine {
	nasdaqEngineOnce.Do(func() {
		cfg := nasdaqengine.NasdaqEarningsEngineConfig{
			BaseURL:             envOrDefault("NASDAQ_BASE_URL", "https://api.nasdaq.com"),
			UserAgent:           envOrDefault("NASDAQ_USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"),
			RedisAddr:           envOrDefault("NASDAQ_REDIS_ADDR", envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379")),
			RedisTTL:            durationSecondsEnvOrDefault("NASDAQ_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:         envOrDefault("NASDAQ_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/finnhub_market?sslmode=disable")),
			ClickHouseEndpoint:  envOrDefault("NASDAQ_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase:  envOrDefault("NASDAQ_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			ClickHouseRestTable: envOrDefault("NASDAQ_CLICKHOUSE_REST_TABLE", envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data")),
			RequestTimeout:      durationSecondsEnvOrDefault("NASDAQ_TIMEOUT_SECONDS", 20),
		}
		nasdaqEngineInst = nasdaqengine.NewNasdaqEarningsEngineWithConfig(cfg)
	})
	return nasdaqEngineInst
}

func withNasdaqEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *nasdaqengine.NasdaqEarningsEngine) (any, error),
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

func NasdaqCalendarEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	date := r.URL.Query().Get("date")
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	symbol := r.URL.Query().Get("symbol")
	withNasdaqEngine(w, r, func(ctx context.Context, e *nasdaqengine.NasdaqEarningsEngine) (any, error) {
		if from != "" || to != "" {
			return e.FetchEarningsCalendarRange(ctx, from, to, symbol)
		}
		return e.FetchEarningsCalendar(ctx, date, symbol)
	})
}

func NasdaqStockEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withNasdaqEngine(w, r, func(ctx context.Context, e *nasdaqengine.NasdaqEarningsEngine) (any, error) {
		return e.FetchStockEarnings(ctx, symbol)
	})
}

func NasdaqEarningsEstimateHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withNasdaqEngine(w, r, func(ctx context.Context, e *nasdaqengine.NasdaqEarningsEngine) (any, error) {
		return e.FetchEarningsEstimate(ctx, symbol)
	})
}
