package routes

import (
	"context"
	"errors"
	"marketlens/data/connectors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	alpacaRESTOnce sync.Once
	alpacaRESTConn *connectors.AlpacaConnector
	alpacaRESTErr  error
)

func getAlpacaRESTConnector() (*connectors.AlpacaConnector, error) {
	alpacaRESTOnce.Do(func() {
		key := os.Getenv("ALPACA_API_KEY")
		secret := os.Getenv("ALPACA_API_SECRET")
		if key == "" || secret == "" {
			alpacaRESTErr = errors.New("ALPACA_API_KEY or ALPACA_API_SECRET is not set")
			return
		}

		cfg := connectors.AlpacaConfig{
			StreamEndpoint:      envOrDefault("ALPACA_WS_ENDPOINT", "wss://stream.data.alpaca.markets/v2/iex"),
			RESTEndpoint:        envOrDefault("ALPACA_REST_ENDPOINT", "https://data.alpaca.markets"),
			TradingRESTEndpoint: envOrDefault("ALPACA_TRADING_REST_ENDPOINT", "https://api.alpaca.markets"),
			APIKey:              key,
			APISecret:           secret,
			PostgresDSN:         envOrDefault("ALPACA_POSTGRES_DSN", envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")),
			Universe:            connectors.UniverseConfig{SymbolMode: "all"},
			MaxSymbols:          intEnvOrDefault("ALPACA_MAX_SYMBOLS", 50),
		}
		alpacaRESTConn = connectors.NewAlpacaConnectorWithConfig(cfg)
	})
	return alpacaRESTConn, alpacaRESTErr
}

func withAlpacaConnector(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *connectors.AlpacaConnector) (any, error),
) {
	conn, err := getAlpacaRESTConnector()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()

	payload, callErr := fn(ctx, conn)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func AlpacaHistoricalBarsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	timeframe := r.URL.Query().Get("timeframe")
	start := r.URL.Query().Get("start")
	end := r.URL.Query().Get("end")
	limit := intEnvOrDefault("ALPACA_BARS_LIMIT_DEFAULT", 1000)

	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if parsed := intEnvOrDefaultFromRaw(raw, 0); parsed > 0 {
			limit = parsed
		}
	}

	withAlpacaConnector(w, r, func(ctx context.Context, c *connectors.AlpacaConnector) (any, error) {
		return c.FetchHistoricalBars(ctx, symbol, timeframe, start, end, limit)
	})
}

func AlpacaSnapshotsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	var symbols []string
	if raw := strings.TrimSpace(r.URL.Query().Get("symbols")); raw != "" {
		parts := strings.Split(raw, ",")
		symbols = make([]string, 0, len(parts))
		for _, p := range parts {
			s := strings.TrimSpace(p)
			if s != "" {
				symbols = append(symbols, strings.ToUpper(s))
			}
		}
	}

	withAlpacaConnector(w, r, func(ctx context.Context, c *connectors.AlpacaConnector) (any, error) {
		return c.FetchSnapshots(ctx, symbols)
	})
}

func AlpacaAssetsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	status := strings.TrimSpace(r.URL.Query().Get("status"))
	if status == "" {
		status = "active"
	}

	withAlpacaConnector(w, r, func(ctx context.Context, c *connectors.AlpacaConnector) (any, error) {
		return c.FetchAssets(ctx, status)
	})
}

func intEnvOrDefaultFromRaw(raw string, fallback int) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}
