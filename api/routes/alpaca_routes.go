package routes

import (
	"context"
	"errors"
	"marketlens/data/connectors"
	"net/http"
	"os"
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
			PostgresDSN:         envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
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
