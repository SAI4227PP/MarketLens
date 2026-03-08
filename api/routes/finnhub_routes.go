package routes

import (
	"context"
	"errors"
	"marketlens/data/connectors"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

var (
	finnhubRESTOnce sync.Once
	finnhubRESTConn *connectors.FinnhubConnector
	finnhubRESTErr  error
)

func getFinnhubRESTConnector() (*connectors.FinnhubConnector, error) {
	finnhubRESTOnce.Do(func() {
		token := os.Getenv("FINNHUB_API_TOKEN")
		if token == "" {
			finnhubRESTErr = errors.New("FINNHUB_API_TOKEN is not set")
			return
		}

		cfg := connectors.FinnhubConfig{
			StreamEndpoint: envOrDefault("FINNHUB_WS_ENDPOINT", "wss://ws.finnhub.io"),
			RESTEndpoint:   envOrDefault("FINNHUB_REST_ENDPOINT", "https://finnhub.io/api/v1"),
			APIToken:       token,
			Universe:       connectors.UniverseConfig{SymbolMode: "all"},
			MaxSymbols:     intEnvOrDefault("FINNHUB_MAX_SYMBOLS", 50),
			RedisAddr:      envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379"),
			RedisTTL:       durationSecondsEnvOrDefault("FINNHUB_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:    envOrDefault("FINNHUB_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/finnhub_market?sslmode=disable"),
			ClickHouseEndpoint:  envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
			ClickHouseDatabase:  envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market"),
			ClickHouseRestTable: envOrDefault("FINNHUB_CLICKHOUSE_REST_TABLE", "rest_data"),
		}
		finnhubRESTConn = connectors.NewFinnhubConnectorWithConfig(cfg)
	})
	return finnhubRESTConn, finnhubRESTErr
}

func withFinnhubConnector(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *connectors.FinnhubConnector) (any, error),
) {
	conn, err := getFinnhubRESTConnector()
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

func FinnhubQuoteHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchQuote(ctx, symbol)
	})
}

func FinnhubFinancialsReportedHandler(w http.ResponseWriter, r *http.Request) {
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
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchFinancialsReported(ctx, symbol, from, to)
	})
}

func FinnhubMetricHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchStockMetric(ctx, symbol)
	})
}

func FinnhubCompanyProfileHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchCompanyProfile(ctx, symbol)
	})
}

func FinnhubBasicFinancialsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchBasicFinancials(ctx, symbol)
	})
}

func FinnhubCalendarEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	symbol := r.URL.Query().Get("symbol")
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchEarningsCalendar(ctx, from, to, symbol)
	})
}

func FinnhubStockEarningsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchStockEarnings(ctx, symbol)
	})
}

func FinnhubEarningsEstimateHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchEarningsEstimate(ctx, symbol)
	})
}

func FinnhubRecommendationHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchRecommendation(ctx, symbol)
	})
}

func FinnhubPriceTargetHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchPriceTarget(ctx, symbol)
	})
}

func FinnhubNewsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	category := r.URL.Query().Get("category")
	minID := r.URL.Query().Get("minId")
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchNews(ctx, category, minID)
	})
}

func FinnhubCompanyNewsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	from, err := requireQuery(r, "from")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	to, err := requireQuery(r, "to")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchCompanyNews(ctx, symbol, from, to)
	})
}

func FinnhubNewsSentimentHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbol, err := requireQuery(r, "symbol")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchNewsSentiment(ctx, symbol)
	})
}

func FinnhubInsiderTransactionsHandler(w http.ResponseWriter, r *http.Request) {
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
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchInsiderTransactions(ctx, symbol, from, to)
	})
}

func FinnhubInsiderSentimentHandler(w http.ResponseWriter, r *http.Request) {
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
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchInsiderSentiment(ctx, symbol, from, to)
	})
}

func FinnhubEconomicHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	code := r.URL.Query().Get("code")
	withFinnhubConnector(w, r, func(ctx context.Context, c *connectors.FinnhubConnector) (any, error) {
		return c.FetchEconomic(ctx, code)
	})
}

func envOrDefault(key, fallback string) string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v
}

func intEnvOrDefault(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func durationSecondsEnvOrDefault(key string, fallbackSeconds int) time.Duration {
	return time.Duration(intEnvOrDefault(key, fallbackSeconds)) * time.Second
}
