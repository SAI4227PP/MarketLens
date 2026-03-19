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
	coingeckoRESTOnce sync.Once
	coingeckoRESTConn *connectors.CoinGeckoConnector
	coingeckoRESTErr  error
)

func getCoinGeckoRESTConnector() (*connectors.CoinGeckoConnector, error) {
	coingeckoRESTOnce.Do(func() {
		cfg := connectors.CoinGeckoConfig{
			RESTEndpoint: envOrDefault("COINGECKO_REST_ENDPOINT", "https://api.coingecko.com/api/v3"),
			APIKey:       os.Getenv("COINGECKO_API_KEY"),
			RedisAddr:    envOrDefault("COINGECKO_REDIS_ADDR", "localhost:6379"),
			RedisTTL:     durationSecondsEnvOrDefault("COINGECKO_REDIS_TTL_SECONDS", 21600),
			PostgresDSN:  envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
			ClickHouseEndpoint:  envOrDefault("COINGECKO_CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
			ClickHouseDatabase:  envOrDefault("COINGECKO_CLICKHOUSE_DATABASE", "market_data"),
			ClickHouseRestTable: envOrDefault("COINGECKO_CLICKHOUSE_REST_TABLE", "rest_data"),
		}
		coingeckoRESTConn = connectors.NewCoinGeckoConnectorWithConfig(cfg)
		if coingeckoRESTConn == nil {
			coingeckoRESTErr = errors.New("failed to initialize coingecko connector")
		}
	})
	return coingeckoRESTConn, coingeckoRESTErr
}

func withCoinGeckoConnector(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *connectors.CoinGeckoConnector) (any, error),
) {
	conn, err := getCoinGeckoRESTConnector()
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

func CoinGeckoCoinsMarketsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	vsCurrency := r.URL.Query().Get("vs_currency")
	order := r.URL.Query().Get("order")
	perPage := queryBoundedPositiveInt(r.URL.Query().Get("per_page"), 50, 1, 250)
	page := queryPositiveInt(r.URL.Query().Get("page"), 1)
	sparkline := r.URL.Query().Get("sparkline") == "true"
	pcp := r.URL.Query().Get("price_change_percentage")

	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchCoinsMarkets(ctx, vsCurrency, order, perPage, page, sparkline, pcp)
	})
}

func CoinGeckoCoinDetailsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	coinID, err := requireQuery(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchCoinDetails(ctx, coinID)
	})
}

func CoinGeckoMarketChartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	coinID, err := requireQuery(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	vsCurrency := r.URL.Query().Get("vs_currency")
	days := r.URL.Query().Get("days")
	interval := r.URL.Query().Get("interval")
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchMarketChart(ctx, coinID, vsCurrency, days, interval)
	})
}

func CoinGeckoExchangesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	perPage := queryBoundedPositiveInt(r.URL.Query().Get("per_page"), 50, 1, 250)
	page := queryPositiveInt(r.URL.Query().Get("page"), 1)
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchExchanges(ctx, perPage, page)
	})
}

func CoinGeckoTickersHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	coinID, err := requireQuery(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	exchangeIDs := r.URL.Query().Get("exchange_ids")
	includeExchangeLogo := r.URL.Query().Get("include_exchange_logo")
	page := queryPositiveInt(r.URL.Query().Get("page"), 1)
	order := r.URL.Query().Get("order")
	depth := r.URL.Query().Get("depth")

	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchCoinTickers(ctx, coinID, exchangeIDs, includeExchangeLogo, page, order, depth)
	})
}

func CoinGeckoGlobalHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchGlobal(ctx)
	})
}

func CoinGeckoCategoriesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchCategories(ctx)
	})
}

func CoinGeckoTrendingHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchTrending(ctx)
	})
}

func CoinGeckoHistoryHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	coinID, err := requireQuery(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	date, err := requireQuery(r, "date")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	localization := r.URL.Query().Get("localization")
	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchCoinHistory(ctx, coinID, date, localization)
	})
}

func CoinGeckoStatusUpdatesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	category := r.URL.Query().Get("category")
	projectType := r.URL.Query().Get("project_type")
	perPage := queryBoundedPositiveInt(r.URL.Query().Get("per_page"), 50, 1, 250)
	page := queryPositiveInt(r.URL.Query().Get("page"), 1)

	withCoinGeckoConnector(w, r, func(ctx context.Context, c *connectors.CoinGeckoConnector) (any, error) {
		return c.FetchStatusUpdates(ctx, category, projectType, perPage, page)
	})
}

func queryPositiveInt(raw string, fallback int) int {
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

func queryBoundedPositiveInt(raw string, fallback, min, max int) int {
	n := queryPositiveInt(raw, fallback)
	if min > 0 && n < min {
		return min
	}
	if max > 0 && n > max {
		return max
	}
	return n
}
