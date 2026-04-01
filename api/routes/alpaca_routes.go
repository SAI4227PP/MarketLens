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

	"gopkg.in/yaml.v3"
)

var (
	alpacaRESTOnce sync.Once
	alpacaRESTConn *connectors.AlpacaConnector
	alpacaRESTErr  error
)

func getAlpacaRESTConnector() (*connectors.AlpacaConnector, error) {
	alpacaRESTOnce.Do(func() {
		key, secret := loadAlpacaCredentialsFromFile()
		if key == "" || secret == "" {
			alpacaRESTErr = errors.New("config/alpaca.yaml missing api_key/api_secret (or key_env/secret_env)")
			return
		}

		cfg := connectors.AlpacaConfig{
			StreamEndpoint:      envOrDefault("ALPACA_WS_ENDPOINT", "wss://stream.data.alpaca.markets/v2/iex"),
			RESTEndpoint:        envOrDefault("ALPACA_REST_ENDPOINT", "https://data.alpaca.markets"),
			TradingRESTEndpoint: envOrDefault("ALPACA_TRADING_REST_ENDPOINT", "https://api.alpaca.markets"),
			APIKey:              key,
			APISecret:           secret,
			PostgresDSN:         envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
			RESTRequestsPerSec:  intEnvOrDefault("ALPACA_REST_REQUESTS_PER_SEC", 3),
			Universe:            connectors.UniverseConfig{SymbolMode: "all"},
			MaxSymbols:          intEnvOrDefault("ALPACA_MAX_SYMBOLS", loadAlpacaMaxSymbolsFromFile(50)),
		}
		alpacaRESTConn = connectors.NewAlpacaConnectorWithConfig(cfg)
	})
	return alpacaRESTConn, alpacaRESTErr
}

type alpacaFileConfig struct {
	Alpaca struct {
		APIKey    string `yaml:"api_key"`
		APISecret string `yaml:"api_secret"`
		KeyEnv    string `yaml:"key_env"`
		SecretEnv string `yaml:"secret_env"`
		MaxSymbols int   `yaml:"max_symbols"`
	} `yaml:"alpaca"`
}

func loadAlpacaCredentialsFromFile() (string, string) {
	raw, err := os.ReadFile("config/alpaca.yaml")
	if err != nil {
		return "", ""
	}

	var cfg alpacaFileConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return "", ""
	}

	key := strings.TrimSpace(cfg.Alpaca.APIKey)
	secret := strings.TrimSpace(cfg.Alpaca.APISecret)
	if key == "" {
		rawKey := strings.TrimSpace(cfg.Alpaca.KeyEnv)
		if rawKey != "" {
			if envValue := strings.TrimSpace(os.Getenv(rawKey)); envValue != "" {
				key = envValue
			} else {
				// Backward compatible fallback for deployments that store literal key in key_env.
				key = rawKey
			}
		}
	}
	if secret == "" {
		rawSecret := strings.TrimSpace(cfg.Alpaca.SecretEnv)
		if rawSecret != "" {
			if envValue := strings.TrimSpace(os.Getenv(rawSecret)); envValue != "" {
				secret = envValue
			} else {
				// Backward compatible fallback for deployments that store literal secret in secret_env.
				secret = rawSecret
			}
		}
	}
	return key, secret
}

func loadAlpacaMaxSymbolsFromFile(fallback int) int {
	raw, err := os.ReadFile("config/alpaca.yaml")
	if err != nil {
		return fallback
	}

	var cfg alpacaFileConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fallback
	}
	if cfg.Alpaca.MaxSymbols > 0 {
		return cfg.Alpaca.MaxSymbols
	}
	return fallback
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
