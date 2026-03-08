package routes

import (
	"context"
	"errors"
	secengine "marketlens/data/engines/sec"
	"marketlens/data/connectors"
	"marketlens/data/ingestion"
	"marketlens/data/streaming"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type wsRuntime struct {
	name string

	mu        sync.Mutex
	running   bool
	startedAt time.Time
	lastError string

	cancel    context.CancelFunc
	connector connectors.Connector
	kafka     *streaming.KafkaStream
	redis     *streaming.RedisStream
	clickhouse *streaming.ClickHouseStream
}

var (
	alpacaWSRuntime  = &wsRuntime{name: "alpaca"}
	finnhubWSRuntime = &wsRuntime{name: "finnhub"}
)

func (r *wsRuntime) start(newConnector func() (connectors.Connector, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.running {
		return errors.New(r.name + " websocket ingestor is already running")
	}

	conn, err := newConnector()
	if err != nil {
		return err
	}

	maxStale := int64(intEnvOrDefault("INGEST_MAX_STALE_MS", 30000))
	ingestor := ingestion.NewWebsocketIngestor(conn, maxStale)

	brokers := kafkaBrokersFromEnv()
	var kafkaStream *streaming.KafkaStream
	if len(brokers) > 0 {
		kafkaStream = streaming.NewKafkaStream(brokers, envOrDefault("KAFKA_TOPIC_PREFIX", "market"))
		ingestor.AddPublisher(kafkaStream.Publish)
	}
	redisStream := streaming.NewRedisStream(redisAddrForSource(r.name), redisLatestPriceKeyForSource(r.name))
	ingestor.AddPublisher(redisStream.Publish)

	chStream := streaming.NewClickHouseStream(
		envOrDefault("CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
		envOrDefault("CLICKHOUSE_DATABASE", "market_stream"),
		envOrDefault("CLICKHOUSE_TICKS_TABLE", "ticks"),
	)
	if err := chStream.Setup(context.Background()); err != nil {
		return err
	}
	ingestor.AddPublisher(chStream.Publish)

	ctx, cancel := context.WithCancel(context.Background())
	var secEngine *secengine.SECFinancialEngine
	if useSECFundamentalsEngine() {
		secEngine = getSECEngine()
	}
	r.running = true
	r.startedAt = time.Now().UTC()
	r.lastError = ""
	r.cancel = cancel
	r.connector = conn
	r.kafka = kafkaStream
	r.redis = redisStream
	r.clickhouse = chStream

	go func() {
		err := ingestor.Run(ctx, func(evt connectors.MarketEvent) {
			if secEngine == nil || evt.EventType != "t" || evt.Price <= 0 {
				return
			}
			if updErr := secEngine.UpdateRealtimeFactorsFromTrade(ctx, evt.Symbol, evt.Price, evt.EventTime); updErr != nil {
				r.mu.Lock()
				r.lastError = "realtime factor update failed: " + updErr.Error()
				r.mu.Unlock()
			}
		})
		r.mu.Lock()
		defer r.mu.Unlock()
		if err != nil && !errors.Is(err, context.Canceled) {
			r.lastError = err.Error()
		}
		if r.connector != nil {
			_ = r.connector.Close()
		}
		if r.kafka != nil {
			_ = r.kafka.Close()
		}
		if r.redis != nil {
			_ = r.redis.Close()
		}
		if r.clickhouse != nil {
			_ = r.clickhouse.Close()
		}
		r.running = false
		r.cancel = nil
		r.connector = nil
		r.kafka = nil
		r.redis = nil
		r.clickhouse = nil
	}()

	return nil
}

func (r *wsRuntime) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.cancel != nil {
		r.cancel()
	}
	if r.connector != nil {
		_ = r.connector.Close()
	}
	if r.kafka != nil {
		_ = r.kafka.Close()
	}
	if r.redis != nil {
		_ = r.redis.Close()
	}
	if r.clickhouse != nil {
		_ = r.clickhouse.Close()
	}
	r.running = false
	r.cancel = nil
	r.connector = nil
	r.kafka = nil
	r.redis = nil
	r.clickhouse = nil
}

func (r *wsRuntime) status() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()

	uptimeSeconds := int64(0)
	if r.running {
		uptimeSeconds = int64(time.Since(r.startedAt).Seconds())
	}

	topics := []string{}
	if r.kafka != nil {
		topics = r.kafka.CanonicalTopicsForSource(r.name)
	}
	redisKey := redisLatestPriceKeyForSource(r.name)

	return map[string]any{
		"provider":       r.name,
		"running":        r.running,
		"started_at":     r.startedAt,
		"uptime_seconds": uptimeSeconds,
		"last_error":     r.lastError,
		"kafka_topics":   topics,
		"sec_filings_topic": envOrDefault("SEC_FILINGS_TOPIC", "market.sec.filings"),
		"redis_latest_price_key": redisKey,
	}
}

func AlpacaStartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	err := alpacaWSRuntime.start(func() (connectors.Connector, error) {
		key := os.Getenv("ALPACA_API_KEY")
		secret := os.Getenv("ALPACA_API_SECRET")
		if key == "" || secret == "" {
			return nil, errors.New("ALPACA_API_KEY or ALPACA_API_SECRET is not set")
		}
		return connectors.NewAlpacaConnectorWithConfig(connectors.AlpacaConfig{
			StreamEndpoint:      envOrDefault("ALPACA_WS_ENDPOINT", "wss://stream.data.alpaca.markets/v2/iex"),
			RESTEndpoint:        envOrDefault("ALPACA_REST_ENDPOINT", "https://data.alpaca.markets"),
			TradingRESTEndpoint: envOrDefault("ALPACA_TRADING_REST_ENDPOINT", "https://api.alpaca.markets"),
			APIKey:              key,
			APISecret:           secret,
			Universe:            connectors.UniverseConfig{SymbolMode: "all"},
			MaxSymbols:          intEnvOrDefault("ALPACA_MAX_SYMBOLS", 50),
		}), nil
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "started", "provider": "alpaca"})
}

func AlpacaStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	alpacaWSRuntime.stop()
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped", "provider": "alpaca"})
}

func AlpacaStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, alpacaWSRuntime.status())
}

func FinnhubStartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	err := finnhubWSRuntime.start(func() (connectors.Connector, error) {
		token := os.Getenv("FINNHUB_API_TOKEN")
		if token == "" {
			return nil, errors.New("FINNHUB_API_TOKEN is not set")
		}
		return connectors.NewFinnhubConnectorWithConfig(connectors.FinnhubConfig{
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
		}), nil
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "started", "provider": "finnhub"})
}

func FinnhubStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	finnhubWSRuntime.stop()
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped", "provider": "finnhub"})
}

func FinnhubStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, finnhubWSRuntime.status())
}

func kafkaBrokersFromEnv() []string {
	raw := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func redisAddrForSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "finnhub":
		return envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379")
	case "alpaca":
		return envOrDefault("ALPACA_REDIS_ADDR", envOrDefault("FINNHUB_REDIS_ADDR", "localhost:6379"))
	default:
		return envOrDefault("REDIS_ADDR", "localhost:6379")
	}
}

func redisLatestPriceKeyForSource(source string) string {
	// Canonical latest-price hash key shared across providers by default.
	canonical := envOrDefault("REDIS_LATEST_PRICE_KEY", envOrDefault("REDIS_STREAM_KEY", "market.price.latest"))
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "finnhub":
		return envOrDefault("FINNHUB_REDIS_LATEST_PRICE_KEY", envOrDefault("FINNHUB_REDIS_STREAM_KEY", canonical))
	case "alpaca":
		return envOrDefault("ALPACA_REDIS_LATEST_PRICE_KEY", envOrDefault("ALPACA_REDIS_STREAM_KEY", canonical))
	default:
		return canonical
	}
}
