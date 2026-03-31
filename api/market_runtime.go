package main

import (
	"context"
	"fmt"
	"log"
	"marketlens/data/connectors"
	"marketlens/data/streaming"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type marketRuntimeSinks struct {
	redisAddr        string
	redisKey         string
	postgresDSN      string
	redisStream      *streaming.RedisStream
	clickhouseStream *streaming.ClickHouseStream
	postgresStream   *streaming.PostgresStream
}

func startMarketRealtimeRuntime(ctx context.Context) {
	if !boolEnvOrDefault("MARKET_RUNTIME_ENABLED", true) {
		log.Print("market runtime disabled")
		return
	}

	brokers := csvList(envOrDefault("KAFKA_BROKERS", ""))
	if len(brokers) == 0 {
		log.Print("market runtime disabled: KAFKA_BROKERS is empty")
		return
	}
	topicPrefix := envOrDefault("KAFKA_TOPIC_PREFIX", "market")

	if boolEnvOrDefault("MARKET_RUNTIME_NSE_ENABLED", true) {
		startNSERealtimeRuntime(ctx, brokers, topicPrefix)
	} else {
		log.Print("market runtime nse source disabled")
	}

	if boolEnvOrDefault("MARKET_RUNTIME_ALPACA_ENABLED", true) {
		startAlpacaRealtimeRuntime(ctx, brokers, topicPrefix)
	} else {
		log.Print("market runtime alpaca source disabled")
	}
}

func startNSERealtimeRuntime(ctx context.Context, brokers []string, topicPrefix string) {
	sinks := buildMarketRuntimeSinks(ctx, "NSE")
	startTime, endTime, tz := loadNSEMarketScheduleConfig()
	groupID := envOrDefault("KAFKA_MARKET_PROCESSOR_NSE_GROUP_ID", "marketlens_stream_processor_nse")
	startKafkaProcessorLoop(ctx, brokers, topicPrefix, "nse", groupID, sinks.redisStream, sinks.clickhouseStream, sinks.postgresStream)

	kafkaStream := streaming.NewKafkaStream(brokers, topicPrefix)
	nseConnector := connectors.NewNSEConnectorWithConfig(connectors.NSEConfig{
		BaseURL:             envOrDefault("NSE_BASE_URL", "https://www.nseindia.com/api"),
		Universe:            loadNSEUniverseConfig(),
		MaxSymbols:          intEnvOrDefault("NSE_MAX_SYMBOLS", 2000),
		RequestTimeout:      durationMillisEnvOrDefault("NSE_REQUEST_TIMEOUT_MS", 5000),
		IndexRequestTimeout: durationMillisEnvOrDefault("NSE_INDEX_REQUEST_TIMEOUT_MS", 2000),
		IndexBatchBudget:    durationMillisEnvOrDefault("NSE_INDEX_BATCH_BUDGET_MS", 6000),
		SymbolRetryDelay:    durationMillisEnvOrDefault("NSE_SYMBOL_RETRY_DELAY_MS", 120),
		SymbolWorkers:       intEnvOrDefault("NSE_SYMBOL_WORKERS", 8),
		SymbolMaxRetries:    intEnvOrDefault("NSE_SYMBOL_MAX_RETRIES", 2),
		CycleLogEvery:       intEnvOrDefault("NSE_CYCLE_LOG_EVERY", 5),
		RedisAddr:           sinks.redisAddr,
		RedisTTL:            durationSecondsEnvOrDefault("NSE_REDIS_TTL_SECONDS", 21600),
		PostgresDSN:         sinks.postgresDSN,
		ClickHouseEndpoint:  envOrDefault("NSE_CLICKHOUSE_ENDPOINT", envOrDefault("CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
		ClickHouseDatabase:  envOrDefault("NSE_CLICKHOUSE_DATABASE", envOrDefault("CLICKHOUSE_DATABASE", "market_data")),
		ClickHouseRestTable: envOrDefault("NSE_CLICKHOUSE_REST_TABLE", "rest_data"),
		PollInterval:        durationSecondsEnvOrDefault("NSE_POLL_INTERVAL_SECONDS", 60),
		MarketStartTime:     startTime,
		MarketEndTime:       endTime,
		MarketTimezone:      tz,
	})
	nseConnector.SetKafkaChannelPublisher(kafkaStream.PublishToChannelWithKey)
	nseConnector.SetKafkaJSONChannelPublisher(func(c context.Context, payload any, channel, key string) error {
		record, ok := payload.(map[string]any)
		if !ok {
			return fmt.Errorf("nse indices payload must be map[string]any")
		}
		return kafkaStream.PublishNativeToSourceChannelWithKey(c, "nse", channel, key, record)
	})

	consumeConnectorLoop(ctx, nseConnector, "nse")

	go func() {
		<-ctx.Done()
		_ = nseConnector.Close()
		_ = kafkaStream.Close()
		if sinks.postgresStream != nil {
			_ = sinks.postgresStream.Close()
		}
		_ = sinks.clickhouseStream.Close()
	}()

	log.Printf(
		"market runtime started source=nse brokers=%d topic_prefix=%s redis=%s stream_key=%s",
		len(brokers),
		topicPrefix,
		sinks.redisAddr,
		sinks.redisKey,
	)
}

func startAlpacaRealtimeRuntime(ctx context.Context, brokers []string, topicPrefix string) {
	apiKey, apiSecret := loadAlpacaCredentials()
	if apiKey == "" || apiSecret == "" {
		log.Print("market runtime alpaca skipped: missing ALPACA_API_KEY/ALPACA_API_SECRET or config/alpaca.yaml api_key/api_secret (or key_env/secret_env)")
		return
	}

	sinks := buildMarketRuntimeSinks(ctx, "ALPACA")
	groupID := envOrDefault("KAFKA_MARKET_PROCESSOR_ALPACA_GROUP_ID", "marketlens_stream_processor_alpaca")
	startKafkaProcessorLoop(ctx, brokers, topicPrefix, "alpaca", groupID, sinks.redisStream, sinks.clickhouseStream, sinks.postgresStream)
	marketStart, marketEnd, marketTz := loadAlpacaMarketScheduleConfig()

	kafkaStream := streaming.NewKafkaStream(brokers, topicPrefix)
	alpacaConnector := connectors.NewAlpacaConnectorWithConfig(connectors.AlpacaConfig{
		StreamEndpoint:          envOrDefault("ALPACA_WS_ENDPOINT", "wss://stream.data.alpaca.markets/v2/iex"),
		RESTEndpoint:            envOrDefault("ALPACA_REST_ENDPOINT", "https://data.alpaca.markets"),
		TradingRESTEndpoint:     envOrDefault("ALPACA_TRADING_REST_ENDPOINT", "https://api.alpaca.markets"),
		APIKey:                  apiKey,
		APISecret:               apiSecret,
		PostgresDSN:             sinks.postgresDSN,
		StreamChannels:          loadAlpacaStreamChannels(),
		RESTRequestsPerSec:      intEnvOrDefault("ALPACA_REST_REQUESTS_PER_SEC", 3),
		RealtimeSymbols:         intEnvOrDefault("ALPACA_REALTIME_SYMBOLS", loadAlpacaRealtimeSymbolsFromFile(30)),
		KafkaPublishWorkers:     intEnvOrDefault("ALPACA_KAFKA_PUBLISH_WORKERS", 0),
		KafkaQueueSize:          intEnvOrDefault("ALPACA_KAFKA_QUEUE_SIZE", 8192),
		Universe:                loadAlpacaUniverseConfig(),
		MaxSymbols:              intEnvOrDefault("ALPACA_MAX_SYMBOLS", loadAlpacaMaxSymbolsFromFile(300)),
		SnapshotPollInterval:    durationSecondsEnvOrDefault("ALPACA_SNAPSHOT_POLL_INTERVAL_SECONDS", 15),
		UniverseRefreshInterval: durationSecondsEnvOrDefault("ALPACA_UNIVERSE_REFRESH_SECONDS", 600),
		MarketStartTime:         strings.TrimSpace(envOrDefault("ALPACA_MARKET_START_TIME", marketStart)),
		MarketEndTime:           strings.TrimSpace(envOrDefault("ALPACA_MARKET_END_TIME", marketEnd)),
		MarketTimezone:          strings.TrimSpace(envOrDefault("ALPACA_MARKET_TIMEZONE", marketTz)),
		CycleLogEvery:           intEnvOrDefault("ALPACA_CYCLE_LOG_EVERY", 5),
	})
	alpacaConnector.SetKafkaChannelPublisher(kafkaStream.PublishToChannelWithKey)

	consumeConnectorLoop(ctx, alpacaConnector, "alpaca")

	go func() {
		<-ctx.Done()
		_ = alpacaConnector.Close()
		_ = kafkaStream.Close()
		if sinks.postgresStream != nil {
			_ = sinks.postgresStream.Close()
		}
		_ = sinks.clickhouseStream.Close()
	}()

	log.Printf(
		"market runtime started source=alpaca brokers=%d topic_prefix=%s redis=%s stream_key=%s",
		len(brokers),
		topicPrefix,
		sinks.redisAddr,
		sinks.redisKey,
	)
}

func buildMarketRuntimeSinks(ctx context.Context, sourcePrefix string) marketRuntimeSinks {
	prefix := strings.ToUpper(strings.TrimSpace(sourcePrefix))
	if prefix == "" {
		prefix = "MARKET"
	}

	redisAddr := envOrDefault(prefix+"_REDIS_ADDR", envOrDefault("REDIS_ADDR", "localhost:6379"))
	redisKey := resolveCanonicalMarketRedisKey(prefix + "_TRADE_STREAM_KEY")
	redisStream := streaming.NewRedisStream(redisAddr, redisKey)

	clickhouseEndpoint := envOrDefault(prefix+"_CLICKHOUSE_ENDPOINT", envOrDefault("CLICKHOUSE_ENDPOINT", "http://localhost:8123"))
	clickhouseDatabase := envOrDefault(prefix+"_CLICKHOUSE_DATABASE", envOrDefault("CLICKHOUSE_DATABASE", "market_data"))
	clickhouseTable := envOrDefault(prefix+"_CLICKHOUSE_TICKS_TABLE", envOrDefault("CLICKHOUSE_TICKS_TABLE", "ticks"))
	clickhouseUser := envOrDefault("CLICKHOUSE_USER", envOrDefault("CLICKHOUSE_USERNAME", ""))
	clickhousePassword := envOrDefault("CLICKHOUSE_PASSWORD", "")
	clickhouseStream := streaming.NewClickHouseStreamWithAuth(
		clickhouseEndpoint,
		clickhouseDatabase,
		clickhouseTable,
		clickhouseUser,
		clickhousePassword,
	)
	setupCtx, setupCancel := context.WithTimeout(ctx, 30*time.Second)
	if err := clickhouseStream.Setup(setupCtx); err != nil {
		log.Printf("market runtime clickhouse setup warning source=%s: %v", strings.ToLower(prefix), err)
	}
	setupCancel()

	postgresDSN := envOrDefault(
		prefix+"_POSTGRES_DSN",
		envOrDefault(
			"MARKET_DATA_POSTGRES_DSN",
			envOrDefault("POSTGRES_DSN", "postgres://marketlens:marketlens@postgres:5432/market_data?sslmode=disable"),
		),
	)
	var postgresStream *streaming.PostgresStream
	if strings.TrimSpace(postgresDSN) == "" {
		log.Printf("market runtime postgres setup skipped source=%s: DSN empty", strings.ToLower(prefix))
	} else {
		pg, err := streaming.NewPostgresStream(ctx, postgresDSN)
		if err != nil {
			log.Printf("market runtime postgres init warning source=%s: %v", strings.ToLower(prefix), err)
		} else {
			setupCtx, setupCancel := context.WithTimeout(ctx, 30*time.Second)
			if setupErr := pg.Setup(setupCtx); setupErr != nil {
				log.Printf("market runtime postgres setup warning source=%s: %v", strings.ToLower(prefix), setupErr)
			} else {
				postgresStream = pg
			}
			setupCancel()
			if postgresStream == nil {
				_ = pg.Close()
			}
		}
	}

	return marketRuntimeSinks{
		redisAddr:        redisAddr,
		redisKey:         redisKey,
		postgresDSN:      postgresDSN,
		redisStream:      redisStream,
		clickhouseStream: clickhouseStream,
		postgresStream:   postgresStream,
	}
}

func resolveCanonicalMarketRedisKey(providerKeyEnv string) string {
	marketKey := strings.TrimSpace(envOrDefault("MARKET_STREAM_KEY", "market.price.latest"))
	if marketKey == "" {
		marketKey = "market.price.latest"
	}
	providerKey := strings.TrimSpace(os.Getenv(strings.TrimSpace(providerKeyEnv)))
	if providerKey == "" {
		return marketKey
	}
	if strings.EqualFold(providerKey, marketKey) {
		return providerKey
	}
	log.Printf(
		"market runtime redis key mismatch provider_env=%s provider_key=%s market_key=%s using=MARKET_STREAM_KEY",
		strings.TrimSpace(providerKeyEnv),
		providerKey,
		marketKey,
	)
	return marketKey
}

func startKafkaProcessorLoop(
	ctx context.Context,
	brokers []string,
	topicPrefix string,
	source string,
	groupID string,
	redisStream *streaming.RedisStream,
	clickhouseStream *streaming.ClickHouseStream,
	postgresStream *streaming.PostgresStream,
) {
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			processor, err := streaming.NewKafkaMarketProcessor(
				brokers,
				topicPrefix,
				source,
				groupID,
				redisStream,
				clickhouseStream,
				postgresStream,
			)
			if err != nil {
				log.Printf("market runtime processor init failed source=%s: %v", source, err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(3 * time.Second):
					continue
				}
			}

			err = processor.Run(ctx)
			if ctx.Err() != nil {
				return
			}
			log.Printf("market runtime processor stopped source=%s: %v", source, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

func consumeConnectorLoop(ctx context.Context, connector connectors.Connector, source string) {
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			_, err := connector.Next(ctx)
			if err == nil {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			log.Printf("market runtime connector warning source=%s: %v", source, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

func loadNSEUniverseConfig() connectors.UniverseConfig {
	symbolMode := strings.ToLower(strings.TrimSpace(envOrDefault("NSE_SYMBOL_MODE", "all")))
	if symbolMode == "" {
		symbolMode = "all"
	}
	cfg := connectors.UniverseConfig{
		SymbolMode: symbolMode,
		MaxSymbols: intEnvOrDefault("NSE_MAX_SYMBOLS", 2000),
	}
	if symbols := csvList(envOrDefault("NSE_SYMBOLS", "")); len(symbols) > 0 {
		cfg.Symbols = symbols
	}
	if include := csvList(envOrDefault("NSE_INCLUDE_SYMBOLS", "")); len(include) > 0 {
		cfg.IncludeSymbols = include
	}
	if exclude := csvList(envOrDefault("NSE_EXCLUDE_SYMBOLS", "")); len(exclude) > 0 {
		cfg.UniverseFilters.ExcludeSymbols = exclude
	}
	return cfg
}

func loadAlpacaUniverseConfig() connectors.UniverseConfig {
	symbolMode := strings.ToLower(strings.TrimSpace(envOrDefault("ALPACA_SYMBOL_MODE", "all")))
	if symbolMode == "" {
		symbolMode = "all"
	}
	cfg := connectors.UniverseConfig{
		SymbolMode: symbolMode,
		MaxSymbols: intEnvOrDefault("ALPACA_MAX_SYMBOLS", 300),
	}
	if symbols := csvList(envOrDefault("ALPACA_SYMBOLS", "")); len(symbols) > 0 {
		cfg.Symbols = symbols
	}
	if include := csvList(envOrDefault("ALPACA_INCLUDE_SYMBOLS", "")); len(include) > 0 {
		cfg.IncludeSymbols = include
	}
	if exclude := csvList(envOrDefault("ALPACA_EXCLUDE_SYMBOLS", "")); len(exclude) > 0 {
		cfg.UniverseFilters.ExcludeSymbols = exclude
	}
	return cfg
}

func loadAlpacaStreamChannels() []string {
	channels := csvList(envOrDefault("ALPACA_STREAM_CHANNELS", "trades,quotes"))
	if len(channels) == 0 {
		return []string{"trades", "quotes"}
	}
	out := make([]string, 0, len(channels))
	seen := map[string]struct{}{}
	for _, raw := range channels {
		v := strings.ToLower(strings.TrimSpace(raw))
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		return []string{"trades", "quotes"}
	}
	return out
}

func durationSecondsEnvOrDefault(key string, fallback int) time.Duration {
	seconds := intEnvOrDefault(key, fallback)
	if seconds <= 0 {
		seconds = fallback
	}
	return time.Duration(seconds) * time.Second
}

func durationMillisEnvOrDefault(key string, fallback int) time.Duration {
	ms := intEnvOrDefault(key, fallback)
	if ms <= 0 {
		ms = fallback
	}
	return time.Duration(ms) * time.Millisecond
}

type nseFileConfig struct {
	NSE struct {
		MarketStartTime string `yaml:"market_start_time"`
		MarketEndTime   string `yaml:"market_end_time"`
		MarketTimezone  string `yaml:"market_timezone"`
	} `yaml:"nse"`
}

type alpacaFileConfig struct {
	Alpaca struct {
		APIKey    string `yaml:"api_key"`
		APISecret string `yaml:"api_secret"`
		KeyEnv    string `yaml:"key_env"`
		SecretEnv string `yaml:"secret_env"`
		MaxSymbols int   `yaml:"max_symbols"`
		RealtimeSymbols int `yaml:"realtime_symbols"`
		MarketStartTime string `yaml:"market_start_time"`
		MarketEndTime   string `yaml:"market_end_time"`
		MarketTimezone  string `yaml:"market_timezone"`
	} `yaml:"alpaca"`
}

func loadAlpacaMarketScheduleConfig() (string, string, string) {
	start := "09:30"
	end := "16:00"
	tz := "America/New_York"

	raw, err := os.ReadFile("config/alpaca.yaml")
	if err == nil {
		var cfg alpacaFileConfig
		if uerr := yaml.Unmarshal(raw, &cfg); uerr == nil {
			if v := strings.TrimSpace(cfg.Alpaca.MarketStartTime); v != "" {
				start = v
			}
			if v := strings.TrimSpace(cfg.Alpaca.MarketEndTime); v != "" {
				end = v
			}
			if v := strings.TrimSpace(cfg.Alpaca.MarketTimezone); v != "" {
				tz = v
			}
		}
	}

	return start, end, tz
}

func loadNSEMarketScheduleConfig() (string, string, string) {
	start := "09:15"
	end := "15:30"
	tz := "Asia/Kolkata"

	raw, err := os.ReadFile("config/nse.yaml")
	if err == nil {
		var cfg nseFileConfig
		if uerr := yaml.Unmarshal(raw, &cfg); uerr == nil {
			if v := strings.TrimSpace(cfg.NSE.MarketStartTime); v != "" {
				start = v
			}
			if v := strings.TrimSpace(cfg.NSE.MarketEndTime); v != "" {
				end = v
			}
			if v := strings.TrimSpace(cfg.NSE.MarketTimezone); v != "" {
				tz = v
			}
		}
	}

	start = strings.TrimSpace(envOrDefault("NSE_MARKET_START_TIME", start))
	end = strings.TrimSpace(envOrDefault("NSE_MARKET_END_TIME", end))
	tz = strings.TrimSpace(envOrDefault("NSE_MARKET_TIMEZONE", tz))
	return start, end, tz
}

func loadAlpacaCredentials() (string, string) {
	key := strings.TrimSpace(envOrDefault("ALPACA_API_KEY", "PKT5BQXWB2PMLPJHLYY2GRX2DD"))
	secret := strings.TrimSpace(envOrDefault("ALPACA_API_SECRET", "BrHBAt9sMwALRZqXSEWaHWxVuaCrLuXk4VEoEyYXmjXu"))
	if key != "" && secret != "" {
		return key, secret
	}

	raw, err := os.ReadFile("config/alpaca.yaml")
	if err != nil {
		return key, secret
	}

	var cfg alpacaFileConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return key, secret
	}

	if key == "" {
		key = strings.TrimSpace(cfg.Alpaca.APIKey)
	}
	if secret == "" {
		secret = strings.TrimSpace(cfg.Alpaca.APISecret)
	}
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

func loadAlpacaRealtimeSymbolsFromFile(fallback int) int {
	raw, err := os.ReadFile("config/alpaca.yaml")
	if err != nil {
		return fallback
	}

	var cfg alpacaFileConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fallback
	}
	if cfg.Alpaca.RealtimeSymbols > 0 {
		return cfg.Alpaca.RealtimeSymbols
	}
	return fallback
}

func csvList(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, p := range parts {
		v := strings.TrimSpace(p)
		if v == "" {
			continue
		}
		key := strings.ToUpper(v)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, v)
	}
	return out
}
