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
	"sync/atomic"
	"time"
	"gopkg.in/yaml.v3"
	"strings"
	"sync"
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
	processor *streaming.KafkaMarketProcessor
	redis     *streaming.RedisStream
	clickhouse *streaming.ClickHouseStream
	postgres  *streaming.PostgresStream
	marketState *streaming.MarketStateEngine
	snapshotCancel context.CancelFunc
	snapshotBatches int64
	snapshotEvents int64
	snapshotErrors int64
	snapshotLagMs int64
	snapshotTierFast int64
	snapshotTierMedium int64
	snapshotTierSlow int64
}

var (
	alpacaWSRuntime  = &wsRuntime{name: "alpaca"}
	nseWSRuntime     = &wsRuntime{name: "nse"}
)

func wsRuntimeForProvider(source string) *wsRuntime {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "alpaca":
		return alpacaWSRuntime
	case "nse":
		return nseWSRuntime
	default:
		return nil
	}
}

type nseFileConfig struct {
	NSE struct {
		BaseURL             string   `yaml:"base_url"`
		MaxSymbols          int      `yaml:"max_symbols"`
		PollIntervalSeconds int      `yaml:"poll_interval_seconds"`
		RedisAddr           string   `yaml:"redis_addr"`
		RedisTTLSeconds     int      `yaml:"redis_ttl_seconds"`
		PostgresDSN         string   `yaml:"postgres_dsn"`
		ClickHouseEndpoint  string   `yaml:"clickhouse_endpoint"`
		ClickHouseDatabase  string   `yaml:"clickhouse_database"`
		ClickHouseRestTable string   `yaml:"clickhouse_rest_table"`
		SymbolMode          string   `yaml:"symbol_mode"`
		Symbols             []string `yaml:"symbols"`
		IncludeSymbols      []string `yaml:"include_symbols"`
		UniverseFilters     struct {
			ExcludeSymbols []string `yaml:"exclude_symbols"`
		} `yaml:"universe_filters"`
	} `yaml:"nse"`
}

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
	if len(brokers) == 0 {
		return errors.New("KAFKA_BROKERS is required for websocket market pipeline")
	}
	topicPrefix := envOrDefault("KAFKA_TOPIC_PREFIX", "market")
	kafkaStream := streaming.NewKafkaStream(brokers, topicPrefix)
	connectorPublishesCanonical := false
	if strings.EqualFold(r.name, "alpaca") {
		alpacaConn, ok := conn.(*connectors.AlpacaConnector)
		if !ok {
			return errors.New("alpaca runtime requires AlpacaConnector for direct connector->kafka publishing")
		}
		alpacaConn.SetKafkaChannelPublisher(kafkaStream.PublishToChannelWithKey)
		alpacaConn.SetKafkaPublisher(kafkaStream.Publish)
		connectorPublishesCanonical = true
	}
	// Ingestor writes connector payload (raw) to Kafka canonical topics and raw/invalid side topics.
	// Downstream state/cache/storage are fed by Kafka processor.
	ingestor.AddRawPublisher(func(ctx context.Context, evt connectors.MarketEvent) error {
		if err := kafkaStream.PublishToChannel(ctx, evt, "raw"); err != nil {
			return err
		}
		// Alpaca canonical topic publish is connector-direct only.
		if connectorPublishesCanonical {
			return nil
		}
		return kafkaStream.Publish(ctx, evt)
	})
	ingestor.AddInvalidPublisher(func(ctx context.Context, evt connectors.MarketEvent) error {
		return kafkaStream.PublishToChannel(ctx, evt, "invalid")
	})

	marketState := streaming.NewMarketStateEngine(intEnvOrDefault("MARKET_STATE_MAX_SYMBOLS", 50000))
	redisStream := streaming.NewRedisStream(redisAddrForSource(r.name), redisLatestPriceKeyForSource(r.name))
	pgStream, err := streaming.NewPostgresStream(context.Background(), postgresDSNForSource(r.name))
	if err != nil {
		return err
	}
	if err := pgStream.Setup(context.Background()); err != nil {
		return err
	}

	chStream := streaming.NewClickHouseStream(
		envOrDefault("CLICKHOUSE_ENDPOINT", "http://localhost:8123"),
		envOrDefault("CLICKHOUSE_DATABASE", "market_stream"),
		envOrDefault("CLICKHOUSE_TICKS_TABLE", "ticks"),
	)
	if err := chStream.Setup(context.Background()); err != nil {
		return err
	}
	processor, err := streaming.NewKafkaMarketProcessor(
		brokers,
		topicPrefix,
		r.name,
		envOrDefault("KAFKA_STREAM_PROCESSOR_GROUP", "marketlens_stream_processor"),
		marketState,
		redisStream,
		chStream,
		pgStream,
	)
	if err != nil {
		return err
	}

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
	r.processor = processor
	r.marketState = marketState
	r.redis = redisStream
	r.clickhouse = chStream
	r.postgres = pgStream
	atomic.StoreInt64(&r.snapshotBatches, 0)
	atomic.StoreInt64(&r.snapshotEvents, 0)
	atomic.StoreInt64(&r.snapshotErrors, 0)
	atomic.StoreInt64(&r.snapshotLagMs, 0)
	atomic.StoreInt64(&r.snapshotTierFast, 0)
	atomic.StoreInt64(&r.snapshotTierMedium, 0)
	atomic.StoreInt64(&r.snapshotTierSlow, 0)

	// Alpaca connector now publishes canonical events directly to Kafka,
	// including snapshot events, so runtime snapshot poller is skipped.
	if connectorPublishesCanonical {
		r.snapshotCancel = nil
	} else {
		snapshotCtx, snapshotCancel := context.WithCancel(ctx)
		r.snapshotCancel = snapshotCancel
		go r.startSnapshotPoller(snapshotCtx, conn)
	}

	go func() {
		if procErr := processor.Run(ctx); procErr != nil && !errors.Is(procErr, context.Canceled) {
			r.mu.Lock()
			r.lastError = "kafka stream processor failed: " + procErr.Error()
			r.mu.Unlock()
			cancel()
		}
	}()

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
		if r.processor != nil {
			_ = r.processor.Close()
		}
		if r.snapshotCancel != nil {
			r.snapshotCancel()
		}
		if r.redis != nil {
			_ = r.redis.Close()
		}
		if r.clickhouse != nil {
			_ = r.clickhouse.Close()
		}
		if r.postgres != nil {
			_ = r.postgres.Close()
		}
		r.running = false
		r.cancel = nil
		r.connector = nil
		r.kafka = nil
		r.processor = nil
		r.marketState = nil
		r.redis = nil
		r.clickhouse = nil
		r.postgres = nil
		r.snapshotCancel = nil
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
	if r.processor != nil {
		_ = r.processor.Close()
	}
	if r.snapshotCancel != nil {
		r.snapshotCancel()
	}
	if r.redis != nil {
		_ = r.redis.Close()
	}
	if r.clickhouse != nil {
		_ = r.clickhouse.Close()
	}
	if r.postgres != nil {
		_ = r.postgres.Close()
	}
	r.running = false
	r.cancel = nil
	r.connector = nil
	r.kafka = nil
	r.processor = nil
	r.marketState = nil
	r.redis = nil
	r.clickhouse = nil
	r.postgres = nil
	r.snapshotCancel = nil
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
		"kafka_stream_processor_enabled": r.processor != nil,
		"market_state_enabled": r.marketState != nil,
		"snapshot_metrics": map[string]int64{
			"batches_total": atomic.LoadInt64(&r.snapshotBatches),
			"events_total":  atomic.LoadInt64(&r.snapshotEvents),
			"errors_total":  atomic.LoadInt64(&r.snapshotErrors),
			"lag_ms":        atomic.LoadInt64(&r.snapshotLagMs),
			"tier_fast_symbols":   atomic.LoadInt64(&r.snapshotTierFast),
			"tier_medium_symbols": atomic.LoadInt64(&r.snapshotTierMedium),
			"tier_slow_symbols":   atomic.LoadInt64(&r.snapshotTierSlow),
		},
		"connector_metrics": runtimeConnectorMetrics(r.connector),
		"processor_metrics": runtimeProcessorMetrics(r.processor),
	}
}

func (r *wsRuntime) startSnapshotPoller(ctx context.Context, conn connectors.Connector) {
	batchSize := intEnvOrDefault("SNAPSHOT_BATCH_SIZE", 50)
	if batchSize <= 0 {
		batchSize = 50
	}
	if batchSize > 50 {
		batchSize = 50
	}
	maxReqPerMin := intEnvOrDefault("SNAPSHOT_MAX_REQUESTS_PER_MIN", 180)
	if maxReqPerMin <= 0 {
		maxReqPerMin = 180
	}
	minReqGap := time.Minute / time.Duration(maxReqPerMin)

	fastCount := intEnvOrDefault("SNAPSHOT_TIER_FAST_SYMBOLS", 200)
	mediumCount := intEnvOrDefault("SNAPSHOT_TIER_MEDIUM_SYMBOLS", 2000)
	if fastCount < 0 {
		fastCount = 0
	}
	if mediumCount < 0 {
		mediumCount = 0
	}
	fastInterval := durationSecondsEnvOrDefault("SNAPSHOT_TIER_FAST_INTERVAL_SECONDS", 5)
	mediumInterval := durationSecondsEnvOrDefault("SNAPSHOT_TIER_MEDIUM_INTERVAL_SECONDS", 30)
	slowInterval := durationSecondsEnvOrDefault("SNAPSHOT_TIER_SLOW_INTERVAL_SECONDS", 60)
	if fastInterval <= 0 {
		fastInterval = 5 * time.Second
	}
	if mediumInterval <= 0 {
		mediumInterval = 30 * time.Second
	}
	if slowInterval <= 0 {
		slowInterval = 60 * time.Second
	}

	alpacaConn, ok := conn.(*connectors.AlpacaConnector)
	if !ok {
		return
	}
	snapshotSymbols, err := alpacaConn.SnapshotUniverse(ctx)
	if err != nil || len(snapshotSymbols) == 0 {
		return
	}

	type snapshotTier struct {
		symbols  []string
		interval time.Duration
		step     time.Duration
		nextDue  time.Time
		cursor   int
	}

	buildTier := func(symbols []string, interval time.Duration, now time.Time) *snapshotTier {
		if len(symbols) == 0 {
			return nil
		}
		batches := (len(symbols) + batchSize - 1) / batchSize
		if batches <= 0 {
			batches = 1
		}
		step := interval / time.Duration(batches)
		if step <= 0 {
			step = time.Second
		}
		return &snapshotTier{
			symbols:  symbols,
			interval: interval,
			step:     step,
			nextDue:  now,
		}
	}

	now := time.Now().UTC()
	fastEnd := fastCount
	if fastEnd > len(snapshotSymbols) {
		fastEnd = len(snapshotSymbols)
	}
	mediumEnd := fastEnd + mediumCount
	if mediumEnd > len(snapshotSymbols) {
		mediumEnd = len(snapshotSymbols)
	}

	tiers := []*snapshotTier{
		buildTier(snapshotSymbols[:fastEnd], fastInterval, now),
		buildTier(snapshotSymbols[fastEnd:mediumEnd], mediumInterval, now),
		buildTier(snapshotSymbols[mediumEnd:], slowInterval, now),
	}
	atomic.StoreInt64(&r.snapshotTierFast, int64(fastEnd))
	atomic.StoreInt64(&r.snapshotTierMedium, int64(mediumEnd-fastEnd))
	atomic.StoreInt64(&r.snapshotTierSlow, int64(len(snapshotSymbols)-mediumEnd))
	filtered := make([]*snapshotTier, 0, len(tiers))
	for _, tier := range tiers {
		if tier != nil && len(tier.symbols) > 0 {
			filtered = append(filtered, tier)
		}
	}
	if len(filtered) == 0 {
		return
	}
	tiers = filtered

	nextRequestAt := now
	for {
		if !sleepWithContext(ctx, time.Until(nextRequestAt)) {
			return
		}
		now = time.Now().UTC()

		var (
			selected  *snapshotTier
			soonest   time.Time
			hasSoonest bool
		)
		for _, tier := range tiers {
			if !hasSoonest || tier.nextDue.Before(soonest) {
				soonest = tier.nextDue
				hasSoonest = true
			}
			if !tier.nextDue.After(now) && (selected == nil || tier.nextDue.Before(selected.nextDue)) {
				selected = tier
			}
		}
		if selected == nil {
			nextRequestAt = soonest
			continue
		}
		if now.After(selected.nextDue) {
			atomic.StoreInt64(&r.snapshotLagMs, now.Sub(selected.nextDue).Milliseconds())
		} else {
			atomic.StoreInt64(&r.snapshotLagMs, 0)
		}

		start := selected.cursor
		end := start + batchSize
		if end > len(selected.symbols) {
			end = len(selected.symbols)
		}
		batch := selected.symbols[start:end]
		if len(batch) == 0 {
			selected.cursor = 0
			selected.nextDue = now.Add(selected.step)
			continue
		}

		snapshots, fetchErr := alpacaConn.FetchSnapshots(ctx, batch)
		if fetchErr == nil {
			atomic.AddInt64(&r.snapshotBatches, 1)
			nowMs := time.Now().UTC().UnixMilli()
			atomic.AddInt64(&r.snapshotEvents, int64(len(snapshots)))
			for symbol, snap := range snapshots {
				price := snap.LatestPrice
				if price <= 0 && snap.Bid > 0 && snap.Ask > 0 && snap.Ask > snap.Bid {
					price = (snap.Bid + snap.Ask) / 2.0
				}
				evt := connectors.MarketEvent{
					Symbol:     strings.ToUpper(strings.TrimSpace(symbol)),
					Source:     r.name,
					Exchange:   "XNAS",
					Currency:   "USD",
					EventType:  "snapshot",
					EventTime:  nowMs,
					IngestTime: nowMs,
					Sequence:   nowMs,
					Price:      price,
					Size:       0,
					Bid:        snap.Bid,
					Ask:        snap.Ask,
					Quality:    "snapshot",
				}
				r.publishSnapshotEvent(ctx, evt)
			}
		} else {
			atomic.AddInt64(&r.snapshotErrors, 1)
		}

		if end >= len(selected.symbols) {
			selected.cursor = 0
		} else {
			selected.cursor = end
		}
		selected.nextDue = now.Add(selected.step)

		now = time.Now().UTC()
		nextRequestAt = now.Add(minReqGap)
		if hasSoonest && soonest.After(nextRequestAt) {
			nextRequestAt = soonest
		}
		for _, tier := range tiers {
			if tier.nextDue.Before(nextRequestAt) {
				nextRequestAt = tier.nextDue
			}
		}
	}
}

func (r *wsRuntime) publishSnapshotEvent(ctx context.Context, evt connectors.MarketEvent) {
	r.mu.Lock()
	kafka := r.kafka
	r.mu.Unlock()

	if kafka != nil {
		_ = kafka.PublishToChannel(ctx, evt, "snapshots")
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
			PostgresDSN:         envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
			RealtimeSymbols:     intEnvOrDefault("ALPACA_WS_TOP_SYMBOLS", 30),
			Universe:            connectors.UniverseConfig{SymbolMode: "all"},
			MaxSymbols:          intEnvOrDefault("ALPACA_MAX_SYMBOLS", 300),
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
	writeError(w, http.StatusGone, "finnhub realtime websocket is disabled; use /v1/ws/alpaca/start")
}

func FinnhubStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "disabled",
		"provider": "finnhub",
		"message":  "finnhub realtime websocket is disabled; alpaca is the realtime source",
	})
}

func FinnhubStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"provider": "finnhub",
		"running":  false,
		"disabled": true,
		"message":  "finnhub realtime websocket is disabled; alpaca is the realtime source",
	})
}

func NSEStartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	err := nseWSRuntime.start(func() (connectors.Connector, error) {
		cfg, err := loadNSEConfig(envOrDefault("NSE_CONFIG_PATH", "config/nse.yaml"))
		if err != nil {
			return nil, err
		}
		return connectors.NewNSEConnectorWithConfig(cfg), nil
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "started", "provider": "nse"})
}

func NSEStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	nseWSRuntime.stop()
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped", "provider": "nse"})
}

func NSEStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, nseWSRuntime.status())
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
	case "alpaca":
		return envOrDefault("ALPACA_REDIS_ADDR", "localhost:6379")
	case "nse":
		return envOrDefault("NSE_REDIS_ADDR", "localhost:6379")
	default:
		return envOrDefault("REDIS_ADDR", "localhost:6379")
	}
}

func redisLatestPriceKeyForSource(source string) string {
	// Canonical latest-price hash key shared across providers by default.
	canonical := envOrDefault("REDIS_LATEST_PRICE_KEY", envOrDefault("REDIS_STREAM_KEY", "market.price.latest"))
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "alpaca":
		return envOrDefault("ALPACA_REDIS_LATEST_PRICE_KEY", envOrDefault("ALPACA_REDIS_STREAM_KEY", canonical))
	case "nse":
		return envOrDefault("NSE_REDIS_LATEST_PRICE_KEY", envOrDefault("NSE_REDIS_STREAM_KEY", canonical))
	default:
		return canonical
	}
}

func postgresDSNForSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")
	case "alpaca":
		return envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")
	default:
		return envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")
	}
}

func loadNSEConfig(path string) (connectors.NSEConfig, error) {
	cfg := connectors.NSEConfig{
		BaseURL:             "https://www.nseindia.com/api",
		MaxSymbols:          50,
		RedisAddr:           "localhost:6379",
		RedisTTL:            6 * time.Hour,
		PostgresDSN:         "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable",
		ClickHouseEndpoint:  "http://localhost:8123",
		ClickHouseDatabase:  "market_data",
		ClickHouseRestTable: "rest_data",
		PollInterval:        5 * time.Second,
		Universe:            connectors.UniverseConfig{SymbolMode: "all"},
	}

	raw, err := os.ReadFile(path)
	if err == nil {
		var fileCfg nseFileConfig
		if uErr := yaml.Unmarshal(raw, &fileCfg); uErr != nil {
			return connectors.NSEConfig{}, uErr
		}
		n := fileCfg.NSE
		if strings.TrimSpace(n.BaseURL) != "" {
			cfg.BaseURL = n.BaseURL
		}
		if n.MaxSymbols > 0 {
			cfg.MaxSymbols = n.MaxSymbols
		}
		if n.PollIntervalSeconds > 0 {
			cfg.PollInterval = time.Duration(n.PollIntervalSeconds) * time.Second
		}
		if strings.TrimSpace(n.RedisAddr) != "" {
			cfg.RedisAddr = n.RedisAddr
		}
		if n.RedisTTLSeconds > 0 {
			cfg.RedisTTL = time.Duration(n.RedisTTLSeconds) * time.Second
		}
		if strings.TrimSpace(n.PostgresDSN) != "" {
			cfg.PostgresDSN = n.PostgresDSN
		}
		if strings.TrimSpace(n.ClickHouseEndpoint) != "" {
			cfg.ClickHouseEndpoint = n.ClickHouseEndpoint
		}
		if strings.TrimSpace(n.ClickHouseDatabase) != "" {
			cfg.ClickHouseDatabase = n.ClickHouseDatabase
		}
		if strings.TrimSpace(n.ClickHouseRestTable) != "" {
			cfg.ClickHouseRestTable = n.ClickHouseRestTable
		}
		if strings.TrimSpace(n.SymbolMode) != "" {
			cfg.Universe.SymbolMode = n.SymbolMode
		}
		cfg.Universe.Symbols = n.Symbols
		cfg.Universe.IncludeSymbols = n.IncludeSymbols
		cfg.Universe.UniverseFilters.ExcludeSymbols = n.UniverseFilters.ExcludeSymbols
	}

	// Environment overrides.
	cfg.BaseURL = envOrDefault("NSE_BASE_URL", cfg.BaseURL)
	cfg.MaxSymbols = intEnvOrDefault("NSE_MAX_SYMBOLS", cfg.MaxSymbols)
	cfg.PollInterval = durationSecondsEnvOrDefault("NSE_POLL_INTERVAL_SECONDS", int(cfg.PollInterval/time.Second))
	cfg.RedisAddr = envOrDefault("NSE_REDIS_ADDR", cfg.RedisAddr)
	cfg.RedisTTL = durationSecondsEnvOrDefault("NSE_REDIS_TTL_SECONDS", int(cfg.RedisTTL/time.Second))
	cfg.PostgresDSN = envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable")
	cfg.ClickHouseEndpoint = envOrDefault("NSE_CLICKHOUSE_ENDPOINT", cfg.ClickHouseEndpoint)
	cfg.ClickHouseDatabase = envOrDefault("NSE_CLICKHOUSE_DATABASE", cfg.ClickHouseDatabase)
	cfg.ClickHouseRestTable = envOrDefault("NSE_CLICKHOUSE_REST_TABLE", cfg.ClickHouseRestTable)

	return cfg, nil
}

func runtimeConnectorMetrics(conn connectors.Connector) map[string]int64 {
	if conn == nil {
		return map[string]int64{}
	}
	withMetrics, ok := conn.(interface{ Metrics() map[string]int64 })
	if !ok {
		return map[string]int64{}
	}
	return withMetrics.Metrics()
}

func runtimeProcessorMetrics(processor *streaming.KafkaMarketProcessor) map[string]int64 {
	if processor == nil {
		return map[string]int64{}
	}
	return processor.Metrics()
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
