package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"marketlens/data/storage"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type NSEConfig struct {
	BaseURL             string
	Universe            UniverseConfig
	MaxSymbols          int
	RequestTimeout      time.Duration
	IndexRequestTimeout time.Duration
	IndexBatchBudget    time.Duration
	SymbolRetryDelay    time.Duration
	SymbolWorkers       int
	SymbolMaxRetries    int
	CycleLogEvery       int
	RedisAddr           string
	RedisTTL            time.Duration
	PostgresDSN         string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
	PollInterval        time.Duration
	MarketStartTime     string
	MarketEndTime       string
	MarketTimezone      string
}

type NSEConnector struct {
	cfg       NSEConfig
	client    *http.Client
	seq       int64
	events    chan MarketEvent
	errs      chan error
	readOnce  sync.Once
	closeOnce sync.Once
	closed    atomic.Bool
	mu        sync.Mutex
	store     storage.RecordStore
	cache     *redis.Client
	initErr   error
	metaMu    sync.RWMutex
	symbolMeta map[string]nseSymbolMeta
	volumeMu sync.Mutex
	lastTotalVolumeBySymbol map[string]float64
	kafkaPublishMu sync.RWMutex
	kafkaPublish func(context.Context, MarketEvent) error
	kafkaPublishToChannel func(context.Context, MarketEvent, string, string) error
	kafkaPublishJSONToChannel func(context.Context, any, string, string) error
	cycleSeq atomic.Int64
	warmupMu sync.Mutex
	warmupCooldownUntil atomic.Int64
	warmupConsecutive403 atomic.Int64
}

type nseSymbolMeta struct {
	InstrumentID string
	Exchange     string
	Currency     string
}

type NSETradeSnapshot map[string]any
type NSETradeInfo map[string]any
type NSEMarketStatus map[string]any
type NSEAllIndices map[string]any
type NSEIndexConstituents map[string]any
type NSEHolidayMaster map[string]any

const nseExchange = "NSE"
const nseCurrency = "INR"
const nseEventTypeTrade = "t"
const nseEventTypeSnapshot = "snapshot"
const nseEventQualityDerivedTrade = "derived_trade"
const nseEventQualitySnapshot = "snapshot"

const (
	nseDefaultMaxSymbols          = 2000
	nseDefaultRequestTimeout      = 5 * time.Second
	nseDefaultIndexRequestTimeout = 2 * time.Second
	nseDefaultIndexBatchBudget    = 6 * time.Second
	nseDefaultSymbolRetryDelay    = 120 * time.Millisecond
	nseDefaultSymbolWorkers       = 8
	nseDefaultSymbolMaxRetries    = 2
	nseDefaultCycleLogEvery       = 5
	nseMinPollInterval            = time.Minute
	nseDefaultPollIndex  = "NIFTY 50"
	nseMaxIndexFanout    = 12
	nseWarmupMaxAttempts  = 3
	nseWarmupBaseBackoff  = 750 * time.Millisecond
	nseWarmupCooldownBase = 30 * time.Second
	nseWarmupCooldownMax  = 5 * time.Minute
)

var topIndices = []string{
	"NIFTY 50",
	"NIFTY NEXT 50",
	"NIFTY 500",
	"NIFTY MIDCAP 100",
	"NIFTY SMALLCAP 100",
	"NIFTY BANK",
	"NIFTY IT",
	"NIFTY FMCG",
	"NIFTY AUTO",
	"NIFTY PHARMA",
	"NIFTY ENERGY",
}

var nseNonPollableSymbolSuffixes = []string{
	"-GS", // government securities
	"-SG", // sovereign gold style symbols
	"-GB", // government bond variants
	"-TB", // treasury bills
	"-RR", // rights/renunciation style symbols
}

func NewNSEConnector(seed int64, universeCfg UniverseConfig) *NSEConnector {
	_ = seed
	return NewNSEConnectorWithConfig(NSEConfig{
		BaseURL:             "https://www.nseindia.com/api",
		Universe:            universeCfg,
		MaxSymbols:          nseDefaultMaxSymbols,
		RequestTimeout:      nseDefaultRequestTimeout,
		IndexRequestTimeout: nseDefaultIndexRequestTimeout,
		IndexBatchBudget:    nseDefaultIndexBatchBudget,
		SymbolRetryDelay:    nseDefaultSymbolRetryDelay,
		SymbolWorkers:       nseDefaultSymbolWorkers,
		SymbolMaxRetries:    nseDefaultSymbolMaxRetries,
		CycleLogEvery:       nseDefaultCycleLogEvery,
		RedisAddr:           "localhost:6379",
		RedisTTL:            6 * time.Hour,
		PostgresDSN:         "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable",
		ClickHouseEndpoint:  "http://localhost:8123",
		ClickHouseDatabase:  "market_data",
		ClickHouseRestTable: "rest_data",
		PollInterval:        nseMinPollInterval,
		MarketStartTime:     "09:15",
		MarketEndTime:       "15:30",
		MarketTimezone:      "Asia/Kolkata",
	})
}

func NewNSEConnectorDefault(seed int64) *NSEConnector {
	return NewNSEConnector(seed, UniverseConfig{SymbolMode: "all"})
}

func NewNSEConnectorWithConfig(cfg NSEConfig) *NSEConnector {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://www.nseindia.com/api"
	}
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = nseDefaultMaxSymbols
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = nseDefaultRequestTimeout
	}
	if cfg.IndexRequestTimeout <= 0 {
		cfg.IndexRequestTimeout = nseDefaultIndexRequestTimeout
	}
	if cfg.IndexBatchBudget <= 0 {
		cfg.IndexBatchBudget = nseDefaultIndexBatchBudget
	}
	if cfg.SymbolRetryDelay <= 0 {
		cfg.SymbolRetryDelay = nseDefaultSymbolRetryDelay
	}
	if cfg.SymbolWorkers <= 0 {
		cfg.SymbolWorkers = nseDefaultSymbolWorkers
	}
	if cfg.SymbolMaxRetries < 0 {
		cfg.SymbolMaxRetries = nseDefaultSymbolMaxRetries
	}
	if cfg.CycleLogEvery <= 0 {
		cfg.CycleLogEvery = nseDefaultCycleLogEvery
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = nseMinPollInterval
	}
	if cfg.PollInterval < nseMinPollInterval {
		cfg.PollInterval = nseMinPollInterval
	}
	if strings.TrimSpace(cfg.MarketStartTime) == "" {
		cfg.MarketStartTime = "09:15"
	}
	if strings.TrimSpace(cfg.MarketEndTime) == "" {
		cfg.MarketEndTime = "15:30"
	}
	if strings.TrimSpace(cfg.MarketTimezone) == "" {
		cfg.MarketTimezone = "Asia/Kolkata"
	}
	if cfg.RedisAddr == "" {
		cfg.RedisAddr = "localhost:6379"
	}
	if cfg.RedisTTL <= 0 {
		cfg.RedisTTL = 6 * time.Hour
	}
	if cfg.PostgresDSN == "" {
		cfg.PostgresDSN = "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"
	}
	if cfg.ClickHouseEndpoint == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if cfg.ClickHouseDatabase == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.ClickHouseRestTable == "" {
		cfg.ClickHouseRestTable = "rest_data"
	}

	var (
		composed storage.RecordStore
		initErr  error
	)
	redisStore := storage.NewRedisRecordStore(cfg.RedisAddr, cfg.RedisTTL)
	pgStore, pgErr := storage.NewPostgresRecordStore(context.Background(), cfg.PostgresDSN)
	chStore := storage.NewClickHouseRecordStore(cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.ClickHouseRestTable)
	if pgErr == nil {
		if err := pgStore.Setup(context.Background()); err != nil {
			initErr = fmt.Errorf("nse postgres setup failed: %w", err)
			composed = storage.NewCompositeStore(redisStore)
		} else {
			// Default to Redis + Postgres; add ClickHouse only when setup succeeds.
			composed = storage.NewCompositeStore(redisStore, pgStore)
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("nse clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("nse postgres init failed: %w", pgErr)
		composed = storage.NewCompositeStore(redisStore)
	}
	if composed == nil {
		composed = storage.NewCompositeStore(redisStore)
	}

	return &NSEConnector{
		cfg:        cfg,
		client:     newNSEHTTPClient(10 * time.Second),
		events:     make(chan MarketEvent, 2048),
		errs:       make(chan error, 64),
		store:      composed,
		cache:      redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		initErr:    initErr,
		symbolMeta: map[string]nseSymbolMeta{},
		lastTotalVolumeBySymbol: map[string]float64{},
	}
}

func newNSEHTTPClient(timeout time.Duration) *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{
		Timeout: timeout,
		Jar:     jar,
	}
}

func (n *NSEConnector) Name() string {
	return "nse"
}

// SetKafkaPublisher enables direct connector->Kafka publishing.
func (n *NSEConnector) SetKafkaPublisher(publish func(context.Context, MarketEvent) error) {
	n.kafkaPublishMu.Lock()
	defer n.kafkaPublishMu.Unlock()
	n.kafkaPublish = publish
}

// SetKafkaChannelPublisher enables explicit channel routing for Kafka topics.
func (n *NSEConnector) SetKafkaChannelPublisher(publish func(context.Context, MarketEvent, string, string) error) {
	n.kafkaPublishMu.Lock()
	defer n.kafkaPublishMu.Unlock()
	n.kafkaPublishToChannel = publish
}

// SetKafkaJSONChannelPublisher enables connector-side JSON payload publishing.
// Intended for topic-specific payloads like market.nse.indices heatmap snapshots.
func (n *NSEConnector) SetKafkaJSONChannelPublisher(publish func(context.Context, any, string, string) error) {
	n.kafkaPublishMu.Lock()
	defer n.kafkaPublishMu.Unlock()
	n.kafkaPublishJSONToChannel = publish
}

func (n *NSEConnector) Next(ctx context.Context) (MarketEvent, error) {
	if n.closed.Load() {
		return MarketEvent{}, errors.New("nse connector is closed")
	}
	n.readOnce.Do(func() { go n.pollLoop() })

	select {
	case evt := <-n.events:
		return evt, nil
	case err := <-n.errs:
		return MarketEvent{}, err
	case <-ctx.Done():
		return MarketEvent{}, ctx.Err()
	}
}

func (n *NSEConnector) pollLoop() {
	// Load master-instrument universe once before entering realtime polling cycles.
	symbols, err := n.buildSubscriptionUniverse(context.Background())
	if err != nil {
		n.emitErr(err)
		return
	}
	log.Printf("nse universe loaded symbols=%d max_symbols=%d", len(symbols), n.cfg.MaxSymbols)
	if len(symbols) == 0 {
		n.emitErr(errors.New("empty nse subscription universe"))
		return
	}
	symbolSet := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		symbolSet[strings.ToUpper(strings.TrimSpace(s))] = struct{}{}
	}

	ticker := time.NewTicker(n.cfg.PollInterval)
	defer ticker.Stop()
	windowCheckSeq := int64(0)

	for !n.closed.Load() {
		now := time.Now()
		if !n.isWithinConfiguredMarketWindow(now) {
			windowCheckSeq++
			if n.cfg.CycleLogEvery > 0 && windowCheckSeq%int64(n.cfg.CycleLogEvery) == 0 {
				log.Printf(
					"nse market status market=closed reason=window now=%s timezone=%s window=%s-%s",
					now.Format(time.RFC3339),
					strings.TrimSpace(n.cfg.MarketTimezone),
					strings.TrimSpace(n.cfg.MarketStartTime),
					strings.TrimSpace(n.cfg.MarketEndTime),
				)
			}
			<-ticker.C
			continue
		}
		cycleStart := time.Now()
		cycleID := n.cycleSeq.Add(1)
		// Poll order per cycle (strict):
		// 1) /marketStatus
		// 2) index snapshots from topIndices via /equity-stockIndices
		// 3) /quote-equity only for symbols still missing after index pass (with retries)
		// 4) cycle ends; wait for next ticker interval
		statusCtx, statusCancel := context.WithTimeout(context.Background(), n.cfg.RequestTimeout)
		statusPayload, marketOpen, statusErr := n.fetchCapitalMarketStatus(statusCtx)
		statusCancel()
		if statusErr != nil {
			// Fail-closed for safety: do not call downstream NSE APIs if market status is unknown.
			n.emitErr(fmt.Errorf("nse market status check failed: %w", statusErr))
			<-ticker.C
			continue
		}
		if _, known, reason := parseNSECapitalMarketState(statusPayload); !known {
			// If NSE status payload shape drifts, avoid dead pipeline during valid market window.
			windowOpen := n.isWithinConfiguredMarketWindow(cycleStart)
			if windowOpen {
				marketOpen = true
			}
			log.Printf(
				"nse market status fallback reason=%s window_open=%t now=%s timezone=%s window=%s-%s",
				reason,
				windowOpen,
				cycleStart.Format(time.RFC3339),
				strings.TrimSpace(n.cfg.MarketTimezone),
				strings.TrimSpace(n.cfg.MarketStartTime),
				strings.TrimSpace(n.cfg.MarketEndTime),
			)
		}
		if err := n.persistWithCategory(context.Background(), "market", "/marketStatus", "CAPITAL MARKET", statusPayload); err != nil {
			n.emitErr(err)
		}
		if n.cfg.CycleLogEvery > 0 && cycleID%int64(n.cfg.CycleLogEvery) == 0 {
			marketState := "closed"
			if marketOpen {
				marketState = "open"
			}
			log.Printf(
				"nse market status market=%s source=marketStatus now=%s timezone=%s window=%s-%s",
				marketState,
				cycleStart.Format(time.RFC3339),
				strings.TrimSpace(n.cfg.MarketTimezone),
				strings.TrimSpace(n.cfg.MarketStartTime),
				strings.TrimSpace(n.cfg.MarketEndTime),
			)
		}
		if !marketOpen {
			<-ticker.C
			continue
		}

		// Prefer index-first snapshots (topIndices, one-by-one) to reduce per-symbol fan-out.
		batchCtx, batchCancel := context.WithTimeout(context.Background(), n.cfg.IndexBatchBudget)
		seenFromIndices := make(map[string]struct{}, len(symbols))
		emittedThisCycle := newNSECycleEmitSet(len(symbols))
		_, _, err = n.fetchBatchIndexPrices(batchCtx, symbolSet, func(snap nseIndexSnapshot, idxRows map[string]map[string]any) {
			// Persist/publish each index snapshot immediately.
			if perr := n.persistWithCategory(context.Background(), "trade", "/equity-stockIndices", snap.IndexName, snap.Payload); perr != nil {
				n.emitErr(perr)
			}
			n.publishHeatmapSnapshotToKafka(snap.IndexName, snap.Payload)

			// Emit symbol ticks immediately per index (do not wait for full fanout completion).
			for symbol, row := range idxRows {
				if _, done := seenFromIndices[symbol]; done {
					continue
				}
				event, ok := n.toMarketEventFromIndexRow(symbol, row)
				if !ok {
					continue
				}
				if !emittedThisCycle.markIfNew(symbol) {
					continue
				}
				seenFromIndices[symbol] = struct{}{}
				select {
				case n.events <- event:
				default:
				}
				n.publishEventToKafka(event)
				if perr := n.persistWithCategory(context.Background(), "trade", "/ws/trade", event.Symbol, n.strictNSEPayload(event, row)); perr != nil {
					n.emitErr(perr)
				}
			}
		})
		batchCancel()
		remaining := make([]string, 0, len(symbols))
		for _, symbol := range symbols {
			if _, ok := seenFromIndices[symbol]; ok {
				continue
			}
			remaining = append(remaining, symbol)
		}
		if err != nil && len(seenFromIndices) == 0 {
			n.emitErr(err)
		}
		n.pollSymbolsCallByCall(remaining, emittedThisCycle)
		if n.cfg.CycleLogEvery > 0 && cycleID%int64(n.cfg.CycleLogEvery) == 0 {
			log.Printf(
				"nse cycle summary cycle=%d universe=%d covered_by_indices=%d fallback=%d duration_ms=%d",
				cycleID,
				len(symbols),
				len(seenFromIndices),
				len(remaining),
				time.Since(cycleStart).Milliseconds(),
			)
		}

		<-ticker.C
	}
}

func (n *NSEConnector) pollSymbolsCallByCall(symbols []string, emittedThisCycle *nseCycleEmitSet) {
	if len(symbols) == 0 {
		return
	}
	workers := n.cfg.SymbolWorkers
	if workers <= 0 {
		workers = 1
	}
	if workers > len(symbols) {
		workers = len(symbols)
	}

	jobs := make(chan string, len(symbols))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for symbol := range jobs {
				if n.closed.Load() {
					return
				}
				n.pollSingleSymbolWithRetry(symbol, emittedThisCycle)
			}
		}()
	}
	for _, symbol := range symbols {
		if n.closed.Load() {
			break
		}
		jobs <- symbol
	}
	close(jobs)
	wg.Wait()
}

func (n *NSEConnector) pollSingleSymbolWithRetry(symbol string, emittedThisCycle *nseCycleEmitSet) {
	var (
		tradeSnapshot NSETradeSnapshot
		qerr          error
	)
	for attempt := 0; attempt <= n.cfg.SymbolMaxRetries; attempt++ {
		reqCtx, cancel := context.WithTimeout(context.Background(), n.cfg.RequestTimeout)
		tradeSnapshot, qerr = n.fetchTradeSnapshot(reqCtx, symbol)
		cancel()
		if qerr == nil {
			break
		}
		if attempt == n.cfg.SymbolMaxRetries {
			n.emitErr(qerr)
			return
		}
		time.Sleep(n.cfg.SymbolRetryDelay + time.Duration(rand.Intn(80))*time.Millisecond)
	}

	_, ok := lastPriceFromNSETradeSnapshot(tradeSnapshot)
	if !ok {
		n.emitErr(fmt.Errorf("nse lastPrice missing or invalid for symbol=%s", strings.ToUpper(symbol)))
		return
	}

	event, ok := n.toMarketEventFromSnapshot(symbol, tradeSnapshot)
	if ok {
		if emittedThisCycle != nil && !emittedThisCycle.markIfNew(symbol) {
			return
		}
		select {
		case n.events <- event:
		default:
		}
		n.publishEventToKafka(event)
		if perr := n.persistWithCategory(context.Background(), "trade", "/ws/trade", event.Symbol, n.strictNSEPayload(event, tradeSnapshot)); perr != nil {
			n.emitErr(perr)
		}
	}
}

func (n *NSEConnector) fetchCapitalMarketStatus(ctx context.Context) (NSEMarketStatus, bool, error) {
	var out NSEMarketStatus
	if err := n.getJSON(ctx, "/marketStatus", nil, &out); err != nil {
		return nil, false, err
	}
	isOpen, _, _ := parseNSECapitalMarketState(out)
	return out, isOpen, nil
}

func (n *NSEConnector) buildSubscriptionUniverse(ctx context.Context) ([]string, error) {
	loadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	rows, err := loadSecurityMasterUniverse(loadCtx, n.cfg.PostgresDSN, []string{"NSE", "XNSE"}, n.cfg.MaxSymbols)
	if err != nil {
		return nil, err
	}
	masterUniverse := make([]string, 0, len(rows))
	seen := map[string]struct{}{}
	metaBySymbol := map[string]nseSymbolMeta{}
	for _, row := range rows {
		if strings.ToUpper(strings.TrimSpace(row.AssetClass)) != "EQUITY" {
			continue
		}
		symbol := subscriptionSymbolForSource(row, "nse")
		if symbol == "" {
			continue
		}
		// Exclude non-pollable instruments that can leak through masters as EQUITY.
		// These symbols usually do not return a valid quote-equity lastPrice.
		if !isNSEPollableSymbol(symbol) {
			continue
		}
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		masterUniverse = append(masterUniverse, symbol)
		metaBySymbol[symbol] = nseSymbolMeta{
			InstrumentID: strings.TrimSpace(row.InstrumentID),
			Exchange:     strings.ToUpper(strings.TrimSpace(row.Exchange)),
			Currency:     strings.ToUpper(strings.TrimSpace(row.Currency)),
		}
	}
	symbols := ResolveUniverseFromMaster(n.cfg.Universe, masterUniverse)
	if len(symbols) > n.cfg.MaxSymbols {
		symbols = symbols[:n.cfg.MaxSymbols]
	}

	n.metaMu.Lock()
	n.symbolMeta = make(map[string]nseSymbolMeta, len(symbols))
	for _, sym := range symbols {
		key := strings.ToUpper(strings.TrimSpace(sym))
		meta := metaBySymbol[key]
		if strings.TrimSpace(meta.InstrumentID) == "" {
			meta.InstrumentID = "NSE:" + key
		}
		if strings.TrimSpace(meta.Exchange) == "" {
			meta.Exchange = nseExchange
		}
		if strings.TrimSpace(meta.Currency) == "" {
			meta.Currency = nseCurrency
		}
		n.symbolMeta[key] = meta
	}
	n.metaMu.Unlock()
	return symbols, nil
}

func (n *NSEConnector) fetchTradeSnapshot(ctx context.Context, symbol string) (NSETradeSnapshot, error) {
	var out NSETradeSnapshot
	if err := n.getJSON(ctx, "/quote-equity", map[string]string{
		"symbol": strings.ToUpper(strings.TrimSpace(symbol)),
	}, &out); err != nil {
		return out, err
	}
	if price, ok := lastPriceFromNSETradeSnapshot(out); !ok || price <= 0 {
		return nil, fmt.Errorf("nse lastPrice missing or invalid for symbol=%s", strings.ToUpper(symbol))
	}
	return out, nil
}

func (n *NSEConnector) FetchTradeSnapshot(ctx context.Context, symbol string) (NSETradeSnapshot, error) {
	var out NSETradeSnapshot
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	err := n.getJSONCached(ctx, "/quote-equity", map[string]string{"symbol": normalized}, &out)
	if err == nil {
		_, ok := lastPriceFromNSETradeSnapshot(out)
		var evt MarketEvent
		if ok {
			evt, _ = n.toMarketEventFromSnapshot(normalized, out)
		} else {
			meta := n.lookupSymbolMeta(normalized)
			instrumentID := strings.TrimSpace(meta.InstrumentID)
			if instrumentID == "" {
				instrumentID = "NSE:" + normalized
			}
			exchange := strings.ToUpper(strings.TrimSpace(meta.Exchange))
			if exchange == "" {
				exchange = nseExchange
			}
			currency := strings.ToUpper(strings.TrimSpace(meta.Currency))
			if currency == "" {
				currency = nseCurrency
			}
			nowMs := time.Now().UTC().UnixMilli()
			evt = MarketEvent{
				InstrumentID: instrumentID,
				Symbol:     normalized,
				Source:     n.Name(),
				Exchange:   exchange,
				Currency:   currency,
				EventType:  nseEventTypeTrade,
				EventTime:  nowMs,
				IngestTime: nowMs,
				Sequence:   atomic.AddInt64(&n.seq, 1),
				Price:      0,
				Quality:    nseEventQualityDerivedTrade,
			}
		}
		if perr := n.persistWithCategory(ctx, "trade", "/trade-equity", normalized, n.strictNSEPayload(evt, out)); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) FetchTradeInfo(ctx context.Context, symbol string) (NSETradeInfo, error) {
	var out NSETradeInfo
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	err := n.getJSONCached(ctx, "/quote-equity", map[string]string{
		"symbol":  normalized,
		"section": "trade_info",
	}, &out)
	if err == nil {
		// Trade-info payload does not include full tick fields; keep strict schema with missing numeric values as zero.
		meta := n.lookupSymbolMeta(normalized)
		instrumentID := strings.TrimSpace(meta.InstrumentID)
		if instrumentID == "" {
			instrumentID = "NSE:" + normalized
		}
		exchange := strings.ToUpper(strings.TrimSpace(meta.Exchange))
		if exchange == "" {
			exchange = nseExchange
		}
		currency := strings.ToUpper(strings.TrimSpace(meta.Currency))
		if currency == "" {
			currency = nseCurrency
		}
		evt := MarketEvent{
			InstrumentID: instrumentID,
			Symbol:     normalized,
			Source:     n.Name(),
			Exchange:   exchange,
			Currency:   currency,
			EventType:  nseEventTypeTrade,
			EventTime:  time.Now().UTC().UnixMilli(),
			IngestTime: time.Now().UTC().UnixMilli(),
			Sequence:   atomic.AddInt64(&n.seq, 1),
			Price:      0,
			Quality:    nseEventQualityDerivedTrade,
		}
		if perr := n.persistWithCategory(ctx, "trade", "/trade-equity?section=trade_info", normalized, n.strictNSEPayload(evt, out)); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) FetchMarketStatus(ctx context.Context) (NSEMarketStatus, error) {
	var out NSEMarketStatus
	err := n.getJSONCached(ctx, "/marketStatus", nil, &out)
	if err == nil {
		if perr := n.persistWithCategory(ctx, "market", "/marketStatus", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) FetchAllIndices(ctx context.Context) (NSEAllIndices, error) {
	var out NSEAllIndices
	err := n.getJSONCached(ctx, "/allIndices", nil, &out)
	if err == nil {
		if perr := n.persistWithCategory(ctx, "market", "/allIndices", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) FetchIndexConstituents(ctx context.Context, index string) (NSEIndexConstituents, error) {
	var out NSEIndexConstituents
	indexName := strings.TrimSpace(index)
	if indexName == "" {
		indexName = "NIFTY 50"
	}
	err := n.getJSONCached(ctx, "/equity-stockIndices", map[string]string{"index": indexName}, &out)
	if err == nil {
		if perr := n.persistWithCategory(ctx, "index", "/equity-stockIndices", strings.ToUpper(indexName), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func isNSEPollableSymbol(symbol string) bool {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return false
	}
	for _, suffix := range nseNonPollableSymbolSuffixes {
		if strings.HasSuffix(key, suffix) {
			return false
		}
	}
	return true
}

type nseIndexSnapshot struct {
	IndexName string
	Payload   NSEIndexConstituents
}

type nseCycleEmitSet struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func newNSECycleEmitSet(capHint int) *nseCycleEmitSet {
	if capHint <= 0 {
		capHint = 64
	}
	return &nseCycleEmitSet{seen: make(map[string]struct{}, capHint)}
}

func (s *nseCycleEmitSet) markIfNew(symbol string) bool {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[key]; ok {
		return false
	}
	s.seen[key] = struct{}{}
	return true
}

func (n *NSEConnector) fetchBatchIndexPrices(
	ctx context.Context,
	symbols map[string]struct{},
	onIndex func(nseIndexSnapshot, map[string]map[string]any),
) ([]nseIndexSnapshot, map[string]float64, error) {
	indexNames := append([]string(nil), topIndices...)
	if len(indexNames) == 0 {
		indexNames = []string{nseDefaultPollIndex}
	}
	indexNames = prioritizeIndexName(indexNames, nseDefaultPollIndex)
	if len(indexNames) > nseMaxIndexFanout {
		indexNames = indexNames[:nseMaxIndexFanout]
	}

	seen := make(map[string]struct{}, len(symbols))
	prices := make(map[string]float64, len(symbols))
	snapshots := make([]nseIndexSnapshot, 0, len(indexNames))

	for _, idx := range indexNames {
		idxCtx, cancel := context.WithTimeout(ctx, n.cfg.IndexRequestTimeout)
		indexName, payload, idxRows, err := n.fetchIndexSnapshot(idxCtx, idx, symbols)
		cancel()
		if err != nil {
			n.emitErr(fmt.Errorf("nse index snapshot failed index=%s: %w", strings.TrimSpace(idx), err))
			continue
		}
		snapshots = append(snapshots, nseIndexSnapshot{IndexName: indexName, Payload: payload})
		if onIndex != nil {
			onIndex(nseIndexSnapshot{IndexName: indexName, Payload: payload}, idxRows)
		}
		for sym, row := range idxRows {
			px, ok := nseAnyToFloat(row["lastPrice"])
			if !ok {
				continue
			}
			if px <= 0 {
				continue
			}
			if _, ok := prices[sym]; !ok {
				prices[sym] = px
			}
			seen[sym] = struct{}{}
		}
		if len(seen) >= len(symbols) {
			break
		}
	}

	if len(prices) == 0 {
		return snapshots, prices, errors.New("nse batch index prices empty")
	}
	return snapshots, prices, nil
}

func prioritizeIndexName(indexes []string, target string) []string {
	t := strings.ToUpper(strings.TrimSpace(target))
	if t == "" || len(indexes) == 0 {
		return indexes
	}
	out := make([]string, 0, len(indexes))
	for _, name := range indexes {
		if strings.ToUpper(strings.TrimSpace(name)) == t {
			out = append(out, name)
			break
		}
	}
	for _, name := range indexes {
		if strings.ToUpper(strings.TrimSpace(name)) == t {
			continue
		}
		out = append(out, name)
	}
	return out
}

func (n *NSEConnector) fetchIndexSnapshot(
	ctx context.Context,
	index string,
	symbols map[string]struct{},
) (string, NSEIndexConstituents, map[string]map[string]any, error) {
	var out NSEIndexConstituents
	indexName := strings.TrimSpace(index)
	if indexName == "" {
		indexName = nseDefaultPollIndex
	}
	if err := n.getJSON(ctx, "/equity-stockIndices", map[string]string{"index": indexName}, &out); err != nil {
		return indexName, nil, nil, err
	}
	rows, ok := out["data"].([]any)
	if !ok || len(rows) == 0 {
		return indexName, out, nil, errors.New("nse index snapshot has no data rows")
	}

	indexRows := make(map[string]map[string]any, len(rows))
	for _, row := range rows {
		item, ok := row.(map[string]any)
		if !ok {
			continue
		}
		symbol, ok := item["symbol"].(string)
		if !ok {
			continue
		}
		symbol = strings.ToUpper(strings.TrimSpace(symbol))
		if _, wanted := symbols[symbol]; !wanted {
			continue
		}
		price, ok := nseAnyToFloat(item["lastPrice"])
		if !ok || price <= 0 {
			continue
		}
		indexRows[symbol] = item
	}
	return indexName, out, indexRows, nil
}

func (n *NSEConnector) FetchHolidayMaster(ctx context.Context, holidayType string) (NSEHolidayMaster, error) {
	var out NSEHolidayMaster
	t := strings.TrimSpace(holidayType)
	if t == "" {
		t = "trading"
	}
	err := n.getJSONCached(ctx, "/holiday-master", map[string]string{"type": t}, &out)
	if err == nil {
		if perr := n.persistWithCategory(ctx, "calendar", "/holiday-master", strings.ToUpper(t), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) getJSON(ctx context.Context, path string, params map[string]string, out any) error {
	base := strings.TrimRight(n.cfg.BaseURL, "/")
	u, err := url.Parse(base + path)
	if err != nil {
		return err
	}

	q := u.Query()
	for k, v := range params {
		if strings.TrimSpace(v) != "" {
			q.Set(k, v)
		}
	}
	u.RawQuery = q.Encode()

	resp, err := n.doRequest(ctx, u.String())
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("nse request failed path=%s status=%d", path, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (n *NSEConnector) getJSONCached(ctx context.Context, path string, params map[string]string, out any) error {
	cacheKey := n.cacheKey(path, params)
	if n.cache != nil {
		if cached, err := n.cache.Get(ctx, cacheKey).Bytes(); err == nil && len(cached) > 0 {
			if err := json.Unmarshal(cached, out); err == nil {
				return nil
			}
		}
	}
	base := strings.TrimRight(n.cfg.BaseURL, "/")
	u, err := url.Parse(base + path)
	if err != nil {
		return err
	}
	q := u.Query()
	for k, v := range params {
		if strings.TrimSpace(v) != "" {
			q.Set(k, v)
		}
	}
	u.RawQuery = q.Encode()

	resp, err := n.doRequest(ctx, u.String())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("nse request failed path=%s status=%d", path, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return err
	}
	if n.cache != nil && len(body) > 0 {
		_ = n.cache.Set(ctx, cacheKey, body, n.cfg.RedisTTL).Err()
	}
	return nil
}

func (n *NSEConnector) doRequest(ctx context.Context, urlStr string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, err
	}
	n.setNSEHeaders(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		return resp, nil
	}
	_ = resp.Body.Close()

	// NSE APIs can require an initial cookie-bearing request.
	if err := n.ensureWarmupSession(ctx); err != nil {
		return nil, err
	}

	retryReq, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, err
	}
	n.setNSEHeaders(retryReq)
	return n.client.Do(retryReq)
}

func (n *NSEConnector) ensureWarmupSession(ctx context.Context) error {
	if err := n.warmupCooldownErr(); err != nil {
		return err
	}
	n.warmupMu.Lock()
	defer n.warmupMu.Unlock()
	if err := n.warmupCooldownErr(); err != nil {
		return err
	}
	var lastErr error
	for attempt := 1; attempt <= nseWarmupMaxAttempts; attempt++ {
		if err := n.warmupSession(ctx); err != nil {
			lastErr = err
			if statusErr, ok := err.(*nseHTTPStatusError); ok && statusErr.StatusCode == http.StatusForbidden {
				cooldown := n.nextWarmupCooldown()
				n.warmupCooldownUntil.Store(time.Now().UTC().Add(cooldown).UnixMilli())
			}
			if attempt < nseWarmupMaxAttempts {
				backoff := nseWarmupBaseBackoff * time.Duration(attempt)
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
				continue
			}
			return err
		}
		n.warmupConsecutive403.Store(0)
		n.warmupCooldownUntil.Store(0)
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("nse warmup failed")
}

func (n *NSEConnector) warmupSession(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.nseindia.com", nil)
	if err != nil {
		return err
	}
	n.setNSEHeaders(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &nseHTTPStatusError{Op: "session warmup", StatusCode: resp.StatusCode}
	}
	return nil
}

func (n *NSEConnector) warmupCooldownErr() error {
	untilMs := n.warmupCooldownUntil.Load()
	if untilMs <= 0 {
		return nil
	}
	nowMs := time.Now().UTC().UnixMilli()
	if nowMs >= untilMs {
		n.warmupCooldownUntil.Store(0)
		return nil
	}
	until := time.UnixMilli(untilMs).UTC().Format(time.RFC3339)
	return fmt.Errorf("nse session warmup cooldown active until=%s", until)
}

func (n *NSEConnector) nextWarmupCooldown() time.Duration {
	count := n.warmupConsecutive403.Add(1)
	if count < 1 {
		count = 1
	}
	factor := time.Duration(1)
	maxFactor := nseWarmupCooldownMax / nseWarmupCooldownBase
	for i := int64(1); i < count && factor < maxFactor; i++ {
		factor *= 2
	}
	cooldown := nseWarmupCooldownBase * factor
	if cooldown > nseWarmupCooldownMax {
		cooldown = nseWarmupCooldownMax
	}
	return cooldown
}

type nseHTTPStatusError struct {
	Op         string
	StatusCode int
}

func (e *nseHTTPStatusError) Error() string {
	return fmt.Sprintf("nse %s failed status=%d", strings.TrimSpace(e.Op), e.StatusCode)
}

func (n *NSEConnector) setNSEHeaders(req *http.Request) {
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("Pragma", "no-cache")
	req.Header.Set("Origin", "https://www.nseindia.com")
	req.Header.Set("Referer", "https://www.nseindia.com")
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Connection", "keep-alive")
}

func (n *NSEConnector) toMarketEvent(symbol string, price float64) (MarketEvent, bool) {
	if strings.TrimSpace(symbol) == "" || price <= 0 {
		return MarketEvent{}, false
	}
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	meta := n.lookupSymbolMeta(normalized)
	instrumentID := strings.TrimSpace(meta.InstrumentID)
	if instrumentID == "" {
		instrumentID = "NSE:" + normalized
	}
	exchange := strings.ToUpper(strings.TrimSpace(meta.Exchange))
	if exchange == "" {
		exchange = nseExchange
	}
	currency := strings.ToUpper(strings.TrimSpace(meta.Currency))
	if currency == "" {
		currency = nseCurrency
	}

	seq := atomic.AddInt64(&n.seq, 1)
	nowMs := time.Now().UTC().UnixMilli()

	return MarketEvent{
		InstrumentID: instrumentID,
		Symbol:     normalized,
		Source:     n.Name(),
		Exchange:   exchange,
		Currency:   currency,
		EventType:  nseEventTypeTrade,
		EventTime:  nowMs,
		IngestTime: nowMs,
		Sequence:   seq,
		Price:      price,
		Quality:    nseEventQualityDerivedTrade,
	}, true
}

func (n *NSEConnector) toMarketEventFromSnapshot(symbol string, snapshot NSETradeSnapshot) (MarketEvent, bool) {
	price, ok := lastPriceFromNSETradeSnapshot(snapshot)
	if !ok || price <= 0 {
		return MarketEvent{}, false
	}
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	evt, ok := n.toMarketEvent(symbol, price)
	if !ok {
		return MarketEvent{}, false
	}
	evt.EventType = nseEventTypeSnapshot
	evt.IsSynthetic = true
	evt.Quality = nseEventQualitySnapshot
	if ms, ok := nseSnapshotEventTimeMillis(snapshot); ok && ms > 0 {
		evt.EventTime = ms
		if evt.IngestTime <= 0 {
			evt.IngestTime = time.Now().UTC().UnixMilli()
		}
	}
	if priceInfo, ok := snapshot["priceInfo"].(map[string]any); ok {
		if bid, ok := nseAnyToFloat(priceInfo["bid"]); ok && bid > 0 {
			evt.Bid = bid
		}
		if ask, ok := nseAnyToFloat(priceInfo["ask"]); ok && ask > 0 {
			evt.Ask = ask
		}
		if bidQty, ok := nseAnyToFloat(priceInfo["bidQty"]); ok && bidQty > 0 {
			evt.BidSize = bidQty
		}
		if askQty, ok := nseAnyToFloat(priceInfo["askQty"]); ok && askQty > 0 {
			evt.AskSize = askQty
		}
	}
	if size := n.deriveSnapshotTradeSize(normalized, snapshot); size > 0 {
		evt.Size = size
	}
	return evt, true
}

func (n *NSEConnector) toMarketEventFromIndexRow(symbol string, row map[string]any) (MarketEvent, bool) {
	if row == nil {
		return MarketEvent{}, false
	}
	price, ok := nseAnyToFloat(row["lastPrice"])
	if !ok || price <= 0 {
		return MarketEvent{}, false
	}
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	evt, ok := n.toMarketEvent(normalized, price)
	if !ok {
		return MarketEvent{}, false
	}
	evt.EventType = nseEventTypeSnapshot
	evt.IsSynthetic = true
	evt.Quality = nseEventQualitySnapshot
	if ms, ok := nseIndexRowEventTimeMillis(row); ok && ms > 0 {
		evt.EventTime = ms
		if evt.IngestTime <= 0 {
			evt.IngestTime = time.Now().UTC().UnixMilli()
		}
	}
	if v, ok := nseAnyToFloat(row["totalTradedVolume"]); ok {
		if size := n.deriveCumulativeTradeSize(normalized, v); size > 0 {
			evt.Size = size
		}
	}
	return evt, true
}

func (n *NSEConnector) lookupSymbolMeta(symbol string) nseSymbolMeta {
	n.metaMu.RLock()
	defer n.metaMu.RUnlock()
	return n.symbolMeta[strings.ToUpper(strings.TrimSpace(symbol))]
}

func (n *NSEConnector) strictNSEPayload(evt MarketEvent, raw any) map[string]any {
	if strings.EqualFold(strings.TrimSpace(evt.EventType), nseEventTypeSnapshot) || evt.IsSynthetic {
		snapshotEvt := evt
		snapshotEvt.EventType = nseEventTypeSnapshot
		snapshotEvt.IsSynthetic = true
		if strings.TrimSpace(snapshotEvt.Quality) == "" {
			snapshotEvt.Quality = nseEventQualitySnapshot
		}
		return strictSnapshotPayload(snapshotEvt, raw)
	}
	// NSE emits derived trade-like price updates without reliable size.
	// Persist as trade schema with explicit size=0 to keep connector contract shape stable.
	if evt.Price <= 0 {
		return nil
	}
	tradeEvt := evt
	tradeEvt.EventType = nseEventTypeTrade
	if strings.TrimSpace(tradeEvt.Quality) == "" {
		tradeEvt.Quality = nseEventQualityDerivedTrade
	}
	_ = raw
	payload := strictBasePayload(tradeEvt, nil)
	if payload == nil {
		return nil
	}
	payload["price"] = tradeEvt.Price
	payload["size"] = float64(0)
	return payload
}

func nseSnapshotEventTimeMillis(snapshot NSETradeSnapshot) (int64, bool) {
	metadata, ok := snapshot["metadata"].(map[string]any)
	if !ok {
		return 0, false
	}
	raw := strings.TrimSpace(anyToString(metadata["lastUpdateTime"]))
	if raw == "" {
		return 0, false
	}
	return nseParseTimeMillis(raw)
}

func nseSnapshotCumulativeVolume(snapshot NSETradeSnapshot) (float64, bool) {
	if priceInfo, ok := snapshot["priceInfo"].(map[string]any); ok {
		if v, ok := nseAnyToFloat(priceInfo["totalTradedVolume"]); ok && v >= 0 {
			return v, true
		}
		if v, ok := nseAnyToFloat(priceInfo["tradedVolume"]); ok && v >= 0 {
			return v, true
		}
	}
	if secInfo, ok := snapshot["securityWiseDP"].(map[string]any); ok {
		if v, ok := nseAnyToFloat(secInfo["quantityTraded"]); ok && v >= 0 {
			return v, true
		}
	}
	return 0, false
}

func (n *NSEConnector) deriveSnapshotTradeSize(symbol string, snapshot NSETradeSnapshot) float64 {
	cum, ok := nseSnapshotCumulativeVolume(snapshot)
	if !ok || cum < 0 {
		return 0
	}
	return n.deriveCumulativeTradeSize(symbol, cum)
}

func (n *NSEConnector) deriveCumulativeTradeSize(symbol string, cumulativeVolume float64) float64 {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return 0
	}
	n.volumeMu.Lock()
	defer n.volumeMu.Unlock()
	prev, exists := n.lastTotalVolumeBySymbol[key]
	n.lastTotalVolumeBySymbol[key] = cumulativeVolume
	if !exists {
		return 0
	}
	delta := cumulativeVolume - prev
	if delta <= 0 {
		return 0
	}
	return delta
}

func nseIndexRowEventTimeMillis(row map[string]any) (int64, bool) {
	if row == nil {
		return 0, false
	}
	if meta, ok := row["meta"].(map[string]any); ok {
		if qps, ok := meta["quotepreopenstatus"].(map[string]any); ok {
			if raw := strings.TrimSpace(anyToString(qps["equityTime"])); raw != "" {
				if ms, ok := nseParseTimeMillis(raw); ok {
					return ms, true
				}
			}
		}
	}
	return 0, false
}

func nseParseTimeMillis(raw string) (int64, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	loc, _ := time.LoadLocation("Asia/Kolkata")
	layouts := []string{
		"02-Jan-2006 15:04:05",
		"02 Jan 2006 15:04:05",
		time.RFC3339,
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		var t time.Time
		var err error
		if loc != nil {
			t, err = time.ParseInLocation(layout, v, loc)
		} else {
			t, err = time.Parse(layout, v)
		}
		if err == nil {
			return t.UTC().UnixMilli(), true
		}
	}
	return 0, false
}

func lastPriceFromNSETradeSnapshot(snapshot NSETradeSnapshot) (float64, bool) {
	priceInfo, ok := snapshot["priceInfo"].(map[string]any)
	if !ok {
		return 0, false
	}
	lastPrice, ok := priceInfo["lastPrice"]
	if !ok {
		return 0, false
	}
	switch v := lastPrice.(type) {
	case float64:
		return v, v > 0
	case int:
		p := float64(v)
		return p, p > 0
	case json.Number:
		p, err := v.Float64()
		if err != nil {
			return 0, false
		}
		return p, p > 0
	default:
		return 0, false
	}
}

func nseAnyToFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	case string:
		s := strings.ReplaceAll(strings.TrimSpace(x), ",", "")
		if s == "" {
			return 0, false
		}
		f, err := json.Number(s).Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func parseNSECapitalMarketState(status NSEMarketStatus) (bool, bool, string) {
	rawState, ok := status["marketState"]
	if !ok {
		return false, false, "marketState missing"
	}
	rows, ok := rawState.([]any)
	if !ok {
		return false, false, "marketState not array"
	}

	foundCapitalRow := false
	for _, row := range rows {
		item, ok := row.(map[string]any)
		if !ok {
			continue
		}
		market := strings.ToLower(strings.TrimSpace(anyToString(item["market"])))
		if !strings.Contains(market, "capital") || !strings.Contains(market, "market") {
			continue
		}
		foundCapitalRow = true
		state := strings.ToLower(strings.TrimSpace(anyToString(item["marketStatus"])))
		if state == "" {
			state = strings.ToLower(strings.TrimSpace(anyToString(item["status"])))
		}
		msg := strings.ToLower(strings.TrimSpace(anyToString(item["marketStatusMessage"])))
		if msg == "" {
			msg = strings.ToLower(strings.TrimSpace(anyToString(item["statusMessage"])))
		}
		combined := strings.TrimSpace(state + " " + msg)
		switch {
		case strings.Contains(combined, "open"), strings.Contains(combined, "pre-open"):
			return true, true, combined
		case strings.Contains(combined, "close"), strings.Contains(combined, "closed"):
			return false, true, combined
		default:
			return false, false, "capital row present but state unknown"
		}
	}
	if !foundCapitalRow {
		return false, false, "capital market row missing"
	}
	return false, false, "unknown"
}

func anyToString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(v)
	}
}

func (n *NSEConnector) emitErr(err error) {
	select {
	case n.errs <- err:
	default:
	}
}

func (n *NSEConnector) isWithinConfiguredMarketWindow(now time.Time) bool {
	startMin, okStart := parseHHMMToMinute(n.cfg.MarketStartTime)
	endMin, okEnd := parseHHMMToMinute(n.cfg.MarketEndTime)
	if !okStart || !okEnd {
		// Fail-open on invalid config to avoid dead connector.
		return true
	}

	loc := time.Local
	if tz := strings.TrimSpace(n.cfg.MarketTimezone); tz != "" {
		loaded, err := time.LoadLocation(tz)
		if err == nil {
			loc = loaded
		}
	}
	t := now.In(loc)
	switch t.Weekday() {
	case time.Saturday, time.Sunday:
		return false
	}

	current := t.Hour()*60 + t.Minute()
	if startMin <= endMin {
		return current >= startMin && current < endMin
	}
	// Overnight session window support (not used by NSE cash, but safe).
	return current >= startMin || current < endMin
}

func parseHHMMToMinute(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	parts := strings.Split(s, ":")
	if len(parts) != 2 {
		return 0, false
	}
	hh, okH := nseAnyToInt(parts[0])
	mm, okM := nseAnyToInt(parts[1])
	if !okH || !okM || hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return 0, false
	}
	return hh*60 + mm, true
}

func nseAnyToInt(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	v, err := json.Number(s).Int64()
	if err != nil {
		return 0, false
	}
	return int(v), true
}

func (n *NSEConnector) publishHeatmapSnapshotToKafka(indexName string, snapshot NSEIndexConstituents) {
	if strings.EqualFold(strings.TrimSpace(indexName), "NIFTY 500") {
		return
	}
	payload := n.buildNSEIndexHeatmapPayload(indexName, snapshot)
	if payload == nil {
		return
	}
	n.kafkaPublishMu.RLock()
	publishJSON := n.kafkaPublishJSONToChannel
	n.kafkaPublishMu.RUnlock()
	if publishJSON == nil {
		return
	}
	key := strings.ToUpper(strings.TrimSpace(indexName))
	if key == "" {
		key = "NIFTY 50"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := publishJSON(ctx, payload, "indices", key); err != nil {
		n.emitErr(fmt.Errorf("nse heatmap kafka publish failed index=%s: %w", indexName, err))
	}
}

func (n *NSEConnector) publishEventToKafka(evt MarketEvent) {
	n.kafkaPublishMu.RLock()
	publish := n.kafkaPublish
	publishToChannel := n.kafkaPublishToChannel
	n.kafkaPublishMu.RUnlock()
	if publish == nil && publishToChannel == nil {
		return
	}
	key := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	channel := nseKafkaChannelForEventType(evt.EventType)
	if publishToChannel != nil {
		if err := publishToChannel(ctx, evt, channel, key); err != nil {
			n.emitErr(fmt.Errorf("nse direct kafka publish failed symbol=%s event_type=%s: %w", evt.Symbol, evt.EventType, err))
		}
		return
	}
	if publish != nil {
		if err := publish(ctx, evt); err != nil {
			n.emitErr(fmt.Errorf("nse direct kafka publish failed symbol=%s event_type=%s: %w", evt.Symbol, evt.EventType, err))
		}
	}
}

func nseKafkaChannelForEventType(eventType string) string {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "q":
		return "quotes"
	case "snapshot", "s":
		return "snapshots"
	case "t", "trade":
		return "trades"
	default:
		return "meta"
	}
}

func (n *NSEConnector) buildNSEIndexHeatmapPayload(indexName string, snapshot NSEIndexConstituents) map[string]any {
	rows, ok := snapshot["data"].([]any)
	if !ok || len(rows) == 0 {
		return nil
	}
	name := strings.TrimSpace(indexName)
	if name == "" {
		name = strings.TrimSpace(anyToString(snapshot["name"]))
	}
	if name == "" {
		name = nseDefaultPollIndex
	}

	timestamp := strings.TrimSpace(anyToString(snapshot["timestamp"]))
	if timestamp == "" {
		if metadata, ok := snapshot["metadata"].(map[string]any); ok {
			timestamp = strings.TrimSpace(anyToString(metadata["timeVal"]))
		}
	}
	if timestamp == "" {
		timestamp = time.Now().In(time.FixedZone("IST", 5*3600+1800)).Format(time.RFC3339)
	}

	constituents := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		item, ok := row.(map[string]any)
		if !ok {
			continue
		}
		symbol := strings.ToUpper(strings.TrimSpace(anyToString(item["symbol"])))
		if symbol == "" {
			continue
		}
		instrumentID := strings.TrimSpace(n.lookupSymbolMeta(symbol).InstrumentID)
		if instrumentID == "" {
			instrumentID = "NSE:" + symbol
		}

		lastPrice, _ := nseAnyToFloat(item["lastPrice"])
		change, _ := nseAnyToFloat(item["change"])
		pChange, _ := nseAnyToFloat(item["pChange"])
		totalTradedVolume, _ := nseAnyToFloat(item["totalTradedVolume"])
		totalTradedValue, _ := nseAnyToFloat(item["totalTradedValue"])
		ffmc, _ := nseAnyToFloat(item["ffmc"])
		dayHigh, _ := nseAnyToFloat(item["dayHigh"])
		dayLow, _ := nseAnyToFloat(item["dayLow"])
		constituent := map[string]any{
			"instrument_id":     instrumentID,
			"symbol":            symbol,
			"lastPrice":         lastPrice,
			"change":            change,
			"pChange":           pChange,
			"totalTradedVolume": totalTradedVolume,
			"totalTradedValue":  totalTradedValue,
			"ffmc":              ffmc,
			"dayHigh":           dayHigh,
			"dayLow":            dayLow,
		}

		metaOut := map[string]any{
			"industry": "",
		}
		if meta, ok := item["meta"].(map[string]any); ok {
			industry := strings.TrimSpace(anyToString(meta["industry"]))
			if industry != "" {
				metaOut["industry"] = industry
			}
		}
		constituent["meta"] = metaOut

		constituents = append(constituents, constituent)
	}
	if len(constituents) == 0 {
		return nil
	}

	return map[string]any{
		"index_name":    name,
		"timestamp":     timestamp,
		"constituents":  constituents,
	}
}

func (n *NSEConnector) Close() error {
	var outErr error
	n.closeOnce.Do(func() {
		n.closed.Store(true)
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.store != nil {
			outErr = n.store.Close()
		}
		if n.cache != nil {
			_ = n.cache.Close()
		}
	})
	return outErr
}

func (n *NSEConnector) cacheKey(path string, params map[string]string) string {
	v := url.Values{}
	for k, val := range params {
		clean := strings.TrimSpace(val)
		if clean == "" {
			continue
		}
		v.Set(strings.TrimSpace(k), clean)
	}
	encoded := v.Encode()
	if encoded == "" {
		return "md:req:v1:nse:" + path
	}
	return "md:req:v1:nse:" + path + "?" + encoded
}

func (n *NSEConnector) persist(ctx context.Context, endpoint, symbol string, payload any) error {
	return n.persistWithCategory(ctx, "trade", endpoint, symbol, payload)
}

func (n *NSEConnector) persistWithCategory(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if n.store == nil {
		return errors.New("nse store is not initialized")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return n.store.Save(ctx, storage.MarketDataRecord{
		Provider: "nse",
		Category: category,
		Endpoint: endpoint,
		Symbol:   strings.ToUpper(strings.TrimSpace(symbol)),
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

