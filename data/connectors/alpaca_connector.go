package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nhooyr.io/websocket"
)

func init() {
	rand.Seed(time.Now().UnixNano())
}

type AlpacaConfig struct {
	StreamEndpoint      string
	RESTEndpoint        string
	TradingRESTEndpoint string
	APIKey              string
	APISecret           string
	PostgresDSN         string
	UniverseSymbols     []string
	StreamChannels      []string
	RESTRequestsPerSec  int
	RealtimeSymbols     int
	KafkaPublishWorkers int
	KafkaQueueSize      int
	Universe            UniverseConfig
	MaxSymbols          int
	SnapshotPollInterval time.Duration
	UniverseRefreshInterval time.Duration
	MarketStartTime     string
	MarketEndTime       string
	MarketTimezone      string
	CycleLogEvery       int
}

type AlpacaConnector struct {
	cfg            AlpacaConfig
	client         *http.Client
	conn           *websocket.Conn
	mu             sync.Mutex
	connectMu      sync.Mutex
	seq            int64
	eventBatches   chan []MarketEvent
	pendingMu      sync.Mutex
	pendingEvents  []MarketEvent
	errs           chan error
	readOnce       sync.Once
	snapshotOnce   sync.Once
	closeOnce      sync.Once
	closed         atomic.Bool
	reconnectDelay time.Duration
	reconnectMaxDelay time.Duration
	backoffMu      sync.Mutex
	reconnectAttempts int
	runCtx         context.Context
	runCancel      context.CancelFunc
	restTicker     *time.Ticker
	metaMu         sync.RWMutex
	symbolMeta     map[string]alpacaSymbolMeta
	universeMu     sync.RWMutex
	wsUniverse     []string
	snapshotUniverse []string
	universeResolvedAt time.Time
	stateMu        sync.RWMutex
	lastWSUpdateMs map[string]int64
	lastSnapshotPrice map[string]float64
	lastSnapshotBid map[string]float64
	lastSnapshotAsk map[string]float64
	lastScorePrice map[string]float64
	wsEventCount map[string]int64
	symbolDynamicScore map[string]float64
	lastDynamicRebalanceAt time.Time
	controlEvents  chan alpacaStreamEvent
	controlDroppedCount int64
	eventCount     int64
	droppedCount   int64
	reconnectCount int64
	restCallCount  int64
	lastConnectedAt    int64
	lastDisconnectedAt int64
	connectedSince     int64
	lastPingRTTMs      int64
	kafkaPublishMu     sync.RWMutex
	kafkaPublish       func(context.Context, MarketEvent) error
	kafkaPublishToChannel func(context.Context, MarketEvent, string, string) error
	kafkaWorkerQueues  []chan MarketEvent
	kafkaWorkerOnce    sync.Once
	kafkaDroppedCount  int64
	dropMu            sync.Mutex
	droppedBySymbol   map[string]int64
	wsSymbolCap       atomic.Int64
}

type alpacaSymbolMeta struct {
	InstrumentID string
	Exchange     string
	Currency     string
}

type alpacaStreamEvent struct {
	EventType string  `json:"T"`
	Msg       string  `json:"msg"`
	Symbol    string  `json:"S"`
	Price     float64 `json:"p"`
	Size      float64 `json:"s"`
	Timestamp string  `json:"t"`
	Bid       float64 `json:"bp"`
	BidSize   float64 `json:"bs"`
	Ask       float64 `json:"ap"`
	AskSize   float64 `json:"as"`
	Open      float64 `json:"o"`
	High      float64 `json:"h"`
	Low       float64 `json:"l"`
	Close     float64 `json:"c"`
	Volume    float64 `json:"v"`
}

type AlpacaSnapshot struct {
	Symbol      string  `json:"symbol"`
	LatestPrice float64 `json:"latestPrice"`
	Volume      float64 `json:"volume"`
	Bid         float64 `json:"bid"`
	BidSize     float64 `json:"bidSize"`
	Ask         float64 `json:"ask"`
	AskSize     float64 `json:"askSize"`
}

type AlpacaAsset struct {
	Symbol            string `json:"symbol"`
	Exchange          string `json:"exchange"`
	Tradable          bool   `json:"tradable"`
	Marginable        bool   `json:"marginable"`
	Status            string `json:"status"`
	Shortable         bool   `json:"shortable"`
	EasyToBorrow      bool   `json:"easy_to_borrow"`
	Fractionable      bool   `json:"fractionable"`
	MaintenanceMargin int    `json:"maintenance_margin_requirement"`
}

func NewAlpacaConnector(seed int64, universeCfg UniverseConfig) *AlpacaConnector {
	_ = seed
	return NewAlpacaConnectorWithConfig(AlpacaConfig{
		StreamEndpoint:      "wss://stream.data.alpaca.markets/v2/iex",
		RESTEndpoint:        "https://data.alpaca.markets",
		TradingRESTEndpoint: "https://api.alpaca.markets",
		PostgresDSN:         "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable",
		StreamChannels:      []string{"trades", "quotes"},
		RESTRequestsPerSec:  3,
		RealtimeSymbols:     30,
		KafkaQueueSize:      8192,
		Universe:            universeCfg,
		MaxSymbols:          300,
		SnapshotPollInterval: 15 * time.Second,
		UniverseRefreshInterval: 10 * time.Minute,
		MarketStartTime:     "09:30",
		MarketEndTime:       "16:00",
		MarketTimezone:      "America/New_York",
		CycleLogEvery:       5,
	})
}

func NewAlpacaConnectorDefault(seed int64) *AlpacaConnector {
	return NewAlpacaConnector(seed, UniverseConfig{SymbolMode: "all"})
}

func NewAlpacaConnectorWithConfig(cfg AlpacaConfig) *AlpacaConnector {
	if cfg.StreamEndpoint == "" {
		cfg.StreamEndpoint = "wss://stream.data.alpaca.markets/v2/iex"
	}
	if cfg.RESTEndpoint == "" {
		cfg.RESTEndpoint = "https://data.alpaca.markets"
	}
	if cfg.TradingRESTEndpoint == "" {
		cfg.TradingRESTEndpoint = "https://api.alpaca.markets"
	}
	if cfg.PostgresDSN == "" {
		cfg.PostgresDSN = "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"
	}
	if len(cfg.StreamChannels) == 0 {
		cfg.StreamChannels = []string{"trades", "quotes"}
	}
	if cfg.RESTRequestsPerSec <= 0 {
		cfg.RESTRequestsPerSec = 3
	}
	if cfg.RealtimeSymbols <= 0 {
		cfg.RealtimeSymbols = 30
	}
	if cfg.KafkaPublishWorkers <= 0 {
		cfg.KafkaPublishWorkers = runtime.NumCPU()
		if cfg.KafkaPublishWorkers < 4 {
			cfg.KafkaPublishWorkers = 4
		}
		if cfg.KafkaPublishWorkers > 16 {
			cfg.KafkaPublishWorkers = 16
		}
	}
	if cfg.KafkaQueueSize <= 0 {
		cfg.KafkaQueueSize = 8192
	}
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = 300
	}
	if cfg.SnapshotPollInterval <= 0 {
		cfg.SnapshotPollInterval = 15 * time.Second
	}
	if cfg.UniverseRefreshInterval <= 0 {
		cfg.UniverseRefreshInterval = 10 * time.Minute
	}
	if strings.TrimSpace(cfg.MarketStartTime) == "" {
		cfg.MarketStartTime = "09:30"
	}
	if strings.TrimSpace(cfg.MarketEndTime) == "" {
		cfg.MarketEndTime = "16:00"
	}
	if strings.TrimSpace(cfg.MarketTimezone) == "" {
		cfg.MarketTimezone = "America/New_York"
	}
	if cfg.CycleLogEvery <= 0 {
		cfg.CycleLogEvery = 5
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	interval := time.Second / time.Duration(cfg.RESTRequestsPerSec)
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	a := &AlpacaConnector{
		cfg:            cfg,
		client:         &http.Client{Timeout: 15 * time.Second},
		eventBatches:   make(chan []MarketEvent, 1024),
		errs:           make(chan error, 64),
		reconnectDelay: 3 * time.Second,
		reconnectMaxDelay: 1 * time.Minute,
		runCtx:         runCtx,
		runCancel:      runCancel,
		restTicker:     time.NewTicker(interval),
		symbolMeta:     map[string]alpacaSymbolMeta{},
		wsUniverse:     []string{},
		snapshotUniverse: []string{},
		lastWSUpdateMs: map[string]int64{},
		lastSnapshotPrice: map[string]float64{},
		lastSnapshotBid: map[string]float64{},
		lastSnapshotAsk: map[string]float64{},
		lastScorePrice: map[string]float64{},
		wsEventCount: map[string]int64{},
		symbolDynamicScore: map[string]float64{},
		controlEvents:  make(chan alpacaStreamEvent, 256),
		kafkaWorkerQueues: []chan MarketEvent{},
		droppedBySymbol: map[string]int64{},
	}
	a.wsSymbolCap.Store(int64(alpacaConfiguredRealtimeCap(cfg.RealtimeSymbols)))
	return a
}

func alpacaConfiguredRealtimeCap(cfgRealtime int) int {
	cap := cfgRealtime
	if cap <= 0 {
		cap = 30
	}
	if cap > 30 {
		cap = 30
	}
	return cap
}

func (a *AlpacaConnector) effectiveRealtimeSymbolCap() int {
	configured := alpacaConfiguredRealtimeCap(a.cfg.RealtimeSymbols)
	discovered := int(a.wsSymbolCap.Load())
	if discovered > 0 && discovered < configured {
		return discovered
	}
	return configured
}

func (a *AlpacaConnector) recordRealtimeSymbolCap(capacity int) {
	if capacity <= 0 {
		return
	}
	configured := alpacaConfiguredRealtimeCap(a.cfg.RealtimeSymbols)
	if capacity > configured {
		capacity = configured
	}
	for {
		current := int(a.wsSymbolCap.Load())
		if current > 0 && current <= capacity {
			return
		}
		if a.wsSymbolCap.CompareAndSwap(int64(current), int64(capacity)) {
			return
		}
	}
}

func isAlpacaSymbolLimitError(msg string) bool {
	m := strings.ToLower(strings.TrimSpace(msg))
	return strings.Contains(m, "symbol limit exceeded")
}

func (a *AlpacaConnector) Name() string { return "alpaca" }

// SetKafkaPublisher enables direct connector->Kafka canonical publishing.
// The runtime can inject streaming.KafkaStream.Publish here.
func (a *AlpacaConnector) SetKafkaPublisher(publish func(context.Context, MarketEvent) error) {
	a.kafkaPublishMu.Lock()
	defer a.kafkaPublishMu.Unlock()
	a.kafkaPublish = publish
}

// SetKafkaChannelPublisher enables explicit connector-side topic/channel routing.
// The runtime can inject streaming.KafkaStream.PublishToChannelWithKey here.
func (a *AlpacaConnector) SetKafkaChannelPublisher(publish func(context.Context, MarketEvent, string, string) error) {
	a.kafkaPublishMu.Lock()
	defer a.kafkaPublishMu.Unlock()
	a.kafkaPublishToChannel = publish
}

func (a *AlpacaConnector) Next(ctx context.Context) (MarketEvent, error) {
	if err := a.connectIfNeeded(ctx); err != nil {
		return MarketEvent{}, err
	}
	a.readOnce.Do(func() { go a.readLoop() })
	a.snapshotOnce.Do(func() { go a.snapshotLoop() })

	for {
		if evt, ok := a.popPendingEvent(); ok {
			return evt, nil
		}
		select {
		case <-ctx.Done():
			return MarketEvent{}, ctx.Err()
		case <-a.runCtx.Done():
			if a.closed.Load() {
				return MarketEvent{}, errors.New("alpaca connector is closed")
			}
			return MarketEvent{}, a.runCtx.Err()
		case err := <-a.errs:
			return MarketEvent{}, err
		case batch := <-a.eventBatches:
			if evt, ok := a.takeFirstFromBatch(batch); ok {
				return evt, nil
			}
		}
	}
}

func (a *AlpacaConnector) connectIfNeeded(ctx context.Context) error {
	a.connectMu.Lock()
	defer a.connectMu.Unlock()

	a.mu.Lock()
	if a.closed.Load() {
		a.mu.Unlock()
		return errors.New("alpaca connector is closed")
	}
	if a.conn != nil {
		a.mu.Unlock()
		return nil
	}
	if a.cfg.APIKey == "" || a.cfg.APISecret == "" {
		a.mu.Unlock()
		return errors.New("alpaca api credentials missing")
	}
	a.mu.Unlock()

	conn, _, err := websocket.Dial(ctx, a.cfg.StreamEndpoint, nil)
	if err != nil {
		return fmt.Errorf("alpaca websocket dial failed: %w", err)
	}

	a.mu.Lock()
	if a.closed.Load() {
		a.mu.Unlock()
		_ = conn.Close(websocket.StatusNormalClosure, "closing")
		return errors.New("alpaca connector is closed")
	}
	if a.conn != nil {
		a.mu.Unlock()
		_ = conn.Close(websocket.StatusNormalClosure, "already connected")
		return nil
	}
	a.conn = conn
	now := time.Now().UTC().UnixMilli()
	atomic.StoreInt64(&a.lastConnectedAt, now)
	atomic.StoreInt64(&a.connectedSince, now)
	a.mu.Unlock()
	a.readOnce.Do(func() { go a.readLoop() })
	a.resetReconnectBackoff()
	a.drainControlEvents()

	if err := a.auth(ctx, conn); err != nil {
		a.resetConn(conn)
		return err
	}
	a.drainControlEvents()
	if err := a.subscribe(ctx, conn); err != nil {
		a.resetConn(conn)
		return err
	}

	go a.heartbeatLoop(conn)
	return nil
}

func (a *AlpacaConnector) auth(ctx context.Context, conn *websocket.Conn) error {
	payload := map[string]string{
		"action": "auth",
		"key":    a.cfg.APIKey,
		"secret": a.cfg.APISecret,
	}
	if err := a.writeJSON(ctx, conn, payload); err != nil {
		return err
	}
	ackCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return a.waitForControlEvent(ackCtx, func(e alpacaStreamEvent) (bool, error) {
		if e.EventType == "error" {
			return false, fmt.Errorf("alpaca auth error: %s", e.Msg)
		}
		if e.EventType == "success" {
			msg := strings.ToLower(strings.TrimSpace(e.Msg))
			if msg == "authenticated" {
				return true, nil
			}
		}
		return false, nil
	})
}

func (a *AlpacaConnector) subscribe(ctx context.Context, conn *websocket.Conn) error {
	symbols, err := a.buildSubscriptionUniverse(ctx)
	if err != nil {
		return err
	}
	symbols = dedupeUpperSymbols(symbols)
	maxSymbols := a.effectiveRealtimeSymbolCap()
	if len(symbols) > maxSymbols {
		symbols = symbols[:maxSymbols]
	}
	if len(symbols) == 0 {
		return errors.New("alpaca subscribe skipped: no symbols after cap")
	}

	channels := normalizeAlpacaStreamChannels(a.cfg.StreamChannels)
	attemptSymbols := append([]string(nil), symbols...)
	for {
		payload := map[string]any{
			"action": "subscribe",
		}
		for _, ch := range channels {
			payload[ch] = attemptSymbols
		}
		if err := a.writeJSON(ctx, conn, payload); err != nil {
			return err
		}
		ackCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		waitErr := a.waitForControlEvent(ackCtx, func(e alpacaStreamEvent) (bool, error) {
			if e.EventType == "error" {
				return false, fmt.Errorf("alpaca subscribe error: %s", e.Msg)
			}
			if e.EventType == "subscription" {
				return true, nil
			}
			return false, nil
		})
		cancel()
		if waitErr == nil {
			a.recordRealtimeSymbolCap(len(attemptSymbols))
			return nil
		}
		if !isAlpacaSymbolLimitError(waitErr.Error()) {
			return waitErr
		}
		if len(attemptSymbols) <= 1 {
			return waitErr
		}
		nextLen := len(attemptSymbols) / 2
		if nextLen < 1 {
			nextLen = 1
		}
		log.Printf("alpaca subscribe symbol cap retry previous=%d next=%d", len(attemptSymbols), nextLen)
		attemptSymbols = attemptSymbols[:nextLen]
		a.recordRealtimeSymbolCap(nextLen)
	}
}

func (a *AlpacaConnector) buildSubscriptionUniverse(ctx context.Context) ([]string, error) {
	wsSymbols, _, err := a.resolveHybridUniverses(ctx)
	if err != nil {
		return nil, err
	}
	return wsSymbols, nil
}

// SnapshotUniverse returns symbols served by batched snapshot polling
// (all resolved universe symbols excluding websocket realtime subset).
func (a *AlpacaConnector) SnapshotUniverse(ctx context.Context) ([]string, error) {
	_, snapshotSymbols, err := a.resolveHybridUniverses(ctx)
	if err != nil {
		return nil, err
	}
	return snapshotSymbols, nil
}

func (a *AlpacaConnector) resolveHybridUniverses(ctx context.Context) ([]string, []string, error) {
	a.universeMu.RLock()
	refreshInterval := a.cfg.UniverseRefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = 10 * time.Minute
	}
	cacheFresh := !a.universeResolvedAt.IsZero() && time.Since(a.universeResolvedAt) < refreshInterval
	if cacheFresh && (len(a.wsUniverse) > 0 || len(a.snapshotUniverse) > 0) {
		ws := append([]string(nil), a.wsUniverse...)
		sn := append([]string(nil), a.snapshotUniverse...)
		a.universeMu.RUnlock()
		return ws, sn, nil
	}
	a.universeMu.RUnlock()

	a.universeMu.Lock()
	defer a.universeMu.Unlock()
	cacheFresh = !a.universeResolvedAt.IsZero() && time.Since(a.universeResolvedAt) < refreshInterval
	if cacheFresh && (len(a.wsUniverse) > 0 || len(a.snapshotUniverse) > 0) {
		return append([]string(nil), a.wsUniverse...), append([]string(nil), a.snapshotUniverse...), nil
	}

	var (
		resolved []string
		meta     = map[string]alpacaSymbolMeta{}
	)

	if len(a.cfg.UniverseSymbols) > 0 {
		static := dedupeUpperSymbols(a.cfg.UniverseSymbols)
		resolved = ResolveUniverseFromMaster(a.cfg.Universe, static)
		if len(resolved) == 0 {
			return nil, nil, errors.New("empty alpaca subscription universe from configured symbols")
		}
		for _, sym := range resolved {
			meta[sym] = alpacaSymbolMeta{
				InstrumentID: "XNAS:" + sym,
				Exchange:     "XNAS",
				Currency:     "USD",
			}
		}
	} else {
		loadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		rows, err := loadSecurityMasterUniverse(
			loadCtx,
			a.cfg.PostgresDSN,
			[]string{"XNAS", "XNYS", "XASE", "ARCX", "BATS", "IEXG", "XMEM"},
			a.cfg.MaxSymbols,
		)
		if err != nil {
			log.Printf("alpaca universe load warning: security master unavailable, falling back to defaults: %v", err)
			resolved, meta = a.fallbackUniverseFromDefaults()
		} else {
			masterUniverse := make([]string, 0, len(rows))
			seen := map[string]struct{}{}
			for _, row := range rows {
				symbol := subscriptionSymbolForSource(row, "alpaca")
				if symbol == "" {
					continue
				}
				if _, ok := seen[symbol]; ok {
					continue
				}
				seen[symbol] = struct{}{}
				masterUniverse = append(masterUniverse, symbol)
				meta[symbol] = alpacaSymbolMeta{
					InstrumentID: strings.TrimSpace(row.InstrumentID),
					Exchange:     strings.ToUpper(strings.TrimSpace(row.Exchange)),
					Currency:     strings.ToUpper(strings.TrimSpace(row.Currency)),
				}
			}
			resolved = ResolveUniverseFromMaster(a.cfg.Universe, masterUniverse)
			if len(resolved) == 0 {
				log.Printf("alpaca universe load warning: empty security master universe after filters, falling back to defaults")
				resolved, meta = a.fallbackUniverseFromDefaults()
			}
		}
	}

	if a.cfg.MaxSymbols > 0 && len(resolved) > a.cfg.MaxSymbols {
		resolved = resolved[:a.cfg.MaxSymbols]
	}
	resolved = prioritizeUniverseByPreferred(resolved, defaultAlpacaRealtimeTopSymbols())

	wsLimit := a.cfg.RealtimeSymbols
	if wsLimit <= 0 {
		wsLimit = 30
	}
	if wsLimit > len(resolved) {
		wsLimit = len(resolved)
	}
	wsSymbols := append([]string(nil), resolved[:wsLimit]...)
	snapshotSymbols := append([]string(nil), resolved[wsLimit:]...)

	a.metaMu.Lock()
	a.symbolMeta = make(map[string]alpacaSymbolMeta, len(resolved))
	for _, sym := range resolved {
		m, ok := meta[sym]
		if !ok {
			m = alpacaSymbolMeta{
				InstrumentID: "XNAS:" + sym,
				Exchange:     "XNAS",
				Currency:     "USD",
			}
		}
		if strings.TrimSpace(m.InstrumentID) == "" {
			m.InstrumentID = "XNAS:" + sym
		}
		if strings.TrimSpace(m.Exchange) == "" {
			m.Exchange = "XNAS"
		}
		if strings.TrimSpace(m.Currency) == "" {
			m.Currency = "USD"
		}
		a.symbolMeta[sym] = m
	}
	a.metaMu.Unlock()

	a.wsUniverse = wsSymbols
	a.snapshotUniverse = snapshotSymbols
	a.universeResolvedAt = time.Now().UTC()
	a.pruneStateForUniverse(resolved)
	log.Printf(
		"alpaca universe loaded symbols=%d ws_symbols=%d snapshot_symbols=%d max_symbols=%d realtime_symbols=%d",
		len(resolved),
		len(wsSymbols),
		len(snapshotSymbols),
		a.cfg.MaxSymbols,
		a.cfg.RealtimeSymbols,
	)
	return append([]string(nil), wsSymbols...), append([]string(nil), snapshotSymbols...), nil
}

func (a *AlpacaConnector) fallbackUniverseFromDefaults() ([]string, map[string]alpacaSymbolMeta) {
	base := dedupeUpperSymbols(defaultAlpacaRealtimeTopSymbols())
	resolved := ResolveUniverseFromMaster(a.cfg.Universe, base)
	if len(resolved) == 0 {
		// Keep connector alive even when filters exclude everything.
		resolved = base
	}
	meta := make(map[string]alpacaSymbolMeta, len(resolved))
	for _, sym := range resolved {
		meta[sym] = alpacaSymbolMeta{
			InstrumentID: "XNAS:" + sym,
			Exchange:     "XNAS",
			Currency:     "USD",
		}
	}
	return resolved, meta
}

func (a *AlpacaConnector) writeJSON(ctx context.Context, conn *websocket.Conn, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, b)
}
func (a *AlpacaConnector) waitForControlEvent(ctx context.Context, matcher func(alpacaStreamEvent) (bool, error)) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-a.controlEvents:
			ok, matchErr := matcher(e)
			if matchErr != nil {
				return matchErr
			}
			if ok {
				return nil
			}
		}
	}
}

func parseAlpacaStreamEvents(msg []byte) []alpacaStreamEvent {
	var events []alpacaStreamEvent
	if err := json.Unmarshal(msg, &events); err == nil {
		return events
	}
	var single alpacaStreamEvent
	if err := json.Unmarshal(msg, &single); err == nil {
		return []alpacaStreamEvent{single}
	}
	return nil
}

func (a *AlpacaConnector) readLoop() {
	for !a.closed.Load() {
		select {
		case <-a.runCtx.Done():
			return
		default:
		}

		conn := a.currentConn()
		if conn == nil {
			if err := a.connectIfNeeded(a.runCtx); err != nil {
				a.emitErr(err)
				if !sleepWithContext(a.runCtx, a.nextReconnectDelay()) {
					return
				}
			}
			continue
		}

		_, msg, err := conn.Read(a.runCtx)
		if err != nil {
			atomic.AddInt64(&a.reconnectCount, 1)
			a.resetConn(conn)
			if !sleepWithContext(a.runCtx, a.nextReconnectDelay()) {
				return
			}
			continue
		}

		a.resetReconnectBackoff()
		a.handleMessage(msg)
	}
}

func (a *AlpacaConnector) heartbeatLoop(conn *websocket.Conn) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for !a.closed.Load() {
		select {
		case <-a.runCtx.Done():
			return
		case <-ticker.C:
		}
		if a.currentConn() != conn {
			return
		}
		pingCtx, cancel := context.WithTimeout(a.runCtx, 10*time.Second)
		started := time.Now()
		err := conn.Ping(pingCtx)
		cancel()
		if err != nil {
			atomic.AddInt64(&a.reconnectCount, 1)
			a.resetConn(conn)
			return
		}
		atomic.StoreInt64(&a.lastPingRTTMs, time.Since(started).Milliseconds())
	}
}

func (a *AlpacaConnector) handleMessage(msg []byte) {
	events := parseAlpacaStreamEvents(msg)
	if len(events) == 0 {
		return
	}

	batch := make([]MarketEvent, 0, len(events))
	for _, e := range events {
		e.EventType = strings.ToLower(strings.TrimSpace(e.EventType))
		switch e.EventType {
		case "success", "subscription":
			a.publishControlEvent(e)
			continue
		case "error":
			a.publishControlEvent(e)
			if isAlpacaSymbolLimitError(e.Msg) {
				log.Printf("alpaca stream symbol-cap notice: %s", strings.TrimSpace(e.Msg))
				continue
			}
			a.emitErr(fmt.Errorf("alpaca stream error: %s", e.Msg))
			continue
		default:
			me, ok := a.toMarketEvent(e)
			if !ok {
				a.emitErr(fmt.Errorf("alpaca unknown/unhandled event type=%s", e.EventType))
				continue
			}
			// Use ingest-time for staleness detection to avoid provider clock skew/latency issues.
			a.markWSUpdate(me.Symbol, me.IngestTime)
			a.markWSEventActivity(me.Symbol)
			batch = append(batch, me)
		}
	}
	a.enqueueEventBatch(batch)
}

func (a *AlpacaConnector) enqueueEvent(evt MarketEvent) {
	a.enqueueEventBatch([]MarketEvent{evt})
}

func (a *AlpacaConnector) enqueueEventBatch(events []MarketEvent) {
	if len(events) == 0 {
		return
	}
	a.publishEventsToKafka(events)
	select {
	case a.eventBatches <- events:
		atomic.AddInt64(&a.eventCount, int64(len(events)))
	default:
		dropped := atomic.AddInt64(&a.droppedCount, int64(len(events)))
		a.markDroppedEvents(events)
		if dropped%1000 == 0 {
			log.Printf("alpaca connector dropping events: dropped=%d queued_batches=%d", dropped, len(a.eventBatches))
		}
	}
}

func (a *AlpacaConnector) publishEventsToKafka(events []MarketEvent) {
	a.kafkaPublishMu.RLock()
	publish := a.kafkaPublish
	publishToChannel := a.kafkaPublishToChannel
	a.kafkaPublishMu.RUnlock()
	if publish == nil && publishToChannel == nil {
		return
	}
	a.kafkaWorkerOnce.Do(func() {
		workers := a.cfg.KafkaPublishWorkers
		if workers <= 0 {
			workers = 4
		}
		perWorkerQueueSize := a.cfg.KafkaQueueSize / workers
		if perWorkerQueueSize < 256 {
			perWorkerQueueSize = 256
		}
		for i := 0; i < workers; i++ {
			ch := make(chan MarketEvent, perWorkerQueueSize)
			a.kafkaWorkerQueues = append(a.kafkaWorkerQueues, ch)
			go a.kafkaPublishWorker(ch)
		}
	})
	for _, evt := range events {
		queues := a.kafkaWorkerQueues
		if len(queues) == 0 {
			continue
		}
		idx := kafkaWorkerIndex(evt.Symbol, len(queues))
		queue := queues[idx]
		select {
		case queue <- evt:
		default:
			dropped := atomic.AddInt64(&a.kafkaDroppedCount, 1)
			a.markDroppedEventSymbol(evt.Symbol)
			if dropped%1000 == 0 {
				log.Printf("CRITICAL: kafka dropping events rate high: dropped=%d", dropped)
				log.Printf("alpaca kafka queue full: dropped=%d queued=%d worker=%d", dropped, len(queue), idx)
			}
		}
	}
}

func (a *AlpacaConnector) kafkaPublishWorker(queue <-chan MarketEvent) {
	for {
		select {
		case <-a.runCtx.Done():
			return
		case evt := <-queue:
			a.kafkaPublishMu.RLock()
			publish := a.kafkaPublish
			publishToChannel := a.kafkaPublishToChannel
			a.kafkaPublishMu.RUnlock()
			if publish == nil && publishToChannel == nil {
				continue
			}
			err := a.publishKafkaWithRetry(evt, publishToChannel, publish)
			if err != nil {
				a.emitErr(fmt.Errorf("alpaca direct kafka publish failed symbol=%s event_type=%s: %w", evt.Symbol, evt.EventType, err))
			}
		}
	}
}

func (a *AlpacaConnector) publishKafkaWithRetry(
	evt MarketEvent,
	publishToChannel func(context.Context, MarketEvent, string, string) error,
	publish func(context.Context, MarketEvent) error,
) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		pubCtx, cancel := context.WithTimeout(a.runCtx, 2*time.Second)
		err := a.publishKafkaByEventType(pubCtx, evt, publishToChannel, publish)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == 2 {
			break
		}
		backoff := time.Duration(50*(1<<attempt)) * time.Millisecond
		if !sleepWithContext(a.runCtx, backoff) {
			break
		}
	}
	return lastErr
}

func (a *AlpacaConnector) publishKafkaByEventType(
	ctx context.Context,
	evt MarketEvent,
	publishToChannel func(context.Context, MarketEvent, string, string) error,
	publish func(context.Context, MarketEvent) error,
) error {
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	key := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	if publishToChannel != nil {
		// Channel names are intentionally logical (trades/quotes/snapshots/meta).
		// KafkaStream resolves them to fully-qualified topics:
		// market.<source>.<channel> (for example market.alpaca.trades).
		switch eventType {
		case "t":
			return publishToChannel(ctx, evt, "trades", key)
		case "q":
			return publishToChannel(ctx, evt, "quotes", key)
		case "snapshot":
			return publishToChannel(ctx, evt, "snapshots", key)
		case "s", "system", "system_disconnect", "l", "x", "c":
			return publishToChannel(ctx, evt, "meta", key)
		}
	}
	if publish != nil {
		return publish(ctx, evt)
	}
	return nil
}

// Ensures per-symbol ordering across Kafka workers.
func kafkaWorkerIndex(symbol string, workers int) int {
	if workers <= 1 {
		return 0
	}
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		key = "_UNKNOWN_"
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(workers))
}

func (a *AlpacaConnector) toMarketEvent(e alpacaStreamEvent) (MarketEvent, bool) {
	if e.Symbol == "" {
		return MarketEvent{}, false
	}
	e.EventType = strings.ToLower(strings.TrimSpace(e.EventType))
	symbol := strings.ToUpper(strings.TrimSpace(e.Symbol))

	ts := time.Now().UTC()
	if parsed, err := time.Parse(time.RFC3339Nano, e.Timestamp); err == nil {
		ts = parsed.UTC()
	}

	seq := atomic.AddInt64(&a.seq, 1)

	price := e.Price
	size := e.Size
	bid := e.Bid
	ask := e.Ask
	bidSize := e.BidSize
	askSize := e.AskSize
	switch e.EventType {
	case "t":
		if price <= 0 || size <= 0 {
			return MarketEvent{}, false
		}
		bid = 0
		ask = 0
		bidSize = 0
		askSize = 0
	case "q":
		if e.Bid <= 0 || e.Ask <= 0 || e.Ask < e.Bid {
			return MarketEvent{}, false
		}
		price = 0
		size = 0
	}

	meta := a.lookupSymbolMeta(symbol)
	instrumentID := strings.TrimSpace(meta.InstrumentID)
	if instrumentID == "" {
		instrumentID = "XNAS:" + symbol
	}
	exchange := meta.Exchange
	if exchange == "" {
		exchange = "XNAS"
	}
	currency := meta.Currency
	if currency == "" {
		currency = "USD"
	}

	return MarketEvent{
		InstrumentID: instrumentID,
		Symbol:       symbol,
		Source:       a.Name(),
		Exchange:     exchange,
		Currency:     currency,
		EventType:  e.EventType,
		EventTime:  ts.UnixMilli(),
		IngestTime: time.Now().UTC().UnixMilli(),
		Sequence:   seq,
		Price:      price,
		Size:       size,
		Bid:        bid,
		Ask:        ask,
		BidSize:    bidSize,
		AskSize:    askSize,
		Quality:    qualityForEventType(e.EventType),
	}, true
}

func (a *AlpacaConnector) snapshotLoop() {
	interval := a.cfg.SnapshotPollInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	rebalanceInterval := interval * 2
	if rebalanceInterval < 30*time.Second {
		rebalanceInterval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	windowCheckSeq := int64(0)

	for !a.closed.Load() {
		select {
		case <-a.runCtx.Done():
			return
		case <-ticker.C:
		}

		now := time.Now()
		if !a.isWithinConfiguredMarketWindow(now) {
			windowCheckSeq++
			if windowCheckSeq == 1 || (a.cfg.CycleLogEvery > 0 && windowCheckSeq%int64(a.cfg.CycleLogEvery) == 0) {
				log.Printf(
					"alpaca market status market=closed reason=window now=%s timezone=%s window=%s-%s",
					now.Format(time.RFC3339),
					strings.TrimSpace(a.cfg.MarketTimezone),
					strings.TrimSpace(a.cfg.MarketStartTime),
					strings.TrimSpace(a.cfg.MarketEndTime),
				)
			}
			continue
		}
		windowCheckSeq = 0

		symbols, err := a.SnapshotUniverse(a.runCtx)
		if err != nil {
			a.emitErr(err)
			continue
		}
		if len(symbols) == 0 {
			continue
		}

		fetchStartedAt := time.Now().UTC().UnixMilli()
		snapCtx, cancel := context.WithTimeout(a.runCtx, 20*time.Second)
		snapshots, err := a.FetchSnapshots(snapCtx, symbols)
		cancel()
		if err != nil {
			a.emitErr(err)
			continue
		}

		batch := make([]MarketEvent, 0, len(snapshots))
		for symbol, snap := range snapshots {
			normalized := strings.ToUpper(strings.TrimSpace(symbol))
			if normalized == "" {
				continue
			}
			if a.lastWSUpdateAfter(normalized, fetchStartedAt) {
				continue
			}
			price := snap.LatestPrice
			if price <= 0 && snap.Bid > 0 && snap.Ask > 0 && snap.Ask > snap.Bid {
				price = (snap.Bid + snap.Ask) / 2.0
			}
			if snap.Bid > 0 && snap.Ask > 0 && snap.Ask < snap.Bid {
				continue
			}
			// Allow bid/ask-only snapshots when price is unavailable; this matches strictSnapshotPayload.
			if price <= 0 && (snap.Bid <= 0 || snap.Ask <= 0) {
				continue
			}
			if !a.isWSStale(normalized, time.Now().UTC().UnixMilli(), 5000) {
				// WS is fresh; avoid overriding with polled snapshot.
				continue
			}
			if !a.shouldEmitSnapshotPrice(normalized, price, snap.Bid, snap.Ask) {
				continue
			}

			meta := a.lookupSymbolMeta(normalized)
			instrumentID := strings.TrimSpace(meta.InstrumentID)
			if instrumentID == "" {
				instrumentID = "XNAS:" + normalized
			}
			exchange := strings.ToUpper(strings.TrimSpace(meta.Exchange))
			if exchange == "" {
				exchange = "XNAS"
			}
			currency := strings.ToUpper(strings.TrimSpace(meta.Currency))
			if currency == "" {
				currency = "USD"
			}

			batch = append(batch, MarketEvent{
				InstrumentID: instrumentID,
				Symbol:       normalized,
				Source:       a.Name(),
				Exchange:     exchange,
				Currency:     currency,
				EventType:    "snapshot",
				IsSynthetic:  true,
				EventTime:    fetchStartedAt,
				IngestTime:   time.Now().UTC().UnixMilli(),
				Sequence:     atomic.AddInt64(&a.seq, 1),
				Price:        price,
				// Snapshot volume is session-level aggregate, not per-tick trade size.
				Size:         0,
				Bid:          snap.Bid,
				Ask:          snap.Ask,
				BidSize:      snap.BidSize,
				AskSize:      snap.AskSize,
				Quality:      "snapshot",
			})
		}
		a.enqueueEventBatch(batch)
		a.maybeRebalanceRealtimeUniverse(a.runCtx, rebalanceInterval)
	}
}

func (a *AlpacaConnector) isWithinConfiguredMarketWindow(now time.Time) bool {
	startMin, okStart := parseHHMMToMinute(a.cfg.MarketStartTime)
	endMin, okEnd := parseHHMMToMinute(a.cfg.MarketEndTime)
	if !okStart || !okEnd {
		// Fail-open on invalid config to avoid dead connector.
		return true
	}

	loc := time.Local
	if tz := strings.TrimSpace(a.cfg.MarketTimezone); tz != "" {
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
	// Overnight session window support.
	return current >= startMin || current < endMin
}

func (a *AlpacaConnector) FetchSnapshots(ctx context.Context, symbols []string) (map[string]AlpacaSnapshot, error) {
	if len(symbols) == 0 {
		wsSymbols, snSymbols, err := a.resolveHybridUniverses(ctx)
		if err != nil {
			return nil, err
		}
		symbols = append(wsSymbols, snSymbols...)
	}

	maxSnapshotBatch := len(symbols)
	if maxSnapshotBatch > 100 {
		maxSnapshotBatch = 100
	}
	if maxSnapshotBatch <= 0 {
		maxSnapshotBatch = 1
	}
	out := make(map[string]AlpacaSnapshot, len(symbols))
	for start := 0; start < len(symbols); start += maxSnapshotBatch {
		end := start + maxSnapshotBatch
		if end > len(symbols) {
			end = len(symbols)
		}
		batch := symbols[start:end]
		raw, err := a.fetchSnapshotsBatch(ctx, batch)
		if err != nil {
			return nil, err
		}
		for symbol, data := range raw {
			s := AlpacaSnapshot{Symbol: symbol}
			if latestTrade, ok := data["latestTrade"].(map[string]any); ok {
				if v, ok := latestTrade["p"].(float64); ok {
					s.LatestPrice = v
				}
			}
			if dailyBar, ok := data["dailyBar"].(map[string]any); ok {
				if v, ok := dailyBar["v"].(float64); ok {
					s.Volume = v
				}
			}
			if latestQuote, ok := data["latestQuote"].(map[string]any); ok {
				if v, ok := latestQuote["bp"].(float64); ok {
					s.Bid = v
				}
				if v, ok := latestQuote["ap"].(float64); ok {
					s.Ask = v
				}
				if v, ok := latestQuote["bs"].(float64); ok {
					s.BidSize = v
				}
				if v, ok := latestQuote["as"].(float64); ok {
					s.AskSize = v
				}
			}
			out[symbol] = s
		}
	}
	return out, nil
}

func (a *AlpacaConnector) fetchSnapshotsBatch(ctx context.Context, symbols []string) (map[string]map[string]any, error) {
	u, err := url.Parse(strings.TrimRight(a.cfg.RESTEndpoint, "/") + "/v2/stocks/snapshots")
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("symbols", strings.Join(symbols, ","))
	u.RawQuery = q.Encode()

	resp, err := a.doRESTGetWithRetry(ctx, u.String())
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("alpaca snapshots request failed: status=%d", resp.StatusCode)
	}

	var raw map[string]map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func (a *AlpacaConnector) FetchAssets(ctx context.Context, status string) ([]AlpacaAsset, error) {
	u := strings.TrimRight(a.cfg.TradingRESTEndpoint, "/") + "/v2/assets"
	if status != "" {
		u += "?status=" + url.QueryEscape(status)
	}

	resp, err := a.doRESTGetWithRetry(ctx, u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("alpaca assets request failed: status=%d", resp.StatusCode)
	}

	var assets []AlpacaAsset
	if err := json.NewDecoder(resp.Body).Decode(&assets); err != nil {
		return nil, err
	}
	return assets, nil
}

func qualityForEventType(eventType string) string {
	switch eventType {
	case "t", "q", "s", "l", "x", "c":
		return "live"
	case "snapshot":
		return "snapshot"
	case "system_disconnect":
		return "degraded"
	default:
		return "unknown_event_type"
	}
}

func (a *AlpacaConnector) addAuthHeaders(req *http.Request) {
	req.Header.Set("APCA-API-KEY-ID", a.cfg.APIKey)
	req.Header.Set("APCA-API-SECRET-KEY", a.cfg.APISecret)
}

func (a *AlpacaConnector) emitErr(err error) {
	select {
	case a.errs <- err:
	default:
	}
}

func (a *AlpacaConnector) currentConn() *websocket.Conn {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.conn
}

func (a *AlpacaConnector) resetConn(conn *websocket.Conn) {
	degraded := false
	a.mu.Lock()
	if a.conn == conn {
		_ = a.conn.Close(websocket.StatusInternalError, "reconnect")
		a.conn = nil
		now := time.Now().UTC().UnixMilli()
		atomic.StoreInt64(&a.lastDisconnectedAt, now)
		atomic.StoreInt64(&a.connectedSince, 0)
		degraded = true
	}
	a.mu.Unlock()
	if degraded {
		a.enqueueEvent(MarketEvent{
			InstrumentID: "XNAS:ALPACA_SYSTEM",
			Symbol:       "ALPACA_SYSTEM",
			Source:       a.Name(),
			Exchange:     "XNAS",
			Currency:     "USD",
			EventType:    "system_disconnect",
			EventTime:    time.Now().UTC().UnixMilli(),
			IngestTime:   time.Now().UTC().UnixMilli(),
			Sequence:     atomic.AddInt64(&a.seq, 1),
			Quality:      "degraded",
		})
	}
}

func (a *AlpacaConnector) waitForREST(ctx context.Context) error {
	if a.restTicker == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.runCtx.Done():
		return a.runCtx.Err()
	case <-a.restTicker.C:
		return nil
	}
}

func (a *AlpacaConnector) doRESTGetWithRetry(ctx context.Context, endpoint string) (*http.Response, error) {
	const maxAttempts = 3
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		a.addAuthHeaders(req)
		if err := a.waitForREST(ctx); err != nil {
			return nil, err
		}
		atomic.AddInt64(&a.restCallCount, 1)

		resp, err := a.client.Do(req)
		if err != nil {
			lastErr = err
			if attempt == maxAttempts-1 {
				break
			}
			backoff := restRetryBackoff("", attempt)
			if !sleepWithContext(ctx, backoff) {
				return nil, ctx.Err()
			}
			continue
		}
		if resp.StatusCode < 400 {
			return resp, nil
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("alpaca REST request failed: status=%d", resp.StatusCode)
			_ = resp.Body.Close()
			if attempt == maxAttempts-1 {
				break
			}
			backoff := restRetryBackoff(resp.Header.Get("Retry-After"), attempt)
			if !sleepWithContext(ctx, backoff) {
				return nil, ctx.Err()
			}
			continue
		}
		return resp, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("alpaca REST request failed")
}

func restRetryBackoff(retryAfter string, attempt int) time.Duration {
	if v := strings.TrimSpace(retryAfter); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			d := time.Duration(secs) * time.Second
			if d > 30*time.Second {
				return 30 * time.Second
			}
			return d
		}
		if t, err := http.ParseTime(v); err == nil {
			d := time.Until(t)
			if d < 100*time.Millisecond {
				return 100 * time.Millisecond
			}
			if d > 30*time.Second {
				return 30 * time.Second
			}
			return d
		}
	}
	d := time.Duration(250*(1<<attempt)) * time.Millisecond
	if d > 5*time.Second {
		return 5 * time.Second
	}
	return d
}

func (a *AlpacaConnector) lookupSymbolMeta(symbol string) alpacaSymbolMeta {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.symbolMeta[strings.ToUpper(strings.TrimSpace(symbol))]
}

func (a *AlpacaConnector) Metrics() map[string]int64 {
	uptimeMs := int64(0)
	if since := atomic.LoadInt64(&a.connectedSince); since > 0 {
		uptimeMs = time.Now().UTC().UnixMilli() - since
	}
	return map[string]int64{
		"events_total":       atomic.LoadInt64(&a.eventCount),
		"events_dropped":     atomic.LoadInt64(&a.droppedCount),
		"kafka_dropped":      atomic.LoadInt64(&a.kafkaDroppedCount),
		"control_dropped":    atomic.LoadInt64(&a.controlDroppedCount),
		"reconnects_total":   atomic.LoadInt64(&a.reconnectCount),
		"rest_calls_total":   atomic.LoadInt64(&a.restCallCount),
		"last_sequence":      atomic.LoadInt64(&a.seq),
		"last_connected_at":   atomic.LoadInt64(&a.lastConnectedAt),
		"last_disconnected_at": atomic.LoadInt64(&a.lastDisconnectedAt),
		"connection_uptime_ms": uptimeMs,
		"last_ping_rtt_ms":     atomic.LoadInt64(&a.lastPingRTTMs),
	}
}

// DroppedBySymbol returns a snapshot of per-symbol drop counts across internal queues.
func (a *AlpacaConnector) DroppedBySymbol() map[string]int64 {
	a.dropMu.Lock()
	defer a.dropMu.Unlock()
	out := make(map[string]int64, len(a.droppedBySymbol))
	for symbol, count := range a.droppedBySymbol {
		out[symbol] = count
	}
	return out
}

func (a *AlpacaConnector) Close() error {
	var outErr error
	a.closeOnce.Do(func() {
		a.closed.Store(true)
		a.drainEventBatches()
		if a.runCancel != nil {
			a.runCancel()
		}
		if a.restTicker != nil {
			a.restTicker.Stop()
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.conn != nil {
			outErr = a.conn.Close(websocket.StatusNormalClosure, "closing")
			a.conn = nil
		}
	})
	return outErr
}

func normalizeAlpacaStreamChannels(raw []string) []string {
	allowed := map[string]string{
		"trades": "trades",
		"quotes": "quotes",
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		key := strings.ToLower(strings.TrimSpace(v))
		mapped, ok := allowed[key]
		if !ok {
			continue
		}
		if _, exists := seen[mapped]; exists {
			continue
		}
		seen[mapped] = struct{}{}
		out = append(out, mapped)
	}
	if len(out) == 0 {
		return []string{"trades", "quotes"}
	}
	return out
}

func dedupeUpperSymbols(in []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		s := strings.ToUpper(strings.TrimSpace(raw))
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func prioritizeUniverseByPreferred(universe []string, preferred []string) []string {
	if len(universe) == 0 {
		return nil
	}
	rank := map[string]int{}
	for i, sym := range preferred {
		key := strings.ToUpper(strings.TrimSpace(sym))
		if key == "" {
			continue
		}
		if _, exists := rank[key]; !exists {
			rank[key] = i
		}
	}

	first := make([]string, 0, len(universe))
	rest := make([]string, 0, len(universe))
	for _, sym := range universe {
		key := strings.ToUpper(strings.TrimSpace(sym))
		if _, ok := rank[key]; ok {
			first = append(first, key)
			continue
		}
		rest = append(rest, key)
	}

	// Preserve rank order from preferred list.
	ordered := make([]string, 0, len(universe))
	seen := map[string]struct{}{}
	for _, p := range preferred {
		key := strings.ToUpper(strings.TrimSpace(p))
		if key == "" {
			continue
		}
		for _, sym := range first {
			if sym != key {
				continue
			}
			if _, ok := seen[sym]; ok {
				continue
			}
			seen[sym] = struct{}{}
			ordered = append(ordered, sym)
		}
	}
	for _, sym := range rest {
		if _, ok := seen[sym]; ok {
			continue
		}
		seen[sym] = struct{}{}
		ordered = append(ordered, sym)
	}
	return ordered
}

func defaultAlpacaRealtimeTopSymbols() []string {
	return []string{
		"AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "META", "GOOGL", "AMD", "NFLX", "INTC",
		"SPY", "QQQ", "COIN", "BA", "DIS", "JPM", "BAC", "WFC", "GS", "XOM",
		"CVX", "PLTR", "SNOW", "SHOP", "UBER", "LYFT", "SQ", "CRM", "ORCL", "ADBE",
	}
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

func (a *AlpacaConnector) popPendingEvent() (MarketEvent, bool) {
	a.pendingMu.Lock()
	defer a.pendingMu.Unlock()
	if len(a.pendingEvents) == 0 {
		return MarketEvent{}, false
	}
	evt := a.pendingEvents[0]
	a.pendingEvents = a.pendingEvents[1:]
	return evt, true
}

func (a *AlpacaConnector) takeFirstFromBatch(batch []MarketEvent) (MarketEvent, bool) {
	if len(batch) == 0 {
		return MarketEvent{}, false
	}
	a.pendingMu.Lock()
	if len(batch) > 1 {
		a.pendingEvents = append(a.pendingEvents, batch[1:]...)
		if len(a.pendingEvents) > 10000 {
			over := len(a.pendingEvents) - 10000
			droppedEvents := a.pendingEvents[:over]
			a.pendingEvents = a.pendingEvents[over:]
			a.markDroppedEvents(droppedEvents)
			dropped := atomic.AddInt64(&a.droppedCount, int64(over))
			if dropped%1000 == 0 {
				log.Printf("alpaca connector pending queue capped: dropped=%d pending=%d", dropped, len(a.pendingEvents))
			}
		}
	}
	a.pendingMu.Unlock()
	return batch[0], true
}

func (a *AlpacaConnector) publishControlEvent(evt alpacaStreamEvent) {
	select {
	case a.controlEvents <- evt:
	default:
		dropped := atomic.AddInt64(&a.controlDroppedCount, 1)
		if dropped%100 == 0 {
			log.Printf("alpaca connector control channel full: dropped=%d queued=%d", dropped, len(a.controlEvents))
		}
	}
}

func (a *AlpacaConnector) drainControlEvents() {
	for {
		select {
		case <-a.controlEvents:
		default:
			return
		}
	}
}

func (a *AlpacaConnector) drainEventBatches() {
	for {
		select {
		case batch := <-a.eventBatches:
			atomic.AddInt64(&a.droppedCount, int64(len(batch)))
		default:
			return
		}
	}
}

func (a *AlpacaConnector) markWSUpdate(symbol string, eventTime int64) {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" || eventTime <= 0 {
		return
	}
	a.stateMu.Lock()
	if prev := a.lastWSUpdateMs[key]; eventTime > prev {
		a.lastWSUpdateMs[key] = eventTime
	}
	a.stateMu.Unlock()
}

func (a *AlpacaConnector) markWSEventActivity(symbol string) {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return
	}
	a.stateMu.Lock()
	a.wsEventCount[key]++
	a.stateMu.Unlock()
}

func (a *AlpacaConnector) maybeRebalanceRealtimeUniverse(ctx context.Context, minInterval time.Duration) {
	if minInterval <= 0 {
		minInterval = 30 * time.Second
	}
	a.stateMu.RLock()
	last := a.lastDynamicRebalanceAt
	a.stateMu.RUnlock()
	if !last.IsZero() && time.Since(last) < minInterval {
		return
	}
	a.rebalanceRealtimeUniverse(ctx)
}

func (a *AlpacaConnector) rebalanceRealtimeUniverse(ctx context.Context) {
	wsCurrent, snCurrent, err := a.resolveHybridUniverses(ctx)
	if err != nil {
		a.emitErr(err)
		return
	}
	all := append([]string(nil), wsCurrent...)
	all = append(all, snCurrent...)
	if len(all) == 0 {
		return
	}

	snapCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	snapshots, err := a.FetchSnapshots(snapCtx, all)
	cancel()
	if err != nil {
		a.emitErr(err)
		return
	}

	ordered := a.rankSymbolsByDynamicScore(all, snapshots)
	wsLimit := a.cfg.RealtimeSymbols
	if wsLimit <= 0 {
		wsLimit = 30
	}
	if wsLimit > len(ordered) {
		wsLimit = len(ordered)
	}
	newWS := append([]string(nil), ordered[:wsLimit]...)
	newSnapshot := append([]string(nil), ordered[wsLimit:]...)

	a.universeMu.Lock()
	oldWS := append([]string(nil), a.wsUniverse...)
	if symbolSetsEqual(oldWS, newWS) {
		a.universeMu.Unlock()
		a.stateMu.Lock()
		a.lastDynamicRebalanceAt = time.Now().UTC()
		a.stateMu.Unlock()
		return
	}
	a.wsUniverse = newWS
	a.snapshotUniverse = newSnapshot
	a.universeMu.Unlock()

	if err := a.updateWSSubscriptions(ctx, oldWS, newWS); err != nil {
		a.emitErr(err)
		return
	}

	a.stateMu.Lock()
	a.lastDynamicRebalanceAt = time.Now().UTC()
	a.stateMu.Unlock()
	log.Printf("alpaca dynamic rebalance applied: ws_symbols=%d snapshot_symbols=%d", len(newWS), len(newSnapshot))
}

func (a *AlpacaConnector) rankSymbolsByDynamicScore(symbols []string, snapshots map[string]AlpacaSnapshot) []string {
	preferred := defaultAlpacaRealtimeTopSymbols()
	preferredRank := map[string]int{}
	for idx, sym := range preferred {
		key := strings.ToUpper(strings.TrimSpace(sym))
		if key != "" {
			preferredRank[key] = idx
		}
	}

	type scored struct {
		symbol string
		score  float64
	}
	scoredList := make([]scored, 0, len(symbols))

	a.stateMu.Lock()
	for _, raw := range symbols {
		symbol := strings.ToUpper(strings.TrimSpace(raw))
		if symbol == "" {
			continue
		}

		snap := snapshots[symbol]
		price := snap.LatestPrice
		if price <= 0 && snap.Bid > 0 && snap.Ask > 0 && snap.Ask > snap.Bid {
			price = (snap.Bid + snap.Ask) / 2.0
		}

		volumeScore := 0.0
		if snap.Volume > 0 {
			volumeScore = math.Log1p(snap.Volume)
		}

		moveScore := 0.0
		if prev := a.lastScorePrice[symbol]; prev > 0 && price > 0 {
			pct := math.Abs((price - prev) / prev)
			// cap to reduce outlier impact
			if pct > 0.2 {
				pct = 0.2
			}
			moveScore = pct * 100.0
		}
		if price > 0 {
			a.lastScorePrice[symbol] = price
		}

		activity := float64(a.wsEventCount[symbol])
		// decay activity so ranking adapts over time.
		if a.wsEventCount[symbol] > 0 {
			a.wsEventCount[symbol] = int64(float64(a.wsEventCount[symbol]) * 0.8)
		}

		preferredBoost := 0.0
		if rank, ok := preferredRank[symbol]; ok {
			preferredBoost = float64(len(preferred)-rank) * 0.2
		}

		score := volumeScore + (moveScore * 1.5) + (activity * 0.1) + preferredBoost
		a.symbolDynamicScore[symbol] = score
		scoredList = append(scoredList, scored{symbol: symbol, score: score})
	}
	a.stateMu.Unlock()

	sort.SliceStable(scoredList, func(i, j int) bool {
		if scoredList[i].score == scoredList[j].score {
			return scoredList[i].symbol < scoredList[j].symbol
		}
		return scoredList[i].score > scoredList[j].score
	})

	out := make([]string, 0, len(scoredList))
	for _, s := range scoredList {
		out = append(out, s.symbol)
	}
	return out
}

func (a *AlpacaConnector) updateWSSubscriptions(ctx context.Context, oldWS, newWS []string) error {
	const subscriptionMutationCooldown = 30 * time.Second

	oldWS = dedupeUpperSymbols(oldWS)
	newWS = dedupeUpperSymbols(newWS)
	maxSymbols := a.effectiveRealtimeSymbolCap()
	if len(newWS) > maxSymbols {
		newWS = newWS[:maxSymbols]
	}

	a.stateMu.RLock()
	last := a.lastDynamicRebalanceAt
	a.stateMu.RUnlock()
	if !last.IsZero() && time.Since(last) < subscriptionMutationCooldown {
		return nil
	}

	toSubscribe, toUnsubscribe := symbolSetDiff(oldWS, newWS)
	if len(toSubscribe) == 0 && len(toUnsubscribe) == 0 {
		return nil
	}
	conn := a.currentConn()
	if conn == nil {
		return nil
	}
	if len(toUnsubscribe) > 0 {
		payload := map[string]any{"action": "unsubscribe"}
		channels := normalizeAlpacaStreamChannels(a.cfg.StreamChannels)
		for _, ch := range channels {
			payload[ch] = toUnsubscribe
		}
		unsubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.writeJSON(unsubCtx, conn, payload)
		cancel()
		if err != nil {
			return fmt.Errorf("alpaca unsubscribe failed: %w", err)
		}
		ackCtx, ackCancel := context.WithTimeout(ctx, 5*time.Second)
		waitErr := a.waitForControlEvent(ackCtx, func(e alpacaStreamEvent) (bool, error) {
			if e.EventType == "error" {
				return false, fmt.Errorf("alpaca unsubscribe error: %s", e.Msg)
			}
			if e.EventType == "subscription" {
				return true, nil
			}
			return false, nil
		})
		ackCancel()
		if waitErr != nil {
			return waitErr
		}
	}
	if len(toSubscribe) > 0 {
		channels := normalizeAlpacaStreamChannels(a.cfg.StreamChannels)
		stableCount := len(newWS) - len(toSubscribe)
		if stableCount < 0 {
			stableCount = 0
		}
		attemptSymbols := append([]string(nil), toSubscribe...)
		for {
			payload := map[string]any{"action": "subscribe"}
			for _, ch := range channels {
				payload[ch] = attemptSymbols
			}
			subCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := a.writeJSON(subCtx, conn, payload)
			cancel()
			if err != nil {
				return fmt.Errorf("alpaca subscribe delta failed: %w", err)
			}
			ackCtx, ackCancel := context.WithTimeout(ctx, 6*time.Second)
			waitErr := a.waitForControlEvent(ackCtx, func(e alpacaStreamEvent) (bool, error) {
				if e.EventType == "error" {
					return false, fmt.Errorf("alpaca subscribe delta error: %s", e.Msg)
				}
				if e.EventType == "subscription" {
					return true, nil
				}
				return false, nil
			})
			ackCancel()
			if waitErr == nil {
				a.recordRealtimeSymbolCap(stableCount + len(attemptSymbols))
				break
			}
			if !isAlpacaSymbolLimitError(waitErr.Error()) {
				return waitErr
			}
			if len(attemptSymbols) <= 1 {
				return waitErr
			}
			nextLen := len(attemptSymbols) / 2
			if nextLen < 1 {
				nextLen = 1
			}
			log.Printf("alpaca subscribe delta cap retry previous=%d next=%d", len(attemptSymbols), nextLen)
			attemptSymbols = attemptSymbols[:nextLen]
			a.recordRealtimeSymbolCap(stableCount + nextLen)
		}
	}
	a.stateMu.Lock()
	a.lastDynamicRebalanceAt = time.Now().UTC()
	a.stateMu.Unlock()
	return nil
}

func symbolSetDiff(oldSymbols, newSymbols []string) ([]string, []string) {
	oldSet := map[string]struct{}{}
	newSet := map[string]struct{}{}
	for _, s := range oldSymbols {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key != "" {
			oldSet[key] = struct{}{}
		}
	}
	for _, s := range newSymbols {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key != "" {
			newSet[key] = struct{}{}
		}
	}
	toSubscribe := make([]string, 0)
	toUnsubscribe := make([]string, 0)
	for sym := range newSet {
		if _, ok := oldSet[sym]; !ok {
			toSubscribe = append(toSubscribe, sym)
		}
	}
	for sym := range oldSet {
		if _, ok := newSet[sym]; !ok {
			toUnsubscribe = append(toUnsubscribe, sym)
		}
	}
	sort.Strings(toSubscribe)
	sort.Strings(toUnsubscribe)
	return toSubscribe, toUnsubscribe
}

func symbolSetsEqual(aSyms, bSyms []string) bool {
	if len(aSyms) != len(bSyms) {
		return false
	}
	setA := map[string]struct{}{}
	for _, s := range aSyms {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key != "" {
			setA[key] = struct{}{}
		}
	}
	if len(setA) != len(bSyms) {
		return false
	}
	for _, s := range bSyms {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key == "" {
			return false
		}
		if _, ok := setA[key]; !ok {
			return false
		}
	}
	return true
}

func (a *AlpacaConnector) lastWSUpdateAfter(symbol string, ts int64) bool {
	if ts <= 0 {
		return false
	}
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return false
	}
	a.stateMu.RLock()
	last := a.lastWSUpdateMs[key]
	a.stateMu.RUnlock()
	return last > ts
}

func (a *AlpacaConnector) shouldEmitSnapshotPrice(symbol string, price, bid, ask float64) bool {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		return false
	}
	// Snapshot can be price-only or bid/ask-only (or both).
	if price <= 0 && (bid <= 0 || ask <= 0) {
		return false
	}
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	prevPrice, hasPrice := a.lastSnapshotPrice[key]
	prevBid := a.lastSnapshotBid[key]
	prevAsk := a.lastSnapshotAsk[key]
	if hasPrice && almostEqual(prevPrice, price) && almostEqual(prevBid, bid) && almostEqual(prevAsk, ask) {
		return false
	}
	a.lastSnapshotPrice[key] = price
	a.lastSnapshotBid[key] = bid
	a.lastSnapshotAsk[key] = ask
	return true
}

func (a *AlpacaConnector) isWSStale(symbol string, nowMs, staleAfterMs int64) bool {
	if staleAfterMs <= 0 {
		staleAfterMs = 5000
	}
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" || nowMs <= 0 {
		return true
	}
	a.stateMu.RLock()
	last := a.lastWSUpdateMs[key]
	a.stateMu.RUnlock()
	if last <= 0 {
		return true
	}
	return nowMs-last > staleAfterMs
}

func almostEqual(a, b float64) bool {
	const eps = 0.000001
	return math.Abs(a-b) < eps
}

func (a *AlpacaConnector) pruneStateForUniverse(activeSymbols []string) {
	active := make(map[string]struct{}, len(activeSymbols))
	for _, sym := range activeSymbols {
		key := strings.ToUpper(strings.TrimSpace(sym))
		if key == "" {
			continue
		}
		active[key] = struct{}{}
	}

	a.stateMu.Lock()
	for sym := range a.lastWSUpdateMs {
		if _, ok := active[sym]; !ok {
			delete(a.lastWSUpdateMs, sym)
		}
	}
	for sym := range a.lastSnapshotPrice {
		if _, ok := active[sym]; !ok {
			delete(a.lastSnapshotPrice, sym)
		}
	}
	for sym := range a.lastSnapshotBid {
		if _, ok := active[sym]; !ok {
			delete(a.lastSnapshotBid, sym)
		}
	}
	for sym := range a.lastSnapshotAsk {
		if _, ok := active[sym]; !ok {
			delete(a.lastSnapshotAsk, sym)
		}
	}
	for sym := range a.lastScorePrice {
		if _, ok := active[sym]; !ok {
			delete(a.lastScorePrice, sym)
		}
	}
	for sym := range a.wsEventCount {
		if _, ok := active[sym]; !ok {
			delete(a.wsEventCount, sym)
		}
	}
	for sym := range a.symbolDynamicScore {
		if _, ok := active[sym]; !ok {
			delete(a.symbolDynamicScore, sym)
		}
	}
	a.stateMu.Unlock()
}

func (a *AlpacaConnector) resetReconnectBackoff() {
	a.backoffMu.Lock()
	defer a.backoffMu.Unlock()
	a.reconnectAttempts = 0
}

func (a *AlpacaConnector) nextReconnectDelay() time.Duration {
	a.backoffMu.Lock()
	defer a.backoffMu.Unlock()

	a.reconnectAttempts++
	base := a.reconnectDelay
	if base <= 0 {
		base = 3 * time.Second
	}
	maxDelay := a.reconnectMaxDelay
	if maxDelay <= 0 {
		maxDelay = 1 * time.Minute
	}

	delay := base
	for i := 1; i < a.reconnectAttempts; i++ {
		if delay >= maxDelay {
			delay = maxDelay
			break
		}
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
			break
		}
	}

	// Jitter prevents thundering herd during provider outages.
	delay += time.Duration(rand.Int63n(int64(500 * time.Millisecond)))
	return delay
}

func (a *AlpacaConnector) markDroppedEvents(events []MarketEvent) {
	if len(events) == 0 {
		return
	}
	a.dropMu.Lock()
	for _, evt := range events {
		symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
		if symbol == "" {
			symbol = "_UNKNOWN_"
		}
		a.droppedBySymbol[symbol]++
	}
	a.dropMu.Unlock()
}

func (a *AlpacaConnector) markDroppedEventSymbol(symbol string) {
	key := strings.ToUpper(strings.TrimSpace(symbol))
	if key == "" {
		key = "_UNKNOWN_"
	}
	a.dropMu.Lock()
	a.droppedBySymbol[key]++
	a.dropMu.Unlock()
}
