package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nhooyr.io/websocket"
)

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
	Universe            UniverseConfig
	MaxSymbols          int
}

type AlpacaConnector struct {
	cfg            AlpacaConfig
	client         *http.Client
	conn           *websocket.Conn
	mu             sync.Mutex
	seq            int64
	events         chan MarketEvent
	errs           chan error
	readOnce       sync.Once
	closeOnce      sync.Once
	closed         atomic.Bool
	reconnectDelay time.Duration
	runCtx         context.Context
	runCancel      context.CancelFunc
	restTicker     *time.Ticker
	metaMu         sync.RWMutex
	symbolMeta     map[string]alpacaSymbolMeta
	universeMu     sync.RWMutex
	wsUniverse     []string
	snapshotUniverse []string
	eventCount     int64
	droppedCount   int64
	reconnectCount int64
	restCallCount  int64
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
	Ask       float64 `json:"ap"`
	Open      float64 `json:"o"`
	High      float64 `json:"h"`
	Low       float64 `json:"l"`
	Close     float64 `json:"c"`
	Volume    float64 `json:"v"`
}

type AlpacaBar struct {
	Time   string  `json:"t"`
	Open   float64 `json:"o"`
	High   float64 `json:"h"`
	Low    float64 `json:"l"`
	Close  float64 `json:"c"`
	Volume float64 `json:"v"`
}

type AlpacaSnapshot struct {
	Symbol      string  `json:"symbol"`
	LatestPrice float64 `json:"latestPrice"`
	Volume      float64 `json:"volume"`
	Bid         float64 `json:"bid"`
	Ask         float64 `json:"ask"`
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
		Universe:            universeCfg,
		MaxSymbols:          300,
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
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = 300
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	interval := time.Second / time.Duration(cfg.RESTRequestsPerSec)
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	return &AlpacaConnector{
		cfg:            cfg,
		client:         &http.Client{Timeout: 15 * time.Second},
		events:         make(chan MarketEvent, 8192),
		errs:           make(chan error, 64),
		reconnectDelay: 3 * time.Second,
		runCtx:         runCtx,
		runCancel:      runCancel,
		restTicker:     time.NewTicker(interval),
		symbolMeta:     map[string]alpacaSymbolMeta{},
		wsUniverse:     []string{},
		snapshotUniverse: []string{},
	}
}

func (a *AlpacaConnector) Name() string { return "alpaca" }

func (a *AlpacaConnector) Next(ctx context.Context) (MarketEvent, error) {
	if err := a.connectIfNeeded(ctx); err != nil {
		return MarketEvent{}, err
	}
	a.readOnce.Do(func() { go a.readLoop() })

	select {
	case <-ctx.Done():
		return MarketEvent{}, ctx.Err()
	case err := <-a.errs:
		return MarketEvent{}, err
	case evt := <-a.events:
		return evt, nil
	}
}

func (a *AlpacaConnector) connectIfNeeded(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed.Load() {
		return errors.New("alpaca connector is closed")
	}
	if a.conn != nil {
		return nil
	}
	if a.cfg.APIKey == "" || a.cfg.APISecret == "" {
		return errors.New("alpaca api credentials missing")
	}

	conn, _, err := websocket.Dial(ctx, a.cfg.StreamEndpoint, nil)
	if err != nil {
		return fmt.Errorf("alpaca websocket dial failed: %w", err)
	}
	a.conn = conn

	if err := a.auth(ctx, conn); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "auth failed")
		a.conn = nil
		return err
	}
	if err := a.subscribe(ctx, conn); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "subscribe failed")
		a.conn = nil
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
	return a.writeJSON(ctx, conn, payload)
}

func (a *AlpacaConnector) subscribe(ctx context.Context, conn *websocket.Conn) error {
	symbols, err := a.buildSubscriptionUniverse(ctx)
	if err != nil {
		return err
	}

	payload := map[string]any{
		"action": "subscribe",
	}
	for _, ch := range normalizeAlpacaStreamChannels(a.cfg.StreamChannels) {
		payload[ch] = symbols
	}
	return a.writeJSON(ctx, conn, payload)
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
	if len(a.wsUniverse) > 0 || len(a.snapshotUniverse) > 0 {
		ws := append([]string(nil), a.wsUniverse...)
		sn := append([]string(nil), a.snapshotUniverse...)
		a.universeMu.RUnlock()
		return ws, sn, nil
	}
	a.universeMu.RUnlock()

	a.universeMu.Lock()
	defer a.universeMu.Unlock()
	if len(a.wsUniverse) > 0 || len(a.snapshotUniverse) > 0 {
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
	} else {
		loadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		rows, err := loadSecurityMasterUniverse(loadCtx, a.cfg.PostgresDSN, []string{"NASDAQ", "NYSE", "AMEX", "ARCA"}, a.cfg.MaxSymbols)
		if err != nil {
			return nil, nil, err
		}
		masterUniverse := make([]string, 0, len(rows))
		seen := map[string]struct{}{}
		for _, row := range rows {
			symbol := subscriptionSymbolForProvider(row)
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
			return nil, nil, errors.New("empty alpaca subscription universe from security master")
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
		if m, ok := meta[sym]; ok {
			a.symbolMeta[sym] = m
		}
	}
	a.metaMu.Unlock()

	a.wsUniverse = wsSymbols
	a.snapshotUniverse = snapshotSymbols
	return append([]string(nil), wsSymbols...), append([]string(nil), snapshotSymbols...), nil
}

func (a *AlpacaConnector) writeJSON(ctx context.Context, conn *websocket.Conn, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, b)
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
				if !sleepWithContext(a.runCtx, a.reconnectDelay) {
					return
				}
			}
			continue
		}

		_, msg, err := conn.Read(a.runCtx)
		if err != nil {
			atomic.AddInt64(&a.reconnectCount, 1)
			a.resetConn(conn)
			if !sleepWithContext(a.runCtx, a.reconnectDelay) {
				return
			}
			continue
		}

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
		err := conn.Ping(pingCtx)
		cancel()
		if err != nil {
			atomic.AddInt64(&a.reconnectCount, 1)
			a.resetConn(conn)
			return
		}
	}
}

func (a *AlpacaConnector) handleMessage(msg []byte) {
	var events []alpacaStreamEvent
	if err := json.Unmarshal(msg, &events); err != nil {
		var single alpacaStreamEvent
		if err := json.Unmarshal(msg, &single); err != nil {
			return
		}
		events = []alpacaStreamEvent{single}
	}

	for _, e := range events {
		switch e.EventType {
		case "success", "subscription":
			continue
		case "error":
			a.emitErr(fmt.Errorf("alpaca stream error: %s", e.Msg))
			continue
		default:
			me, ok := a.toMarketEvent(e)
			if !ok {
				a.emitErr(fmt.Errorf("alpaca unknown/unhandled event type=%s", e.EventType))
				continue
			}
			atomic.AddInt64(&a.eventCount, 1)
			select {
			case a.events <- me:
			default:
				atomic.AddInt64(&a.droppedCount, 1)
			}
		}
	}
}

func (a *AlpacaConnector) toMarketEvent(e alpacaStreamEvent) (MarketEvent, bool) {
	if e.Symbol == "" {
		return MarketEvent{}, false
	}
	symbol := strings.ToUpper(strings.TrimSpace(e.Symbol))

	ts := time.Now().UTC()
	if parsed, err := time.Parse(time.RFC3339Nano, e.Timestamp); err == nil {
		ts = parsed.UTC()
	}

	seq := atomic.AddInt64(&a.seq, 1)

	price := e.Price
	size := e.Size
	switch e.EventType {
	case "q":
		if price <= 0 && e.Bid > 0 && e.Ask > 0 && e.Ask > e.Bid {
			price = (e.Bid + e.Ask) / 2.0
		}
	case "b", "u", "d":
		if e.Close > 0 {
			price = e.Close
		}
		if e.Volume > 0 {
			size = e.Volume
		}
	}

	meta := a.lookupSymbolMeta(symbol)
	exchange := meta.Exchange
	if exchange == "" {
		exchange = "XNAS"
	}
	currency := meta.Currency
	if currency == "" {
		currency = "USD"
	}

	return MarketEvent{
		InstrumentID: meta.InstrumentID,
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
		Bid:        e.Bid,
		Ask:        e.Ask,
		Quality:    qualityForEventType(e.EventType),
	}, true
}

func (a *AlpacaConnector) FetchHistoricalBars(ctx context.Context, symbol, timeframe, start, end string, limit int) ([]AlpacaBar, error) {
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	if timeframe == "" {
		timeframe = "1Min"
	}
	if limit <= 0 {
		limit = 1000
	}

	u, err := url.Parse(fmt.Sprintf("%s/v2/stocks/%s/bars", strings.TrimRight(a.cfg.RESTEndpoint, "/"), strings.ToUpper(symbol)))
	if err != nil {
		return nil, err
	}

	q := u.Query()
	q.Set("timeframe", timeframe)
	q.Set("limit", fmt.Sprintf("%d", limit))
	if start != "" {
		q.Set("start", start)
	}
	if end != "" {
		q.Set("end", end)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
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
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("alpaca bars request failed: status=%d", resp.StatusCode)
	}

	var payload struct {
		Bars []AlpacaBar `json:"bars"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Bars, nil
}

func (a *AlpacaConnector) FetchSnapshots(ctx context.Context, symbols []string) (map[string]AlpacaSnapshot, error) {
	if len(symbols) == 0 {
		wsSymbols, snSymbols, err := a.resolveHybridUniverses(ctx)
		if err != nil {
			return nil, err
		}
		symbols = append(wsSymbols, snSymbols...)
	}

	const maxSnapshotBatch = 50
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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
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
	case "t", "q", "b", "u", "d", "s", "l", "x", "c":
		return "live"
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
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.conn == conn {
		_ = a.conn.Close(websocket.StatusInternalError, "reconnect")
		a.conn = nil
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

func (a *AlpacaConnector) lookupSymbolMeta(symbol string) alpacaSymbolMeta {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.symbolMeta[strings.ToUpper(strings.TrimSpace(symbol))]
}

func (a *AlpacaConnector) Metrics() map[string]int64 {
	return map[string]int64{
		"events_total":       atomic.LoadInt64(&a.eventCount),
		"events_dropped":     atomic.LoadInt64(&a.droppedCount),
		"reconnects_total":   atomic.LoadInt64(&a.reconnectCount),
		"rest_calls_total":   atomic.LoadInt64(&a.restCallCount),
		"last_sequence":      atomic.LoadInt64(&a.seq),
	}
}

func (a *AlpacaConnector) Close() error {
	var outErr error
	a.closeOnce.Do(func() {
		a.closed.Store(true)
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
		"trades":    "trades",
		"quotes":    "quotes",
		"bars":      "bars",
		"dailybars": "dailyBars",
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
