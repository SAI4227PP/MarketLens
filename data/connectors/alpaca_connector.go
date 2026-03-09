package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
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
		Universe:            universeCfg,
		MaxSymbols:          50,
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
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = 50
	}
	return &AlpacaConnector{
		cfg:            cfg,
		client:         &http.Client{Timeout: 15 * time.Second},
		events:         make(chan MarketEvent, 2048),
		errs:           make(chan error, 64),
		reconnectDelay: 3 * time.Second,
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
		"action":      "subscribe",
		"trades":      symbols,
		"quotes":      symbols,
		"bars":        symbols,
		"updatedBars": symbols,
		"dailyBars":   symbols,
		"statuses":    symbols,
		"lulds":       symbols,
		"corrections": symbols,
		"cancelErrors": symbols,
	}
	return a.writeJSON(ctx, conn, payload)
}

func (a *AlpacaConnector) buildSubscriptionUniverse(ctx context.Context) ([]string, error) {
	if !strings.EqualFold(a.cfg.Universe.SymbolMode, "all") && len(a.cfg.Universe.Symbols) > 0 {
		return ResolveUniverse(a.cfg.Universe, defaultAlpacaUniverse()), nil
	}

	assets, err := a.FetchAssets(ctx, "active")
	if err != nil {
		return nil, fmt.Errorf("load symbol universe from assets failed: %w", err)
	}

	allowedExchanges := map[string]struct{}{
		"NASDAQ": {},
		"NYSE":   {},
	}

	candidates := make([]string, 0, len(assets))
	for _, asset := range assets {
		if !asset.Tradable || !strings.EqualFold(asset.Status, "active") {
			continue
		}
		if _, ok := allowedExchanges[strings.ToUpper(asset.Exchange)]; !ok {
			continue
		}
		candidates = append(candidates, strings.ToUpper(strings.TrimSpace(asset.Symbol)))
	}

	if len(candidates) == 0 {
		return ResolveUniverse(a.cfg.Universe, defaultAlpacaUniverse()), nil
	}

	priority := map[string]int{}
	for idx, s := range defaultAlpacaUniverse() {
		priority[s] = idx
	}

	sort.Slice(candidates, func(i, j int) bool {
		ri, iok := priority[candidates[i]]
		rj, jok := priority[candidates[j]]
		if iok && jok {
			return ri < rj
		}
		if iok {
			return true
		}
		if jok {
			return false
		}
		return candidates[i] < candidates[j]
	})

	seen := map[string]struct{}{}
	filtered := make([]string, 0, len(candidates))
	for _, s := range candidates {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		filtered = append(filtered, s)
	}

	if len(a.cfg.Universe.UniverseFilters.ExcludeSymbols) > 0 {
		excluded := map[string]struct{}{}
		for _, s := range a.cfg.Universe.UniverseFilters.ExcludeSymbols {
			excluded[strings.ToUpper(strings.TrimSpace(s))] = struct{}{}
		}
		next := filtered[:0]
		for _, s := range filtered {
			if _, drop := excluded[s]; !drop {
				next = append(next, s)
			}
		}
		filtered = next
	}

	limit := a.cfg.MaxSymbols
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}

	if len(filtered) == 0 {
		return ResolveUniverse(a.cfg.Universe, defaultAlpacaUniverse()), nil
	}
	return filtered, nil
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
		conn := a.currentConn()
		if conn == nil {
			if err := a.connectIfNeeded(context.Background()); err != nil {
				a.emitErr(err)
				time.Sleep(a.reconnectDelay)
			}
			continue
		}

		_, msg, err := conn.Read(context.Background())
		if err != nil {
			a.resetConn(conn)
			time.Sleep(a.reconnectDelay)
			continue
		}

		a.handleMessage(msg)
	}
}

func (a *AlpacaConnector) heartbeatLoop(conn *websocket.Conn) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for !a.closed.Load() {
		<-ticker.C
		if a.currentConn() != conn {
			return
		}
		pingCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := conn.Ping(pingCtx)
		cancel()
		if err != nil {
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
			select {
			case a.events <- me:
			default:
			}
		}
	}
}

func (a *AlpacaConnector) toMarketEvent(e alpacaStreamEvent) (MarketEvent, bool) {
	if e.Symbol == "" {
		return MarketEvent{}, false
	}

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

	return MarketEvent{
		Symbol:     strings.ToUpper(strings.TrimSpace(e.Symbol)),
		Source:     a.Name(),
		Exchange:   "NASDAQ",
		Currency:   "USD",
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
		symbols = ResolveUniverse(a.cfg.Universe, defaultAlpacaUniverse())
	}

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

	out := make(map[string]AlpacaSnapshot, len(raw))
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
	return out, nil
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

func (a *AlpacaConnector) Close() error {
	var outErr error
	a.closeOnce.Do(func() {
		a.closed.Store(true)
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.conn != nil {
			outErr = a.conn.Close(websocket.StatusNormalClosure, "closing")
			a.conn = nil
		}
	})
	return outErr
}
