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
	"time"

	"nhooyr.io/websocket"
)

type AlpacaConfig struct {
	StreamEndpoint string
	RESTEndpoint   string
	APIKey         string
	APISecret      string
	Universe       UniverseConfig
}

type AlpacaConnector struct {
	cfg       AlpacaConfig
	conn      *websocket.Conn
	client    *http.Client
	seq       int64
	events    chan MarketEvent
	errs      chan error
	closeOnce sync.Once
}

type alpacaStreamEvent struct {
	EventType string  `json:"T"`
	Symbol    string  `json:"S"`
	Price     float64 `json:"p"`
	Size      float64 `json:"s"`
	Timestamp string  `json:"t"`
	Bid       float64 `json:"bp"`
	Ask       float64 `json:"ap"`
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
	Symbol             string `json:"symbol"`
	Exchange           string `json:"exchange"`
	Tradable           bool   `json:"tradable"`
	Marginable         bool   `json:"marginable"`
	Status             string `json:"status"`
	Shortable          bool   `json:"shortable"`
	EasyToBorrow       bool   `json:"easy_to_borrow"`
	Fractionable       bool   `json:"fractionable"`
	MaintenanceMargin  int    `json:"maintenance_margin_requirement"`
}

func NewAlpacaConnector(seed int64, universeCfg UniverseConfig) *AlpacaConnector {
	_ = seed
	return NewAlpacaConnectorWithConfig(AlpacaConfig{
		StreamEndpoint: "wss://stream.data.alpaca.markets/v2/sip",
		RESTEndpoint:   "https://data.alpaca.markets",
		Universe:       universeCfg,
	})
}

func NewAlpacaConnectorDefault(seed int64) *AlpacaConnector {
	return NewAlpacaConnector(seed, UniverseConfig{SymbolMode: "all"})
}

func NewAlpacaConnectorWithConfig(cfg AlpacaConfig) *AlpacaConnector {
	if cfg.StreamEndpoint == "" {
		cfg.StreamEndpoint = "wss://stream.data.alpaca.markets/v2/sip"
	}
	if cfg.RESTEndpoint == "" {
		cfg.RESTEndpoint = "https://data.alpaca.markets"
	}
	return &AlpacaConnector{
		cfg:    cfg,
		client: &http.Client{Timeout: 15 * time.Second},
		events: make(chan MarketEvent, 2048),
		errs:   make(chan error, 64),
	}
}

func (a *AlpacaConnector) Name() string { return "alpaca" }

func (a *AlpacaConnector) Next(ctx context.Context) (MarketEvent, error) {
	if err := a.connectIfNeeded(ctx); err != nil {
		return MarketEvent{}, err
	}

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

	if err := a.auth(ctx); err != nil {
		return err
	}
	if err := a.subscribe(ctx); err != nil {
		return err
	}

	go a.readLoop()
	return nil
}

func (a *AlpacaConnector) auth(ctx context.Context) error {
	payload := map[string]string{
		"action": "auth",
		"key":    a.cfg.APIKey,
		"secret": a.cfg.APISecret,
	}
	return a.writeJSON(ctx, payload)
}

func (a *AlpacaConnector) subscribe(ctx context.Context) error {
	symbols := ResolveUniverse(a.cfg.Universe, defaultAlpacaUniverse())
	if strings.EqualFold(a.cfg.Universe.SymbolMode, "all") {
		symbols = []string{"*"}
	}

	payload := map[string]any{
		"action": "subscribe",
		"trades": symbols,
		"quotes": symbols,
	}
	return a.writeJSON(ctx, payload)
}

func (a *AlpacaConnector) writeJSON(ctx context.Context, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return a.conn.Write(ctx, websocket.MessageText, b)
}

func (a *AlpacaConnector) readLoop() {
	defer close(a.events)
	defer close(a.errs)

	for {
		_, msg, err := a.conn.Read(context.Background())
		if err != nil {
			a.errs <- fmt.Errorf("alpaca websocket read failed: %w", err)
			return
		}

		var events []alpacaStreamEvent
		if err := json.Unmarshal(msg, &events); err != nil {
			continue
		}

		for _, e := range events {
			me, ok := a.toMarketEvent(e)
			if !ok {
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
	if e.EventType != "t" && e.EventType != "q" {
		return MarketEvent{}, false
	}

	ts := time.Now().UTC()
	if parsed, err := time.Parse(time.RFC3339Nano, e.Timestamp); err == nil {
		ts = parsed.UTC()
	}

	a.seq++
	return MarketEvent{
		Symbol:     strings.ToUpper(strings.TrimSpace(e.Symbol)),
		Source:     a.Name(),
		EventTime:  ts.UnixMilli(),
		IngestTime: time.Now().UTC().UnixMilli(),
		Sequence:   a.seq,
		Price:      e.Price,
		Size:       e.Size,
		Bid:        e.Bid,
		Ask:        e.Ask,
		Quality:    "live",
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
			s.LatestPrice, _ = latestTrade["p"].(float64)
		}
		if dailyBar, ok := data["dailyBar"].(map[string]any); ok {
			s.Volume, _ = dailyBar["v"].(float64)
		}
		if latestQuote, ok := data["latestQuote"].(map[string]any); ok {
			s.Bid, _ = latestQuote["bp"].(float64)
			s.Ask, _ = latestQuote["ap"].(float64)
		}
		out[symbol] = s
	}
	return out, nil
}

func (a *AlpacaConnector) FetchAssets(ctx context.Context, status string) ([]AlpacaAsset, error) {
	u := strings.TrimRight(a.cfg.RESTEndpoint, "/") + "/v2/assets"
	if status != "" {
		u = u + "?status=" + url.QueryEscape(status)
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

func (a *AlpacaConnector) addAuthHeaders(req *http.Request) {
	req.Header.Set("APCA-API-KEY-ID", a.cfg.APIKey)
	req.Header.Set("APCA-API-SECRET-KEY", a.cfg.APISecret)
}

func (a *AlpacaConnector) Close() error {
	var outErr error
	a.closeOnce.Do(func() {
		if a.conn != nil {
			outErr = a.conn.Close(websocket.StatusNormalClosure, "closing")
		}
	})
	return outErr
}
