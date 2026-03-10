package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	RedisAddr           string
	RedisTTL            time.Duration
	PostgresDSN         string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
	PollInterval        time.Duration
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
}

type NSEQuote map[string]any
type NSETradeInfo map[string]any
type NSEMarketStatus map[string]any
type NSEAllIndices map[string]any
type NSEIndexConstituents map[string]any
type NSEHolidayMaster map[string]any

const nseExchange = "NSE"
const nseCurrency = "INR"

const (
	nsePerRequestTimeout = 5 * time.Second
	nseSymbolCallDelay   = 200 * time.Millisecond
	nseDefaultPollIndex  = "NIFTY 50"
)

func NewNSEConnector(seed int64, universeCfg UniverseConfig) *NSEConnector {
	_ = seed
	return NewNSEConnectorWithConfig(NSEConfig{
		BaseURL:             "https://www.nseindia.com/api",
		Universe:            universeCfg,
		MaxSymbols:          50,
		RedisAddr:           "localhost:6379",
		RedisTTL:            6 * time.Hour,
		PostgresDSN:         "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable",
		ClickHouseEndpoint:  "http://localhost:8123",
		ClickHouseDatabase:  "market_data",
		ClickHouseRestTable: "rest_data",
		PollInterval:        5 * time.Second,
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
		cfg.MaxSymbols = 50
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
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
		} else {
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("nse clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("nse postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	return &NSEConnector{
		cfg:     cfg,
		client:  newNSEHTTPClient(10 * time.Second),
		events:  make(chan MarketEvent, 2048),
		errs:    make(chan error, 64),
		store:   composed,
		cache:   redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		initErr: initErr,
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
	symbols, err := n.buildSubscriptionUniverse(context.Background())
	if err != nil {
		n.emitErr(err)
		return
	}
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

	for !n.closed.Load() {
		// Prefer single-shot index snapshot to reduce request fan-out.
		batchCtx, batchCancel := context.WithTimeout(context.Background(), nsePerRequestTimeout)
		indexName, payload, prices, err := n.fetchIndexSnapshot(batchCtx, nseDefaultPollIndex, symbolSet)
		batchCancel()
		if err == nil && len(prices) > 0 {
			for _, symbol := range symbols {
				if n.closed.Load() {
					return
				}
				price, ok := prices[symbol]
				if !ok || price <= 0 {
					continue
				}
				event, ok := n.toMarketEvent(symbol, price)
				if !ok {
					continue
				}
				select {
				case n.events <- event:
				default:
				}
				if perr := n.persistWithCategory(context.Background(), "quote", "/ws/quote", event.Symbol, StrictMarketPayload(event, nil)); perr != nil {
					n.emitErr(perr)
				}
			}
			if err := n.persistWithCategory(context.Background(), "quote", "/equity-stockIndices", indexName, payload); err != nil {
				n.emitErr(err)
			}
		} else {
			// Fallback path: symbol-level calls with timeout and pacing.
			for _, symbol := range symbols {
				if n.closed.Load() {
					return
				}

				reqCtx, cancel := context.WithTimeout(context.Background(), nsePerRequestTimeout)
				quote, qerr := n.fetchQuote(reqCtx, symbol)
				cancel()
				if qerr != nil {
					n.emitErr(qerr)
					time.Sleep(nseSymbolCallDelay)
					continue
				}

				price, ok := lastPriceFromNSEQuote(quote)
				if !ok {
					n.emitErr(fmt.Errorf("nse lastPrice missing or invalid for symbol=%s", strings.ToUpper(symbol)))
					time.Sleep(nseSymbolCallDelay)
					continue
				}

				event, ok := n.toMarketEvent(symbol, price)
				if ok {
					select {
					case n.events <- event:
					default:
					}
					if perr := n.persistWithCategory(context.Background(), "quote", "/ws/quote", event.Symbol, StrictMarketPayload(event, quote)); perr != nil {
						n.emitErr(perr)
					}
				}

				if err := n.persist(context.Background(), "/quote-equity", symbol, StrictMarketPayload(event, quote)); err != nil {
					n.emitErr(err)
				}
				time.Sleep(nseSymbolCallDelay)
			}
		}

		<-ticker.C
	}
}

func (n *NSEConnector) buildSubscriptionUniverse(ctx context.Context) ([]string, error) {
	loadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	rows, err := loadSecurityMasterUniverse(loadCtx, n.cfg.PostgresDSN, []string{"NSE", "BSE"}, n.cfg.MaxSymbols)
	if err != nil {
		return nil, err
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
	}
	symbols := ResolveUniverseFromMaster(n.cfg.Universe, masterUniverse)
	if len(symbols) > n.cfg.MaxSymbols {
		symbols = symbols[:n.cfg.MaxSymbols]
	}
	return symbols, nil
}

func (n *NSEConnector) fetchQuote(ctx context.Context, symbol string) (NSEQuote, error) {
	var out NSEQuote
	if err := n.getJSON(ctx, "/quote-equity", map[string]string{
		"symbol": strings.ToUpper(strings.TrimSpace(symbol)),
	}, &out); err != nil {
		return out, err
	}
	if price, ok := lastPriceFromNSEQuote(out); !ok || price <= 0 {
		return nil, fmt.Errorf("nse lastPrice missing or invalid for symbol=%s", strings.ToUpper(symbol))
	}
	return out, nil
}

func (n *NSEConnector) FetchQuote(ctx context.Context, symbol string) (NSEQuote, error) {
	var out NSEQuote
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	err := n.getJSONCached(ctx, "/quote-equity", map[string]string{"symbol": normalized}, &out)
	if err == nil {
		price, ok := lastPriceFromNSEQuote(out)
		var evt MarketEvent
		if ok {
			evt, _ = n.toMarketEvent(normalized, price)
		} else {
			nowMs := time.Now().UTC().UnixMilli()
			evt = MarketEvent{
				Symbol:     normalized,
				Source:     n.Name(),
				Exchange:   nseExchange,
				Currency:   nseCurrency,
				EventType:  "q",
				EventTime:  nowMs,
				IngestTime: nowMs,
				Sequence:   atomic.AddInt64(&n.seq, 1),
				Price:      0,
				Size:       0,
				Bid:        0,
				Ask:        0,
				Quality:    "snapshot",
			}
		}
		if perr := n.persistWithCategory(ctx, "quote", "/quote-equity", normalized, StrictMarketPayload(evt, out)); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (n *NSEConnector) FetchQuoteTradeInfo(ctx context.Context, symbol string) (NSETradeInfo, error) {
	var out NSETradeInfo
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	err := n.getJSONCached(ctx, "/quote-equity", map[string]string{
		"symbol":  normalized,
		"section": "trade_info",
	}, &out)
	if err == nil {
		// Trade-info endpoint does not include full tick fields; keep strict schema with missing numeric values as zero.
		evt := MarketEvent{
			Symbol:     normalized,
			Source:     n.Name(),
			Exchange:   nseExchange,
			Currency:   nseCurrency,
			EventType:  "q",
			EventTime:  time.Now().UTC().UnixMilli(),
			IngestTime: time.Now().UTC().UnixMilli(),
			Sequence:   atomic.AddInt64(&n.seq, 1),
			Price:      0,
			Size:       0,
			Bid:        0,
			Ask:        0,
			Quality:    "snapshot",
		}
		if perr := n.persistWithCategory(ctx, "quote", "/quote-equity?section=trade_info", normalized, StrictMarketPayload(evt, out)); perr != nil {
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

func (n *NSEConnector) fetchIndexSnapshot(
	ctx context.Context,
	index string,
	symbols map[string]struct{},
) (string, NSEIndexConstituents, map[string]float64, error) {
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

	prices := make(map[string]float64, len(rows))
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
		prices[symbol] = price
	}
	return indexName, out, prices, nil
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
	if err := n.warmupSession(ctx); err != nil {
		return nil, err
	}

	retryReq, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, err
	}
	n.setNSEHeaders(retryReq)
	return n.client.Do(retryReq)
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
		return fmt.Errorf("nse session warmup failed status=%d", resp.StatusCode)
	}
	return nil
}

func (n *NSEConnector) setNSEHeaders(req *http.Request) {
	req.Header.Set("User-Agent", "Mozilla/5.0")
	req.Header.Set("Accept", "application/json,text/plain,*/*")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Referer", "https://www.nseindia.com")
	req.Header.Set("Connection", "keep-alive")
}

func (n *NSEConnector) toMarketEvent(symbol string, price float64) (MarketEvent, bool) {
	if strings.TrimSpace(symbol) == "" || price <= 0 {
		return MarketEvent{}, false
	}
	seq := atomic.AddInt64(&n.seq, 1)
	nowMs := time.Now().UTC().UnixMilli()

	return MarketEvent{
		Symbol:     strings.ToUpper(symbol),
		Source:     n.Name(),
		Exchange:   nseExchange,
		Currency:   nseCurrency,
		EventType:  "q",
		EventTime:  nowMs,
		IngestTime: nowMs,
		Sequence:   seq,
		Price:      price,
		Size:       0,
		Bid:        0,
		Ask:        0,
		Quality:    "snapshot",
	}, true
}

func lastPriceFromNSEQuote(quote NSEQuote) (float64, bool) {
	priceInfo, ok := quote["priceInfo"].(map[string]any)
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

func (n *NSEConnector) emitErr(err error) {
	select {
	case n.errs <- err:
	default:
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
	return n.persistWithCategory(ctx, "quote", endpoint, symbol, payload)
}

func (n *NSEConnector) persistWithCategory(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if n.initErr != nil {
		return n.initErr
	}
	if n.store == nil {
		return errors.New("nse store is not initialized")
	}
	enriched := map[string]any{
		"exchange": nseExchange,
		"currency": nseCurrency,
		"payload":  payload,
	}
	raw, err := json.Marshal(enriched)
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

func defaultNSEUniverse() []string {
	return []string{
		"RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "SBIN", "HINDUNILVR", "ITC", "LT", "BAJFINANCE",
		"BHARTIARTL", "ASIANPAINT", "KOTAKBANK", "HCLTECH", "MARUTI", "SUNPHARMA", "AXISBANK", "WIPRO", "ONGC", "NTPC",
		"POWERGRID", "TATAMOTORS", "TATASTEEL", "M&M", "ULTRACEMCO", "NESTLEIND", "ADANIPORTS", "COALINDIA", "HINDALCO", "GRASIM",
	}
}
