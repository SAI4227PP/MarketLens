package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"marketlens/data/storage"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type FinnhubConfig struct {
	RESTEndpoint   string
	APIToken       string
	RESTRequestsPerSec int
	RedisAddr      string
	RedisTTL       time.Duration
	PostgresDSN    string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
}

type FinnhubConnector struct {
	cfg            FinnhubConfig
	client         *http.Client
	seq            int64
	events         chan MarketEvent
	errs           chan error
	closeOnce      sync.Once
	closed         atomic.Bool
	store          storage.RecordStore
	cache          *redis.Client
	initErr        error
	runCtx         context.Context
	runCancel      context.CancelFunc
	restTicker     *time.Ticker
	metaMu         sync.RWMutex
	symbolMeta     map[string]finnhubSymbolMeta
	eventCount     int64
	droppedCount   int64
	reconnectCount int64
	restCallCount  int64
}

type finnhubSymbolMeta struct {
	InstrumentID string
	Exchange     string
	Currency     string
}

type FinnhubFinancialsReported struct {
	Data []map[string]any `json:"data"`
}

type FinnhubStockMetric struct {
	Metric map[string]any `json:"metric"`
}

type FinnhubCompanyProfile struct {
	Name      string  `json:"name"`
	Industry  string  `json:"finnhubIndustry"`
	Sector    string  `json:"gsector"`
	MarketCap float64 `json:"marketCapitalization"`
	WebURL    string  `json:"weburl"`
}

type FinnhubEarningsCalendar struct {
	EarningsCalendar []map[string]any `json:"earningsCalendar"`
}

type FinnhubRecommendationTrends []map[string]any
type FinnhubNewsItems []map[string]any

type FinnhubNewsSentiment struct {
	Symbol           string         `json:"symbol"`
	Sentiment        map[string]any `json:"sentiment"`
	SectorAverageBullishPercent float64 `json:"sectorAverageBullishPercent"`
}

type FinnhubInsiderTransactions struct {
	Data []map[string]any `json:"data"`
}

type FinnhubEconomicData struct {
	Data []map[string]any `json:"data"`
}

const finnhubExchange = "NASDAQ"
const finnhubCurrency = "USD"

func NewFinnhubConnector(seed int64, universeCfg UniverseConfig) *FinnhubConnector {
	_ = seed
	_ = universeCfg
	return NewFinnhubConnectorWithConfig(FinnhubConfig{
		RESTEndpoint:   "https://finnhub.io/api/v1",
		RESTRequestsPerSec: 10,
		RedisAddr:      "localhost:6379",
		RedisTTL:       6 * time.Hour,
		PostgresDSN:    "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable",
		ClickHouseEndpoint:  "http://localhost:8123",
		ClickHouseDatabase:  "market_data",
		ClickHouseRestTable: "rest_data",
	})
}

func NewFinnhubConnectorDefault(seed int64) *FinnhubConnector {
	return NewFinnhubConnector(seed, UniverseConfig{SymbolMode: "all"})
}

func NewFinnhubConnectorWithConfig(cfg FinnhubConfig) *FinnhubConnector {
	if cfg.RESTEndpoint == "" {
		cfg.RESTEndpoint = "https://finnhub.io/api/v1"
	}
	if cfg.RESTRequestsPerSec <= 0 {
		cfg.RESTRequestsPerSec = 10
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
	runCtx, runCancel := context.WithCancel(context.Background())
	interval := time.Second / time.Duration(cfg.RESTRequestsPerSec)
	if interval <= 0 {
		interval = 100 * time.Millisecond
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
			initErr = fmt.Errorf("finnhub postgres setup failed: %w", err)
		} else {
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("finnhub clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("finnhub postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	return &FinnhubConnector{
		cfg:            cfg,
		client:         &http.Client{Timeout: 15 * time.Second},
		events:         make(chan MarketEvent, 2048),
		errs:           make(chan error, 64),
		store:          composed,
		cache:          redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		initErr:        initErr,
		runCtx:         runCtx,
		runCancel:      runCancel,
		restTicker:     time.NewTicker(interval),
		symbolMeta:     map[string]finnhubSymbolMeta{},
	}
}

func (f *FinnhubConnector) Name() string { return "finnhub" }

func (f *FinnhubConnector) Next(ctx context.Context) (MarketEvent, error) {
	select {
	case <-ctx.Done():
		return MarketEvent{}, ctx.Err()
	default:
	}
	return MarketEvent{}, errors.New("finnhub realtime trade/quote/bar streaming is removed; use alpaca connector for realtime")
}

func (f *FinnhubConnector) FetchFinancialsReported(ctx context.Context, symbol, from, to string) (FinnhubFinancialsReported, error) {
	var out FinnhubFinancialsReported
	params := map[string]string{"symbol": strings.ToUpper(symbol)}
	if from != "" {
		params["from"] = from
	}
	if to != "" {
		params["to"] = to
	}
	err := f.getJSON(ctx, "/stock/financials-reported", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "fundamentals", "/stock/financials-reported", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubFinancialsReported{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchStockMetric(ctx context.Context, symbol string) (FinnhubStockMetric, error) {
	var out FinnhubStockMetric
	err := f.getJSON(ctx, "/stock/metric", map[string]string{"symbol": strings.ToUpper(symbol), "metric": "all"}, &out)
	if err == nil {
		if perr := f.persist(ctx, "fundamentals", "/stock/metric", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubStockMetric{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchCompanyProfile(ctx context.Context, symbol string) (FinnhubCompanyProfile, error) {
	var out FinnhubCompanyProfile
	err := f.getJSON(ctx, "/company/profile2", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "fundamentals", "/company/profile2", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubCompanyProfile{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchBasicFinancials(ctx context.Context, symbol string) (FinnhubStockMetric, error) {
	var out FinnhubStockMetric
	err := f.getJSON(ctx, "/company/basic-financials", map[string]string{"symbol": strings.ToUpper(symbol), "metric": "all"}, &out)
	if err == nil {
		if perr := f.persist(ctx, "fundamentals", "/company/basic-financials", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubStockMetric{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchEarningsCalendar(ctx context.Context, from, to, symbol string) (FinnhubEarningsCalendar, error) {
	var out FinnhubEarningsCalendar
	params := map[string]string{}
	if from != "" {
		params["from"] = from
	}
	if to != "" {
		params["to"] = to
	}
	if symbol != "" {
		params["symbol"] = strings.ToUpper(symbol)
	}
	err := f.getJSON(ctx, "/calendar/earnings", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "earnings", "/calendar/earnings", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubEarningsCalendar{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchStockEarnings(ctx context.Context, symbol string) ([]map[string]any, error) {
	var out []map[string]any
	err := f.getJSON(ctx, "/stock/earnings", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "earnings", "/stock/earnings", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchEarningsEstimate(ctx context.Context, symbol string) ([]map[string]any, error) {
	var out []map[string]any
	err := f.getJSON(ctx, "/stock/earnings-estimate", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "earnings", "/stock/earnings-estimate", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchRecommendation(ctx context.Context, symbol string) (FinnhubRecommendationTrends, error) {
	var out FinnhubRecommendationTrends
	err := f.getJSON(ctx, "/stock/recommendation", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "analyst", "/stock/recommendation", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchPriceTarget(ctx context.Context, symbol string) (map[string]any, error) {
	var out map[string]any
	err := f.getJSON(ctx, "/stock/price-target", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "analyst", "/stock/price-target", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchNews(ctx context.Context, category string, minID string) (FinnhubNewsItems, error) {
	var out FinnhubNewsItems
	params := map[string]string{}
	if category != "" {
		params["category"] = category
	}
	if minID != "" {
		params["minId"] = minID
	}
	err := f.getJSON(ctx, "/news", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "news", "/news", category, out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchCompanyNews(ctx context.Context, symbol, from, to string) (FinnhubNewsItems, error) {
	var out FinnhubNewsItems
	params := map[string]string{
		"symbol": strings.ToUpper(symbol),
		"from":   from,
		"to":     to,
	}
	err := f.getJSON(ctx, "/company-news", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "news", "/company-news", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchNewsSentiment(ctx context.Context, symbol string) (FinnhubNewsSentiment, error) {
	var out FinnhubNewsSentiment
	err := f.getJSON(ctx, "/news-sentiment", map[string]string{"symbol": strings.ToUpper(symbol)}, &out)
	if err == nil {
		if perr := f.persist(ctx, "news", "/news-sentiment", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubNewsSentiment{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchInsiderTransactions(ctx context.Context, symbol, from, to string) (FinnhubInsiderTransactions, error) {
	var out FinnhubInsiderTransactions
	params := map[string]string{"symbol": strings.ToUpper(symbol)}
	if from != "" {
		params["from"] = from
	}
	if to != "" {
		params["to"] = to
	}
	err := f.getJSON(ctx, "/stock/insider-transactions", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "insider", "/stock/insider-transactions", strings.ToUpper(symbol), out); perr != nil {
			return FinnhubInsiderTransactions{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchInsiderSentiment(ctx context.Context, symbol, from, to string) (map[string]any, error) {
	var out map[string]any
	params := map[string]string{"symbol": strings.ToUpper(symbol)}
	if from != "" {
		params["from"] = from
	}
	if to != "" {
		params["to"] = to
	}
	err := f.getJSON(ctx, "/stock/insider-sentiment", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "insider", "/stock/insider-sentiment", strings.ToUpper(symbol), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) FetchEconomic(ctx context.Context, code string) (FinnhubEconomicData, error) {
	var out FinnhubEconomicData
	params := map[string]string{}
	if code != "" {
		params["code"] = code
	}
	err := f.getJSON(ctx, "/economic", params, &out)
	if err == nil {
		if perr := f.persist(ctx, "economic", "/economic", code, out); perr != nil {
			return FinnhubEconomicData{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) getJSON(ctx context.Context, path string, params map[string]string, out any) error {
	if f.cfg.APIToken == "" {
		return errors.New("finnhub api token missing")
	}
	cacheKey := f.cacheKey(path, params)
	if f.cache != nil {
		if cached, err := f.cache.Get(ctx, cacheKey).Bytes(); err == nil && len(cached) > 0 {
			if err := json.Unmarshal(cached, out); err == nil {
				return nil
			}
		}
	}

	base := strings.TrimRight(f.cfg.RESTEndpoint, "/")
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
	q.Set("token", f.cfg.APIToken)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	if err := f.waitForREST(ctx); err != nil {
		return err
	}
	atomic.AddInt64(&f.restCallCount, 1)

	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("finnhub request failed path=%s status=%d", path, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return err
	}
	if f.cache != nil && len(body) > 0 {
		_ = f.cache.Set(ctx, cacheKey, body, f.cfg.RedisTTL).Err()
	}
	return nil
}

func (f *FinnhubConnector) emitErr(err error) {
	select {
	case f.errs <- err:
	default:
	}
}

func (f *FinnhubConnector) waitForREST(ctx context.Context) error {
	if f.restTicker == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.runCtx.Done():
		return f.runCtx.Err()
	case <-f.restTicker.C:
		return nil
	}
}

func (f *FinnhubConnector) lookupSymbolMeta(symbol string) finnhubSymbolMeta {
	f.metaMu.RLock()
	defer f.metaMu.RUnlock()
	return f.symbolMeta[strings.ToUpper(strings.TrimSpace(symbol))]
}

func (f *FinnhubConnector) Metrics() map[string]int64 {
	return map[string]int64{
		"events_total":     atomic.LoadInt64(&f.eventCount),
		"events_dropped":   atomic.LoadInt64(&f.droppedCount),
		"reconnects_total": atomic.LoadInt64(&f.reconnectCount),
		"rest_calls_total": atomic.LoadInt64(&f.restCallCount),
		"last_sequence":    atomic.LoadInt64(&f.seq),
	}
}

func (f *FinnhubConnector) Close() error {
	var outErr error
	f.closeOnce.Do(func() {
		f.closed.Store(true)
		if f.runCancel != nil {
			f.runCancel()
		}
		if f.restTicker != nil {
			f.restTicker.Stop()
		}
		if f.store != nil {
			_ = f.store.Close()
		}
		if f.cache != nil {
			_ = f.cache.Close()
		}
	})
	return outErr
}

func (f *FinnhubConnector) cacheKey(path string, params map[string]string) string {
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
		return "md:req:v1:finnhub:" + path
	}
	return "md:req:v1:finnhub:" + path + "?" + encoded
}

func (f *FinnhubConnector) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if f.initErr != nil {
		return f.initErr
	}
	if f.store == nil {
		return errors.New("finnhub store is not initialized")
	}
	normalizedSymbol := strings.ToUpper(strings.TrimSpace(symbol))
	meta := f.lookupSymbolMeta(normalizedSymbol)
	exchange := meta.Exchange
	if exchange == "" {
		exchange = finnhubExchange
	}
	currency := meta.Currency
	if currency == "" {
		currency = finnhubCurrency
	}
	enriched := map[string]any{
		"exchange": exchange,
		"currency": currency,
		"payload":  payload,
	}
	raw, err := json.Marshal(enriched)
	if err != nil {
		return err
	}
	return f.store.Save(ctx, storage.MarketDataRecord{
		Provider: "finnhub",
		Category: category,
		Endpoint: endpoint,
		Symbol:   normalizedSymbol,
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}
