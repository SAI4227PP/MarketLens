package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"marketlens/data/storage"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nhooyr.io/websocket"
)

type FinnhubConfig struct {
	StreamEndpoint string
	RESTEndpoint   string
	APIToken       string
	Universe       UniverseConfig
	MaxSymbols     int
	PersistWorkers int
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
	conn           *websocket.Conn
	mu             sync.Mutex
	seq            int64
	events         chan MarketEvent
	errs           chan error
	readOnce       sync.Once
	persistOnce    sync.Once
	closeOnce      sync.Once
	closed         atomic.Bool
	reconnectDelay time.Duration
	store          storage.RecordStore
	initErr        error
	persistWorkers int
	persistTasks   chan finnhubPersistTask
	persistDone    chan struct{}
}

type finnhubPersistTask struct {
	category string
	endpoint string
	symbol   string
	payload  any
}

type finnhubTradeEnvelope struct {
	Type string         `json:"type"`
	Data []finnhubTrade `json:"data"`
}

type finnhubTrade struct {
	Symbol      string  `json:"s"`
	Price       float64 `json:"p"`
	Volume      float64 `json:"v"`
	TimestampMs int64   `json:"t"`
	Exchange    string  `json:"x"`
}

type FinnhubQuote struct {
	Exchange      string  `json:"exchange,omitempty"`
	Currency      string  `json:"currency,omitempty"`
	CurrentPrice  float64 `json:"c"`
	DayHigh       float64 `json:"h"`
	DayLow        float64 `json:"l"`
	OpenPrice     float64 `json:"o"`
	PreviousClose float64 `json:"pc"`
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
	return NewFinnhubConnectorWithConfig(FinnhubConfig{
		StreamEndpoint: "wss://ws.finnhub.io",
		RESTEndpoint:   "https://finnhub.io/api/v1",
		Universe:       universeCfg,
		MaxSymbols:     50,
		PersistWorkers: 4,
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
	if cfg.StreamEndpoint == "" {
		cfg.StreamEndpoint = "wss://ws.finnhub.io"
	}
	if cfg.RESTEndpoint == "" {
		cfg.RESTEndpoint = "https://finnhub.io/api/v1"
	}
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = 50
	}
	if cfg.PersistWorkers <= 0 {
		cfg.PersistWorkers = 4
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
		reconnectDelay: 3 * time.Second,
		store:          composed,
		initErr:        initErr,
		persistWorkers: cfg.PersistWorkers,
		persistTasks:   make(chan finnhubPersistTask, 4096),
		persistDone:    make(chan struct{}),
	}
}

func (f *FinnhubConnector) Name() string { return "finnhub" }

func (f *FinnhubConnector) Next(ctx context.Context) (MarketEvent, error) {
	if err := f.connectIfNeeded(ctx); err != nil {
		return MarketEvent{}, err
	}
	f.persistOnce.Do(func() {
		for i := 0; i < f.persistWorkers; i++ {
			go f.persistWorker()
		}
	})
	f.readOnce.Do(func() { go f.readLoop() })

	select {
	case <-ctx.Done():
		return MarketEvent{}, ctx.Err()
	case err := <-f.errs:
		return MarketEvent{}, err
	case evt := <-f.events:
		return evt, nil
	}
}

func (f *FinnhubConnector) connectIfNeeded(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.closed.Load() {
		return errors.New("finnhub connector is closed")
	}
	if f.conn != nil {
		return nil
	}
	if f.cfg.APIToken == "" {
		return errors.New("finnhub api token missing")
	}

	u, err := url.Parse(f.cfg.StreamEndpoint)
	if err != nil {
		return fmt.Errorf("invalid finnhub stream endpoint: %w", err)
	}
	q := u.Query()
	q.Set("token", f.cfg.APIToken)
	u.RawQuery = q.Encode()

	conn, _, err := websocket.Dial(ctx, u.String(), nil)
	if err != nil {
		return fmt.Errorf("finnhub websocket dial failed: %w", err)
	}
	f.conn = conn

	if err := f.subscribe(ctx, conn); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "subscribe failed")
		f.conn = nil
		return err
	}

	go f.heartbeatLoop(conn)
	return nil
}

func (f *FinnhubConnector) subscribe(ctx context.Context, conn *websocket.Conn) error {
	symbols, err := f.buildSubscriptionUniverse()
	if err != nil {
		return err
	}

	for _, symbol := range symbols {
		payload := map[string]string{
			"type":   "subscribe",
			"symbol": symbol,
		}
		if err := f.writeJSON(ctx, conn, payload); err != nil {
			return err
		}
	}
	return nil
}

func (f *FinnhubConnector) buildSubscriptionUniverse() ([]string, error) {
	symbols := ResolveUniverse(f.cfg.Universe, defaultFinnhubUniverse())
	if len(symbols) == 0 {
		return nil, errors.New("empty finnhub subscription universe")
	}
	if len(symbols) > f.cfg.MaxSymbols {
		symbols = symbols[:f.cfg.MaxSymbols]
	}
	return symbols, nil
}

func (f *FinnhubConnector) writeJSON(ctx context.Context, conn *websocket.Conn, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, b)
}

func (f *FinnhubConnector) readLoop() {
	for !f.closed.Load() {
		conn := f.currentConn()
		if conn == nil {
			if err := f.connectIfNeeded(context.Background()); err != nil {
				f.emitErr(err)
				f.sleepWithJitter(f.reconnectDelay)
			}
			continue
		}

		_, msg, err := conn.Read(context.Background())
		if err != nil {
			f.resetConn(conn)
			f.sleepWithJitter(f.reconnectDelay)
			continue
		}

		f.handleMessage(msg)
	}
}

func (f *FinnhubConnector) heartbeatLoop(conn *websocket.Conn) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for !f.closed.Load() {
		<-ticker.C
		if f.currentConn() != conn {
			return
		}
		pingCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := conn.Ping(pingCtx)
		cancel()
		if err != nil {
			f.resetConn(conn)
			return
		}
	}
}

func (f *FinnhubConnector) handleMessage(msg []byte) {
	var envelope finnhubTradeEnvelope
	if err := json.Unmarshal(msg, &envelope); err != nil {
		return
	}
	if envelope.Type != "trade" {
		return
	}

	for _, tr := range envelope.Data {
		if strings.TrimSpace(tr.Exchange) == "" {
			tr.Exchange = finnhubExchange
		}
		me, ok := f.toMarketEvent(tr)
		if !ok {
			continue
		}
		select {
		case f.events <- me:
		default:
		}

		f.asyncPersist("trade", "/ws/trade", strings.ToUpper(strings.TrimSpace(tr.Symbol)), StrictMarketPayload(me, tr))
	}
}

func (f *FinnhubConnector) sleepWithJitter(base time.Duration) {
	jitter := time.Duration(rand.Intn(2000)) * time.Millisecond
	time.Sleep(base + jitter)
}

func (f *FinnhubConnector) asyncPersist(category, endpoint, symbol string, payload any) {
	task := finnhubPersistTask{
		category: category,
		endpoint: endpoint,
		symbol:   symbol,
		payload:  payload,
	}
	select {
	case <-f.persistDone:
		return
	case f.persistTasks <- task:
	default:
		// Drop on backpressure to keep tick ingest path non-blocking.
	}
}

func (f *FinnhubConnector) persistWorker() {
	for {
		select {
		case <-f.persistDone:
			return
		case task := <-f.persistTasks:
			if err := f.persist(context.Background(), task.category, task.endpoint, task.symbol, task.payload); err != nil {
				f.emitErr(err)
			}
		}
	}
}

func (f *FinnhubConnector) toMarketEvent(tr finnhubTrade) (MarketEvent, bool) {
	if tr.Symbol == "" || tr.Price <= 0 || tr.Volume < 0 {
		return MarketEvent{}, false
	}
	seq := atomic.AddInt64(&f.seq, 1)

	eventTs := tr.TimestampMs
	if eventTs <= 0 {
		eventTs = time.Now().UTC().UnixMilli()
	}

	return MarketEvent{
		Symbol:     strings.ToUpper(strings.TrimSpace(tr.Symbol)),
		Source:     f.Name(),
		Exchange:   strings.ToUpper(strings.TrimSpace(tr.Exchange)),
		Currency:   finnhubCurrency,
		EventType:  "t",
		EventTime:  eventTs,
		IngestTime: time.Now().UTC().UnixMilli(),
		Sequence:   seq,
		Price:      tr.Price,
		Size:       tr.Volume,
		Bid:        0,
		Ask:        0,
		Quality:    "live",
	}, true
}

func (f *FinnhubConnector) FetchQuote(ctx context.Context, symbol string) (FinnhubQuote, error) {
	var out FinnhubQuote
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	err := f.getJSON(ctx, "/quote", map[string]string{"symbol": normalized}, &out)
	if err == nil {
		out.Exchange = finnhubExchange
		out.Currency = finnhubCurrency
		quoteEvt := f.toQuoteMarketEvent(normalized, out)
		if perr := f.persist(ctx, "quote", "/quote", normalized, StrictMarketPayload(quoteEvt, out)); perr != nil {
			return FinnhubQuote{}, perr
		}
	}
	return out, err
}

func (f *FinnhubConnector) toQuoteMarketEvent(symbol string, q FinnhubQuote) MarketEvent {
	nowMs := time.Now().UTC().UnixMilli()
	price := q.CurrentPrice
	if price <= 0 {
		price = q.PreviousClose
	}
	return MarketEvent{
		Symbol:     strings.ToUpper(strings.TrimSpace(symbol)),
		Source:     f.Name(),
		Exchange:   finnhubExchange,
		Currency:   finnhubCurrency,
		EventType:  "q",
		EventTime:  nowMs,
		IngestTime: nowMs,
		Sequence:   atomic.AddInt64(&f.seq, 1),
		Price:      price,
		Size:       0,
		Bid:        0,
		Ask:        0,
		Quality:    "snapshot",
	}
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

	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("finnhub request failed path=%s status=%d", path, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (f *FinnhubConnector) emitErr(err error) {
	select {
	case f.errs <- err:
	default:
	}
}

func (f *FinnhubConnector) currentConn() *websocket.Conn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conn
}

func (f *FinnhubConnector) resetConn(conn *websocket.Conn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conn == conn {
		_ = f.conn.Close(websocket.StatusInternalError, "reconnect")
		f.conn = nil
	}
}

func (f *FinnhubConnector) Close() error {
	var outErr error
	f.closeOnce.Do(func() {
		f.closed.Store(true)
		close(f.persistDone)
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.conn != nil {
			outErr = f.conn.Close(websocket.StatusNormalClosure, "closing")
			f.conn = nil
		}
		if f.store != nil {
			_ = f.store.Close()
		}
	})
	return outErr
}

func (f *FinnhubConnector) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if f.initErr != nil {
		return f.initErr
	}
	if f.store == nil {
		return errors.New("finnhub store is not initialized")
	}
	normalizedSymbol := strings.ToUpper(strings.TrimSpace(symbol))
	enriched := map[string]any{
		"exchange": finnhubExchange,
		"currency": finnhubCurrency,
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
