package economicengine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"marketlens/data/storage"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type EconomicEngineConfig struct {
	BaseURL             string
	APIKey              string
	RedisAddr           string
	RedisTTL            time.Duration
	PostgresDSN         string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
	RequestTimeout      time.Duration
	CacheTTL            time.Duration
	RequestInterval     time.Duration
}

type EconomicEngine struct {
	cfg         EconomicEngineConfig
	client      *http.Client
	redisClient *redis.Client
	rateTicker  *time.Ticker
	rateLimiter <-chan time.Time
	store       storage.RecordStore
	pgStore     *storage.PostgresRecordStore
	initErr     error
}

const economicCurrency = "USD"
const economicExchange = "NASDAQ"

type economicObservationResponse struct {
	RealtimeStart string `json:"realtime_start"`
	RealtimeEnd   string `json:"realtime_end"`
	ObservationStart string `json:"observation_start"`
	ObservationEnd   string `json:"observation_end"`
	Units         string `json:"units"`
	OutputType    int    `json:"output_type"`
	FileType      string `json:"file_type"`
	OrderBy       string `json:"order_by"`
	SortOrder     string `json:"sort_order"`
	Count         int    `json:"count"`
	Offset        int    `json:"offset"`
	Limit         int    `json:"limit"`
	Observations  []struct {
		RealtimeStart string `json:"realtime_start"`
		RealtimeEnd   string `json:"realtime_end"`
		Date          string `json:"date"`
		Value         string `json:"value"`
	} `json:"observations"`
}

func NewEconomicEngineWithConfig(cfg EconomicEngineConfig) *EconomicEngine {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.stlouisfed.org/fred"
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
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 20 * time.Second
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = 6 * time.Hour
	}
	if cfg.RequestInterval <= 0 {
		cfg.RequestInterval = 200 * time.Millisecond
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
			initErr = fmt.Errorf("economic postgres setup failed: %w", err)
		} else {
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("economic clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("economic postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	rateTicker := time.NewTicker(cfg.RequestInterval)
	return &EconomicEngine{
		cfg:         cfg,
		client:      &http.Client{Timeout: cfg.RequestTimeout},
		redisClient: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		rateTicker:  rateTicker,
		rateLimiter: rateTicker.C,
		store:       composed,
		pgStore:     pgStore,
		initErr:     initErr,
	}
}

func (f *EconomicEngine) Close() error {
	if f.rateTicker != nil {
		f.rateTicker.Stop()
	}
	if f.redisClient != nil {
		_ = f.redisClient.Close()
	}
	if f.store != nil {
		return f.store.Close()
	}
	return nil
}

func (f *EconomicEngine) FetchEconomic(ctx context.Context, series, from, to string, limit int) (map[string]any, error) {
	if strings.TrimSpace(f.cfg.APIKey) == "" {
		return nil, errors.New("ECONOMIC_API_KEY is not set")
	}
	resolved := normalizeEconomicSeries(series)
	if resolved == "" {
		return nil, errors.New("series is required")
	}
	from = normalizeYYYYMMDD(from)
	to = normalizeYYYYMMDD(to)
	if limit <= 0 {
		limit = 500
	}
	if limit > 100000 {
		limit = 100000
	}

	cacheKey := f.economicCacheKey(resolved, from, to, limit)
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}
	if local := f.fetchEconomicFromClickHouse(ctx, resolved, from, to, limit); local != nil {
		local["servedFrom"] = "clickhouse"
		f.setCachedPayload(ctx, cacheKey, local)
		return local, nil
	}

	raw, err := f.fetchObservations(ctx, resolved, from, to, limit)
	if err != nil {
		return nil, err
	}
	data := make([]map[string]any, 0, len(raw.Observations))
	for _, o := range raw.Observations {
		valueRaw := strings.TrimSpace(o.Value)
		if valueRaw == "" || valueRaw == "." {
			continue
		}
		v, pErr := strconv.ParseFloat(valueRaw, 64)
		if pErr != nil {
			continue
		}
		data = append(data, map[string]any{
			"date":  o.Date,
			"value": v,
		})
	}
	sort.Slice(data, func(i, j int) bool {
		return asString(data[i]["date"]) < asString(data[j]["date"])
	})

	payload := map[string]any{
		"source":      "economic",
		"series":      resolved,
		"from":        from,
		"to":          to,
		"count":       len(data),
		"units":       raw.Units,
		"data":        data,
		"realtimeFrom": raw.RealtimeStart,
		"realtimeTo":   raw.RealtimeEnd,
	}
	if err := f.persist(ctx, "macro", "/economic", resolved, payload); err != nil {
		return nil, err
	}
	_ = f.insertMacroRows(ctx, resolved, raw.Units, data)
	f.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (f *EconomicEngine) FetchMacroIndicators(ctx context.Context) (map[string]any, error) {
	const cacheKey = "economic:macro:indicators"
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}
	seriesMap := map[string]string{
		"gdp":           "GDP",
		"inflation":     "CPIAUCSL",
		"unemployment":  "UNRATE",
		"fedFundsRate":  "FEDFUNDS",
		"tenYearYield":  "DGS10",
		"twoYearYield":  "DGS2",
		"yieldSpread":   "T10Y2Y",
	}
	values := map[string]float64{}
	asOfByKey := map[string]string{}
	for key, series := range seriesMap {
		value, asOf, ok, err := f.fetchLatestSeriesValue(ctx, series)
		if err != nil {
			return nil, err
		}
		if ok {
			values[key] = value
			asOfByKey[key] = asOf
		}
	}
	if _, ok := values["yieldSpread"]; !ok {
		ten, okTen := values["tenYearYield"]
		two, okTwo := values["twoYearYield"]
		if okTen && okTwo {
			values["yieldSpread"] = ten - two
		}
	}
	asOf := latestDateValue(asOfByKey)
	payload := map[string]any{
		"source": "economic",
		"asOf":   asOf,
		"indicators": map[string]any{
			"gdp":          floatValueOrNil(values, "gdp"),
			"inflation":    floatValueOrNil(values, "inflation"),
			"unemployment": floatValueOrNil(values, "unemployment"),
			"fedFundsRate": floatValueOrNil(values, "fedFundsRate"),
			"tenYearYield": floatValueOrNil(values, "tenYearYield"),
			"twoYearYield": floatValueOrNil(values, "twoYearYield"),
			"yieldSpread":  floatValueOrNil(values, "yieldSpread"),
		},
	}
	if err := f.persist(ctx, "macro", "/macro/indicators", "macro", payload); err != nil {
		return nil, err
	}
	f.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (f *EconomicEngine) FetchMacroSignals(ctx context.Context) (map[string]any, error) {
	const cacheKey = "economic:macro:signals"
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}
	if local := f.fetchMacroSignalsFromClickHouse(ctx); local != nil {
		local["servedFrom"] = "clickhouse"
		f.setCachedPayload(ctx, cacheKey, local)
		return local, nil
	}
	return nil, errors.New("macro_signals_daily is empty; run ClickHouse setup and ingest macro_data")
}

func (f *EconomicEngine) FetchMacroRegime(ctx context.Context) (map[string]any, error) {
	const cacheKey = "economic:macro:regime"
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}
	signals, err := f.FetchMacroSignals(ctx)
	if err != nil {
		return nil, err
	}
	indicators, err := f.FetchMacroIndicators(ctx)
	if err != nil {
		return nil, err
	}

	yieldSpread, yieldSpreadOK := extractNestedFloat(signals, "signals", "yieldSpread", "value")
	inversion, inversionOK := extractNestedBool(signals, "signals", "yieldCurveInverted", "value")
	inflationYoY, inflationYoYOK := extractNestedFloat(signals, "signals", "inflationMomentum", "yoyPercent")
	unemployment, unemploymentOK := extractNestedFloat(indicators, "indicators", "unemployment")
	fedFunds, fedFundsOK := extractNestedFloat(indicators, "indicators", "fedFundsRate")

	growth := "neutral"
	if unemploymentOK {
			u := unemployment
			switch {
		case u < 4.0:
			growth = "expansion"
		case u > 6.0:
			growth = "contraction"
		default:
			growth = "slowdown"
		}
	}
	inflation := "moderate"
	if inflationYoYOK {
			inf := inflationYoY
			switch {
		case inf >= 4.0:
			inflation = "high"
		case inf <= 2.0:
			inflation = "low"
		default:
			inflation = "moderate"
		}
	}
	rates := "neutral"
	if fedFundsOK {
			ff := fedFunds
			switch {
		case ff >= 4.0:
			rates = "restrictive"
		case ff <= 2.0:
			rates = "accommodative"
		default:
			rates = "neutral"
		}
	}
	yieldCurve := "flat"
	if inversionOK {
			inv := inversion
			if inv {
			yieldCurve = "inverted"
		} else {
			yieldCurve = "normal"
		}
	} else if yieldSpreadOK {
			ys := yieldSpread
			if ys < 0 {
			yieldCurve = "inverted"
		} else {
			yieldCurve = "normal"
		}
	}
	riskRegime := "neutral"
	if yieldCurve == "inverted" || growth == "contraction" {
		riskRegime = "risk-off"
	} else if growth == "expansion" && inflation != "high" {
		riskRegime = "risk-on"
	}

	payload := map[string]any{
		"source":     "economic",
		"asOf":       firstNonEmpty(asString(signals["asOf"]), asString(indicators["asOf"])),
		"growth":     growth,
		"inflation":  inflation,
		"rates":      rates,
		"yieldCurve": yieldCurve,
		"riskRegime": riskRegime,
		"inputs": map[string]any{
			"yieldSpread":   floatOrNilFromTuple(yieldSpread, yieldSpreadOK),
			"inflationYoY":  floatOrNilFromTuple(inflationYoY, inflationYoYOK),
			"unemployment":  floatOrNilFromTuple(unemployment, unemploymentOK),
			"fedFundsRate":  floatOrNilFromTuple(fedFunds, fedFundsOK),
		},
	}
	if err := f.persist(ctx, "macro", "/macro/regime", "macro", payload); err != nil {
		return nil, err
	}
	f.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (f *EconomicEngine) FetchMacroHMMRegime(ctx context.Context) (map[string]any, error) {
	const cacheKey = "economic:macro:hmm-regime"
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}

	features, err := f.getLatestHMMFeatures(ctx)
	if err != nil {
		return nil, err
	}

	expansion := sigmoid(0.8*features.GDPGrowth - 0.5*features.InflationYoY - 0.6*features.Unemployment + 0.7*features.YieldSpread)
	recession := sigmoid(-0.7*features.GDPGrowth + 0.3*features.InflationYoY + 0.9*features.Unemployment - 0.6*features.YieldSpread)
	stagflation := sigmoid(-0.2*features.GDPGrowth + 0.9*features.InflationYoY + 0.4*features.Unemployment - 0.3*features.YieldSpread)
	disinflation := sigmoid(0.3*features.GDPGrowth - 0.8*features.InflationYoY - 0.2*features.Unemployment + 0.2*features.YieldSpread)

	sum := expansion + recession + stagflation + disinflation
	if sum <= 0 || math.IsNaN(sum) || math.IsInf(sum, 0) {
		sum = 1
	}
	probabilities := map[string]float64{
		"expansion":    expansion / sum,
		"recession":    recession / sum,
		"stagflation":  stagflation / sum,
		"disinflation": disinflation / sum,
	}
	regime := maxProbabilityKey(probabilities)

	payload := map[string]any{
		"source": "economic",
		"asOf":   features.AsOf,
		"regime": regime,
		"probabilities": probabilities,
		"features": map[string]any{
			"gdpGrowth":     features.GDPGrowth,
			"inflationYoY":  features.InflationYoY,
			"unemployment":  features.Unemployment,
			"yieldSpread":   features.YieldSpread,
		},
		"model": "hmm_proxy_sigmoid_v1",
	}
	if err := f.persist(ctx, "macro", "/macro/hmm-regime", "macro", payload); err != nil {
		return nil, err
	}
	f.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (f *EconomicEngine) FetchMacroCrashProbability(ctx context.Context) (map[string]any, error) {
	const cacheKey = "economic:macro:crash-probability"
	if cached := f.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}

	features, err := f.getLatestHMMFeatures(ctx)
	if err != nil {
		return nil, err
	}
	signals, err := f.FetchMacroSignals(ctx)
	if err != nil {
		return nil, err
	}
	realRate, _ := extractNestedFloat(signals, "signals", "realInterestRate", "value")
	inflationYoY, _ := extractNestedFloat(signals, "signals", "inflationMomentum", "yoyPercent")

	score := -1.3 +
		(-1.1 * features.YieldSpread) +
		(0.35 * realRate) +
		(0.20 * inflationYoY) +
		(0.40 * features.Unemployment)
	crashProbability := sigmoid(score)

	payload := map[string]any{
		"source": "economic",
		"asOf":   features.AsOf,
		"asset":  "SPX",
		"crashProbability": crashProbability,
		"features": map[string]any{
			"yieldSpread":      features.YieldSpread,
			"realInterestRate": realRate,
			"inflationYoY":     inflationYoY,
			"unemployment":     features.Unemployment,
		},
		"model": "macro_crash_logit_v1",
	}
	if err := f.persist(ctx, "macro", "/macro/crash-probability", "macro", payload); err != nil {
		return nil, err
	}
	f.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (f *EconomicEngine) fetchObservations(ctx context.Context, series, from, to string, limit int) (economicObservationResponse, error) {
	if err := waitForRateLimit(ctx, f.rateLimiter); err != nil {
		return economicObservationResponse{}, err
	}
	base := strings.TrimRight(f.cfg.BaseURL, "/")
	u, err := url.Parse(base + "/series/observations")
	if err != nil {
		return economicObservationResponse{}, err
	}
	q := u.Query()
	q.Set("series_id", series)
	q.Set("api_key", f.cfg.APIKey)
	q.Set("file_type", "json")
	q.Set("sort_order", "asc")
	q.Set("limit", strconv.Itoa(limit))
	if from != "" {
		q.Set("observation_start", from)
	}
	if to != "" {
		q.Set("observation_end", to)
	}
	u.RawQuery = q.Encode()

	out := economicObservationResponse{}
	if err := f.doEconomicGetJSON(ctx, u.String(), &out); err != nil {
		return economicObservationResponse{}, err
	}
	return out, nil
}

func (f *EconomicEngine) fetchLatestObservation(ctx context.Context, series string) (string, float64, bool, error) {
	if err := waitForRateLimit(ctx, f.rateLimiter); err != nil {
		return "", 0, false, err
	}
	base := strings.TrimRight(f.cfg.BaseURL, "/")
	u, err := url.Parse(base + "/series/observations")
	if err != nil {
		return "", 0, false, err
	}
	q := u.Query()
	q.Set("series_id", series)
	q.Set("api_key", f.cfg.APIKey)
	q.Set("file_type", "json")
	q.Set("sort_order", "desc")
	q.Set("limit", "1")
	u.RawQuery = q.Encode()

	out := economicObservationResponse{}
	if err := f.doEconomicGetJSON(ctx, u.String(), &out); err != nil {
		return "", 0, false, err
	}
	if len(out.Observations) == 0 {
		return "", 0, false, nil
	}
	valueRaw := strings.TrimSpace(out.Observations[0].Value)
	if valueRaw == "" || valueRaw == "." {
		return "", 0, false, nil
	}
	v, err := strconv.ParseFloat(valueRaw, 64)
	if err != nil {
		return "", 0, false, nil
	}
	return out.Observations[0].Date, v, true, nil
}

func (f *EconomicEngine) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if f.initErr != nil {
		return f.initErr
	}
	if f.store == nil {
		return errors.New("economic store is not initialized")
	}
	payloadWithCurrency := payload
	if m, ok := payload.(map[string]any); ok {
		copied := make(map[string]any, len(m)+1)
		for k, v := range m {
			copied[k] = v
		}
		copied["exchange"] = economicExchange
		copied["currency"] = economicCurrency
		payloadWithCurrency = copied
	}
	raw, err := json.Marshal(payloadWithCurrency)
	if err != nil {
		return err
	}
	return f.store.Save(ctx, storage.MarketDataRecord{
		Provider: "economic",
		Category: category,
		Endpoint: endpoint,
		Symbol:   symbol,
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

func (f *EconomicEngine) insertMacroRows(ctx context.Context, series, units string, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	var b strings.Builder
	pgRows := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		date := normalizeYYYYMMDD(asString(row["date"]))
		if date == "" {
			continue
		}
		out := map[string]any{
			"date":       date,
			"series":     series,
			"value":      row["value"],
			"units":      strings.TrimSpace(units),
			"source":     "economic",
			"ingested_at": now,
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
		pgRows = append(pgRows, out)
	}
	if b.Len() == 0 {
		return nil
	}
	query := fmt.Sprintf("INSERT INTO %s.macro_data FORMAT JSONEachRow", f.cfg.ClickHouseDatabase)
	if err := f.clickhouseExec(ctx, query, []byte(b.String())); err != nil {
		return err
	}
	return f.mirrorMacroRowsToPostgres(ctx, pgRows)
}

func (f *EconomicEngine) mirrorMacroRowsToPostgres(ctx context.Context, rows []map[string]any) error {
	if f.pgStore == nil || len(rows) == 0 {
		return nil
	}
	const q = `INSERT INTO macro_data (date, series, value, units, source, ingested_at)
	VALUES ($1::date, $2, $3, $4, $5, $6::timestamptz)`
	for _, row := range rows {
		if err := f.pgStore.Exec(ctx, q,
			asString(row["date"]),
			asString(row["series"]),
			toFloat(row["value"]),
			asString(row["units"]),
			asString(row["source"]),
			asString(row["ingested_at"]),
		); err != nil {
			return err
		}
	}
	return nil
}

func (f *EconomicEngine) clickhouseExec(ctx context.Context, query string, body []byte) error {
	endpoint := strings.TrimRight(f.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return errors.New("clickhouse endpoint is not configured")
	}
	var (
		requestBody []byte
		isGzipped   bool
	)
	if len(body) > 0 {
		compressed, cErr := gzipCompress(body)
		if cErr == nil {
			requestBody = compressed
			isGzipped = true
		} else {
			requestBody = body
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(requestBody))
	if err != nil {
		return err
	}
	if isGzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	q := req.URL.Query()
	q.Set("query", query)
	req.URL.RawQuery = q.Encode()
	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("clickhouse request failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}
	return nil
}

func normalizeEconomicSeries(raw string) string {
	s := strings.TrimSpace(strings.ToUpper(raw))
	if s == "" {
		return ""
	}
	aliases := map[string]string{
		"GDP":             "GDP",
		"CPI":             "CPIAUCSL",
		"INFLATION":       "CPIAUCSL",
		"FEDFUNDS":        "FEDFUNDS",
		"FED_RATE":        "FEDFUNDS",
		"UNRATE":          "UNRATE",
		"UNEMPLOYMENT":    "UNRATE",
		"DGS10":           "DGS10",
		"DGS2":            "DGS2",
		"T10Y2Y":          "T10Y2Y",
		"YIELD_SPREAD":    "T10Y2Y",
		"UMCSENT":         "UMCSENT",
		"CONSUMER_SENTIMENT": "UMCSENT",
	}
	if canonical, ok := aliases[s]; ok {
		return canonical
	}
	return s
}

func normalizeYYYYMMDD(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	layouts := []string{"2006-01-02", "2006/01/02", "01/02/2006"}
	for _, layout := range layouts {
		ts, err := time.Parse(layout, raw)
		if err == nil {
			return ts.Format("2006-01-02")
		}
	}
	return raw
}

func (f *EconomicEngine) economicCacheKey(series, from, to string, limit int) string {
	return fmt.Sprintf("economic:economic:%s:%s:%s:%d", series, from, to, limit)
}

func (f *EconomicEngine) getCachedPayload(ctx context.Context, key string) map[string]any {
	if f.redisClient == nil || strings.TrimSpace(key) == "" {
		return nil
	}
	raw, err := f.redisClient.Get(ctx, key).Bytes()
	if err != nil || len(raw) == 0 {
		return nil
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err == nil {
		return out
	}
	return nil
}

func (f *EconomicEngine) setCachedPayload(ctx context.Context, key string, payload map[string]any) {
	if f.redisClient == nil || strings.TrimSpace(key) == "" || payload == nil {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	ttl := f.cfg.CacheTTL
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}
	_ = f.redisClient.Set(ctx, key, raw, ttl).Err()
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", v))
	}
}

func gzipCompress(data []byte) ([]byte, error) {
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	if _, err := zw.Write(data); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func (f *EconomicEngine) fetchEconomicFromClickHouse(ctx context.Context, series, from, to string, limit int) map[string]any {
	if strings.TrimSpace(f.cfg.ClickHouseEndpoint) == "" {
		return nil
	}
	conditions := []string{"series = {series:String}"}
	params := map[string]string{"series": series}
	if strings.TrimSpace(from) != "" {
		conditions = append(conditions, "date >= {from_date:Date}")
		params["from_date"] = from
	}
	if strings.TrimSpace(to) != "" {
		conditions = append(conditions, "date <= {to_date:Date}")
		params["to_date"] = to
	}
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
value,
units
FROM %s.macro_data
WHERE %s
ORDER BY date ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase, strings.Join(conditions, " AND "))
	params["limit"] = strconv.Itoa(limit)
	rows, err := f.clickhouseQueryJSONEachRow(ctx, query, params)
	if err != nil || len(rows) == 0 {
		return nil
	}
	data := make([]map[string]any, 0, len(rows))
	units := ""
	for _, row := range rows {
		if units == "" {
			units = asString(row["units"])
		}
		data = append(data, map[string]any{
			"date":  asString(row["date"]),
			"value": toFloat(row["value"]),
		})
	}
	return map[string]any{
		"source":      "economic",
		"series":      series,
		"from":        from,
		"to":          to,
		"count":       len(data),
		"units":       units,
		"data":        data,
		"realtimeFrom": "",
		"realtimeTo":   "",
	}
}

func (f *EconomicEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string) ([]map[string]any, error) {
	endpoint := strings.TrimRight(f.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("query", query)
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	req.URL.RawQuery = q.Encode()
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}
	dec := json.NewDecoder(resp.Body)
	rows := make([]map[string]any, 0, 256)
	for {
		row := map[string]any{}
		if err := dec.Decode(&row); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (f *EconomicEngine) fetchLatestSeriesValue(ctx context.Context, series string) (float64, string, bool, error) {
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
value
FROM %s.macro_data
WHERE series = {series:String}
ORDER BY date DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"series": series})
	if err == nil && len(rows) > 0 {
		return toFloat(rows[0]["value"]), asString(rows[0]["date"]), true, nil
	}
	date, value, ok, fetchErr := f.fetchLatestObservation(ctx, series)
	if fetchErr != nil || !ok {
		return 0, "", false, fetchErr
	}
	if err := f.insertMacroRows(ctx, series, "", []map[string]any{{"date": date, "value": value}}); err != nil {
		return value, date, true, nil
	}
	return value, date, true, nil
}

func waitForRateLimit(ctx context.Context, ch <-chan time.Time) error {
	if ch == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

func toFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case int32:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(strings.ReplaceAll(n, ",", "")), 64)
		return f
	default:
		return 0
	}
}

func floatValueOrNil(values map[string]float64, key string) any {
	v, ok := values[key]
	if !ok {
		return nil
	}
	return v
}

func latestDateValue(dates map[string]string) string {
	latest := ""
	for _, d := range dates {
		if d > latest {
			latest = d
		}
	}
	return latest
}

func (f *EconomicEngine) fetchMacroSignalsFromClickHouse(ctx context.Context) map[string]any {
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
yield_spread,
inflation_yoy_percent,
real_interest_rate,
recession_indicator,
macro_momentum
FROM %s.macro_signals_daily
ORDER BY date DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.clickhouseQueryJSONEachRow(ctx, query, nil)
	if err != nil || len(rows) == 0 {
		return nil
	}
	row := rows[0]
	yieldSpread, spreadOK := asFloatOrNil(row["yield_spread"])
	inflationYoY, inflationOK := asFloatOrNil(row["inflation_yoy_percent"])
	realRate, realRateOK := asFloatOrNil(row["real_interest_rate"])
	macroMomentum, momentumOK := asFloatOrNil(row["macro_momentum"])
	recession := asBoolFromAny(row["recession_indicator"])
	asOf := asString(row["date"])

	return map[string]any{
		"source": "economic",
		"asOf":   asOf,
		"signals": map[string]any{
			"yieldSpread": map[string]any{
				"value":   spreadOrNil(yieldSpread, spreadOK),
				"date":    stringOrNil(asOf),
				"formula": "DGS10 - DGS2 (or T10Y2Y)",
			},
			"yieldCurveInverted": map[string]any{
				"value": boolOrNil(recession, spreadOK),
				"rule":  "yieldSpread < 0",
			},
			"inflationMomentum": map[string]any{
				"ratio":      spreadOrNil(inflationYoY/100.0+1.0, inflationOK),
				"yoyPercent": spreadOrNil(inflationYoY, inflationOK),
				"formula":    "CPI_t / CPI_t-12",
			},
			"realInterestRate": map[string]any{
				"value":               spreadOrNil(realRate, realRateOK),
				"inflationYoYPercent": spreadOrNil(inflationYoY, inflationOK),
				"formula":             "FEDFUNDS - CPI_YOY_PERCENT",
			},
			"recessionIndicator": map[string]any{
				"value": boolOrNil(recession, spreadOK),
				"rule":  "yieldSpread < 0",
			},
			"macroMomentum": map[string]any{
				"value":   spreadOrNil(macroMomentum, momentumOK),
				"formula": "yieldSpread * inflationYoYPercent",
			},
		},
	}
}

func (f *EconomicEngine) fetchMacroFeaturesFromClickHouse(ctx context.Context) (hmmFeatures, bool) {
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
gdp_growth,
inflation_yoy,
unemployment,
yield_spread
FROM %s.macro_features_daily
ORDER BY date DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.clickhouseQueryJSONEachRow(ctx, query, nil)
	if err != nil || len(rows) == 0 {
		return hmmFeatures{}, false
	}
	row := rows[0]
	gdpGrowth, gdpOK := asFloatOrNil(row["gdp_growth"])
	inflationYoY, infOK := asFloatOrNil(row["inflation_yoy"])
	unemployment, unOK := asFloatOrNil(row["unemployment"])
	yieldSpread, ysOK := asFloatOrNil(row["yield_spread"])
	if !gdpOK || !infOK || !unOK || !ysOK {
		return hmmFeatures{}, false
	}
	return hmmFeatures{
		AsOf:         asString(row["date"]),
		GDPGrowth:    gdpGrowth,
		InflationYoY: inflationYoY,
		Unemployment: unemployment,
		YieldSpread:  yieldSpread,
	}, true
}

func (f *EconomicEngine) fetchSeriesValueAtOrBefore(ctx context.Context, series string, target time.Time) (float64, string, bool, error) {
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
value
FROM %s.macro_data
WHERE series = {series:String}
  AND date <= {target_date:Date}
ORDER BY date DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"series":      series,
		"target_date": target.Format("2006-01-02"),
	})
	if err == nil && len(rows) > 0 {
		return toFloat(rows[0]["value"]), asString(rows[0]["date"]), true, nil
	}

	start := target.AddDate(-1, 0, 0).Format("2006-01-02")
	end := target.Format("2006-01-02")
	raw, fetchErr := f.fetchObservations(ctx, series, start, end, 1000)
	if fetchErr != nil {
		return 0, "", false, fetchErr
	}
	bestDate := ""
	bestValue := 0.0
	for _, o := range raw.Observations {
		val := strings.TrimSpace(o.Value)
		if val == "" || val == "." {
			continue
		}
		v, err := strconv.ParseFloat(val, 64)
		if err != nil {
			continue
		}
		d := normalizeYYYYMMDD(o.Date)
		if d == "" || d > end {
			continue
		}
		if d > bestDate {
			bestDate = d
			bestValue = v
		}
	}
	if bestDate == "" {
		return 0, "", false, nil
	}
	_ = f.insertMacroRows(ctx, series, raw.Units, []map[string]any{{"date": bestDate, "value": bestValue}})
	return bestValue, bestDate, true, nil
}

func (f *EconomicEngine) doEconomicGetJSON(ctx context.Context, requestURL string, out any) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "MarketLens/1.0")
		req.Header.Set("Accept", "application/json")

		resp, err := f.client.Do(req)
		if err != nil {
			lastErr = err
		} else {
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				msg, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				lastErr = fmt.Errorf("economic transient failure status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
			} else if resp.StatusCode >= 400 {
				msg, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				return fmt.Errorf("economic request failed status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
			} else {
				decodeErr := json.NewDecoder(resp.Body).Decode(out)
				_ = resp.Body.Close()
				if decodeErr != nil {
					return decodeErr
				}
				return nil
			}
		}
		if attempt < 2 {
			if err := sleepWithContext(ctx, 300*time.Millisecond); err != nil {
				return err
			}
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("economic request failed with unknown error")
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func spreadOrNil(v float64, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

func stringOrNil(v string) any {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	return v
}

func boolOrNil(v bool, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func extractNestedFloat(m map[string]any, keys ...string) (float64, bool) {
	cur := any(m)
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return 0, false
		}
		cur = mm[k]
	}
	switch v := cur.(type) {
	case nil:
		return 0, false
	default:
		return toFloat(v), true
	}
}

func extractNestedBool(m map[string]any, keys ...string) (bool, bool) {
	cur := any(m)
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return false, false
		}
		cur = mm[k]
	}
	switch v := cur.(type) {
	case bool:
		return v, true
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return false, false
		}
		return parsed, true
	default:
		return false, false
	}
}

func floatOrNilFromTuple(v float64, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

type hmmFeatures struct {
	AsOf         string
	GDPGrowth    float64
	InflationYoY float64
	Unemployment float64
	YieldSpread  float64
}

func (f *EconomicEngine) getLatestHMMFeatures(ctx context.Context) (hmmFeatures, error) {
	features, ok := f.fetchMacroFeaturesFromClickHouse(ctx)
	if !ok {
		return hmmFeatures{}, errors.New("macro_features_daily is empty; run ClickHouse setup and ingest macro_data")
	}
	return features, nil
}

func sigmoid(x float64) float64 {
	if x > 60 {
		return 1
	}
	if x < -60 {
		return 0
	}
	return 1.0 / (1.0 + math.Exp(-x))
}

func maxProbabilityKey(m map[string]float64) string {
	bestKey := ""
	bestVal := -1.0
	for k, v := range m {
		if v > bestVal {
			bestKey = k
			bestVal = v
		}
	}
	return bestKey
}

func asFloatOrNil(v any) (float64, bool) {
	switch x := v.(type) {
	case nil:
		return 0, false
	case string:
		s := strings.TrimSpace(strings.ToLower(x))
		if s == "" || s == "null" {
			return 0, false
		}
		return toFloat(x), true
	default:
		return toFloat(x), true
	}
}

func asBoolFromAny(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	case string:
		s := strings.TrimSpace(strings.ToLower(x))
		return s == "1" || s == "true"
	default:
		return false
	}
}

