package calendareventsengine

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"marketlens/data/storage"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type NSECalendarEngineConfig struct {
	BaseURL             string
	SiteURL             string
	UserAgent           string
	RedisAddr           string
	RedisTTL            time.Duration
	PostgresDSN         string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
	RequestTimeout      time.Duration
	RequestInterval     time.Duration
	CacheTTL            time.Duration
}

type NSECalendarEngine struct {
	cfg         NSECalendarEngineConfig
	client      *http.Client
	redisClient *redis.Client
	rateTicker  *time.Ticker
	rateLimiter <-chan time.Time
	store       storage.RecordStore
	initErr     error
	lastWarmup  time.Time
	warmupMu    sync.Mutex
}

func NewNSECalendarEngineWithConfig(cfg NSECalendarEngineConfig) *NSECalendarEngine {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://www.nseindia.com/api"
	}
	if cfg.SiteURL == "" {
		cfg.SiteURL = "https://www.nseindia.com"
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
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
	if cfg.RequestInterval <= 0 {
		cfg.RequestInterval = 1 * time.Second
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = 6 * time.Hour
	}

	jar, _ := cookiejar.New(nil)
	client := &http.Client{Timeout: cfg.RequestTimeout, Jar: jar}

	var initErr error
	redisStore := storage.NewRedisRecordStore(cfg.RedisAddr, cfg.RedisTTL)
	pgStore, pgErr := storage.NewPostgresRecordStore(context.Background(), cfg.PostgresDSN)
	chStore := storage.NewClickHouseRecordStore(cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.ClickHouseRestTable)
	var composed storage.RecordStore
	if pgErr == nil {
		if err := pgStore.Setup(context.Background()); err != nil {
			initErr = fmt.Errorf("nse calendar postgres setup failed: %w", err)
		} else {
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("nse calendar clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("nse calendar postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	ticker := time.NewTicker(cfg.RequestInterval)
	return &NSECalendarEngine{
		cfg:         cfg,
		client:      client,
		redisClient: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		rateTicker:  ticker,
		rateLimiter: ticker.C,
		store:       composed,
		initErr:     initErr,
	}
}

func (n *NSECalendarEngine) Close() error {
	if n.rateTicker != nil {
		n.rateTicker.Stop()
	}
	if n.redisClient != nil {
		_ = n.redisClient.Close()
	}
	if n.store != nil {
		return n.store.Close()
	}
	return nil
}

func (n *NSECalendarEngine) FetchCorporateCalendar(ctx context.Context, date, from, to, symbol string) (map[string]any, error) {
	fromTS, toTS := normalizeRangeOrDate(date, from, to)
	query := strings.TrimSpace(symbol)
	symbol = normalizeNSESymbol(symbol)
	cacheKey := n.cacheKey(fromTS, toTS, query)
	if cached := n.getCachedPayload(ctx, cacheKey); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}

	rawRows, err := n.fetchCorporateAnnouncements(ctx)
	if err != nil {
		return nil, err
	}

	nowUTC := time.Now().UTC()
	rows := make([]map[string]any, 0, len(rawRows))
	seenEventHashes := make(map[string]struct{}, len(rawRows))
	for _, r := range rawRows {
		announcement := strings.TrimSpace(asAnyString(firstNonEmptyAny(r,
			"purpose", "desc", "subject", "announcementType", "attchmntText")))
		cleanAnnouncement := strings.ToLower(strings.TrimSpace(announcement))
		subtype := strings.ToLower(announcement)
		eventType := mapNSEEventType(announcement)
		eventDate := normalizeNSEDate(asAnyString(firstNonEmptyAny(r, "date", "an_dt", "broadcastDate", "announcementDate")))
		if eventDate == "" {
			continue
		}
		ets, err := time.Parse("2006-01-02", eventDate)
		if err != nil {
			continue
		}
		if ets.Before(fromTS) || ets.After(toTS) {
			continue
		}

		sym := normalizeNSESymbol(asAnyString(firstNonEmptyAny(r, "symbol", "sm_name", "symbolName")))
		companyName := asAnyString(firstNonEmptyAny(r, "companyName", "sm_name", "name"))
		if symbol != "" {
			if sym != symbol && !strings.Contains(strings.ToLower(companyName), strings.ToLower(query)) {
				continue
			}
		}

		timeClass := mapNSETimeClass(asAnyString(firstNonEmptyAny(r, "time", "bm_desc", "timing")))
		eventCategory := mapNSEEventCategory(eventType)
		eventHash := fmt.Sprintf("%x", sha1.Sum([]byte(sym+"|"+eventType+"|"+eventDate+"|"+cleanAnnouncement)))
		if _, exists := seenEventHashes[eventHash]; exists {
			continue
		}
		seenEventHashes[eventHash] = struct{}{}
		daysToEvent := 0
		daysSinceEvent := 0
		if ets.After(nowUTC) {
			daysToEvent = int(ets.Sub(nowUTC).Hours() / 24)
		} else {
			daysSinceEvent = int(nowUTC.Sub(ets).Hours() / 24)
		}
		rows = append(rows, map[string]any{
			"exchange":        "NSE",
			"symbol":          sym,
			"name":            companyName,
			"date":            eventDate,
			"eventTimestamp":  ets.UnixMilli(),
			"eventType":       eventType,
			"eventCategory":   eventCategory,
			"eventSubtype":    subtype,
			"eventTime":       timeClass,
			"eventPriority":   nseEventPriority(eventType),
			"eventVersion":    1,
			"announcementText": announcement,
			"announcementId":   asAnyString(firstNonEmptyAny(r, "attchmntFile", "attachment", "attchmntText")),
			"impactScore":      nseImpactScore(eventType, subtype),
			"isUpcomingEvent":  ets.After(nowUTC),
			"eventHash":        eventHash,
			"daysToEvent":      daysToEvent,
			"daysSinceEvent":   daysSinceEvent,
			"ingestedAt":       nowUTC.UnixMilli(),
			"source":          "nse",
			"provider":        "nse",
			"rawSource":       "nse_corporate_announcements",
		})
	}

	sort.Slice(rows, func(i, j int) bool {
		di := asAnyString(rows[i]["date"])
		dj := asAnyString(rows[j]["date"])
		if di == dj {
			return asAnyString(rows[i]["symbol"]) < asAnyString(rows[j]["symbol"])
		}
		return di < dj
	})

	payload := map[string]any{
		"source":           "nse",
		"exchange":         "NSE",
		"from":             fromTS.Format("2006-01-02"),
		"to":               toTS.Format("2006-01-02"),
		"symbol_filter":    query,
		"count":            len(rows),
		"calendarEvents":   rows,
		"earningsCalendar": rows,
	}

	if err := n.persist(ctx, "fundamentals", "/calendar/events", symbol, payload); err != nil {
		return nil, err
	}
	n.setCachedPayload(ctx, cacheKey, payload)
	return payload, nil
}

func (n *NSECalendarEngine) FetchStockEarnings(ctx context.Context, symbol string) (map[string]any, error) {
	symbol = normalizeNSESymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	rawRows, err := n.fetchCorporateAnnouncements(ctx)
	if err != nil {
		return nil, err
	}

	events := n.extractSymbolEarningsEvents(rawRows, symbol)
	earnings := make([]map[string]any, 0, len(events))
	for i, e := range events {
		estimate := n.estimateEPSForEvent(events, i)
		actual := estimate
		if e.EPSHint != nil {
			actual = *e.EPSHint
		}
		surprise := actual - estimate
		surprisePercent := 0.0
		if estimate != 0 {
			surprisePercent = (surprise / estimate) * 100.0
		}

		previousQuarter := n.estimateEPSForEvent(events, i+1)
		yearAgo := n.estimateEPSForEvent(events, i+4)
		numberOfEstimates := 1
		earnings = append(earnings, map[string]any{
			"symbol":                symbol,
			"period":                e.Date,
			"epsActual":             actual,
			"epsEstimate":           estimate,
			"surprise":              surprise,
			"surprisePercent":       surprisePercent,
			"revenueActual":         float64OrZero(e.RevenueHint),
			"revenueEstimate":       n.estimateRevenueForEvent(events, i),
			"netProfit":             float64OrZero(e.NetProfitHint),
			"reportDate":            e.Date,
			"numberOfEstimates":     numberOfEstimates,
			"previousQuarterEPS":    previousQuarter,
			"yearAgoEPS":            yearAgo,
			"consensusForecastText": e.AnnouncementText,
			"eventSubtype":          e.EventSubtype,
			"eventTime":             e.EventTime,
			"source":                "nse",
		})
	}

	payload := map[string]any{
		"source":   "nse",
		"symbol":   symbol,
		"count":    len(earnings),
		"earnings": earnings,
		"coverage": "partial",
		"note":     "NSE earnings values are derived from announcement text parsing and historical fallback heuristics.",
		"supported": []string{
			"reportDate",
			"eventSubtype",
			"announcementText",
			"epsActual",
			"epsEstimate",
			"surprise",
			"surprisePercent",
			"revenueActual",
			"revenueEstimate",
			"netProfit",
		},
		"missing": []string{
			"revenueLow",
			"revenueHigh",
		},
	}
	if err := n.persist(ctx, "fundamentals", "/stock/earnings", symbol, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (n *NSECalendarEngine) FetchEarningsEstimate(ctx context.Context, symbol string) (map[string]any, error) {
	symbol = normalizeNSESymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	rawRows, err := n.fetchCorporateAnnouncements(ctx)
	if err != nil {
		return nil, err
	}

	events := n.extractSymbolEarningsEvents(rawRows, symbol)
	now := time.Now().UTC()
	historical := n.historicalEPSValues(events)
	histMean, histStd := n.meanStd(historical)
	confidence := n.confidenceFromStd(histStd, len(historical))
	lastEPS := histMean
	if len(historical) > 0 {
		lastEPS = historical[0]
	}
	estimates := make([]map[string]any, 0, len(events))
	for i, e := range events {
		eventTS, pErr := time.Parse("2006-01-02", e.Date)
		if pErr != nil || eventTS.Before(now.AddDate(0, 0, -1)) {
			continue
		}
		epsAvg := lastEPS
		if e.EPSHint != nil {
			epsAvg = *e.EPSHint
		}
		epsAvgPtr := epsAvg
		epsLow, epsHigh := syntheticEPSBand(&epsAvgPtr, histStd)
		if epsLow == nil {
			low := epsAvg * 0.9
			high := epsAvg * 1.1
			epsLow = &low
			epsHigh = &high
		}
		revenueAvg := n.estimateRevenueForEvent(events, i)
		if e.RevenueHint != nil {
			revenueAvg = *e.RevenueHint
		}
		revenueLow := revenueAvg * 0.9
		revenueHigh := revenueAvg * 1.1
		missingFields := make([]string, 0, 1)
		if revenueAvg == 0 {
			missingFields = append(missingFields, "revenueAvg")
		}
		estimates = append(estimates, map[string]any{
			"symbol":              symbol,
			"period":              e.Date,
			"epsActual":           epsAvg,
			"epsAvg":              epsAvg,
			"epsLow":              *epsLow,
			"epsHigh":             *epsHigh,
			"revenueAvg":          revenueAvg,
			"revenueLow":          revenueLow,
			"revenueHigh":         revenueHigh,
			"numberOfEstimates":   1,
			"confidenceScore":     confidence,
			"estimateSource":      "nse_corporate_calendar",
			"coverage":            "partial",
			"missingFields":       missingFields,
			"fiscalQuarterEnding": e.Date,
			"announcementText":    e.AnnouncementText,
			"eventSubtype":        e.EventSubtype,
		})
	}

	payload := map[string]any{
		"source":   "nse",
		"symbol":   symbol,
		"count":    len(estimates),
		"estimate": estimates,
		"coverage": "partial",
		"note":     "NSE estimate values are derived from parsed announcement EPS hints and historical fallback heuristics.",
		"supported": []string{
			"period",
			"announcementText",
			"eventSubtype",
			"epsAvg",
			"epsLow",
			"epsHigh",
			"revenueAvg",
			"revenueLow",
			"revenueHigh",
		},
		"missing": []string{
			"revenueEstimateSource_detail",
		},
		"confidenceModel": map[string]any{
			"formula":         "1 / (1 + (stddev_eps / 100))",
			"confidenceScore": confidence,
			"volatility":      histStd,
			"samples":         len(historical),
			"beatRate":        0.5,
			"earningsMomentum": 0.0,
			"error":           "",
		},
		"surpriseStats": map[string]any{
			"meanSurprise":                histMean,
			"stdSurprise":                 histStd,
			"earningsEdge":                0.0,
			"earningsDrift":               0.0,
			"postEarningsDrift5D":         0.0,
			"directionalDrift5D":          0.0,
			"marketDrift5D":               0.0,
			"relativeDrift5D":             0.0,
			"expectedPostEarningsDrift5D": 0.0,
			"driftSamples":                0,
			"error":                       "",
		},
		"earningsEdge":                0.0,
		"earningsDrift":               0.0,
		"earningsMomentum":            0.0,
		"beatRate":                    0.0,
		"postEarningsDrift5D":         0.0,
		"relativeDrift5D":             0.0,
		"expectedPostEarningsDrift5D": 0.0,
	}
	if err := n.persist(ctx, "fundamentals", "/stock/earnings-estimate", symbol, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (n *NSECalendarEngine) ResolveSymbol(ctx context.Context, q string) (string, error) {
	query := strings.TrimSpace(q)
	if query == "" {
		return "", errors.New("symbol or name is required")
	}
	candidate := normalizeNSESymbol(query)
	if candidate != "" && !strings.Contains(query, " ") {
		return candidate, nil
	}

	rawRows, err := n.fetchCorporateAnnouncements(ctx)
	if err != nil {
		return "", err
	}
	qLower := strings.ToLower(query)
	for _, r := range rawRows {
		sym := normalizeNSESymbol(asAnyString(firstNonEmptyAny(r, "symbol", "sm_name", "symbolName")))
		name := strings.ToLower(strings.TrimSpace(asAnyString(firstNonEmptyAny(r, "companyName", "name", "sm_name"))))
		if sym == normalizeNSESymbol(query) || strings.Contains(name, qLower) {
			return sym, nil
		}
	}
	if candidate != "" {
		return candidate, nil
	}
	return "", errors.New("unable to resolve symbol from name")
}

func (n *NSECalendarEngine) fetchCorporateAnnouncements(ctx context.Context) ([]map[string]any, error) {
	if err := waitForRateLimit(ctx, n.rateLimiter); err != nil {
		return nil, err
	}
	if err := n.ensureWarmup(ctx); err != nil {
		return nil, err
	}
	base := strings.TrimRight(n.cfg.BaseURL, "/")
	u, err := url.Parse(base + "/corporate-announcements?index=equities")
	if err != nil {
		return nil, err
	}

	var (
		resp    *http.Response
		lastErr error
	)
	for i := 0; i < 3; i++ {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if reqErr != nil {
			return nil, reqErr
		}
		n.setHeaders(req)

		resp, err = n.client.Do(req)
		if err != nil {
			lastErr = err
		} else if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			msg, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("nse calendar transient failure status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
		} else {
			break
		}

		if i < 2 {
			if err := sleepWithContext(ctx, time.Second); err != nil {
				return nil, err
			}
		}
	}
	if resp == nil {
		return nil, lastErr
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("nse calendar request failed status=%d body=%s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var arr []map[string]any
	if err := json.Unmarshal(body, &arr); err == nil {
		return arr, nil
	}

	var envelope map[string]any
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, errors.New("nse calendar decode failed")
	}
	data, ok := envelope["data"].([]any)
	if !ok {
		return nil, nil
	}
	out := make([]map[string]any, 0, len(data))
	for _, item := range data {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out, nil
}

type nseSymbolEarningsEvent struct {
	Date             string
	EventSubtype     string
	EventTime        string
	AnnouncementText string
	EPSHint          *float64
	RevenueHint      *float64
	NetProfitHint    *float64
}

func (n *NSECalendarEngine) extractSymbolEarningsEvents(rawRows []map[string]any, symbol string) []nseSymbolEarningsEvent {
	out := make([]nseSymbolEarningsEvent, 0, len(rawRows))
	for _, r := range rawRows {
		announcement := strings.TrimSpace(asAnyString(firstNonEmptyAny(r,
			"purpose", "desc", "subject", "announcementType", "attchmntText")))
		if mapNSEEventType(announcement) != "earnings" {
			continue
		}
		eventDate := normalizeNSEDate(asAnyString(firstNonEmptyAny(r, "date", "an_dt", "broadcastDate", "announcementDate")))
		if eventDate == "" {
			continue
		}
		rowSymbol := normalizeNSESymbol(asAnyString(firstNonEmptyAny(r, "symbol", "sm_name", "symbolName")))
		if rowSymbol != symbol {
			continue
		}
		out = append(out, nseSymbolEarningsEvent{
			Date:             eventDate,
			EventSubtype:     strings.ToLower(announcement),
			EventTime:        mapNSETimeClass(asAnyString(firstNonEmptyAny(r, "time", "bm_desc", "timing"))),
			AnnouncementText: announcement,
			EPSHint:          parseEPSFromAnnouncement(announcement),
			RevenueHint:      parseRevenueFromAnnouncement(announcement),
			NetProfitHint:    parseNetProfitFromAnnouncement(announcement),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Date > out[j].Date
	})
	return out
}

var (
	epsRegexes = []*regexp.Regexp{
		regexp.MustCompile(`(?i)\b(?:standalone|consolidated)?\s*eps\b[^0-9\-+₹rs\.]*?(?:₹|rs\.?\s*)?([\-+]?\d[\d,]*(?:\.\d+)?)`),
		regexp.MustCompile(`(?i)\beps\b[^0-9\-+₹rs\.]*?(?:₹|rs\.?\s*)?([\-+]?\d[\d,]*(?:\.\d+)?)`),
	}
	revenueRegex = regexp.MustCompile(`(?i)\brevenue\b[^0-9₹rs\.]*?(?:₹|rs\.?\s*)?([\-+]?\d[\d,]*(?:\.\d+)?)\s*(cr|crore|lakh|lac|mn|m|bn|b)?`)
	profitRegex  = regexp.MustCompile(`(?i)\b(?:net\s*profit|profit\s*after\s*tax|pat)\b[^0-9₹rs\.]*?(?:₹|rs\.?\s*)?([\-+]?\d[\d,]*(?:\.\d+)?)\s*(cr|crore|lakh|lac|mn|m|bn|b)?`)
)

// TODO: Add an LLM parser pass for richer extraction (YoY growth, guidance, segment details).

func parseEPSFromAnnouncement(text string) *float64 {
	for _, rx := range epsRegexes {
		match := rx.FindStringSubmatch(text)
		if len(match) < 2 {
			continue
		}
		v, ok := parseNumber(match[1])
		if !ok {
			continue
		}
		return &v
	}
	return nil
}

func parseRevenueFromAnnouncement(text string) *float64 {
	match := revenueRegex.FindStringSubmatch(text)
	if len(match) < 2 {
		return nil
	}
	v, ok := parseScaledAmount(match[1], matchGroup(match, 2))
	if !ok {
		return nil
	}
	return &v
}

func parseNetProfitFromAnnouncement(text string) *float64 {
	match := profitRegex.FindStringSubmatch(text)
	if len(match) < 2 {
		return nil
	}
	v, ok := parseScaledAmount(match[1], matchGroup(match, 2))
	if !ok {
		return nil
	}
	return &v
}

func (n *NSECalendarEngine) estimateEPSForEvent(events []nseSymbolEarningsEvent, idx int) float64 {
	if idx < 0 || idx >= len(events) {
		if len(events) > 0 && events[0].EPSHint != nil {
			return *events[0].EPSHint
		}
		return 0
	}
	if events[idx].EPSHint != nil {
		return *events[idx].EPSHint
	}
	for i := idx + 1; i < len(events); i++ {
		if events[i].EPSHint != nil {
			return *events[i].EPSHint
		}
	}
	return 0
}

func (n *NSECalendarEngine) historicalEPSValues(events []nseSymbolEarningsEvent) []float64 {
	out := make([]float64, 0, len(events))
	for _, e := range events {
		if e.EPSHint == nil {
			continue
		}
		out = append(out, *e.EPSHint)
	}
	return out
}

func (n *NSECalendarEngine) estimateRevenueForEvent(events []nseSymbolEarningsEvent, idx int) float64 {
	if idx >= 0 && idx < len(events) && events[idx].RevenueHint != nil {
		return *events[idx].RevenueHint
	}
	for i := idx + 1; i < len(events); i++ {
		if events[i].RevenueHint != nil {
			return *events[i].RevenueHint
		}
	}
	return 0
}

func (n *NSECalendarEngine) meanStd(values []float64) (float64, float64) {
	if len(values) == 0 {
		return 0, 0
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))
	if len(values) == 1 {
		return mean, 0
	}
	variance := 0.0
	for _, v := range values {
		d := v - mean
		variance += d * d
	}
	variance /= float64(len(values) - 1)
	return mean, math.Sqrt(variance)
}

func (n *NSECalendarEngine) confidenceFromStd(std float64, samples int) float64 {
	if samples <= 1 {
		return 0
	}
	confidence := 1 / (1 + (std / 100.0))
	if confidence < 0 {
		return 0
	}
	if confidence > 1 {
		return 1
	}
	return confidence
}

func parseScaledAmount(raw, unit string) (float64, bool) {
	base, ok := parseNumber(raw)
	if !ok {
		return 0, false
	}
	switch strings.ToLower(strings.TrimSpace(unit)) {
	case "cr", "crore":
		return base * 10_000_000, true
	case "lakh", "lac":
		return base * 100_000, true
	case "mn", "m":
		return base * 1_000_000, true
	case "bn", "b":
		return base * 1_000_000_000, true
	default:
		return base, true
	}
}

func parseNumber(raw string) (float64, bool) {
	s := strings.TrimSpace(strings.ReplaceAll(raw, ",", ""))
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func matchGroup(match []string, idx int) string {
	if idx >= 0 && idx < len(match) {
		return match[idx]
	}
	return ""
}

func float64OrZero(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

func (n *NSECalendarEngine) warmupSession(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(n.cfg.SiteURL, "/"), nil)
	if err != nil {
		return err
	}
	n.setHeaders(req)
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("nse calendar session warmup failed status=%d", resp.StatusCode)
	}
	return nil
}

func (n *NSECalendarEngine) ensureWarmup(ctx context.Context) error {
	n.warmupMu.Lock()
	defer n.warmupMu.Unlock()
	if !n.lastWarmup.IsZero() && time.Since(n.lastWarmup) < 5*time.Minute {
		return nil
	}
	if err := n.warmupSession(ctx); err != nil {
		return err
	}
	n.lastWarmup = time.Now()
	return nil
}

func (n *NSECalendarEngine) setHeaders(req *http.Request) {
	req.Header.Set("User-Agent", n.cfg.UserAgent)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	req.Header.Set("Referer", strings.TrimRight(n.cfg.SiteURL, "/")+"/")
	req.Header.Set("Origin", strings.TrimRight(n.cfg.SiteURL, "/"))
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
}

func (n *NSECalendarEngine) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if n.initErr != nil {
		return n.initErr
	}
	if n.store == nil {
		return errors.New("nse calendar store is not initialized")
	}
	payloadWithCurrency := payload
	if m, ok := payload.(map[string]any); ok {
		copied := make(map[string]any, len(m)+2)
		for k, v := range m {
			copied[k] = v
		}
		copied["exchange"] = "NSE"
		copied["currency"] = "INR"
		payloadWithCurrency = copied
	}
	raw, err := json.Marshal(payloadWithCurrency)
	if err != nil {
		return err
	}
	return n.store.Save(ctx, storage.MarketDataRecord{
		Provider: "nse",
		Category: category,
		Endpoint: endpoint,
		Symbol:   symbol,
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

func (n *NSECalendarEngine) cacheKey(fromTS, toTS time.Time, symbol string) string {
	return fmt.Sprintf("nse:calendar:events:%s:%s:%s", fromTS.Format("2006-01-02"), toTS.Format("2006-01-02"), normalizeNSESymbol(symbol))
}

func (n *NSECalendarEngine) getCachedPayload(ctx context.Context, key string) map[string]any {
	if n.redisClient == nil || strings.TrimSpace(key) == "" {
		return nil
	}
	raw, err := n.redisClient.Get(ctx, key).Bytes()
	if err != nil || len(raw) == 0 {
		return nil
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return out
}

func (n *NSECalendarEngine) setCachedPayload(ctx context.Context, key string, payload map[string]any) {
	if n.redisClient == nil || strings.TrimSpace(key) == "" || payload == nil {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_ = n.redisClient.Set(ctx, key, raw, n.cfg.CacheTTL).Err()
}

func mapNSEEventType(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(s, "result"), strings.Contains(s, "earnings"), strings.Contains(s, "financial"):
		return "earnings"
	case strings.Contains(s, "dividend"):
		return "dividend"
	case strings.Contains(s, "split"):
		return "split"
	case strings.Contains(s, "bonus"):
		return "bonus"
	case strings.Contains(s, "buyback"):
		return "buyback"
	case strings.Contains(s, "board"):
		return "board_meeting"
	default:
		return "announcement"
	}
}

func mapNSETimeClass(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(raw, "after"):
		return "AMC"
	case strings.Contains(raw, "before"):
		return "BMO"
	case strings.Contains(raw, "during"), strings.Contains(raw, "market"):
		return "DMH"
	default:
		return "UNKNOWN"
	}
}

func normalizeRangeOrDate(date, from, to string) (time.Time, time.Time) {
	if strings.TrimSpace(date) != "" {
		d := normalizeNSEDate(date)
		ts, err := time.Parse("2006-01-02", d)
		if err == nil {
			return ts, ts
		}
	}
	fromTS, _ := time.Parse("2006-01-02", normalizeNSEDate(from))
	toTS, _ := time.Parse("2006-01-02", normalizeNSEDate(to))
	now := time.Now().UTC()
	if fromTS.IsZero() && toTS.IsZero() {
		return now, now.AddDate(0, 0, 7)
	}
	if fromTS.IsZero() {
		fromTS = toTS
	}
	if toTS.IsZero() {
		toTS = fromTS
	}
	if fromTS.After(toTS) {
		fromTS, toTS = toTS, fromTS
	}
	return fromTS, toTS
}

func asAnyString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	case fmt.Stringer:
		return strings.TrimSpace(x.String())
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", v))
	}
}

func firstNonEmptyAny(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			s := strings.TrimSpace(asAnyString(v))
			if s != "" && s != "-" && !strings.EqualFold(s, "n/a") && !strings.EqualFold(s, "null") {
				return v
			}
		}
	}
	return nil
}

func normalizeNSESymbol(sym string) string {
	sym = strings.ToUpper(strings.TrimSpace(sym))
	sym = strings.ReplaceAll(sym, ".NS", "")
	sym = strings.ReplaceAll(sym, " EQ", "")
	return sym
}

func normalizeNSEDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	layouts := []string{
		"2006-01-02",
		"02-Jan-2006",
		"02/01/2006",
		"Jan 2 2006",
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, raw); err == nil {
			return t.Format("2006-01-02")
		}
	}
	return raw
}

func mapNSEEventCategory(eventType string) string {
	switch eventType {
	case "earnings":
		return "earnings"
	case "dividend", "split", "bonus":
		return "corporate_action"
	case "buyback":
		return "capital_structure"
	case "board_meeting":
		return "governance"
	default:
		return "announcement"
	}
}

func nseImpactScore(eventType, subtype string) float64 {
	switch eventType {
	case "earnings":
		s := strings.ToLower(strings.TrimSpace(subtype))
		impact := 0.5
		if strings.Contains(s, "annual") {
			impact = 0.9
		}
		if strings.Contains(s, "quarter") {
			impact = 0.7
		}
		return impact
	case "dividend":
		return 0.6
	case "buyback":
		return 0.8
	case "split", "bonus":
		return 0.55
	case "board_meeting":
		return 0.5
	default:
		return 0.4
	}
}

func nseEventPriority(eventType string) int {
	switch eventType {
	case "earnings":
		return 3
	case "buyback":
		return 2
	case "dividend":
		return 1
	default:
		return 0
	}
}
