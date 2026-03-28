package calendareventsengine

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha1"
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

type NasdaqEarningsEngineConfig struct {
	BaseURL             string
	UserAgent           string
	RedisAddr           string
	RedisTTL            time.Duration
	PostgresDSN         string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
	RequestTimeout      time.Duration
	CalendarCacheTTL    time.Duration
	AnalyticsCacheTTL   time.Duration
	RequestInterval     time.Duration
}

type NasdaqEarningsEngine struct {
	cfg         NasdaqEarningsEngineConfig
	client      *http.Client
	chClient    *http.Client
	redisClient *redis.Client
	rateTicker  *time.Ticker
	rateLimiter <-chan time.Time
	store       storage.RecordStore
	pgStore     *storage.PostgresRecordStore
	initErr     error
}

const nasdaqCurrency = "USD"
const nasdaqExchange = "NASDAQ"

func NewNasdaqEarningsEngineWithConfig(cfg NasdaqEarningsEngineConfig) *NasdaqEarningsEngine {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.nasdaq.com"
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
	if cfg.CalendarCacheTTL <= 0 {
		cfg.CalendarCacheTTL = 12 * time.Hour
	}
	if cfg.AnalyticsCacheTTL <= 0 {
		cfg.AnalyticsCacheTTL = 24 * time.Hour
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
			initErr = fmt.Errorf("nasdaq postgres setup failed: %w", err)
		} else {
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("nasdaq clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			}
		}
	} else {
		initErr = fmt.Errorf("nasdaq postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	rateTicker := time.NewTicker(cfg.RequestInterval)
	return &NasdaqEarningsEngine{
		cfg:         cfg,
		client:      &http.Client{Timeout: cfg.RequestTimeout},
		chClient:    &http.Client{Timeout: 15 * time.Second},
		redisClient: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		rateTicker:  rateTicker,
		rateLimiter: rateTicker.C,
		store:       composed,
		pgStore:     pgStore,
		initErr:     initErr,
	}
}

func (n *NasdaqEarningsEngine) FetchEarningsCalendar(ctx context.Context, date, symbol string) (map[string]any, error) {
	date = normalizeDateOrToday(date)
	filtered, err := n.fetchEarningsCalendarDay(ctx, date, symbol)
	if err != nil {
		return nil, err
	}
	symbol = normalizeSymbol(symbol)

	payload := n.buildCalendarPayload(date, date, symbol, filtered)
	if err := n.persist(ctx, "fundamentals", "/calendar/events", symbol, payload); err != nil {
		return nil, err
	}
	if err := n.insertNasdaqCalendarRows(ctx, filtered); err != nil {
		return nil, err
	}
	n.setCachedCalendar(ctx, date, filtered)
	n.deleteCachedEstimate(ctx, symbol)
	return payload, nil
}

func (n *NasdaqEarningsEngine) FetchEarningsCalendarRange(ctx context.Context, from, to, symbol string) (map[string]any, error) {
	fromTS, toTS, err := parseOptionalDateRange(from, to)
	if err != nil {
		return nil, err
	}
	if fromTS.IsZero() && toTS.IsZero() {
		return n.FetchEarningsCalendar(ctx, "", symbol)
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
	if toTS.Sub(fromTS) > 60*24*time.Hour {
		return nil, errors.New("date range too large; max 60 days")
	}
	if fromTS.Year() == toTS.Year() && fromTS.YearDay() == toTS.YearDay() {
		return n.FetchEarningsCalendar(ctx, fromTS.Format("2006-01-02"), symbol)
	}

	// Query local ClickHouse first to avoid repeated Nasdaq requests for ranges.
	if local := n.fetchCalendarFromClickHouse(ctx, fromTS, toTS, normalizeSymbol(symbol)); len(local) > 0 {
		out := n.buildCalendarPayload(fromTS.Format("2006-01-02"), toTS.Format("2006-01-02"), symbol, local)
		out["servedFrom"] = "clickhouse"
		return out, nil
	}

	all := make([]map[string]any, 0, 512)
	fetchedDays := make(map[string][]map[string]any, 16)
	for d := fromTS; !d.After(toTS); d = d.AddDate(0, 0, 1) {
		day := d.Format("2006-01-02")
		rows := n.getCachedCalendar(ctx, day)
		if len(rows) == 0 {
			freshRows, ferr := n.fetchEarningsCalendarDay(ctx, day, symbol)
			if ferr != nil {
				continue
			}
			rows = freshRows
			fetchedDays[day] = freshRows
		}
		if symbol != "" {
			rows = filterCalendarRowsBySymbol(rows, symbol)
		}
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool {
		di := asString(all[i]["date"])
		dj := asString(all[j]["date"])
		if di == dj {
			return asString(all[i]["symbol"]) < asString(all[j]["symbol"])
		}
		return di < dj
	})
	out := n.buildCalendarPayload(fromTS.Format("2006-01-02"), toTS.Format("2006-01-02"), symbol, all)
	if err := n.persist(ctx, "fundamentals", "/calendar/events", normalizeSymbol(symbol), out); err != nil {
		return nil, err
	}
	if err := n.insertNasdaqCalendarRows(ctx, all); err != nil {
		return nil, err
	}
	n.setCachedCalendars(ctx, fetchedDays)
	return out, nil
}

func (n *NasdaqEarningsEngine) FetchStockEarnings(ctx context.Context, symbol string) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	raw := map[string]any{}
	if err := n.getJSON(ctx, "/api/company/"+url.PathEscape(symbol)+"/earnings", nil, &raw); err != nil {
		return nil, err
	}
	rows := rowsFromEnvelope(raw, "earnings", "rows")
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		actual := parseFloatOrZero(asString(row["reportedEPS"]))
		estimate := parseFloatOrZero(asString(row["consensusEPSForecast"]))
		surprise := actual - estimate
		surprisePercent := 0.0
		if estimate != 0 {
			surprisePercent = (surprise / estimate) * 100.0
		}
		out = append(out, map[string]any{
			"symbol":                symbol,
			"period":                asString(row["fiscalQuarterEnding"]),
			"epsActual":             actual,
			"epsEstimate":           estimate,
			"surprise":              surprise,
			"surprisePercent":       surprisePercent,
			"reportDate":            normalizeDate(asString(row["dateReported"])),
			"numberOfEstimates":     asIntPtrString(asString(row["numberOfEstimates"])),
			"previousQuarterEPS":    asFloatPtrString(asString(row["previousQuarterEPS"])),
			"yearAgoEPS":            asFloatPtrString(asString(row["lastYearEPS"])),
			"consensusForecastText": asString(row["consensusEPSForecast"]),
			"source":                "nasdaq",
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return asString(out[i]["period"]) > asString(out[j]["period"])
	})
	payload := map[string]any{
		"source":   "nasdaq",
		"symbol":   symbol,
		"count":    len(out),
		"earnings": out,
	}
	if err := n.persist(ctx, "fundamentals", "/stock/earnings", symbol, payload); err != nil {
		return nil, err
	}
	if err := n.insertNasdaqStockEarningsRows(ctx, out); err != nil {
		return nil, err
	}
	n.deleteCachedAnalytics(ctx, symbol)
	n.deleteCachedEstimate(ctx, symbol)
	return payload, nil
}

func (n *NasdaqEarningsEngine) FetchEarningsEstimate(ctx context.Context, symbol string) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	if local := n.fetchEstimateFromClickHouse(ctx, symbol); local != nil {
		local["servedFrom"] = "clickhouse"
		return local, nil
	}
	if cached := n.getCachedEstimate(ctx, symbol); cached != nil {
		cached["servedFrom"] = "redis"
		return cached, nil
	}
	calendar, calErr := n.fetchEarningsCalendarForEstimate(ctx, symbol)
	history, histErr := n.fetchStockEarningsForEstimate(ctx, symbol)
	if calErr != nil && histErr != nil {
		return nil, fmt.Errorf("nasdaq estimate fetch failed: calendar=%v; earnings=%v", calErr, histErr)
	}
	// Compute analytics after history fetch so fresh rows are already in ClickHouse.
	analytics, analyticsErr := n.getEarningsAnalytics(ctx, symbol)
	confidence := analytics.Confidence
	volatility := analytics.Volatility
	sampleCount := analytics.Samples
	meanSurprise := analytics.MeanSurprise
	stdSurprise := analytics.StdSurprise

	var estimates []map[string]any
	if calRows, ok := calendarRows(calendar); ok {
		historicalActualByPeriod := map[string]float64{}
		for _, hrow := range mapSlice(history["earnings"]) {
			p := strings.TrimSpace(asString(hrow["period"]))
			if p == "" {
				continue
			}
			v := toFloat(hrow["epsActual"])
			if v != 0 {
				historicalActualByPeriod[p] = v
			}
		}
		for _, row := range calRows {
			period := asString(row["fiscalQuarterEnding"])
			epsActual := any(nil)
			if v, ok := historicalActualByPeriod[strings.TrimSpace(period)]; ok {
				epsActual = v
			}
			epsAvgPtr := float64OrNil(row["epsEstimate"])
			epsLowPtr, epsHighPtr := syntheticEPSBand(epsAvgPtr, stdSurprise)
			missingFields := []string{"revenueLow", "revenueHigh"}
			if float64OrNil(row["revenueEstimate"]) == nil {
				missingFields = append(missingFields, "revenueAvg")
			}
			if epsLowPtr == nil {
				missingFields = append(missingFields, "epsLow")
			}
			if epsHighPtr == nil {
				missingFields = append(missingFields, "epsHigh")
			}
			estimates = append(estimates, map[string]any{
				"symbol":               symbol,
				"period":               period,
				"epsActual":            epsActual,
				"epsAvg":               row["epsEstimate"],
				"epsLow":               epsLowPtr,
				"epsHigh":              epsHighPtr,
				"revenueAvg":           row["revenueEstimate"],
				"revenueLow":           nil,
				"revenueHigh":          nil,
				"numberOfEstimates":    row["numberOfEstimates"],
				"confidenceScore":      confidence,
				"estimateSource":       "nasdaq_calendar",
				"coverage":             "partial",
				"missingFields":        missingFields,
				"fiscalQuarterEnding":  row["fiscalQuarterEnding"],
				"marketCapitalization": row["marketCapitalization"],
			})
		}
	}

	if len(estimates) == 0 && history != nil {
		hRows := mapSlice(history["earnings"])
		for _, row := range hRows {
			est := toFloat(row["epsEstimate"])
			if est == 0 {
				continue
			}
			estPtr := est
			epsLowPtr, epsHighPtr := syntheticEPSBand(&estPtr, stdSurprise)
			missingFields := []string{"revenueAvg", "revenueLow", "revenueHigh"}
			if epsLowPtr == nil {
				missingFields = append(missingFields, "epsLow")
			}
			if epsHighPtr == nil {
				missingFields = append(missingFields, "epsHigh")
			}
			estimates = append(estimates, map[string]any{
				"symbol":            symbol,
				"period":            asString(row["period"]),
				"epsActual":         row["epsActual"],
				"epsAvg":            est,
				"epsLow":            epsLowPtr,
				"epsHigh":           epsHighPtr,
				"revenueAvg":        nil,
				"revenueLow":        nil,
				"revenueHigh":       nil,
				"estimateSource":    "nasdaq_history_consensus",
				"confidenceScore":   confidence,
				"coverage":          "partial",
				"missingFields":     missingFields,
			})
			break
		}
	}

	payload := map[string]any{
		"source":    "nasdaq",
		"symbol":    symbol,
		"count":     len(estimates),
		"estimate":  estimates,
		"coverage":  "partial",
		"note":      "Nasdaq public data provides partial estimate coverage vs full paid estimate datasets.",
		"supported": []string{"epsAvg", "epsActual", "numberOfEstimates"},
		"missing":   []string{"epsLow", "epsHigh", "revenueLow", "revenueHigh"},
		"confidenceModel": map[string]any{
			"formula":         "1 / (1 + (stddev_surprise_percent / 100))",
			"confidenceScore": confidence,
			"volatility":      volatility,
			"samples":         sampleCount,
			"beatRate":        analytics.BeatRate,
			"earningsMomentum": analytics.EarningsMomentum,
			"error":           errorOrEmpty(analyticsErr),
		},
		"surpriseStats": map[string]any{
			"meanSurprise":                meanSurprise,
			"stdSurprise":                 stdSurprise,
			"earningsEdge":                analytics.EarningsEdge,
			"earningsDrift":               analytics.EarningsDrift,
			"postEarningsDrift5D":         analytics.PostEarningsDrift5D,
			"directionalDrift5D":          analytics.DirectionalDrift5D,
			"marketDrift5D":               analytics.MarketDrift5D,
			"relativeDrift5D":             analytics.RelativeDrift5D,
			"expectedPostEarningsDrift5D": analytics.ExpectedPostEarningsDrift5D,
			"driftSamples":                analytics.DriftSamples,
			"error":                       errorOrEmpty(analyticsErr),
		},
		"earningsEdge":                analytics.EarningsEdge,
		"earningsDrift":               analytics.EarningsDrift,
		"earningsMomentum":            analytics.EarningsMomentum,
		"beatRate":                    analytics.BeatRate,
		"postEarningsDrift5D":         analytics.PostEarningsDrift5D,
		"relativeDrift5D":             analytics.RelativeDrift5D,
		"expectedPostEarningsDrift5D": analytics.ExpectedPostEarningsDrift5D,
	}
	if err := n.persist(ctx, "fundamentals", "/stock/earnings-estimate", symbol, payload); err != nil {
		return nil, err
	}
	if err := n.insertNasdaqEarningsEstimateRows(ctx, estimates); err != nil {
		return nil, err
	}
	n.setCachedEstimate(ctx, symbol, payload)
	return payload, nil
}

func (n *NasdaqEarningsEngine) ResolveSymbol(ctx context.Context, q string) (string, error) {
	query := strings.TrimSpace(q)
	if query == "" {
		return "", errors.New("symbol or name is required")
	}
	candidate := normalizeSymbol(query)
	if candidate != "" && !strings.Contains(query, " ") {
		return candidate, nil
	}
	qLower := strings.ToLower(query)
	now := time.Now().UTC()
	for i := 0; i < 14; i++ {
		day := now.AddDate(0, 0, i).Format("2006-01-02")
		rows, err := n.fetchEarningsCalendarDay(ctx, day, "")
		if err != nil {
			continue
		}
		for _, row := range rows {
			sym := normalizeSymbol(asString(row["symbol"]))
			name := strings.ToLower(asString(row["name"]))
			if sym == normalizeSymbol(query) || strings.Contains(name, qLower) {
				return sym, nil
			}
		}
	}
	if candidate != "" {
		return candidate, nil
	}
	return "", errors.New("unable to resolve symbol from name")
}

func (n *NasdaqEarningsEngine) fetchEarningsCalendarForEstimate(ctx context.Context, symbol string) (map[string]any, error) {
	fromTS := time.Now().UTC()
	toTS := fromTS.AddDate(0, 0, 7)
	from := fromTS.Format("2006-01-02")
	to := toTS.Format("2006-01-02")
	if local := n.fetchCalendarFromClickHouse(ctx, fromTS, toTS, symbol); len(local) > 0 {
		out := map[string]any{
			"source":           "nasdaq",
			"from":             from,
			"to":               to,
			"symbol_filter":    symbol,
			"count":            len(local),
			"earningsCalendar": local,
		}
		out["servedFrom"] = "clickhouse"
		return out, nil
	}

	redisRows := make([]map[string]any, 0, 64)
	for d := fromTS; !d.After(toTS); d = d.AddDate(0, 0, 1) {
		dayRows := n.getCachedCalendar(ctx, d.Format("2006-01-02"))
		if len(dayRows) == 0 {
			continue
		}
		dayRows = filterCalendarRowsBySymbol(dayRows, symbol)
		redisRows = append(redisRows, dayRows...)
	}
	if len(redisRows) > 0 {
		sort.Slice(redisRows, func(i, j int) bool {
			di := asString(redisRows[i]["date"])
			dj := asString(redisRows[j]["date"])
			if di == dj {
				return asString(redisRows[i]["symbol"]) < asString(redisRows[j]["symbol"])
			}
			return di < dj
		})
		out := map[string]any{
			"source":           "nasdaq",
			"from":             from,
			"to":               to,
			"symbol_filter":    symbol,
			"count":            len(redisRows),
			"earningsCalendar": redisRows,
		}
		out["servedFrom"] = "redis"
		return out, nil
	}
	fetchedDays := make(map[string][]map[string]any, 8)
	apiRows := make([]map[string]any, 0, 64)
	var firstErr error
	for d := fromTS; !d.After(toTS); d = d.AddDate(0, 0, 1) {
		day := d.Format("2006-01-02")
		dayRows, err := n.fetchEarningsCalendarDay(ctx, day, symbol)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if len(dayRows) == 0 {
			continue
		}
		fetchedDays[day] = dayRows
		apiRows = append(apiRows, dayRows...)
	}
	if len(apiRows) > 0 {
		sort.Slice(apiRows, func(i, j int) bool {
			di := asString(apiRows[i]["date"])
			dj := asString(apiRows[j]["date"])
			if di == dj {
				return asString(apiRows[i]["symbol"]) < asString(apiRows[j]["symbol"])
			}
			return di < dj
		})
		n.setCachedCalendars(ctx, fetchedDays)
		_ = n.insertNasdaqCalendarRows(ctx, apiRows)
		out := map[string]any{
			"source":           "nasdaq",
			"from":             from,
			"to":               to,
			"symbol_filter":    symbol,
			"count":            len(apiRows),
			"earningsCalendar": apiRows,
		}
		out["servedFrom"] = "nasdaq_api_range"
		return out, nil
	}
	if firstErr != nil {
		return nil, firstErr
	}
	out := map[string]any{
		"source":           "nasdaq",
		"from":             from,
		"to":               to,
		"symbol_filter":    symbol,
		"count":            0,
		"earningsCalendar": []map[string]any{},
	}
	out["servedFrom"] = "nasdaq_api_range"
	return out, nil
}

func (n *NasdaqEarningsEngine) fetchStockEarningsForEstimate(ctx context.Context, symbol string) (map[string]any, error) {
	if local := n.fetchStockEarningsFromClickHouse(ctx, symbol); len(local) > 0 {
		return map[string]any{
			"source":   "nasdaq",
			"symbol":   symbol,
			"count":    len(local),
			"earnings": local,
			"servedFrom": "clickhouse",
		}, nil
	}
	return n.FetchStockEarnings(ctx, symbol)
}

func calendarRows(calendar map[string]any) ([]map[string]any, bool) {
	if calendar == nil {
		return nil, false
	}
	rows := mapSlice(calendar["earningsCalendar"])
	return rows, len(rows) > 0
}

func (n *NasdaqEarningsEngine) buildCalendarPayload(from, to, symbol string, rows []map[string]any) map[string]any {
	normalized := n.normalizeCalendarEventRows(rows)
	return map[string]any{
		"source":           "nasdaq",
		"exchange":         "NASDAQ",
		"from":             from,
		"to":               to,
		"symbol_filter":    normalizeSymbol(symbol),
		"count":            len(normalized),
		"calendarEvents":   normalized,
		"earningsCalendar": normalized,
	}
}

func (n *NasdaqEarningsEngine) normalizeCalendarEventRows(rows []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, map[string]any{
			"exchange":         asString(row["exchange"]),
			"symbol":           asString(row["symbol"]),
			"name":             asString(row["name"]),
			"date":             asString(row["date"]),
			"eventTimestamp":   row["eventTimestamp"],
			"eventType":        asString(row["eventType"]),
			"eventCategory":    asString(row["eventCategory"]),
			"eventSubtype":     asString(row["eventSubtype"]),
			"eventTime":        asString(row["eventTime"]),
			"eventPriority":    row["eventPriority"],
			"eventVersion":     row["eventVersion"],
			"announcementText": asString(row["announcementText"]),
			"announcementId":   asString(row["announcementId"]),
			"impactScore":      row["impactScore"],
			"isUpcomingEvent":  row["isUpcomingEvent"],
			"eventHash":        asString(row["eventHash"]),
			"daysToEvent":      row["daysToEvent"],
			"daysSinceEvent":   row["daysSinceEvent"],
			"ingestedAt":       row["ingestedAt"],
			"source":           asString(row["source"]),
			"provider":         asString(row["provider"]),
			"rawSource":        asString(row["rawSource"]),
		})
	}
	return out
}

func (n *NasdaqEarningsEngine) addNormalizedCalendarFields(row map[string]any, nowUTC time.Time) {
	date := normalizeDate(asString(row["date"]))
	ts, err := time.Parse("2006-01-02", date)
	if err != nil {
		ts = nowUTC
	}
	announcement := strings.TrimSpace(asString(row["name"]))
	if announcement == "" {
		announcement = "nasdaq earnings calendar"
	}
	cleanAnnouncement := strings.ToLower(strings.TrimSpace(announcement))
	symbol := normalizeSymbol(asString(row["symbol"]))
	eventType := "earnings"
	eventHash := fmt.Sprintf("%x", sha1.Sum([]byte(symbol+"|"+eventType+"|"+date+"|"+cleanAnnouncement)))
	daysToEvent := 0
	daysSinceEvent := 0
	if ts.After(nowUTC) {
		daysToEvent = int(ts.Sub(nowUTC).Hours() / 24)
	} else {
		daysSinceEvent = int(nowUTC.Sub(ts).Hours() / 24)
	}
	row["exchange"] = "NASDAQ"
	row["eventTimestamp"] = ts.UnixMilli()
	row["eventType"] = eventType
	row["eventCategory"] = "earnings"
	row["eventSubtype"] = "earnings"
	row["eventTime"] = asString(row["timeClass"])
	row["eventPriority"] = 3
	row["eventVersion"] = 1
	row["announcementText"] = announcement
	row["announcementId"] = symbol + ":" + date
	row["impactScore"] = 0.7
	row["isUpcomingEvent"] = ts.After(nowUTC)
	row["eventHash"] = eventHash
	row["daysToEvent"] = daysToEvent
	row["daysSinceEvent"] = daysSinceEvent
	row["ingestedAt"] = nowUTC.UnixMilli()
	row["provider"] = "nasdaq"
	row["rawSource"] = "nasdaq_earnings_calendar"
}

func mapSlice(v any) []map[string]any {
	if rows, ok := v.([]map[string]any); ok {
		return rows
	}
	anyRows, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(anyRows))
	for _, item := range anyRows {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out
}

func (n *NasdaqEarningsEngine) Close() error {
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

func (n *NasdaqEarningsEngine) getJSON(ctx context.Context, p string, params map[string]string, out any) error {
	base := strings.TrimRight(n.cfg.BaseURL, "/")
	u, err := url.Parse(base + p)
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

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := waitForRateLimit(ctx, n.rateLimiter); err != nil {
			return err
		}
		req, rErr := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if rErr != nil {
			return rErr
		}
		req.Header.Set("User-Agent", n.cfg.UserAgent)
		req.Header.Set("Accept", "application/json, text/plain, */*")
		req.Header.Set("Origin", "https://www.nasdaq.com")
		req.Header.Set("Referer", "https://www.nasdaq.com/")
		req.Header.Set("Accept-Language", "en-US,en;q=0.9")

		resp, cErr := n.client.Do(req)
		if cErr != nil {
			lastErr = cErr
			if attempt < 2 {
				_ = sleepWithContext(ctx, time.Second)
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode >= 500 {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("nasdaq transient failure path=%s status=%d", p, resp.StatusCode)
			if attempt < 2 {
				_ = sleepWithContext(ctx, time.Second)
			}
			continue
		}
		if resp.StatusCode >= 400 {
			msg, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return fmt.Errorf("nasdaq request failed path=%s status=%d body=%s", p, resp.StatusCode, strings.TrimSpace(string(msg)))
		}
		dErr := json.NewDecoder(resp.Body).Decode(out)
		_ = resp.Body.Close()
		if dErr != nil {
			return dErr
		}
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("nasdaq request failed with unknown error")
}

func (n *NasdaqEarningsEngine) insertNasdaqCalendarRows(ctx context.Context, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	var b strings.Builder
	pgRows := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out := map[string]any{
			"symbol":                normalizeSymbol(asString(row["symbol"])),
			"date":                  normalizeDate(asString(row["date"])),
			"name":                  asString(row["name"]),
			"hour":                  asString(row["hour"]),
			"time_classification":   asString(row["timeClass"]),
			"eps_estimate":          float64OrNil(row["epsEstimate"]),
			"number_of_estimates":   intOrNil(row["numberOfEstimates"]),
			"last_year_eps":         float64OrNil(row["lastYearEPS"]),
			"fiscal_quarter_ending": asString(row["fiscalQuarterEnding"]),
			"revenue_estimate":      float64OrNil(row["revenueEstimate"]),
			"market_cap":            asString(row["marketCapitalization"]),
			"market_cap_value":      float64OrNil(row["marketCapValue"]),
			"source":                "nasdaq",
			"ingested_at":           now,
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
		pgRows = append(pgRows, out)
	}
	query := fmt.Sprintf("INSERT INTO %s.nasdaq_earnings_calendar FORMAT JSONEachRow", n.cfg.ClickHouseDatabase)
	if err := n.clickhouseExec(ctx, query, []byte(b.String())); err != nil {
		return err
	}
	return n.mirrorNasdaqRowsToPostgres(ctx, "nasdaq_earnings_calendar", pgRows)
}

func (n *NasdaqEarningsEngine) insertNasdaqStockEarningsRows(ctx context.Context, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	var b strings.Builder
	pgRows := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out := map[string]any{
			"symbol":               normalizeSymbol(asString(row["symbol"])),
			"period":               asString(row["period"]),
			"report_date":          dateOrNil(normalizeDate(asString(row["reportDate"]))),
			"eps_actual":           toFloat(row["epsActual"]),
			"eps_estimate":         toFloat(row["epsEstimate"]),
			"surprise":             toFloat(row["surprise"]),
			"surprise_percent":     toFloat(row["surprisePercent"]),
			"number_of_estimates":  intOrNil(row["numberOfEstimates"]),
			"previous_quarter_eps": float64OrNil(row["previousQuarterEPS"]),
			"year_ago_eps":         float64OrNil(row["yearAgoEPS"]),
			"source":               "nasdaq",
			"ingested_at":          now,
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
		pgRows = append(pgRows, out)
	}
	query := fmt.Sprintf("INSERT INTO %s.nasdaq_stock_earnings FORMAT JSONEachRow", n.cfg.ClickHouseDatabase)
	if err := n.clickhouseExec(ctx, query, []byte(b.String())); err != nil {
		return err
	}
	return n.mirrorNasdaqRowsToPostgres(ctx, "nasdaq_stock_earnings", pgRows)
}

func (n *NasdaqEarningsEngine) insertNasdaqEarningsEstimateRows(ctx context.Context, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	var b strings.Builder
	pgRows := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out := map[string]any{
			"symbol":              normalizeSymbol(asString(row["symbol"])),
			"period":              asString(row["period"]),
			"eps_actual":          float64OrNil(row["epsActual"]),
			"eps_avg":             float64OrNil(row["epsAvg"]),
			"eps_low":             float64OrNil(row["epsLow"]),
			"eps_high":            float64OrNil(row["epsHigh"]),
			"revenue_avg":         float64OrNil(row["revenueAvg"]),
			"revenue_low":         float64OrNil(row["revenueLow"]),
			"revenue_high":        float64OrNil(row["revenueHigh"]),
			"number_of_estimates": intOrNil(row["numberOfEstimates"]),
			"confidence_score":    float64OrNil(row["confidenceScore"]),
			"estimate_source":     asString(row["estimateSource"]),
			"coverage":            asString(row["coverage"]),
			"source":              "nasdaq",
			"ingested_at":         now,
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
		pgRows = append(pgRows, out)
	}
	query := fmt.Sprintf("INSERT INTO %s.nasdaq_earnings_estimate FORMAT JSONEachRow", n.cfg.ClickHouseDatabase)
	if err := n.clickhouseExec(ctx, query, []byte(b.String())); err != nil {
		return err
	}
	return n.mirrorNasdaqRowsToPostgres(ctx, "nasdaq_earnings_estimate", pgRows)
}

func (n *NasdaqEarningsEngine) mirrorNasdaqRowsToPostgres(ctx context.Context, table string, rows []map[string]any) error {
	if n.pgStore == nil || len(rows) == 0 {
		return nil
	}
	switch table {
	case "nasdaq_earnings_calendar":
		const q = `INSERT INTO nasdaq_earnings_calendar
		(symbol, date, name, hour, time_classification, eps_estimate, number_of_estimates, last_year_eps, fiscal_quarter_ending, revenue_estimate, market_cap, market_cap_value, source, ingested_at)
		VALUES ($1, $2::date, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::timestamptz)`
		for _, row := range rows {
			if err := n.pgStore.Exec(ctx, q,
				asString(row["symbol"]),
				asString(row["date"]),
				asString(row["name"]),
				asString(row["hour"]),
				asString(row["time_classification"]),
				float64OrNil(row["eps_estimate"]),
				intOrNil(row["number_of_estimates"]),
				float64OrNil(row["last_year_eps"]),
				asString(row["fiscal_quarter_ending"]),
				float64OrNil(row["revenue_estimate"]),
				asString(row["market_cap"]),
				float64OrNil(row["market_cap_value"]),
				asString(row["source"]),
				asString(row["ingested_at"]),
			); err != nil {
				return err
			}
		}
	case "nasdaq_stock_earnings":
		const q = `INSERT INTO nasdaq_stock_earnings
		(symbol, period, report_date, eps_actual, eps_estimate, surprise, surprise_percent, number_of_estimates, previous_quarter_eps, year_ago_eps, source, ingested_at)
		VALUES ($1, $2, $3::date, $4, $5, $6, $7, $8, $9, $10, $11, $12::timestamptz)`
		for _, row := range rows {
			if err := n.pgStore.Exec(ctx, q,
				asString(row["symbol"]),
				asString(row["period"]),
				asString(row["report_date"]),
				toFloat(row["eps_actual"]),
				toFloat(row["eps_estimate"]),
				toFloat(row["surprise"]),
				toFloat(row["surprise_percent"]),
				intOrNil(row["number_of_estimates"]),
				float64OrNil(row["previous_quarter_eps"]),
				float64OrNil(row["year_ago_eps"]),
				asString(row["source"]),
				asString(row["ingested_at"]),
			); err != nil {
				return err
			}
		}
	case "nasdaq_earnings_estimate":
		const q = `INSERT INTO nasdaq_earnings_estimate
		(symbol, period, eps_actual, eps_avg, eps_low, eps_high, revenue_avg, revenue_low, revenue_high, number_of_estimates, confidence_score, estimate_source, coverage, source, ingested_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15::timestamptz)`
		for _, row := range rows {
			if err := n.pgStore.Exec(ctx, q,
				asString(row["symbol"]),
				asString(row["period"]),
				float64OrNil(row["eps_actual"]),
				float64OrNil(row["eps_avg"]),
				float64OrNil(row["eps_low"]),
				float64OrNil(row["eps_high"]),
				float64OrNil(row["revenue_avg"]),
				float64OrNil(row["revenue_low"]),
				float64OrNil(row["revenue_high"]),
				intOrNil(row["number_of_estimates"]),
				float64OrNil(row["confidence_score"]),
				asString(row["estimate_source"]),
				asString(row["coverage"]),
				asString(row["source"]),
				asString(row["ingested_at"]),
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (n *NasdaqEarningsEngine) clickhouseExec(ctx context.Context, query string, body []byte) error {
	endpoint := strings.TrimRight(n.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return errors.New("clickhouse endpoint is not configured")
	}
	client := n.chClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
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
	resp, err := client.Do(req)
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

func (n *NasdaqEarningsEngine) fetchEarningsCalendarDay(ctx context.Context, date, symbol string) ([]map[string]any, error) {
	raw := map[string]any{}
	if err := n.getJSON(ctx, "/api/calendar/earnings", map[string]string{"date": date}, &raw); err != nil {
		return nil, err
	}
	rows := rowsFromEnvelope(raw, "rows")
	filtered := make([]map[string]any, 0, len(rows))
	query := strings.TrimSpace(symbol)
	symbol = normalizeSymbol(symbol)
	nowUTC := time.Now().UTC()
	for _, row := range rows {
		rowSymbol := normalizeSymbol(asString(row["symbol"]))
		if symbol != "" {
			name := strings.ToLower(asString(row["name"]))
			if rowSymbol != symbol && !strings.Contains(name, strings.ToLower(query)) {
				continue
			}
		}
		out := map[string]any{
			"symbol":               rowSymbol,
			"date":                 date,
			"name":                 asString(row["name"]),
			"hour":                 asString(row["time"]),
			"timeClass":            mapEarningsTimeClass(asString(row["time"])),
			"epsEstimate":          asFloatPtrString(asString(row["epsForecast"])),
			"numberOfEstimates":    asIntPtrString(asString(row["noOfEstimates"])),
			"lastYearEPS":          asFloatPtrString(asString(row["lastYearEPS"])),
			"fiscalQuarterEnding":  asString(row["fiscalQuarterEnding"]),
			"revenueEstimate":      float64PtrFromFinancialString(firstNonEmptyMapValue(row, "revenueForecast", "revenueEstimate", "consensusRevenueForecast")),
			"marketCapitalization": asString(row["marketCap"]),
			"marketCapValue":       float64PtrFromFinancialString(asString(row["marketCap"])),
			"source":               "nasdaq",
		}
		n.addNormalizedCalendarFields(out, nowUTC)
		filtered = append(filtered, out)
	}
	return filtered, nil
}

func (n *NasdaqEarningsEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string) ([]map[string]any, error) {
	endpoint := strings.TrimRight(n.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	client := n.chClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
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
	resp, err := client.Do(req)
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

type earningsAnalytics struct {
	Volatility                  float64
	Samples                     int
	MeanSurprise                float64
	StdSurprise                 float64
	BeatRate                    float64
	EarningsMomentum            float64
	Confidence                  float64
	EarningsEdge                float64
	EarningsDrift               float64
	PostEarningsDrift5D         float64
	DirectionalDrift5D          float64
	MarketDrift5D               float64
	RelativeDrift5D             float64
	ExpectedPostEarningsDrift5D float64
	DriftSamples                int
}

func (n *NasdaqEarningsEngine) getEarningsAnalytics(ctx context.Context, symbol string) (earningsAnalytics, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return earningsAnalytics{}, errors.New("symbol is required")
	}
	if cached, ok := n.getCachedAnalytics(ctx, symbol); ok {
		if cached.DriftSamples == 0 {
			n.enrichPostEarningsDrift(ctx, symbol, &cached)
			n.setCachedAnalytics(ctx, symbol, cached)
		}
		return cached, nil
	}
	if mv, ok := n.getEarningsAnalyticsFromMaterialized(ctx, symbol); ok {
		n.enrichPostEarningsDrift(ctx, symbol, &mv)
		n.setCachedAnalytics(ctx, symbol, mv)
		return mv, nil
	}
	query := fmt.Sprintf(`
SELECT
    stddevSamp(surprise_percent) AS volatility,
    avg(surprise) AS mean_surprise,
    stddevSamp(surprise) AS std_surprise,
    countIf(surprise_percent != 0) AS samples,
    if(countIf(surprise_percent != 0) > 0, countIf(surprise > 0) / countIf(surprise_percent != 0), 0) AS beat_rate
FROM %s.nasdaq_stock_earnings
WHERE symbol = {symbol:String}
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase)
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil {
		return earningsAnalytics{}, err
	}
	if len(rows) == 0 {
		return earningsAnalytics{}, nil
	}

	volatility := toFloat(rows[0]["volatility"])
	mean := toFloat(rows[0]["mean_surprise"])
	std := toFloat(rows[0]["std_surprise"])
	samples := intFromAny(rows[0]["samples"])
	beatRate := toFloat(rows[0]["beat_rate"])
	if math.IsNaN(volatility) || math.IsInf(volatility, 0) {
		volatility = 0
	}
	if math.IsNaN(mean) || math.IsInf(mean, 0) {
		mean = 0
	}
	if math.IsNaN(std) || math.IsInf(std, 0) || std < 0 {
		std = 0
	}
	if math.IsNaN(beatRate) || math.IsInf(beatRate, 0) || beatRate < 0 {
		beatRate = 0
	}
	if beatRate > 1 {
		beatRate = 1
	}

	confidence := 0.0
	if samples > 1 {
		confidence = 1 / (1 + (volatility / 100.0))
		if confidence < 0 {
			confidence = 0
		}
		if confidence > 1 {
			confidence = 1
		}
	}

	edge := 0.0
	if std > 0 {
		if std > 0.0001 {
			edge = mean / std
		}
	}
	if math.Abs(edge) > 10 {
		if edge > 0 {
			edge = 10
		} else {
			edge = -10
		}
	}
	if math.IsNaN(edge) || math.IsInf(edge, 0) {
		edge = 0
	}
	drift := mean * confidence
	if math.IsNaN(drift) || math.IsInf(drift, 0) {
		drift = 0
	}
	momentum := mean * math.Log(float64(samples)+1) * confidence
	if math.IsNaN(momentum) || math.IsInf(momentum, 0) {
		momentum = 0
	}

	out := earningsAnalytics{
		Volatility:       volatility,
		Samples:          samples,
		MeanSurprise:     mean,
		StdSurprise:      std,
		BeatRate:         beatRate,
		EarningsMomentum: momentum,
		Confidence:       confidence,
		EarningsEdge:     edge,
		EarningsDrift:    drift,
	}
	n.enrichPostEarningsDrift(ctx, symbol, &out)
	n.setCachedAnalytics(ctx, symbol, out)
	return out, nil
}

func (n *NasdaqEarningsEngine) enrichPostEarningsDrift(ctx context.Context, symbol string, analytics *earningsAnalytics) {
	if analytics == nil {
		return
	}
	postDrift, directionalDrift, marketDrift, relativeDrift, samples, err := n.getPostEarningsDrift5D(ctx, symbol)
	if err != nil {
		return
	}
	analytics.PostEarningsDrift5D = postDrift
	analytics.DirectionalDrift5D = directionalDrift
	analytics.MarketDrift5D = marketDrift
	analytics.RelativeDrift5D = relativeDrift
	analytics.DriftSamples = samples

	sign := 0.0
	if analytics.MeanSurprise > 0 {
		sign = 1
	} else if analytics.MeanSurprise < 0 {
		sign = -1
	}
	analytics.ExpectedPostEarningsDrift5D = directionalDrift * sign * analytics.Confidence * math.Log(float64(samples)+1)
	if math.IsNaN(analytics.ExpectedPostEarningsDrift5D) || math.IsInf(analytics.ExpectedPostEarningsDrift5D, 0) {
		analytics.ExpectedPostEarningsDrift5D = 0
	}
}

func (n *NasdaqEarningsEngine) getPostEarningsDrift5D(ctx context.Context, symbol string) (float64, float64, float64, float64, int, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return 0, 0, 0, 0, 0, errors.New("symbol is required")
	}
	query := fmt.Sprintf(`WITH earnings AS (
    SELECT
        symbol,
        report_date,
        surprise_percent
    FROM %s.nasdaq_stock_earnings
    WHERE symbol = {symbol:String}
      AND report_date IS NOT NULL
      AND surprise_percent != 0
)
SELECT
    avg(((p5.close_price - p0.close_price) / p0.close_price) * 100.0) AS post_earnings_drift_5d,
    avg((((p5.close_price - p0.close_price) / p0.close_price) * 100.0) * sign(e.surprise_percent)) AS directional_drift_5d,
    count() AS drift_samples
FROM earnings e
INNER JOIN %s.daily_candles p0
    ON p0.symbol = e.symbol AND p0.d = e.report_date
INNER JOIN %s.daily_candles p5
    ON p5.symbol = e.symbol AND p5.d = addDays(e.report_date, 5)
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase, n.cfg.ClickHouseDatabase, n.cfg.ClickHouseDatabase)
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return 0, 0, 0, 0, 0, err
	}
	postDrift := toFloat(rows[0]["post_earnings_drift_5d"])
	directionalDrift := toFloat(rows[0]["directional_drift_5d"])
	samples := intFromAny(rows[0]["drift_samples"])
	marketDrift := 0.0
	relativeDrift := 0.0
	if math.IsNaN(postDrift) || math.IsInf(postDrift, 0) {
		postDrift = 0
	}
	if math.IsNaN(directionalDrift) || math.IsInf(directionalDrift, 0) {
		directionalDrift = 0
	}
	if m, mErr := n.getMarketPostEarningsDrift5D(ctx, symbol); mErr == nil {
		marketDrift = m
	}
	relativeDrift = postDrift - marketDrift
	if math.IsNaN(relativeDrift) || math.IsInf(relativeDrift, 0) {
		relativeDrift = 0
	}
	return postDrift, directionalDrift, marketDrift, relativeDrift, samples, nil
}

func (n *NasdaqEarningsEngine) getMarketPostEarningsDrift5D(ctx context.Context, symbol string) (float64, error) {
	query := fmt.Sprintf(`WITH earnings_dates AS (
    SELECT report_date
    FROM %s.nasdaq_stock_earnings
    WHERE symbol = {symbol:String}
      AND report_date IS NOT NULL
      AND surprise_percent != 0
)
SELECT avg(((p5.close_price - p0.close_price) / p0.close_price) * 100.0) AS market_drift_5d
FROM earnings_dates e
INNER JOIN %s.daily_candles p0
    ON p0.symbol = 'SPY' AND p0.d = e.report_date
INNER JOIN %s.daily_candles p5
    ON p5.symbol = 'SPY' AND p5.d = addDays(e.report_date, 5)
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase, n.cfg.ClickHouseDatabase, n.cfg.ClickHouseDatabase)
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	marketDrift := toFloat(rows[0]["market_drift_5d"])
	if math.IsNaN(marketDrift) || math.IsInf(marketDrift, 0) {
		return 0, nil
	}
	return marketDrift, nil
}

func (n *NasdaqEarningsEngine) latestStockEarningsIngestedAt(ctx context.Context, symbol string) time.Time {
	query := fmt.Sprintf(`SELECT
max(ingested_at) AS latest_ingested_at
FROM %s.nasdaq_stock_earnings
WHERE symbol = {symbol:String}
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase)
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return time.Time{}
	}
	ts, err := parseClickHouseDateTime(asString(rows[0]["latest_ingested_at"]))
	if err != nil {
		return time.Time{}
	}
	return ts
}

func parseClickHouseDateTime(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, errors.New("empty datetime")
	}
	layouts := []string{
		"2006-01-02 15:04:05",
		"2006-01-02 15:04:05.999",
		"2006-01-02 15:04:05.999999",
		time.RFC3339,
		time.RFC3339Nano,
	}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, raw); err == nil {
			return ts, nil
		}
	}
	return time.Time{}, errors.New("unable to parse datetime")
}

func (n *NasdaqEarningsEngine) getEarningsAnalyticsFromMaterialized(ctx context.Context, symbol string) (earningsAnalytics, bool) {
	query := fmt.Sprintf(`SELECT
volatility,
mean_surprise,
std_surprise,
samples,
beat_rate,
earnings_momentum,
confidence,
earnings_edge,
earnings_drift,
ingested_at
FROM %s.earnings_analytics
WHERE symbol = {symbol:String}
ORDER BY ingested_at DESC
LIMIT 1
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase)
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return earningsAnalytics{}, false
	}
	volatility := toFloat(rows[0]["volatility"])
	mean := toFloat(rows[0]["mean_surprise"])
	std := toFloat(rows[0]["std_surprise"])
	samples := intFromAny(rows[0]["samples"])
	beatRate := toFloat(rows[0]["beat_rate"])
	momentum := toFloat(rows[0]["earnings_momentum"])
	confidence := toFloat(rows[0]["confidence"])
	edge := toFloat(rows[0]["earnings_edge"])
	drift := toFloat(rows[0]["earnings_drift"])
	mvIngestedAt := asString(rows[0]["ingested_at"])

	if math.IsNaN(volatility) || math.IsInf(volatility, 0) {
		volatility = 0
	}
	if math.IsNaN(mean) || math.IsInf(mean, 0) {
		mean = 0
	}
	if math.IsNaN(std) || math.IsInf(std, 0) || std < 0 {
		std = 0
	}
	if math.IsNaN(beatRate) || math.IsInf(beatRate, 0) || beatRate < 0 {
		beatRate = 0
	}
	if beatRate > 1 {
		beatRate = 1
	}
	if math.IsNaN(momentum) || math.IsInf(momentum, 0) {
		momentum = 0
	}
	if math.IsNaN(confidence) || math.IsInf(confidence, 0) || confidence < 0 {
		confidence = 0
	}
	if confidence > 1 {
		confidence = 1
	}
	momentum = mean * math.Log(float64(samples)+1) * confidence
	if math.IsNaN(momentum) || math.IsInf(momentum, 0) {
		momentum = 0
	}
	if std <= 0.0001 {
		edge = 0
	}
	if math.IsNaN(edge) || math.IsInf(edge, 0) {
		edge = 0
	}
	if math.Abs(edge) > 10 {
		if edge > 0 {
			edge = 10
		} else {
			edge = -10
		}
	}
	if mvTS, err := parseClickHouseDateTime(mvIngestedAt); err == nil {
		if latestTS := n.latestStockEarningsIngestedAt(ctx, symbol); !latestTS.IsZero() && latestTS.After(mvTS.Add(2*time.Second)) {
			return earningsAnalytics{}, false
		}
	}

	return earningsAnalytics{
		Volatility:       volatility,
		Samples:          samples,
		MeanSurprise:     mean,
		StdSurprise:      std,
		BeatRate:         beatRate,
		EarningsMomentum: momentum,
		Confidence:       confidence,
		EarningsEdge:     edge,
		EarningsDrift:    drift,
	}, true
}

func estimateCacheKey(symbol string) string {
	return "nasdaq:earnings:estimate:" + normalizeSymbol(symbol)
}

func (n *NasdaqEarningsEngine) getCachedEstimate(ctx context.Context, symbol string) map[string]any {
	if n.redisClient == nil || strings.TrimSpace(symbol) == "" {
		return nil
	}
	raw, err := n.redisClient.Get(ctx, estimateCacheKey(symbol)).Bytes()
	if err != nil || len(raw) == 0 {
		return nil
	}
	if decoded, derr := gzipDecompress(raw); derr == nil && decoded != "" {
		var out map[string]any
		if json.Unmarshal([]byte(decoded), &out) == nil {
			return out
		}
	}
	var out map[string]any
	if json.Unmarshal(raw, &out) == nil {
		return out
	}
	return nil
}

func (n *NasdaqEarningsEngine) setCachedEstimate(ctx context.Context, symbol string, payload map[string]any) {
	if n.redisClient == nil || strings.TrimSpace(symbol) == "" || payload == nil {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	data := raw
	if compressed, cerr := gzipCompress(raw); cerr == nil {
		data = compressed
	}
	ttl := n.cfg.AnalyticsCacheTTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	_ = n.redisClient.Set(ctx, estimateCacheKey(symbol), data, ttl).Err()
}

func (n *NasdaqEarningsEngine) deleteCachedEstimate(ctx context.Context, symbol string) {
	if n.redisClient == nil || strings.TrimSpace(symbol) == "" {
		return
	}
	_ = n.redisClient.Del(ctx, estimateCacheKey(symbol)).Err()
}

func (n *NasdaqEarningsEngine) fetchEstimateFromClickHouse(ctx context.Context, symbol string) map[string]any {
	rows, err := n.clickhouseQueryJSONEachRow(ctx, fmt.Sprintf(`SELECT
symbol,
period,
eps_actual,
eps_avg,
eps_low,
eps_high,
revenue_avg,
revenue_low,
revenue_high,
number_of_estimates,
estimate_source,
coverage
FROM %s.nasdaq_earnings_estimate
WHERE symbol = {symbol:String}
ORDER BY period DESC
LIMIT 16
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase), map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return nil
	}
	analytics, _ := n.getEarningsAnalytics(ctx, symbol)
	marketCap := n.fetchLatestMarketCapFromClickHouse(ctx, symbol)
	estimates := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		epsLow := float64OrNil(row["eps_low"])
		epsHigh := float64OrNil(row["eps_high"])
		revenueAvg := float64OrNil(row["revenue_avg"])
		missingFields := []string{"revenueLow", "revenueHigh"}
		if revenueAvg == nil {
			missingFields = append(missingFields, "revenueAvg")
		}
		if epsLow == nil {
			missingFields = append(missingFields, "epsLow")
		}
		if epsHigh == nil {
			missingFields = append(missingFields, "epsHigh")
		}
		estimates = append(estimates, map[string]any{
			"symbol":            asString(row["symbol"]),
			"period":            asString(row["period"]),
			"epsActual":         float64OrNil(row["eps_actual"]),
			"epsAvg":            float64OrNil(row["eps_avg"]),
			"epsLow":            epsLow,
			"epsHigh":           epsHigh,
			"revenueAvg":        revenueAvg,
			"revenueLow":        float64OrNil(row["revenue_low"]),
			"revenueHigh":       float64OrNil(row["revenue_high"]),
			"numberOfEstimates": intOrNil(row["number_of_estimates"]),
			"estimateSource":    asString(row["estimate_source"]),
			"coverage":          asString(row["coverage"]),
			"confidenceScore":   analytics.Confidence,
			"missingFields":     missingFields,
			"fiscalQuarterEnding": asString(row["period"]),
			"marketCapitalization": marketCap,
		})
	}
	return map[string]any{
		"source":    "nasdaq",
		"symbol":    symbol,
		"count":     len(estimates),
		"estimate":  estimates,
		"coverage":  "partial",
		"note":      "Nasdaq public data provides partial estimate coverage vs full paid estimate datasets.",
		"supported": []string{"epsAvg", "epsActual", "numberOfEstimates"},
		"missing":   []string{"epsLow", "epsHigh", "revenueLow", "revenueHigh"},
		"confidenceModel": map[string]any{
			"formula":         "1 / (1 + (stddev_surprise_percent / 100))",
			"confidenceScore": analytics.Confidence,
			"volatility":      analytics.Volatility,
			"samples":         analytics.Samples,
			"beatRate":        analytics.BeatRate,
			"earningsMomentum": analytics.EarningsMomentum,
			"error":           "",
		},
		"surpriseStats": map[string]any{
			"meanSurprise":                analytics.MeanSurprise,
			"stdSurprise":                 analytics.StdSurprise,
			"earningsEdge":                analytics.EarningsEdge,
			"earningsDrift":               analytics.EarningsDrift,
			"postEarningsDrift5D":         analytics.PostEarningsDrift5D,
			"directionalDrift5D":          analytics.DirectionalDrift5D,
			"marketDrift5D":               analytics.MarketDrift5D,
			"relativeDrift5D":             analytics.RelativeDrift5D,
			"expectedPostEarningsDrift5D": analytics.ExpectedPostEarningsDrift5D,
			"driftSamples":                analytics.DriftSamples,
			"error":                       "",
		},
		"earningsEdge":                analytics.EarningsEdge,
		"earningsDrift":               analytics.EarningsDrift,
		"earningsMomentum":            analytics.EarningsMomentum,
		"beatRate":                    analytics.BeatRate,
		"postEarningsDrift5D":         analytics.PostEarningsDrift5D,
		"relativeDrift5D":             analytics.RelativeDrift5D,
		"expectedPostEarningsDrift5D": analytics.ExpectedPostEarningsDrift5D,
	}
}

func (n *NasdaqEarningsEngine) fetchLatestMarketCapFromClickHouse(ctx context.Context, symbol string) string {
	// Primary source: fundamentals table (canonical market cap source).
	fundRows, fundErr := n.clickhouseQueryJSONEachRow(ctx, fmt.Sprintf(`SELECT
market_cap
FROM %s.fundamentals
WHERE (upper(ticker) = upper({symbol:String})
   OR upper(instrument_id) = upper({symbol:String})
   OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String}))
  AND market_cap > 0
ORDER BY updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase), map[string]string{"symbol": symbol})
	if fundErr == nil && len(fundRows) > 0 {
		return asString(fundRows[0]["market_cap"])
	}

	rows, err := n.clickhouseQueryJSONEachRow(ctx, fmt.Sprintf(`SELECT
market_cap
FROM %s.nasdaq_earnings_calendar
WHERE symbol = {symbol:String}
  AND market_cap != ''
ORDER BY date DESC
LIMIT 1
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase), map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return ""
	}
	return asString(rows[0]["market_cap"])
}

func (n *NasdaqEarningsEngine) fetchStockEarningsFromClickHouse(ctx context.Context, symbol string) []map[string]any {
	rows, err := n.clickhouseQueryJSONEachRow(ctx, fmt.Sprintf(`SELECT
period,
report_date,
eps_actual,
eps_estimate,
surprise,
surprise_percent,
number_of_estimates,
previous_quarter_eps,
year_ago_eps
FROM %s.nasdaq_stock_earnings
WHERE symbol = {symbol:String}
ORDER BY period DESC
LIMIT 24
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase), map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, map[string]any{
			"symbol":                symbol,
			"period":                asString(row["period"]),
			"epsActual":             toFloat(row["eps_actual"]),
			"epsEstimate":           toFloat(row["eps_estimate"]),
			"surprise":              toFloat(row["surprise"]),
			"surprisePercent":       toFloat(row["surprise_percent"]),
			"reportDate":            normalizeDate(asString(row["report_date"])),
			"numberOfEstimates":     intOrNil(row["number_of_estimates"]),
			"previousQuarterEPS":    float64OrNil(row["previous_quarter_eps"]),
			"yearAgoEPS":            float64OrNil(row["year_ago_eps"]),
			"consensusForecastText": asString(row["eps_estimate"]),
			"source":                "nasdaq",
		})
	}
	return out
}

func analyticsCacheKey(symbol string) string {
	return "nasdaq:earnings:analytics:" + normalizeSymbol(symbol)
}

func (n *NasdaqEarningsEngine) getCachedAnalytics(ctx context.Context, symbol string) (earningsAnalytics, bool) {
	if n.redisClient == nil {
		return earningsAnalytics{}, false
	}
	raw, err := n.redisClient.Get(ctx, analyticsCacheKey(symbol)).Bytes()
	if err != nil || len(raw) == 0 {
		return earningsAnalytics{}, false
	}
	if decoded, derr := gzipDecompress(raw); derr == nil && decoded != "" {
		var out earningsAnalytics
		if json.Unmarshal([]byte(decoded), &out) == nil {
			return out, true
		}
	}
	var out earningsAnalytics
	if json.Unmarshal(raw, &out) == nil {
		return out, true
	}
	return earningsAnalytics{}, false
}

func (n *NasdaqEarningsEngine) setCachedAnalytics(ctx context.Context, symbol string, analytics earningsAnalytics) {
	if n.redisClient == nil || strings.TrimSpace(symbol) == "" {
		return
	}
	raw, err := json.Marshal(analytics)
	if err != nil {
		return
	}
	data := raw
	if compressed, cerr := gzipCompress(raw); cerr == nil {
		data = compressed
	}
	ttl := n.cfg.AnalyticsCacheTTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	_ = n.redisClient.Set(ctx, analyticsCacheKey(symbol), data, ttl).Err()
}

func (n *NasdaqEarningsEngine) deleteCachedAnalytics(ctx context.Context, symbol string) {
	if n.redisClient == nil || strings.TrimSpace(symbol) == "" {
		return
	}
	_ = n.redisClient.Del(ctx, analyticsCacheKey(symbol)).Err()
}

func (n *NasdaqEarningsEngine) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if n.initErr != nil {
		return n.initErr
	}
	if n.store == nil {
		return errors.New("nasdaq store is not initialized")
	}
	payloadWithCurrency := payload
	if m, ok := payload.(map[string]any); ok {
		copied := make(map[string]any, len(m)+1)
		for k, v := range m {
			copied[k] = v
		}
		copied["exchange"] = nasdaqExchange
		copied["currency"] = nasdaqCurrency
		payloadWithCurrency = copied
	}
	raw, err := json.Marshal(payloadWithCurrency)
	if err != nil {
		return err
	}
	return n.store.Save(ctx, storage.MarketDataRecord{
		Provider: "nasdaq",
		Category: category,
		Endpoint: endpoint,
		Symbol:   normalizeSymbol(symbol),
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

func rowsFromEnvelope(payload map[string]any, keys ...string) []map[string]any {
	data, ok := payload["data"].(map[string]any)
	if !ok {
		return nil
	}
	cur := any(data)
	for _, k := range keys {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[k]
	}
	rowsAny, ok := cur.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(rowsAny))
	for _, item := range rowsAny {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out
}

func normalizeDateOrToday(raw string) string {
	v := normalizeDate(raw)
	if v != "" {
		return v
	}
	return time.Now().UTC().Format("2006-01-02")
}

func normalizeDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	layouts := []string{"2006-01-02", "01/02/2006", "Jan 2, 2006", "02-Jan-2006"}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, raw); err == nil {
			return ts.Format("2006-01-02")
		}
	}
	return raw
}

func parseOptionalDateRange(from, to string) (time.Time, time.Time, error) {
	var fromTS, toTS time.Time
	if strings.TrimSpace(from) != "" {
		t, err := time.Parse("2006-01-02", from)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid from date (expected YYYY-MM-DD): %w", err)
		}
		fromTS = t
	}
	if strings.TrimSpace(to) != "" {
		t, err := time.Parse("2006-01-02", to)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid to date (expected YYYY-MM-DD): %w", err)
		}
		toTS = t
	}
	return fromTS, toTS, nil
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

func normalizeSymbol(symbol string) string {
	return strings.ToUpper(strings.TrimSpace(symbol))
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

func parseFloatOrZero(raw string) float64 {
	return toFloat(strings.TrimSpace(raw))
}

func asFloatPtrString(raw string) *float64 {
	raw = strings.TrimSpace(strings.ReplaceAll(raw, ",", ""))
	if raw == "" || raw == "-" || strings.EqualFold(raw, "n/a") {
		return nil
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil
	}
	return &f
}

func asIntPtrString(raw string) *int {
	raw = strings.TrimSpace(strings.ReplaceAll(raw, ",", ""))
	if raw == "" || raw == "-" || strings.EqualFold(raw, "n/a") {
		return nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return nil
	}
	return &n
}

func dateOrNil(raw string) *string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	return &raw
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

func firstNonEmptyMapValue(m map[string]any, keys ...string) string {
	for _, key := range keys {
		v := strings.TrimSpace(asString(m[key]))
		if v != "" && !strings.EqualFold(v, "n/a") && v != "-" {
			return v
		}
	}
	return ""
}

func float64PtrFromFinancialString(raw string) *float64 {
	v, ok := parseFinancialNumber(raw)
	if !ok {
		return nil
	}
	return &v
}

func parseFinancialNumber(raw string) (float64, bool) {
	s := strings.TrimSpace(strings.ToUpper(raw))
	if s == "" || s == "-" || s == "N/A" {
		return 0, false
	}
	s = strings.ReplaceAll(s, "$", "")
	s = strings.ReplaceAll(s, ",", "")
	mult := 1.0
	switch {
	case strings.HasSuffix(s, "T"):
		mult = 1_000_000_000_000
		s = strings.TrimSuffix(s, "T")
	case strings.HasSuffix(s, "B"):
		mult = 1_000_000_000
		s = strings.TrimSuffix(s, "B")
	case strings.HasSuffix(s, "M"):
		mult = 1_000_000
		s = strings.TrimSuffix(s, "M")
	case strings.HasSuffix(s, "K"):
		mult = 1_000
		s = strings.TrimSuffix(s, "K")
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, false
	}
	return f * mult, true
}

func mapEarningsTimeClass(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(s, "before market open"), strings.Contains(s, "before open"):
		return "BMO"
	case strings.Contains(s, "after market close"), strings.Contains(s, "after close"):
		return "AMC"
	case strings.Contains(s, "during market"), strings.Contains(s, "market hours"):
		return "DMH"
	default:
		return "UNKNOWN"
	}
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

func filterCalendarRowsBySymbol(rows []map[string]any, symbol string) []map[string]any {
	query := strings.TrimSpace(symbol)
	symbol = normalizeSymbol(symbol)
	if symbol == "" || len(rows) == 0 {
		return rows
	}
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		name := strings.ToLower(asString(row["name"]))
		if normalizeSymbol(asString(row["symbol"])) == symbol || strings.Contains(name, strings.ToLower(query)) {
			out = append(out, row)
		}
	}
	return out
}

func calendarCacheKey(date string) string {
	return "nasdaq:earnings:" + strings.TrimSpace(date)
}

func (n *NasdaqEarningsEngine) getCachedCalendar(ctx context.Context, date string) []map[string]any {
	if n.redisClient == nil {
		return nil
	}
	raw, err := n.redisClient.Get(ctx, calendarCacheKey(date)).Bytes()
	if err != nil || len(raw) == 0 {
		return nil
	}
	if decoded, derr := gzipDecompress(raw); derr == nil && decoded != "" {
		var out []map[string]any
		if json.Unmarshal([]byte(decoded), &out) == nil {
			return out
		}
	}
	var out []map[string]any
	if json.Unmarshal(raw, &out) == nil {
		return out
	}
	return nil
}

func (n *NasdaqEarningsEngine) setCachedCalendar(ctx context.Context, date string, rows []map[string]any) {
	if n.redisClient == nil || strings.TrimSpace(date) == "" || len(rows) == 0 {
		return
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return
	}
	data := raw
	if compressed, cerr := gzipCompress(raw); cerr == nil {
		data = compressed
	}
	ttl := n.cfg.CalendarCacheTTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	_ = n.redisClient.Set(ctx, calendarCacheKey(date), data, ttl).Err()
}

func (n *NasdaqEarningsEngine) setCachedCalendars(ctx context.Context, dayRows map[string][]map[string]any) {
	if n.redisClient == nil || len(dayRows) == 0 {
		return
	}
	ttl := n.cfg.CalendarCacheTTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	pipe := n.redisClient.Pipeline()
	for day, rows := range dayRows {
		if strings.TrimSpace(day) == "" || len(rows) == 0 {
			continue
		}
		raw, err := json.Marshal(rows)
		if err != nil {
			continue
		}
		data := raw
		if compressed, cerr := gzipCompress(raw); cerr == nil {
			data = compressed
		}
		pipe.Set(ctx, calendarCacheKey(day), data, ttl)
	}
	_, _ = pipe.Exec(ctx)
}

func (n *NasdaqEarningsEngine) fetchCalendarFromClickHouse(ctx context.Context, fromTS, toTS time.Time, symbol string) []map[string]any {
	if fromTS.IsZero() || toTS.IsZero() {
		return nil
	}
	conditions := []string{"date >= {from_date:Date}", "date <= {to_date:Date}"}
	params := map[string]string{
		"from_date": fromTS.Format("2006-01-02"),
		"to_date":   toTS.Format("2006-01-02"),
	}
	if symbol != "" {
		conditions = append(conditions, "symbol = {symbol:String}")
		params["symbol"] = symbol
	}
	query := fmt.Sprintf(`SELECT
symbol,
toString(date) AS date,
name,
hour,
time_classification,
eps_estimate,
number_of_estimates,
last_year_eps,
fiscal_quarter_ending,
revenue_estimate,
market_cap,
market_cap_value
FROM %s.nasdaq_earnings_calendar
WHERE %s
ORDER BY date ASC, symbol ASC
FORMAT JSONEachRow`, n.cfg.ClickHouseDatabase, strings.Join(conditions, " AND "))
	rows, err := n.clickhouseQueryJSONEachRow(ctx, query, params)
	if err != nil || len(rows) == 0 {
		return nil
	}
	nowUTC := time.Now().UTC()
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		event := map[string]any{
			"symbol":               asString(row["symbol"]),
			"date":                 asString(row["date"]),
			"name":                 asString(row["name"]),
			"hour":                 asString(row["hour"]),
			"timeClass":            asString(row["time_classification"]),
			"epsEstimate":          float64OrNil(row["eps_estimate"]),
			"numberOfEstimates":    intOrNil(row["number_of_estimates"]),
			"lastYearEPS":          float64OrNil(row["last_year_eps"]),
			"fiscalQuarterEnding":  asString(row["fiscal_quarter_ending"]),
			"revenueEstimate":      float64OrNil(row["revenue_estimate"]),
			"marketCapitalization": asString(row["market_cap"]),
			"marketCapValue":       float64OrNil(row["market_cap_value"]),
			"source":               "nasdaq",
		}
		n.addNormalizedCalendarFields(event, nowUTC)
		out = append(out, event)
	}
	return out
}

func gzipDecompress(data []byte) (string, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	defer zr.Close()
	decoded, err := io.ReadAll(zr)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

func float64OrNil(v any) *float64 {
	switch x := v.(type) {
	case *float64:
		return x
	case float64:
		n := x
		return &n
	case float32:
		n := float64(x)
		return &n
	case int:
		n := float64(x)
		return &n
	case int64:
		n := float64(x)
		return &n
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return nil
		}
		return &f
	case string:
		s := strings.TrimSpace(strings.ReplaceAll(x, ",", ""))
		if s == "" || s == "-" || strings.EqualFold(s, "n/a") || strings.EqualFold(s, "null") {
			return nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil
		}
		return &f
	default:
		return nil
	}
}

func intOrNil(v any) *int {
	switch x := v.(type) {
	case *int:
		return x
	case int:
		n := x
		return &n
	case int64:
		n := int(x)
		return &n
	case float64:
		n := int(x)
		return &n
	case json.Number:
		i, err := x.Int64()
		if err != nil {
			return nil
		}
		n := int(i)
		return &n
	case string:
		s := strings.TrimSpace(strings.ReplaceAll(x, ",", ""))
		if s == "" || strings.EqualFold(s, "null") {
			return nil
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			return nil
		}
		return &n
	default:
		return nil
	}
}

func intFromAny(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case json.Number:
		n, err := x.Int64()
		if err != nil {
			return 0
		}
		return int(n)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(x))
		if err != nil {
			return 0
		}
		return n
	default:
		return 0
	}
}

func errorOrEmpty(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func syntheticEPSBand(epsAvg *float64, stdSurprise float64) (*float64, *float64) {
	if epsAvg == nil {
		return nil, nil
	}
	if math.IsNaN(stdSurprise) || math.IsInf(stdSurprise, 0) || stdSurprise <= 0 {
		return nil, nil
	}
	cap := math.Abs(*epsAvg) * 0.5
	band := stdSurprise * 0.5
	if cap > 0 {
		band = math.Min(band, cap)
	}
	low := *epsAvg - band
	high := *epsAvg + band
	return &low, &high
}

