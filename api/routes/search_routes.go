package routes

import (
	"context"
	"errors"
	"net"
	searchengine "marketlens/data/engines/search"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	searchEngineOnce sync.Once
	searchEngineInst *searchengine.SearchEngine
	searchEngineErr  error
)

func getSearchEngine() (*searchengine.SearchEngine, error) {
	searchEngineOnce.Do(func() {
		cfg := searchengine.SearchEngineConfig{
			ClickHouseEndpoint: envOrDefault("SEARCH_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("SEARCH_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "market_data")),
			PostgresDSN: envOrDefault("MARKET_DATA_POSTGRES_DSN", "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"),
			RequestTimeout: durationSecondsEnvOrDefault("SEARCH_TIMEOUT_SECONDS", 10),
			RedisAddr: envOrDefault("SEARCH_REDIS_ADDR", envOrDefault("REDIS_ADDR", "localhost:6379")),
			RedisPassword: envOrDefault("SEARCH_REDIS_PASSWORD", envOrDefault("REDIS_PASSWORD", "")),
			RedisDB: intEnvOrDefault("SEARCH_REDIS_DB", 0),
			SearchCacheTTL: durationSecondsEnvOrDefault("SEARCH_CACHE_TTL_SECONDS", 30),
			SuggestionCacheTTL: durationSecondsEnvOrDefault("SEARCH_SUGGEST_CACHE_TTL_SECONDS", 20),
			BloomExpectedItems: intEnvOrDefault("SEARCH_BLOOM_EXPECTED_ITEMS", 1000000),
			BloomFalsePositive: 0.01,
			BloomLoadLimit: intEnvOrDefault("SEARCH_BLOOM_LOAD_LIMIT", 200000),
			TrendingKey: envOrDefault("SEARCH_TRENDING_KEY", "search:trending"),
			TrendingTTL: durationSecondsEnvOrDefault("SEARCH_TRENDING_TTL_SECONDS", 2592000),
			TrendingWeight: float64EnvOrDefault("SEARCH_TRENDING_WEIGHT", 1.0),
			TrendingMaxScore: float64EnvOrDefault("SEARCH_TRENDING_MAX_SCORE", 1000000),
			TrendingDecayFactor: float64EnvOrDefault("SEARCH_TRENDING_DECAY_FACTOR", 0.9),
			TrendingDecayInterval: durationSecondsEnvOrDefault("SEARCH_TRENDING_DECAY_SECONDS", 3600),
			TrendingPruneBelow: float64EnvOrDefault("SEARCH_TRENDING_PRUNE_BELOW", 0.25),
			BloomReloadInterval: durationSecondsEnvOrDefault("SEARCH_BLOOM_RELOAD_SECONDS", 600),
			TrendingRateLimitPerSecond: intEnvOrDefault("SEARCH_TRENDING_RATE_LIMIT_PER_SECOND", 5),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" && strings.TrimSpace(cfg.PostgresDSN) == "" {
			searchEngineErr = errors.New("search backend is not configured")
			return
		}
		searchEngineInst = searchengine.NewSearchEngineWithConfig(cfg)
	})
	return searchEngineInst, searchEngineErr
}

func withSearchEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *searchengine.SearchEngine) (any, error),
) {
	engine, err := getSearchEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), engine.RequestTimeout())
	defer cancel()
	ctx = searchengine.WithSearchActor(ctx, searchActorFromRequest(r))

	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func parseLimitOffset(r *http.Request) (int, int) {
	limit := 20
	offset := 0

	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 100 {
			limit = n
		}
	}

	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}

	return limit, offset
}

func SearchHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeError(w, http.StatusBadRequest, "q is required")
		return
	}
	limit, offset := parseLimitOffset(r)
	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.Search(ctx, q, limit, offset)
	})
}

func InstrumentsIntradayHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	limit, offset := parseLimitOffset(r)

	activeOnly := true
	rawActiveOnly := strings.TrimSpace(r.URL.Query().Get("active_only"))
	if rawActiveOnly == "" {
		rawActiveOnly = strings.TrimSpace(r.URL.Query().Get("activeOnly"))
	}
	if rawActiveOnly != "" {
		switch strings.ToLower(rawActiveOnly) {
		case "0", "false", "no", "n", "off":
			activeOnly = false
		}
	}

	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: strings.TrimSpace(r.URL.Query().Get("instrument_id")),
		Symbol:       strings.TrimSpace(r.URL.Query().Get("symbol")),
		Exchange:     strings.TrimSpace(r.URL.Query().Get("exchange")),
		Country:      strings.TrimSpace(r.URL.Query().Get("country")),
		Query:        strings.TrimSpace(r.URL.Query().Get("q")),
		Interval:     strings.TrimSpace(r.URL.Query().Get("interval")),
		Limit:        limit,
		Offset:       offset,
		ActiveOnly:   activeOnly,
	}

	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.InstrumentsIntraday(ctx, filter)
	})
}

func InstrumentsPriceHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID := strings.TrimSpace(r.URL.Query().Get("instrument_id"))
	if instrumentID == "" {
		writeError(w, http.StatusBadRequest, "instrument_id is required")
		return
	}

	activeOnly := true
	rawActiveOnly := strings.TrimSpace(r.URL.Query().Get("active_only"))
	if rawActiveOnly == "" {
		rawActiveOnly = strings.TrimSpace(r.URL.Query().Get("activeOnly"))
	}
	if rawActiveOnly != "" {
		switch strings.ToLower(rawActiveOnly) {
		case "0", "false", "no", "n", "off":
			activeOnly = false
		}
	}

	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: instrumentID,
		Symbol:       "",
		Exchange:     strings.TrimSpace(r.URL.Query().Get("exchange")),
		Country:      strings.TrimSpace(r.URL.Query().Get("country")),
		Query:        "",
		Interval:     strings.TrimSpace(r.URL.Query().Get("interval")),
		Limit:        1,
		Offset:       0,
		ActiveOnly:   activeOnly,
	}

	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		payload, err := e.InstrumentsIntraday(ctx, filter)
		if err != nil {
			return nil, err
		}
		if payload == nil {
			return map[string]any{
				"instrument_id": instrumentID,
				"price":        nil,
			}, nil
		}
		results, _ := payload["results"].([]map[string]any)
		if len(results) == 0 {
			if arr, ok := payload["results"].([]any); ok {
				for _, v := range arr {
					if m, ok := v.(map[string]any); ok {
						results = append(results, m)
					}
				}
			}
		}
		if len(results) == 0 {
			return map[string]any{
				"instrument_id": instrumentID,
				"price":        nil,
			}, nil
		}

		row := results[0]
		if id := strings.TrimSpace(asString(row["instrument_id"])); id != "" && !strings.EqualFold(id, instrumentID) {
			for _, candidate := range results {
				if strings.EqualFold(strings.TrimSpace(asString(candidate["instrument_id"])), instrumentID) {
					row = candidate
					break
				}
			}
		}

		marketStatus, asOfISO, asOfText := buildPriceSessionContext(row)
		return map[string]any{
			"instrument_id": strings.TrimSpace(asString(row["instrument_id"])),
			"exchange":      strings.TrimSpace(asString(row["exchange"])),
			"market_status": marketStatus,
			"as_of":         asOfISO,
			"as_of_text":    asOfText,
			"price":         row["price"],
		}, nil
	})
}

func InstrumentsRelatedHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	instrumentID := strings.TrimSpace(r.URL.Query().Get("instrument_id"))
	if instrumentID == "" {
		writeError(w, http.StatusBadRequest, "instrument_id is required")
		return
	}

	limit := 6
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 24 {
			limit = n
		}
	}

	activeOnly := true
	rawActiveOnly := strings.TrimSpace(r.URL.Query().Get("active_only"))
	if rawActiveOnly == "" {
		rawActiveOnly = strings.TrimSpace(r.URL.Query().Get("activeOnly"))
	}
	if rawActiveOnly != "" {
		switch strings.ToLower(rawActiveOnly) {
		case "0", "false", "no", "n", "off":
			activeOnly = false
		}
	}

	filter := searchengine.RelatedStocksFilter{
		InstrumentID: instrumentID,
		Exchange:     strings.TrimSpace(r.URL.Query().Get("exchange")),
		Country:      strings.TrimSpace(r.URL.Query().Get("country")),
		Limit:        limit,
		ActiveOnly:   activeOnly,
	}

	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		return e.RelatedStocks(ctx, filter)
	})
}
func SearchSuggestHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeError(w, http.StatusBadRequest, "q is required")
		return
	}
	limit := 10
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 20 {
			limit = n
		}
	}
	withSearchEngine(w, r, func(ctx context.Context, e *searchengine.SearchEngine) (any, error) {
		payload, err := e.Suggest(ctx, q, limit)
		if err == nil {
			return payload, nil
		}
		// Keep suggest UX available even if the dedicated suggest path is degraded.
		return e.Search(ctx, q, limit, 0)
	})
}

func searchActorFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		if len(parts) > 0 {
			if ip := strings.TrimSpace(parts[0]); ip != "" {
				return ip
			}
		}
	}
	if xrip := strings.TrimSpace(r.Header.Get("X-Real-IP")); xrip != "" {
		return xrip
	}
	host := strings.TrimSpace(r.RemoteAddr)
	if host == "" {
		return ""
	}
	if parsedHost, _, err := net.SplitHostPort(host); err == nil {
		return strings.TrimSpace(parsedHost)
	}
	return host
}

func buildPriceSessionContext(row map[string]any) (string, string, string) {
	exchange := normalizePriceExchange(strings.TrimSpace(asString(row["exchange"])))
	if exchange == "" {
		instrumentID := strings.ToUpper(strings.TrimSpace(asString(row["instrument_id"])))
		switch {
		case strings.HasPrefix(instrumentID, "NSE:"), strings.HasPrefix(instrumentID, "XNSE:"):
			exchange = "NSE"
		case strings.HasPrefix(instrumentID, "BSE:"), strings.HasPrefix(instrumentID, "XBOM:"):
			exchange = "BSE"
		}
	}
	loc := time.UTC
	zoneLabel := "GMT+0:00"
	if exchange == "NSE" || exchange == "BSE" {
		if l, err := time.LoadLocation("Asia/Kolkata"); err == nil {
			loc = l
		}
		zoneLabel = "GMT+5:30"
	}

	asOfRaw := strings.TrimSpace(asString(row["updated_at"]))
	if asOfRaw == "" {
		return "", "", ""
	}
	asOfTime, err := time.Parse(time.RFC3339, asOfRaw)
	if err != nil {
		return "", "", ""
	}
	asOfLocal := asOfTime.In(loc)
	nowLocal := time.Now().In(loc)
	closed := isMarketClosed(exchange, nowLocal)
	prefix := "As of"
	status := "Market open"
	if closed {
		prefix = "At close"
		status = "Market closed"
	}

	timeText := asOfLocal.Format("Jan 2, 15:04")
	asOfText := prefix + " " + timeText + " " + zoneLabel
	return status, asOfTime.UTC().Format(time.RFC3339), asOfText
}

func normalizePriceExchange(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "XNSE", "NSE_EQ", "NSE":
		return "NSE"
	case "XBOM", "BSE_EQ", "BSE":
		return "BSE"
	case "IN", "INDIA":
		return "NSE"
	default:
		return strings.ToUpper(strings.TrimSpace(exchange))
	}
}

func isMarketClosed(exchange string, now time.Time) bool {
	switch exchange {
	case "NSE", "BSE":
		if now.Weekday() == time.Saturday || now.Weekday() == time.Sunday {
			return true
		}
		openMinutes := 9*60 + 15
		closeMinutes := 15*60 + 30
		nowMinutes := now.Hour()*60 + now.Minute()
		return nowMinutes < openMinutes || nowMinutes > closeMinutes
	default:
		return true
	}
}

