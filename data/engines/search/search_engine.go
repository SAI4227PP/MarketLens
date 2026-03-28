package searchengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type SearchEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	PostgresDSN        string
	RequestTimeout     time.Duration
	RedisAddr          string
	RedisPassword      string
	RedisDB            int
	SearchCacheTTL     time.Duration
	SuggestionCacheTTL time.Duration
	BloomExpectedItems int
	BloomFalsePositive float64
	BloomLoadLimit     int
	TrendingKey        string
	TrendingTTL        time.Duration
	TrendingWeight     float64
	TrendingRateLimitPerSecond int
	TrendingMaxScore   float64
	TrendingDecayFactor float64
	TrendingDecayInterval time.Duration
	TrendingPruneBelow float64
	BloomReloadInterval time.Duration
}

type InstrumentsIntradayFilter struct {
	InstrumentID string
	Symbol       string
	Exchange     string
	Country      string
	Query        string
	Interval     string
	Limit        int
	Offset       int
	ActiveOnly   bool
}

type RelatedStocksFilter struct {
	InstrumentID string
	Exchange     string
	Country      string
	Limit        int
	ActiveOnly   bool
}

type SearchEngine struct {
	cfg       SearchEngineConfig
	client    *http.Client
	pg        *pgxpool.Pool
	pgInitErr error
	cache     *redis.Client
	bloom     atomic.Value // stores *simpleBloom
	bloomOnce sync.Once
	bloomRefreshOnce sync.Once
	trendingDecayOnce sync.Once
}

type searchContextKey string

const searchActorContextKey searchContextKey = "search_actor"

func WithSearchActor(ctx context.Context, actor string) context.Context {
	actor = normalizeActorKey(actor)
	if actor == "" {
		return ctx
	}
	return context.WithValue(ctx, searchActorContextKey, actor)
}

func searchActorFromContext(ctx context.Context) string {
	v := ctx.Value(searchActorContextKey)
	actor, _ := v.(string)
	return normalizeActorKey(actor)
}

func NewSearchEngineWithConfig(cfg SearchEngineConfig) *SearchEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if !isSafeIdentifier(cfg.ClickHouseDatabase) {
		// Fall back to a known-safe identifier if configuration is invalid.
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.SearchCacheTTL <= 0 {
		cfg.SearchCacheTTL = 30 * time.Second
	}
	if cfg.SuggestionCacheTTL <= 0 {
		cfg.SuggestionCacheTTL = 20 * time.Second
	}
	if cfg.BloomExpectedItems <= 0 {
		cfg.BloomExpectedItems = 1_000_000
	}
	if cfg.BloomFalsePositive <= 0 || cfg.BloomFalsePositive >= 1 {
		cfg.BloomFalsePositive = 0.01
	}
	if cfg.BloomLoadLimit <= 0 {
		cfg.BloomLoadLimit = minInt(200_000, cfg.BloomExpectedItems)
	}
	if strings.TrimSpace(cfg.TrendingKey) == "" {
		cfg.TrendingKey = "search:trending"
	}
	if cfg.TrendingTTL <= 0 {
		cfg.TrendingTTL = 30 * 24 * time.Hour
	}
	if cfg.TrendingWeight <= 0 {
		cfg.TrendingWeight = 1.0
	}
	if cfg.TrendingRateLimitPerSecond <= 0 {
		cfg.TrendingRateLimitPerSecond = 5
	}
	if cfg.TrendingMaxScore <= 0 {
		cfg.TrendingMaxScore = 1_000_000
	}
	if cfg.TrendingDecayFactor <= 0 || cfg.TrendingDecayFactor >= 1 {
		cfg.TrendingDecayFactor = 0.9
	}
	if cfg.TrendingDecayInterval <= 0 {
		cfg.TrendingDecayInterval = time.Hour
	}
	if cfg.TrendingPruneBelow <= 0 {
		cfg.TrendingPruneBelow = 0.25
	}
	if cfg.BloomReloadInterval <= 0 {
		cfg.BloomReloadInterval = 10 * time.Minute
	}

	transport := &http.Transport{
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	engine := &SearchEngine{
		cfg: cfg,
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}

	if dsn := strings.TrimSpace(cfg.PostgresDSN); dsn != "" {
		initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pool, err := pgxpool.New(initCtx, dsn)
		if err == nil {
			if pingErr := pool.Ping(initCtx); pingErr != nil {
				pool.Close()
				err = pingErr
			}
		}
		if err != nil {
			engine.pgInitErr = fmt.Errorf("postgres connect failed: %w", err)
		} else {
			engine.pg = pool
		}
	}

	if addr := strings.TrimSpace(cfg.RedisAddr); addr != "" {
		engine.cache = redis.NewClient(&redis.Options{
			Addr:         addr,
			Password:     cfg.RedisPassword,
			DB:           cfg.RedisDB,
			PoolSize:     20,
			MinIdleConns: 5,
			ReadTimeout:  1500 * time.Millisecond,
			WriteTimeout: 1500 * time.Millisecond,
		})
	}

	engine.startBloomReloadLoop()
	engine.startTrendingDecayLoop()

	return engine
}

func (s *SearchEngine) startBloomReloadLoop() {
	interval := s.cfg.BloomReloadInterval
	if interval <= 0 {
		return
	}
	s.bloomRefreshOnce.Do(func() {
		go func() {
			s.refreshBloomOnce()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for range ticker.C {
				s.refreshBloomOnce()
			}
		}()
	})
}

func (s *SearchEngine) refreshBloomOnce() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s.loadBloom(ctx)
}

func (s *SearchEngine) startTrendingDecayLoop() {
	if s.cache == nil {
		return
	}
	key := strings.TrimSpace(s.cfg.TrendingKey)
	if key == "" {
		return
	}
	interval := s.cfg.TrendingDecayInterval
	if interval <= 0 {
		return
	}
	factor := s.cfg.TrendingDecayFactor
	if factor <= 0 || factor >= 1 {
		return
	}
	s.trendingDecayOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for range ticker.C {
				s.applyTrendingDecay(key, factor)
			}
		}()
	})
}

func (s *SearchEngine) applyTrendingDecay(key string, factor float64) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	store := &redis.ZStore{
		Keys:    []string{key},
		Weights: []float64{factor},
	}
	if err := s.cache.ZInterStore(ctx, key, store).Err(); err != nil {
		return
	}
	pruneBelow := s.cfg.TrendingPruneBelow
	if pruneBelow > 0 {
		_ = s.cache.ZRemRangeByScore(ctx, key, "-inf", fmt.Sprintf("%f", pruneBelow)).Err()
	}
	if s.cfg.TrendingTTL > 0 {
		_ = s.cache.Expire(ctx, key, s.cfg.TrendingTTL).Err()
	}
}

func (s *SearchEngine) RequestTimeout() time.Duration {
	if s.cfg.RequestTimeout <= 0 {
		return 10 * time.Second
	}
	return s.cfg.RequestTimeout
}

func (s *SearchEngine) postgresPool() (*pgxpool.Pool, error) {
	if s.pg != nil {
		return s.pg, nil
	}
	if s.pgInitErr != nil {
		return nil, s.pgInitErr
	}
	return nil, errors.New("postgres dsn is not configured")
}

func (s *SearchEngine) Search(ctx context.Context, rawQuery string, limit int, offset int) (map[string]any, error) {
    qRaw := strings.TrimSpace(rawQuery)
    if qRaw == "" {
        return nil, errors.New("q is required")
    }
    qNorm := normalizeQuery(qRaw)

    if limit <= 0 {
        limit = 20
    }
    if limit > 100 {
        limit = 100
    }
    if offset < 0 {
        offset = 0
    }

    // Warm bloom asynchronously; never block the first request.
    s.bloomOnce.Do(func() {
        bloomCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
        go func() {
            defer cancel()
            s.loadBloom(bloomCtx)
        }()
    })

    bf := s.currentBloom()
    if s.shouldUseBloom(qNorm) && bf != nil && !bf.Test(qNorm) {
        if len(qNorm) > 3 && !isLikelySymbolQuery(qRaw) {
            return map[string]any{
                "source":  "postgres",
                "cache":   "bloom_skip",
                "query":   qRaw,
                "count":   0,
                "hasMore": false,
                "limit":   limit,
                "offset":  offset,
                "results": []map[string]any{},
            }, nil
        }
    }

    cacheKey := s.searchCacheKey(qNorm, limit, offset)
    if cached, ok := s.getSearchCache(ctx, cacheKey); ok {
        cachedCopy := make(map[string]any, len(cached)+1)
        for k, v := range cached {
            cachedCopy[k] = v
        }
        cachedCopy["cache"] = "hit"
        return cachedCopy, nil
    }

    rows, hasMore, err := s.searchSecurityMasterPostgres(ctx, qRaw, limit, offset)
    if err != nil {
        return nil, fmt.Errorf("postgres search failed: %w", err)
    }

    if len(rows) > 1 {
        trendingScores := s.fetchTrendingScores(ctx, rows)
        rows = rankSearchResults(qNorm, rows, trendingScores, s.cfg.TrendingWeight)
    }
    s.bumpTrendingQuery(ctx, qRaw, rows)

    response := map[string]any{
        "source":  "postgres",
        "cache":   "miss",
        "query":   qRaw,
        "count":   len(rows),
        "hasMore": hasMore,
        "limit":   limit,
        "offset":  offset,
        "results": rows,
    }

    s.setSearchCache(ctx, cacheKey, response, s.cacheTTLForSearch(qNorm, rows))
    return response, nil
}
func isSafeIdentifier(identifier string) bool {
	identifier = strings.TrimSpace(identifier)
	if identifier == "" {
		return false
	}
	for i, r := range identifier {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' {
			continue
		}
		if i > 0 && (r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

func isLikelySymbolQuery(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.ContainsAny(raw, " \t\n\r") {
		return false
	}

	// Short queries are usually symbol lookups, even when entered in lowercase.
	if len(raw) <= 6 {
		return true
	}

	// All-uppercase remains a strong symbol signal for longer tokens.
	return strings.ToUpper(raw) == raw
}
func normalizeQuery(q string) string {
	q = strings.ToLower(strings.TrimSpace(q))
	q = strings.ReplaceAll(q, " ", "")
	return q
}

func (s *SearchEngine) searchCacheKey(normalizedQuery string, limit int, offset int) string {
	return fmt.Sprintf("search:v5:rank3:%s:%d:%d", normalizedQuery, limit, offset)
}

func (s *SearchEngine) cacheTTLForSearch(normalizedQuery string, rows []map[string]any) time.Duration {
	if s.cfg.SearchCacheTTL <= 0 {
		return 0
	}

	capTTL := func(candidate time.Duration) time.Duration {
		if candidate <= 0 {
			return 0
		}
		if candidate > s.cfg.SearchCacheTTL {
			return s.cfg.SearchCacheTTL
		}
		return candidate
	}

	if len(rows) == 0 {
		return capTTL(10 * time.Second)
	}

	q := strings.TrimSpace(normalizedQuery)
	if q == "" {
		return capTTL(10 * time.Second)
	}

	symbol := normalizeQuery(stringVal(rows[0]["symbol"]))
	name := normalizeQuery(stringVal(rows[0]["name"]))
	if symbol == q {
		return capTTL(60 * time.Second)
	}
	if strings.HasPrefix(symbol, q) || strings.HasPrefix(name, q) {
		return capTTL(30 * time.Second)
	}
	return capTTL(10 * time.Second)
}

func (s *SearchEngine) getSearchCache(ctx context.Context, key string) (map[string]any, bool) {
	if s.cache == nil {
		return nil, false
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	value, err := s.cache.Get(cacheCtx, key).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, false
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, false
		}
		return nil, false
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(value), &payload); err != nil {
		return nil, false
	}
	return payload, true
}

func (s *SearchEngine) setSearchCache(ctx context.Context, key string, payload map[string]any, ttl time.Duration) {
	if s.cache == nil {
		return
	}
	if ttl <= 0 {
		ttl = s.cfg.SearchCacheTTL
	}
	if ttl <= 0 {
		return
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_ = s.cache.Set(cacheCtx, key, body, ttl).Err()
}

func (s *SearchEngine) loadBloom(ctx context.Context) {
	pool, err := s.postgresPool()
	if err != nil {
		return
	}

	b := newSimpleBloom(s.cfg.BloomExpectedItems, s.cfg.BloomFalsePositive)
	loadLimit := s.bloomLoadLimit()
	initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rows, err := pool.Query(initCtx, `
		SELECT symbol
		FROM instruments
		WHERE active = TRUE AND symbol IS NOT NULL
		ORDER BY updated_at DESC, symbol ASC
		LIMIT $1
	`, loadLimit)
	if err != nil {
		return
	}
	defer rows.Close()

	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			continue
		}
		symbol = normalizeQuery(symbol)
		if symbol != "" {
			b.Add(symbol)
		}
	}

	if b.Count() > 0 {
		s.bloom.Store(b)
	}
}

func (s *SearchEngine) currentBloom() *simpleBloom {
	v := s.bloom.Load()
	if v == nil {
		return nil
	}
	if b, ok := v.(*simpleBloom); ok {
		return b
	}
	return nil
}

func (s *SearchEngine) shouldUseBloom(normalizedQuery string) bool {
	q := strings.TrimSpace(normalizedQuery)
	if q == "" || len(q) > 16 {
		return false
	}
	for _, r := range q {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func rankSearchResults(normalizedQuery string, rows []map[string]any, trendingScores map[string]float64, trendingWeight float64) []map[string]any {
	if len(rows) <= 1 {
		return rows
	}
	q := normalizedQuery

	for _, row := range rows {
		symbol := normalizeQuery(stringVal(row["symbol"]))
		name := normalizeQuery(stringVal(row["name"]))
		exchange := strings.ToUpper(strings.TrimSpace(stringVal(row["exchange"])))
		marketCap := floatVal(row["market_cap"])

		score := 0.0
		if symbol == q {
			score += 100
		}
		if strings.HasPrefix(symbol, q) {
			score += 50
		}
		if strings.HasPrefix(name, q) {
			score += 20
		}
		if exchange == "NSE" {
			score += 10
			if len(q) <= 6 {
				score += 5
			}
		}
		if len(symbol) <= 5 {
			score += float64(5-len(symbol)) * 0.5
		}

		if score < 70 && len(q) >= 3 {
			distSymbol := levenshteinDistance(q, symbol)
			distName := levenshteinDistance(q, name)
			dist := distSymbol
			if distName < dist {
				dist = distName
			}
			fuzzyBonus := 30 - dist
			if fuzzyBonus > 0 {
				score += float64(fuzzyBonus)
			}
		}

		if marketCap > 0 {
			score += math.Log1p(marketCap) * 0.5
		}
		if len(trendingScores) > 0 {
			if trendingRaw, ok := trendingScores[symbol]; ok && trendingRaw > 0 {
				if trendingWeight <= 0 {
					trendingWeight = 1
				}
				trendBoost := math.Log1p(trendingRaw) * trendingWeight
				score += trendBoost
				row["trending_score"] = trendingRaw
				row["trending_boost"] = trendBoost
			}
		}
		row["score"] = score
	}

	sort.SliceStable(rows, func(i, j int) bool {
		si := floatVal(rows[i]["score"])
		sj := floatVal(rows[j]["score"])
		if si == sj {
			mi := floatVal(rows[i]["market_cap"])
			mj := floatVal(rows[j]["market_cap"])
			if mi == mj {
				return normalizeQuery(stringVal(rows[i]["symbol"])) < normalizeQuery(stringVal(rows[j]["symbol"]))
			}
			return mi > mj
		}
		return si > sj
	})

	return rows
}

func stringVal(v any) string {
	s, _ := v.(string)
	return s
}

func floatVal(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case float32:
		return float64(t)
	case int:
		return float64(t)
	case int64:
		return float64(t)
	case int32:
		return float64(t)
	case json.Number:
		f, _ := t.Float64()
		return f
	default:
		return 0
	}
}

func levenshteinDistance(a, b string) int {
	if a == b {
		return 0
	}
	if a == "" {
		return len(b)
	}
	if b == "" {
		return len(a)
	}

	prev := make([]int, len(b)+1)
	curr := make([]int, len(b)+1)
	for j := 0; j <= len(b); j++ {
		prev[j] = j
	}

	for i := 1; i <= len(a); i++ {
		curr[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 0
			if a[i-1] != b[j-1] {
				cost = 1
			}
			curr[j] = min3(curr[j-1]+1, prev[j]+1, prev[j-1]+cost)
		}
		prev, curr = curr, prev
	}

	return prev[len(b)]
}

func min3(a, b, c int) int {
	if a <= b && a <= c {
		return a
	}
	if b <= c {
		return b
	}
	return c
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (s *SearchEngine) Suggest(ctx context.Context, rawQuery string, limit int) (map[string]any, error) {
    qRaw := strings.TrimSpace(rawQuery)
    if qRaw == "" {
        return nil, errors.New("q is required")
    }
    if limit <= 0 {
        limit = 10
    }
    if limit > 20 {
        limit = 20
    }

    qNorm := normalizeQuery(qRaw)
    cacheKey := s.suggestionCacheKey(qNorm, limit)
    if cached, ok := s.getSearchCache(ctx, cacheKey); ok {
        cachedCopy := make(map[string]any, len(cached)+1)
        for k, v := range cached {
            cachedCopy[k] = v
        }
        cachedCopy["cache"] = "hit"
        return cachedCopy, nil
    }

    rows, err := s.searchSecurityMasterPostgresSuggest(ctx, qRaw, limit)
    if err != nil {
        return nil, fmt.Errorf("postgres suggest failed: %w", err)
    }

    results := rows
    if results == nil {
        results = []map[string]any{}
    }

    payload := map[string]any{
        "source":  "postgres",
        "cache":   "miss",
        "query":   qRaw,
        "count":   len(results),
        "hasMore": false,
        "limit":   limit,
        "results": results,
    }

    s.setSearchCache(ctx, cacheKey, payload, s.cfg.SuggestionCacheTTL)
    return payload, nil
}
func (s *SearchEngine) searchSecurityMasterPostgresSuggest(ctx context.Context, q string, limit int) ([]map[string]any, error) {
    pool, err := s.postgresPool()
    if err != nil {
        return nil, err
    }
    if limit <= 0 {
        limit = 10
    }
    if limit > 20 {
        limit = 20
    }

    sql := `SELECT
    i.instrument_id,
    i.symbol,
    COALESCE(i.name, '') AS name,
    COALESCE(i.asset_class, '') AS type,
    upper(trim(COALESCE(i.market, ''))) AS exchange,
    '' AS currency,
    COALESCE(i.country, '') AS country,
    COALESCE(fm.classification->>'sector', fm.classification->>'category', '') AS sector,
    '' AS industry,
    COALESCE(ii.isin, '') AS isin,
    COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) AS market_cap
FROM instruments i
LEFT JOIN fundamentals_meta fm ON fm.instrument_id = i.instrument_id
LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
WHERE i.active = TRUE
AND (
    LOWER(i.symbol) = LOWER($1)
    OR i.symbol ILIKE $1 || '%'
    OR LOWER(COALESCE(i.name, '')) LIKE LOWER($1) || '%'
    OR UPPER(COALESCE(ii.isin, '')) = UPPER($1)
    OR UPPER(i.instrument_id) = UPPER($1)
)
ORDER BY
    CASE WHEN LOWER(i.symbol) = LOWER($1) THEN 100 ELSE 0 END DESC,
    CASE WHEN i.symbol ILIKE $1 || '%' THEN 50 ELSE 0 END DESC,
    CASE WHEN LOWER(COALESCE(i.name, '')) LIKE LOWER($1) || '%' THEN 25 ELSE 0 END DESC,
    COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) DESC,
    i.symbol ASC
LIMIT $2`

    rows, err := pool.Query(ctx, sql, q, limit)
    if err != nil {
        return nil, fmt.Errorf("postgres suggest query failed: %w", err)
    }
    defer rows.Close()

    out := make([]map[string]any, 0, limit)
    for rows.Next() {
        var (
            instrumentID string
            symbol       string
            name         string
            typeName     string
            exchange     string
            currency     string
            country      string
            sector       string
            industry     string
            isin         string
            marketCap    float64
        )
        if err := rows.Scan(
            &instrumentID,
            &symbol,
            &name,
            &typeName,
            &exchange,
            &currency,
            &country,
            &sector,
            &industry,
            &isin,
            &marketCap,
        ); err != nil {
            return nil, fmt.Errorf("postgres suggest scan failed: %w", err)
        }

        out = append(out, map[string]any{
            "instrument_id": instrumentID,
            "symbol":        symbol,
            "name":          name,
            "type":          typeName,
            "exchange":      exchange,
            "currency":      currency,
            "country":       country,
            "sector":        sector,
            "industry":      industry,
            "isin":          isin,
            "market_cap":    marketCap,
        })
    }
    if err := rows.Err(); err != nil {
        return nil, fmt.Errorf("postgres suggest rows error: %w", err)
    }

    return out, nil
}
func (s *SearchEngine) suggestionCacheKey(normalizedQuery string, limit int) string {
	return fmt.Sprintf("search:suggest:v1:%s:%d", normalizedQuery, limit)
}

func (s *SearchEngine) bumpTrendingQuery(ctx context.Context, rawQuery string, rows []map[string]any) {
	if s.cache == nil {
		return
	}
	query := normalizeQuery(rawQuery)
	if !s.shouldUseBloom(query) {
		return
	}
	if len(rows) == 0 {
		return
	}
	topSymbol := normalizeQuery(stringVal(rows[0]["symbol"]))
	if topSymbol == "" || topSymbol != query {
		return
	}
	actor := searchActorFromContext(ctx)
	if !s.allowTrendingIncrement(ctx, actor) {
		return
	}
	key := strings.TrimSpace(s.cfg.TrendingKey)
	if key == "" {
		return
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()

	newScore, err := s.cache.ZIncrBy(cacheCtx, key, 1, query).Result()
	if err != nil {
		return
	}
	if s.cfg.TrendingTTL > 0 {
		_ = s.cache.Expire(cacheCtx, key, s.cfg.TrendingTTL).Err()
	}
	maxScore := s.cfg.TrendingMaxScore
	if maxScore > 0 && newScore > maxScore {
		_ = s.cache.ZAdd(cacheCtx, key, redis.Z{Member: query, Score: maxScore}).Err()
	}
}

func (s *SearchEngine) allowTrendingIncrement(ctx context.Context, actor string) bool {
	if s.cache == nil {
		return false
	}
	actor = normalizeActorKey(actor)
	if actor == "" {
		actor = "anon"
	}
	key := fmt.Sprintf("search:rate:%s", actor)
	limit := s.cfg.TrendingRateLimitPerSecond
	if limit <= 0 {
		limit = 5
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	pipe := s.cache.Pipeline()
	countCmd := pipe.Incr(cacheCtx, key)
	pipe.Expire(cacheCtx, key, time.Second)
	_, err := pipe.Exec(cacheCtx)
	if err != nil {
		return false
	}
	count, err := countCmd.Result()
	if err != nil {
		return false
	}
	return count <= int64(limit)
}

func normalizeActorKey(actor string) string {
	actor = strings.TrimSpace(strings.ToLower(actor))
	if actor == "" {
		return ""
	}
	actor = strings.ReplaceAll(actor, " ", "_")
	if len(actor) > 120 {
		actor = actor[:120]
	}
	return actor
}

func (s *SearchEngine) fetchTrendingScores(ctx context.Context, rows []map[string]any) map[string]float64 {
	if s.cache == nil || len(rows) == 0 {
		return nil
	}
	key := strings.TrimSpace(s.cfg.TrendingKey)
	if key == "" {
		return nil
	}

	symbols := make([]string, 0, len(rows))
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		symbol := normalizeQuery(stringVal(row["symbol"]))
		if symbol == "" {
			continue
		}
		if _, exists := seen[symbol]; exists {
			continue
		}
		seen[symbol] = struct{}{}
		symbols = append(symbols, symbol)
	}
	if len(symbols) == 0 {
		return nil
	}

	cacheCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	pipe := s.cache.Pipeline()
	cmdBySymbol := make(map[string]*redis.FloatCmd, len(symbols))
	for _, sym := range symbols {
		cmdBySymbol[sym] = pipe.ZScore(cacheCtx, key, sym)
	}
	_, _ = pipe.Exec(cacheCtx)

	out := make(map[string]float64, len(symbols))
	for sym, cmd := range cmdBySymbol {
		val, err := cmd.Result()
		if err != nil {
			if !errors.Is(err, redis.Nil) {
				continue
			}
			continue
		}
		if val <= 0 {
			continue
		}
		out[sym] = val
	}
	if len(out) == 0 {
		return nil
	}
	return out
}


func (s *SearchEngine) bloomLoadLimit() int {
	limit := s.cfg.BloomLoadLimit
	if limit <= 0 {
		limit = minInt(200_000, s.cfg.BloomExpectedItems)
	}
	if limit <= 0 {
		limit = 200_000
	}
	return limit
}
type simpleBloom struct {
	bits  []uint64
	m     uint64
	k     uint64
	count uint64
}

func newSimpleBloom(expected int, falsePositive float64) *simpleBloom {
	n := float64(expected)
	p := falsePositive
	m := uint64(math.Ceil(-(n * math.Log(p)) / (math.Ln2 * math.Ln2)))
	if m < 1024 {
		m = 1024
	}
	k := uint64(math.Ceil((float64(m) / n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	return &simpleBloom{
		bits: make([]uint64, (m+63)/64),
		m:    m,
		k:    k,
	}
}

func (b *simpleBloom) Add(s string) {
	if b == nil || b.m == 0 {
		return
	}
	h1 := hashFNV64(s)
	h2 := uint64(crc32.ChecksumIEEE([]byte(s)))
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	for i := uint64(0); i < b.k; i++ {
		idx := (h1 + i*h2) % b.m
		b.bits[idx/64] |= 1 << (idx % 64)
	}
	b.count++
}

func (b *simpleBloom) Test(s string) bool {
	if b == nil || b.m == 0 {
		return false
	}
	h1 := hashFNV64(s)
	h2 := uint64(crc32.ChecksumIEEE([]byte(s)))
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	for i := uint64(0); i < b.k; i++ {
		idx := (h1 + i*h2) % b.m
		if (b.bits[idx/64] & (1 << (idx % 64))) == 0 {
			return false
		}
	}
	return true
}

func (b *simpleBloom) Count() uint64 {
	if b == nil {
		return 0
	}
	return b.count
}

func hashFNV64(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

func (s *SearchEngine) InstrumentsIntraday(ctx context.Context, filter InstrumentsIntradayFilter) (map[string]any, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	normalizedFilter := filter
	normalizedFilter.Limit = limit
	normalizedFilter.Offset = offset

	rows, err := s.fetchInstrumentsIntradayPostgres(ctx, normalizedFilter)
	if err != nil {
		return nil, err
	}

	exactInstrumentFastPath := strings.TrimSpace(normalizedFilter.InstrumentID) != "" &&
		strings.TrimSpace(normalizedFilter.Symbol) == "" &&
		strings.TrimSpace(normalizedFilter.Query) == "" &&
		normalizedFilter.Offset == 0 &&
		normalizedFilter.Limit <= 1

	total := 0
	if exactInstrumentFastPath {
		total = len(rows)
	} else {
		total, err = s.countInstrumentsIntradayPostgres(ctx, normalizedFilter)
		if err != nil {
			return nil, err
		}
	}

	interval := strings.TrimSpace(filter.Interval)
	if interval == "" {
		interval = "any"
	}

	totalPages := 0
	if limit > 0 && total > 0 {
		totalPages = (total + limit - 1) / limit
	}
	hasMore := offset+len(rows) < total

	return map[string]any{
		"source":     "postgres",
		"count":      len(rows),
		"total":      total,
		"totalPages": totalPages,
		"hasMore":    hasMore,
		"limit":      limit,
		"offset":     offset,
		"interval":   interval,
		"exchange":   strings.TrimSpace(filter.Exchange),
		"country":    strings.TrimSpace(filter.Country),
		"q":          strings.TrimSpace(filter.Query),
		"activeOnly": filter.ActiveOnly,
		"results":    rows,
	}, nil
}

func (s *SearchEngine) RelatedStocks(ctx context.Context, filter RelatedStocksFilter) (map[string]any, error) {
	instrumentID := strings.TrimSpace(filter.InstrumentID)
	if instrumentID == "" {
		return nil, errors.New("instrument_id is required")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 6
	}
	if limit > 24 {
		limit = 24
	}

	exchange := strings.ToUpper(strings.TrimSpace(filter.Exchange))
	country := strings.ToUpper(strings.TrimSpace(filter.Country))
	cacheKey := fmt.Sprintf("search:related:v1:%s:%s:%s:%t:%d", strings.ToUpper(instrumentID), exchange, country, filter.ActiveOnly, limit)
	if payload, ok := s.getSearchCache(ctx, cacheKey); ok {
		payload["cache"] = "hit"
		return payload, nil
	}

	rows, relationBy, relationValue, err := s.fetchRelatedStocksPostgres(ctx, RelatedStocksFilter{
		InstrumentID: instrumentID,
		Exchange:     exchange,
		Country:      country,
		Limit:        limit,
		ActiveOnly:   filter.ActiveOnly,
	})
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []map[string]any{}
	}

	payload := map[string]any{
		"source":        "postgres",
		"cache":         "miss",
		"instrument_id": instrumentID,
		"related_by":    relationBy,
		"related_value": relationValue,
		"count":         len(rows),
		"limit":         limit,
		"exchange":      exchange,
		"country":       country,
		"results":       rows,
	}

	s.setSearchCache(ctx, cacheKey, payload, s.cfg.SuggestionCacheTTL)
	return payload, nil
}

func (s *SearchEngine) fetchRelatedStocksPostgres(ctx context.Context, filter RelatedStocksFilter) ([]map[string]any, string, string, error) {
	pool, err := s.postgresPool()
	if err != nil {
		return nil, "", "", err
	}

	instrumentID := strings.TrimSpace(filter.InstrumentID)
	exchange := strings.ToUpper(strings.TrimSpace(filter.Exchange))
	country := strings.ToUpper(strings.TrimSpace(filter.Country))
	limit := filter.Limit
	if limit <= 0 {
		limit = 6
	}
	if limit > 24 {
		limit = 24
	}

	sql := `WITH target AS (
    SELECT
        i.instrument_id,
        upper(trim(COALESCE(i.country, ''))) AS target_country,
        NULLIF(upper(trim(COALESCE(fm.classification->>'basic_industry', ''))), '') AS basic_industry,
        NULLIF(upper(trim(COALESCE(fm.classification->>'industry', ''))), '') AS industry,
        NULLIF(upper(trim(COALESCE(fm.classification->>'sector', fm.classification->>'category', ''))), '') AS sector,
        COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) AS target_market_cap,
        CASE
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 200000000000 THEN 'large'
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 50000000000 THEN 'mid'
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) > 0 THEN 'small'
            ELSE ''
        END AS target_cap_bucket
    FROM instruments i
    LEFT JOIN fundamentals_meta fm ON fm.instrument_id = i.instrument_id
    WHERE upper(i.instrument_id) = upper($1)
    LIMIT 1
), ranked AS (
    SELECT
        i.instrument_id,
        i.symbol,
        COALESCE(i.name, '') AS name,
        COALESCE(NULLIF(il.listing_exchange, ''), upper(trim(COALESCE(i.market, '')))) AS exchange,
        COALESCE(i.market, '') AS market,
        COALESCE(i.country, '') AS country,
        COALESCE(ii.isin, '') AS isin,
        COALESCE(fm.classification->>'sector', fm.classification->>'category', '') AS sector,
        COALESCE(fm.classification->>'industry', '') AS industry,
        COALESCE(fm.classification->>'basic_industry', '') AS basic_industry,
        COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) AS market_cap,
        CASE
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 200000000000 THEN 'large'
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 50000000000 THEN 'mid'
            WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) > 0 THEN 'small'
            ELSE ''
        END AS market_cap_bucket,
        COALESCE(p.candle_start, (d.trade_date::timestamp + time '15:59'), i.updated_at) AS updated_at,
        COALESCE(
            COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision),
            p.close::double precision,
            d.close::double precision
        ) AS value,
        COALESCE(
            COALESCE(NULLIF(ls.change_metrics->>'interdayAbs', '')::double precision, NULLIF(ls.change_metrics->>'interday_abs', '')::double precision, NULLIF(ls.change_metrics->>'change', '')::double precision, NULLIF(ls.change_metrics->>'change_abs', '')::double precision),
            d.change_abs::double precision,
            COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
                - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
        ) AS change_abs,
        COALESCE(
            COALESCE(NULLIF(ls.change_metrics->>'interdayPct', '')::double precision, NULLIF(ls.change_metrics->>'interday_pct', '')::double precision, NULLIF(ls.change_metrics->>'change_pct', '')::double precision, NULLIF(ls.change_metrics->>'changePct', '')::double precision, NULLIF(ls.change_metrics->>'percentChange', '')::double precision, NULLIF(ls.change_metrics->>'pChange', '')::double precision),
            d.change_pct::double precision,
            CASE
                WHEN COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision) > 0
                THEN (
                    (
                        COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
                        - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
                    )
                    / COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
                ) * 100
                ELSE NULL
            END
        ) AS change_pct,
        CASE
            WHEN t.basic_industry IS NOT NULL THEN 'basic_industry'
            WHEN t.industry IS NOT NULL THEN 'industry'
            WHEN t.sector IS NOT NULL THEN 'sector'
            ELSE ''
        END AS relation_by,
        COALESCE(t.basic_industry, t.industry, t.sector, '') AS relation_value
    FROM target t
    JOIN instruments i ON i.instrument_id <> t.instrument_id
    LEFT JOIN fundamentals_meta fm ON fm.instrument_id = i.instrument_id
    LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
    LEFT JOIN LATERAL (
        SELECT upper(trim(COALESCE(li->>'exchange', ''))) AS listing_exchange
        FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li
        WHERE trim(COALESCE(li->>'exchange', '')) <> ''
        ORDER BY
            CASE
                WHEN upper(trim(COALESCE(li->>'exchange', ''))) = upper($2) THEN 0
                WHEN lower(trim(COALESCE(li->>'active', 'true'))) IN ('true', '1', 'yes', 'y') THEN 1
                ELSE 2
            END
        LIMIT 1
    ) il ON TRUE
    LEFT JOIN LATERAL (
        SELECT p.*
        FROM intraday_candles p
        WHERE p.instrument_id = i.instrument_id
        ORDER BY p.candle_start DESC
        LIMIT 1
    ) p ON TRUE
    LEFT JOIN LATERAL (
        SELECT d.*
        FROM daily_candles d
        WHERE d.instrument_id = i.instrument_id
        ORDER BY d.trade_date DESC
        LIMIT 1
    ) d ON TRUE
    LEFT JOIN live_snapshot ls ON ls.instrument_id = i.instrument_id
    WHERE
        (
            (t.basic_industry IS NOT NULL AND upper(trim(COALESCE(fm.classification->>'basic_industry', ''))) = t.basic_industry)
            OR (t.basic_industry IS NULL AND t.industry IS NOT NULL AND upper(trim(COALESCE(fm.classification->>'industry', ''))) = t.industry)
            OR (t.basic_industry IS NULL AND t.industry IS NULL AND t.sector IS NOT NULL AND upper(trim(COALESCE(fm.classification->>'sector', fm.classification->>'category', ''))) = t.sector)
        )
        AND (
            $2 = ''
            OR upper(trim(COALESCE(i.market, ''))) = upper($2)
            OR EXISTS (
                SELECT 1
                FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li_filter
                WHERE upper(trim(COALESCE(li_filter->>'exchange', ''))) = upper($2)
            )
        )
        AND (
            COALESCE(NULLIF($3, ''), t.target_country) = ''
            OR upper(trim(COALESCE(i.country, ''))) = upper(trim(COALESCE(NULLIF($3, ''), t.target_country)))
        )
        AND (
            t.target_cap_bucket = ''
            OR (
                CASE
                    WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 200000000000 THEN 'large'
                    WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) >= 50000000000 THEN 'mid'
                    WHEN COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) > 0 THEN 'small'
                    ELSE ''
                END
            ) = t.target_cap_bucket
        )
        AND upper(trim(COALESCE(i.asset_class, ''))) = 'EQUITY'
        AND (NOT $4 OR i.active = TRUE)
)
SELECT
    instrument_id,
    symbol,
    name,
    exchange,
    market,
    country,
    isin,
    sector,
    industry,
    basic_industry,
    market_cap,
    market_cap_bucket,
    updated_at,
    value,
    change_abs,
    change_pct,
    relation_by,
    relation_value
FROM ranked
ORDER BY market_cap DESC NULLS LAST, symbol ASC
LIMIT $5`

	rows, err := pool.Query(ctx, sql, instrumentID, exchange, country, filter.ActiveOnly, limit)
	if err != nil {
		return nil, "", "", fmt.Errorf("postgres related stocks query failed: %w", err)
	}
	defer rows.Close()

	out := make([]map[string]any, 0, limit)
	relationBy := ""
	relationValue := ""
	for rows.Next() {
		var (
			rowInstrumentID string
			rowSymbol       string
			rowName         string
			rowExchange     string
			rowMarket       string
			rowCountry      string
			rowISIN         string
			rowSector       string
			rowIndustry     string
			rowBasicIndustry string
			rowMarketCap    float64
			rowMarketCapBucket string
			rowUpdatedAt    time.Time
			value           *float64
			changeAbs       *float64
			changePct       *float64
			rowRelationBy   string
			rowRelationValue string
		)

		if err := rows.Scan(
			&rowInstrumentID,
			&rowSymbol,
			&rowName,
			&rowExchange,
			&rowMarket,
			&rowCountry,
			&rowISIN,
			&rowSector,
			&rowIndustry,
			&rowBasicIndustry,
			&rowMarketCap,
			&rowMarketCapBucket,
			&rowUpdatedAt,
			&value,
			&changeAbs,
			&changePct,
			&rowRelationBy,
			&rowRelationValue,
		); err != nil {
			return nil, "", "", fmt.Errorf("postgres related stocks scan failed: %w", err)
		}
		if relationBy == "" {
			relationBy = rowRelationBy
			relationValue = rowRelationValue
		}

		out = append(out, map[string]any{
			"instrument_id":  rowInstrumentID,
			"symbol":         rowSymbol,
			"name":           rowName,
			"exchange":       rowExchange,
			"market":         rowMarket,
			"country":        rowCountry,
			"isin":           rowISIN,
			"sector":         rowSector,
			"industry":       rowIndustry,
			"basic_industry": rowBasicIndustry,
            "market_cap":     rowMarketCap,
            "market_cap_bucket": rowMarketCapBucket,
			"updated_at":     rowUpdatedAt.UTC().Format(time.RFC3339),
			"price": map[string]any{
				"value":      value,
				"change":     changeAbs,
				"change_pct": changePct,
			},
		})
	}
	if err := rows.Err(); err != nil {
		return nil, "", "", fmt.Errorf("postgres related stocks rows error: %w", err)
	}

	return out, relationBy, relationValue, nil
}
func (s *SearchEngine) fetchInstrumentsIntradayPostgres(ctx context.Context, filter InstrumentsIntradayFilter) ([]map[string]any, error) {
    pool, err := s.postgresPool()
    if err != nil {
        return nil, err
    }

    limit := filter.Limit
    if limit <= 0 {
        limit = 20
    }
    if limit > 100 {
        limit = 100
    }
    offset := filter.Offset
    if offset < 0 {
        offset = 0
    }

    instrumentID := strings.TrimSpace(filter.InstrumentID)
    symbol := strings.TrimSpace(filter.Symbol)
    exchange := normalizeInstrumentExchangeFilter(strings.TrimSpace(filter.Exchange))
    country := strings.TrimSpace(filter.Country)
    query := strings.TrimSpace(filter.Query)
    interval := strings.TrimSpace(filter.Interval)

    exactInstrumentFastPath := instrumentID != "" && symbol == "" && query == "" && offset == 0 && limit <= 1
    if exactInstrumentFastPath {
        fastSQL := `SELECT
    i.instrument_id,
    i.symbol,
    COALESCE(i.name, '') AS name,
    upper(trim(COALESCE(i.market, ''))) AS exchange,
    COALESCE(i.market, '') AS market,
    COALESCE(i.country, '') AS country,
    COALESCE(i.asset_class, '') AS asset_class,
    COALESCE(i.security_type, '') AS security_type,
    i.active,
    COALESCE(p.candle_start, (d.trade_date::timestamp + time '15:59'), i.updated_at) AS updated_at,
    COALESCE(
        COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision),
        p.close::double precision,
        d.close::double precision
    ) AS value,
    COALESCE(
        COALESCE(NULLIF(ls.change_metrics->>'interdayAbs', '')::double precision, NULLIF(ls.change_metrics->>'interday_abs', '')::double precision, NULLIF(ls.change_metrics->>'change', '')::double precision, NULLIF(ls.change_metrics->>'change_abs', '')::double precision),
        d.change_abs::double precision,
        COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
            - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
    ) AS change_abs,
    COALESCE(
        COALESCE(NULLIF(ls.change_metrics->>'interdayPct', '')::double precision, NULLIF(ls.change_metrics->>'interday_pct', '')::double precision, NULLIF(ls.change_metrics->>'change_pct', '')::double precision, NULLIF(ls.change_metrics->>'changePct', '')::double precision, NULLIF(ls.change_metrics->>'percentChange', '')::double precision, NULLIF(ls.change_metrics->>'pChange', '')::double precision),
        d.change_pct::double precision,
        CASE
            WHEN COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision) > 0
            THEN (
                (
                    COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
                    - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
                )
                / COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
            ) * 100
            ELSE NULL
        END
    ) AS change_pct,
    COALESCE(NULLIF(ls.prices->>'open', '')::double precision, NULLIF(ls.prices->>'open_price', '')::double precision, p.open::double precision, d.open::double precision) AS open,
    COALESCE(NULLIF(ls.prices->>'high', '')::double precision, NULLIF(ls.prices->>'high_price', '')::double precision, p.high::double precision, d.high::double precision) AS high,
    COALESCE(NULLIF(ls.prices->>'low', '')::double precision, NULLIF(ls.prices->>'low_price', '')::double precision, p.low::double precision, d.low::double precision) AS low,
    COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision) AS prev
FROM instruments i
LEFT JOIN LATERAL (
    SELECT p.*
    FROM intraday_candles p
    WHERE p.instrument_id = i.instrument_id
      AND ($5 = '' OR p.interval = $5)
    ORDER BY p.candle_start DESC
    LIMIT 1
) p ON TRUE
LEFT JOIN LATERAL (
    SELECT d.*
    FROM daily_candles d
    WHERE d.instrument_id = i.instrument_id
    ORDER BY d.trade_date DESC
    LIMIT 1
) d ON TRUE
LEFT JOIN live_snapshot ls ON ls.instrument_id = i.instrument_id
WHERE upper(i.instrument_id) = upper($1)
  AND (NOT $2 OR i.active = TRUE)
  AND upper(trim(COALESCE(i.asset_class, ''))) = 'EQUITY'
  AND ($3 = '' OR upper(trim(COALESCE(i.market, ''))) = upper($3))
  AND ($4 = '' OR upper(i.country) = upper($4) OR i.country ILIKE '%' || $4 || '%')
ORDER BY COALESCE(p.candle_start, i.updated_at) DESC, i.updated_at DESC
LIMIT 1`

        rows, err := pool.Query(ctx, fastSQL, instrumentID, filter.ActiveOnly, exchange, country, interval)
        if err != nil {
            return nil, fmt.Errorf("postgres query failed: %w", err)
        }
        defer rows.Close()

        out := make([]map[string]any, 0, 1)
        for rows.Next() {
            var (
                rowInstrumentID string
                rowSymbol       string
                rowName         string
                rowExchange     string
                rowMarket       string
                rowCountry      string
                rowAssetClass   string
                rowSecurityType string
                rowActive       bool
                rowUpdatedAt    time.Time
                value           *float64
                changeAbs       *float64
                changePct       *float64
                open            *float64
                high            *float64
                low             *float64
                prev            *float64
            )
            if err := rows.Scan(
                &rowInstrumentID, &rowSymbol, &rowName, &rowExchange, &rowMarket, &rowCountry, &rowAssetClass, &rowSecurityType,
                &rowActive, &rowUpdatedAt, &value, &changeAbs, &changePct, &open, &high, &low, &prev,
            ); err != nil {
                return nil, fmt.Errorf("postgres scan failed: %w", err)
            }
            out = append(out, map[string]any{
                "instrument_id": rowInstrumentID,
                "symbol":        rowSymbol,
                "name":          rowName,
                "exchange":      rowExchange,
                "market":        rowMarket,
                "country":       rowCountry,
                "asset_class":   rowAssetClass,
                "security_type": rowSecurityType,
                "active":        rowActive,
                "updated_at":    rowUpdatedAt.UTC().Format(time.RFC3339),
                "price": map[string]any{
                    "value":      value,
                    "change":     changeAbs,
                    "change_pct": changePct,
                    "open":       open,
                    "high":       high,
                    "low":        low,
                    "prev":       prev,
                },
            })
        }
        if err := rows.Err(); err != nil {
            return nil, fmt.Errorf("postgres rows error: %w", err)
        }
        return out, nil
    }

    sql := `SELECT
    i.instrument_id,
    i.symbol,
    COALESCE(i.name, '') AS name,
    COALESCE(NULLIF(il.listing_exchange, ''), upper(trim(COALESCE(i.market, '')))) AS exchange,
    COALESCE(i.market, '') AS market,
    COALESCE(i.country, '') AS country,
    COALESCE(i.asset_class, '') AS asset_class,
    COALESCE(i.security_type, '') AS security_type,
    i.active,
    COALESCE(p.candle_start, (d.trade_date::timestamp + time '15:59'), i.updated_at) AS updated_at,
    COALESCE(
        COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision),
        p.close::double precision,
        d.close::double precision
    ) AS value,
    COALESCE(
        COALESCE(NULLIF(ls.change_metrics->>'interdayAbs', '')::double precision, NULLIF(ls.change_metrics->>'interday_abs', '')::double precision, NULLIF(ls.change_metrics->>'change', '')::double precision, NULLIF(ls.change_metrics->>'change_abs', '')::double precision),
        d.change_abs::double precision,
        COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
            - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
    ) AS change_abs,
    COALESCE(
        COALESCE(NULLIF(ls.change_metrics->>'interdayPct', '')::double precision, NULLIF(ls.change_metrics->>'interday_pct', '')::double precision, NULLIF(ls.change_metrics->>'change_pct', '')::double precision, NULLIF(ls.change_metrics->>'changePct', '')::double precision, NULLIF(ls.change_metrics->>'percentChange', '')::double precision, NULLIF(ls.change_metrics->>'pChange', '')::double precision),
        d.change_pct::double precision,
        CASE
            WHEN COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision) > 0
            THEN (
                (
                    COALESCE(COALESCE(NULLIF(ls.prices->>'lastPrice', '')::double precision, NULLIF(ls.prices->>'last_price', '')::double precision, NULLIF(ls.prices->>'ltp', '')::double precision, NULLIF(ls.prices->>'close', '')::double precision), p.close::double precision, d.close::double precision)
                    - COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
                )
                / COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision)
            ) * 100
            ELSE NULL
        END
    ) AS change_pct,
    COALESCE(NULLIF(ls.prices->>'open', '')::double precision, NULLIF(ls.prices->>'open_price', '')::double precision, p.open::double precision, d.open::double precision) AS open,
    COALESCE(NULLIF(ls.prices->>'high', '')::double precision, NULLIF(ls.prices->>'high_price', '')::double precision, p.high::double precision, d.high::double precision) AS high,
    COALESCE(NULLIF(ls.prices->>'low', '')::double precision, NULLIF(ls.prices->>'low_price', '')::double precision, p.low::double precision, d.low::double precision) AS low,
    COALESCE(COALESCE(NULLIF(ls.prices->>'previousClose', '')::double precision, NULLIF(ls.prices->>'previous_close', '')::double precision, NULLIF(ls.prices->>'prev_close', '')::double precision, NULLIF(ls.prices->>'prevClose', '')::double precision), d.previous_close::double precision) AS prev
FROM instruments i
LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
LEFT JOIN LATERAL (
    SELECT upper(trim(COALESCE(li->>'exchange', ''))) AS listing_exchange
    FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li
    WHERE trim(COALESCE(li->>'exchange', '')) <> ''
    ORDER BY
        CASE
            WHEN upper(trim(COALESCE(li->>'exchange', ''))) = upper($4) THEN 0
            WHEN lower(trim(COALESCE(li->>'active', 'true'))) IN ('true', '1', 'yes', 'y') THEN 1
            ELSE 2
        END
    LIMIT 1
) il ON TRUE
LEFT JOIN LATERAL (
    SELECT p.*
    FROM intraday_candles p
    WHERE p.instrument_id = i.instrument_id
      AND ($1 = '' OR p.interval = $1)
    ORDER BY p.candle_start DESC
    LIMIT 1
) p ON TRUE
LEFT JOIN LATERAL (
    SELECT d.*
    FROM daily_candles d
    WHERE d.instrument_id = i.instrument_id
    ORDER BY d.trade_date DESC
    LIMIT 1
) d ON TRUE
LEFT JOIN live_snapshot ls ON ls.instrument_id = i.instrument_id
WHERE ($2 = '' OR upper(i.instrument_id) = upper($2))
    AND ($3 = '' OR upper(i.symbol) = upper($3))
    AND (
        $4 = ''
        OR (
            position(',' in $4) > 0
            AND (
                upper(trim(COALESCE(i.market, ''))) = ANY(regexp_split_to_array(upper($4), '\s*,\s*'))
                OR EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li_filter
                    WHERE upper(trim(COALESCE(li_filter->>'exchange', ''))) = ANY(regexp_split_to_array(upper($4), '\s*,\s*'))
                )
            )
        )
        OR (
            position(',' in $4) = 0
            AND (
                upper(trim(COALESCE(i.market, ''))) = upper($4)
                OR COALESCE(il.listing_exchange, '') = upper($4)
                OR EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li_filter
                    WHERE upper(trim(COALESCE(li_filter->>'exchange', ''))) = upper($4)
                )
            )
        )
    )
    AND (
        $5 = ''
        OR (position(',' in $5) > 0 AND upper(i.country) = ANY(regexp_split_to_array(upper($5), '\s*,\s*')))
        OR (position(',' in $5) = 0 AND i.country ILIKE '%' || $5 || '%')
    )
    AND (
        $6 = ''
        OR i.symbol ILIKE '%' || $6 || '%'
        OR COALESCE(i.name, '') ILIKE '%' || $6 || '%'
        OR i.instrument_id ILIKE '%' || $6 || '%'
        OR COALESCE(il.listing_exchange, '') ILIKE '%' || $6 || '%'
        OR COALESCE(i.market, '') ILIKE '%' || $6 || '%'
        OR COALESCE(i.country, '') ILIKE '%' || $6 || '%'
    )
    AND upper(trim(COALESCE(i.asset_class, ''))) = 'EQUITY'
    AND (NOT $7 OR i.active = TRUE)
ORDER BY COALESCE(p.candle_start, i.updated_at) DESC, i.updated_at DESC, i.symbol ASC
LIMIT $8 OFFSET $9`

    rows, err := pool.Query(ctx, sql, interval, instrumentID, symbol, exchange, country, query, filter.ActiveOnly, limit, offset)
    if err != nil {
        return nil, fmt.Errorf("postgres query failed: %w", err)
    }
    defer rows.Close()

    out := make([]map[string]any, 0, limit)
    for rows.Next() {
        var (
            rowInstrumentID string
            rowSymbol       string
            rowName         string
            rowExchange     string
            rowMarket       string
            rowCountry      string
            rowAssetClass   string
            rowSecurityType string
            rowActive       bool
            rowUpdatedAt    time.Time
            value           *float64
            changeAbs       *float64
            changePct       *float64
            open            *float64
            high            *float64
            low             *float64
            prev            *float64
        )

        if err := rows.Scan(
            &rowInstrumentID,
            &rowSymbol,
            &rowName,
            &rowExchange,
            &rowMarket,
            &rowCountry,
            &rowAssetClass,
            &rowSecurityType,
            &rowActive,
            &rowUpdatedAt,
            &value,
            &changeAbs,
            &changePct,
            &open,
            &high,
            &low,
            &prev,
        ); err != nil {
            return nil, fmt.Errorf("postgres scan failed: %w", err)
        }

        out = append(out, map[string]any{
            "instrument_id": rowInstrumentID,
            "symbol":        rowSymbol,
            "name":          rowName,
            "exchange":      rowExchange,
            "market":        rowMarket,
            "country":       rowCountry,
            "asset_class":   rowAssetClass,
            "security_type": rowSecurityType,
            "active":        rowActive,
            "updated_at":    rowUpdatedAt.UTC().Format(time.RFC3339),
            "price": map[string]any{
                "value":      value,
                "change":     changeAbs,
                "change_pct": changePct,
                "open":       open,
                "high":       high,
                "low":        low,
                "prev":       prev,
            },
        })
    }
    if err := rows.Err(); err != nil {
        return nil, fmt.Errorf("postgres rows error: %w", err)
    }

    return out, nil
}
func (s *SearchEngine) countInstrumentsIntradayPostgres(ctx context.Context, filter InstrumentsIntradayFilter) (int, error) {
	pool, err := s.postgresPool()
	if err != nil {
		return 0, err
	}

	instrumentID := strings.TrimSpace(filter.InstrumentID)
	symbol := strings.TrimSpace(filter.Symbol)
	exchange := normalizeInstrumentExchangeFilter(strings.TrimSpace(filter.Exchange))
	country := strings.TrimSpace(filter.Country)
	query := strings.TrimSpace(filter.Query)

	sql := `SELECT COUNT(*)
FROM instruments i
LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
LEFT JOIN LATERAL (
	SELECT upper(trim(COALESCE(li->>'exchange', ''))) AS listing_exchange
	FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li
	WHERE trim(COALESCE(li->>'exchange', '')) <> ''
	ORDER BY
		CASE
			WHEN upper(trim(COALESCE(li->>'exchange', ''))) = upper($3) THEN 0
			WHEN lower(trim(COALESCE(li->>'active', 'true'))) IN ('true', '1', 'yes', 'y') THEN 1
			ELSE 2
		END
	LIMIT 1
) il ON TRUE
WHERE ($1 = '' OR upper(i.instrument_id) = upper($1))
	AND ($2 = '' OR upper(i.symbol) = upper($2))
	AND (
		$3 = ''
		OR (
			position(',' in $3) > 0
			AND (
				upper(trim(COALESCE(i.market, ''))) = ANY(regexp_split_to_array(upper($3), '\\s*,\\s*'))
				OR EXISTS (
					SELECT 1
					FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li_filter
					WHERE upper(trim(COALESCE(li_filter->>'exchange', ''))) = ANY(regexp_split_to_array(upper($3), '\\s*,\\s*'))
				)
			)
		)
		OR (
			position(',' in $3) = 0
			AND (
				upper(trim(COALESCE(i.market, ''))) = upper($3)
				OR COALESCE(il.listing_exchange, '') = upper($3)
				OR EXISTS (
					SELECT 1
					FROM jsonb_array_elements(COALESCE(ii.listings, '[]'::jsonb)) AS li_filter
					WHERE upper(trim(COALESCE(li_filter->>'exchange', ''))) = upper($3)
				)
			)
		)
	)
	AND (
		$4 = ''
		OR (position(',' in $4) > 0 AND upper(i.country) = ANY(regexp_split_to_array(upper($4), '\\s*,\\s*')))
		OR (position(',' in $4) = 0 AND i.country ILIKE '%' || $4 || '%')
	)
	AND (
		$5 = ''
		OR i.symbol ILIKE '%' || $5 || '%'
		OR COALESCE(i.name, '') ILIKE '%' || $5 || '%'
		OR i.instrument_id ILIKE '%' || $5 || '%'
		OR COALESCE(il.listing_exchange, '') ILIKE '%' || $5 || '%'
		OR COALESCE(i.market, '') ILIKE '%' || $5 || '%'
		OR COALESCE(i.country, '') ILIKE '%' || $5 || '%'
	)
    AND upper(trim(COALESCE(i.asset_class, ''))) = 'EQUITY'
    AND (NOT $6 OR i.active = TRUE)`

	var total int
	if err := pool.QueryRow(ctx, sql, instrumentID, symbol, exchange, country, query, filter.ActiveOnly).Scan(&total); err != nil {
		return 0, fmt.Errorf("postgres count query failed: %w", err)
	}

	return total, nil
}

func normalizeInstrumentExchangeFilter(value string) string {
	upper := strings.ToUpper(strings.TrimSpace(value))
	switch upper {
	case "NSE", "XNSE", "NSE_EQ":
		return "XNSE"
	case "BSE", "XBOM", "BSE_EQ":
		return "XBOM"
	default:
		return strings.TrimSpace(value)
	}
}
func (s *SearchEngine) searchSecurityMaster(ctx context.Context, q string, limit int) ([]map[string]any, error) {
	if !isSafeIdentifier(s.cfg.ClickHouseDatabase) {
		return nil, errors.New("invalid clickhouse database identifier")
	}

	query := fmt.Sprintf(`SELECT
symbol,
name,
type,
exchange,
currency,
country,
sector,
industry,
market_cap
FROM (
    SELECT
        i.symbol AS symbol,
        ifNull(f.name, i.name) AS name,
        ifNull(i.asset_class, '') AS type,
        i.exchange AS exchange,
        i.active AS active,
        ifNull(f.currency, '') AS currency,
        ifNull(i.country, ifNull(f.country, '')) AS country,
        ifNull(f.sector, '') AS sector,
        '' AS industry,
        ifNull(f.market_cap, 0) AS market_cap,
        ifNull(ii.exchange_ticker, '') AS exchange_ticker,
        ifNull(ii.bloomberg_ticker, '') AS bloomberg_ticker,
        ifNull(ii.cusip, '') AS cusip,
        ifNull(ii.figi, '') AS figi,
        ifNull(ii.isin, '') AS isin,
        ifNull(ii.reuters_ticker, '') AS reuters_ticker,
        ifNull(ii.sedol, '') AS sedol,
        i.instrument_id AS instrument_id
    FROM %s.instruments AS i
    LEFT JOIN %s.fundamentals AS f
    ON f.instrument_id = i.instrument_id
    LEFT JOIN %s.instrument_identifiers AS ii
    ON ii.instrument_id = i.instrument_id
)
WHERE
active = 1
AND (
symbol ILIKE concat('%%', {q:String}, '%%')
OR name ILIKE concat('%%', {q:String}, '%%')
OR upperUTF8(exchange_ticker) = upperUTF8({q:String})
OR upperUTF8(bloomberg_ticker) = upperUTF8({q:String})
OR upperUTF8(cusip) = upperUTF8({q:String})
OR upperUTF8(figi) = upperUTF8({q:String})
OR upperUTF8(isin) = upperUTF8({q:String})
OR upperUTF8(reuters_ticker) = upperUTF8({q:String})
OR upperUTF8(sedol) = upperUTF8({q:String})
OR upperUTF8(instrument_id) = upperUTF8({q:String})
)
ORDER BY
if(lowerUTF8(symbol) = lowerUTF8({q:String}), 0, 1),
if(startsWith(lowerUTF8(symbol), lowerUTF8({q:String})), 0, 1),
if(startsWith(lowerUTF8(name), lowerUTF8({q:String})), 0, 1),
market_cap DESC,
symbol ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase)

	return s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"q":     q,
		"limit": strconv.FormatInt(int64(limit), 10),
	}, limit)
}

func (s *SearchEngine) searchSecurityMasterPostgres(ctx context.Context, q string, limit int, offset int) ([]map[string]any, bool, error) {
    pool, err := s.postgresPool()
    if err != nil {
        return nil, false, err
    }

    target := limit + 1
    if target < 1 {
        target = 1
    }

    sql := `SELECT
    i.instrument_id,
    i.symbol,
    COALESCE(i.name, '') AS name,
    COALESCE(i.asset_class, '') AS type,
    upper(trim(COALESCE(i.market, ''))) AS exchange,
    '' AS currency,
    COALESCE(i.country, '') AS country,
    COALESCE(fm.classification->>'sector', fm.classification->>'category', '') AS sector,
    '' AS industry,
    COALESCE(ii.isin, '') AS isin,
    COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) AS market_cap
FROM instruments i
LEFT JOIN fundamentals_meta fm ON fm.instrument_id = i.instrument_id
LEFT JOIN instrument_identifiers ii ON ii.instrument_id = i.instrument_id
WHERE i.active = TRUE
AND (
    LOWER(i.symbol) = LOWER($1)
    OR i.symbol ILIKE $1 || '%'
    OR LOWER(COALESCE(i.name, '')) LIKE LOWER($1) || '%'
    OR i.symbol ILIKE '%' || $1 || '%'
    OR COALESCE(i.name, '') ILIKE '%' || $1 || '%'
    OR UPPER(COALESCE(ii.isin, '')) = UPPER($1)
    OR UPPER(i.instrument_id) = UPPER($1)
)
ORDER BY
    CASE WHEN LOWER(i.symbol) = LOWER($1) THEN 100 ELSE 0 END DESC,
    CASE WHEN i.symbol ILIKE $1 || '%' THEN 50 ELSE 0 END DESC,
    CASE WHEN LOWER(COALESCE(i.name, '')) LIKE LOWER($1) || '%' THEN 25 ELSE 0 END DESC,
    CASE WHEN i.symbol ILIKE '%' || $1 || '%' THEN 10 ELSE 0 END DESC,
    COALESCE(NULLIF(fm.key_stats->>'market_cap', '')::double precision, 0) DESC,
    i.symbol ASC
LIMIT $2 OFFSET $3`

    rows, err := pool.Query(ctx, sql, q, target, offset)
    if err != nil {
        return nil, false, fmt.Errorf("postgres search query failed: %w", err)
    }
    defer rows.Close()

    out := make([]map[string]any, 0, target)
    for rows.Next() {
        var (
            instrumentID string
            symbol       string
            name         string
            typeName     string
            exchange     string
            currency     string
            country      string
            sector       string
            industry     string
            isin         string
            marketCap    float64
        )
        if err := rows.Scan(
            &instrumentID,
            &symbol,
            &name,
            &typeName,
            &exchange,
            &currency,
            &country,
            &sector,
            &industry,
            &isin,
            &marketCap,
        ); err != nil {
            return nil, false, fmt.Errorf("postgres search scan failed: %w", err)
        }

        out = append(out, map[string]any{
            "instrument_id": instrumentID,
            "symbol":        symbol,
            "name":          name,
            "type":          typeName,
            "exchange":      exchange,
            "currency":      currency,
            "country":       country,
            "sector":        sector,
            "industry":      industry,
            "isin":          isin,
            "market_cap":    marketCap,
        })
    }
    if err := rows.Err(); err != nil {
        return nil, false, fmt.Errorf("postgres search rows error: %w", err)
    }

    hasMore := len(out) > limit
    if hasMore {
        out = out[:limit]
    }
    if out == nil {
        out = []map[string]any{}
    }
    return out, hasMore, nil
}
func (s *SearchEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(s.cfg.ClickHouseEndpoint, "/")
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

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}

	dec := json.NewDecoder(resp.Body)
	if expectedRows <= 0 {
		expectedRows = 20
	}
	rows := make([]map[string]any, 0, expectedRows)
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

