package connectors

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type securityMasterRow struct {
	InstrumentID   string
	Symbol         string
	Exchange       string
	AssetClass     string
	Currency       string
	ExchangeTicker string
}

type securityMasterUniverseCache struct {
	GeneratedAt time.Time           `json:"generated_at"`
	Rows        []securityMasterRow `json:"rows"`
}

func loadSecurityMasterUniverse(ctx context.Context, postgresDSN string, exchanges []string, maxSymbols int) ([]securityMasterRow, error) {
	dsn := strings.TrimSpace(postgresDSN)
	if dsn == "" {
		return nil, fmt.Errorf("postgres dsn is required for security master universe")
	}
	filterExchanges := normalizeUniverseExchanges(exchanges)
	if len(filterExchanges) == 0 {
		return nil, fmt.Errorf("at least one exchange is required for security master universe")
	}
	aliases := expandUniverseExchangeAliases(filterExchanges)
	if !securityMasterBypassCache() {
		if cached, ok := loadSecurityMasterUniverseRedisCache(ctx, postgresDSN, aliases, maxSymbols); ok {
			return cached, nil
		}
		if cached, ok := loadSecurityMasterUniverseCache(postgresDSN, aliases, maxSymbols); ok {
			return cached, nil
		}
	}

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid postgres dsn for security master universe: %w", err)
	}
	poolCfg.MaxConns = 2
	poolCfg.MinConns = 0
	poolCfg.MaxConnLifetime = 5 * time.Minute
	poolCfg.MaxConnIdleTime = 2 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("open postgres for security master universe failed: %w", err)
	}
	defer pool.Close()

	if maxSymbols <= 0 {
		maxSymbols = 100000
	}
	queryCtx, queryCancel := context.WithTimeout(ctx, 10*time.Second)
	defer queryCancel()

const q = `
SELECT
    upper(trim(coalesce(i.instrument_id, ''))) AS instrument_id,
    upper(trim(coalesce(i.symbol, ''))) AS symbol,
    upper(trim(coalesce(il.listing_exchange, ex.exchange_id, ex.mic, ex.name, i.market, ''))) AS exchange,
    upper(trim(coalesce(i.asset_class, ''))) AS asset_class,
    upper(trim(coalesce(ex.currency, ''))) AS currency,
    upper(trim(coalesce(il.listing_symbol, i.symbol, ''))) AS exchange_ticker
FROM instruments i
LEFT JOIN instrument_identifiers ii
    ON ii.instrument_id = i.instrument_id
LEFT JOIN LATERAL (
    SELECT
        upper(trim(coalesce(li->>'exchange', ''))) AS listing_exchange,
        upper(trim(coalesce(li->>'symbol', li->>'trading_symbol', ''))) AS listing_symbol
    FROM jsonb_array_elements(coalesce(ii.listings, '[]'::jsonb)) AS li
    ORDER BY
        CASE
            WHEN upper(trim(coalesce(li->>'exchange', ''))) = ANY($1) THEN 0
            WHEN upper(trim(coalesce(li->>'segment', ''))) = ANY($1) THEN 1
            ELSE 2
        END,
        CASE
            WHEN lower(trim(coalesce(li->>'active', 'true'))) IN ('true', '1', 'yes', 'y') THEN 0
            ELSE 1
        END
    LIMIT 1
) il ON TRUE
LEFT JOIN exchanges ex
    ON upper(trim(coalesce(il.listing_exchange, i.market, ''))) = upper(trim(coalesce(ex.exchange_id, '')))
    OR upper(trim(coalesce(il.listing_exchange, i.market, ''))) = upper(trim(coalesce(ex.mic, '')))
    OR upper(trim(coalesce(il.listing_exchange, i.market, ''))) = upper(trim(coalesce(ex.name, '')))
WHERE
    i.active = TRUE
    AND (
        upper(trim(coalesce(il.listing_exchange, ''))) = ANY($1)
        OR upper(trim(coalesce(i.market, ''))) = ANY($1)
        OR upper(trim(coalesce(ex.exchange_id, ''))) = ANY($1)
        OR upper(trim(coalesce(ex.mic, ''))) = ANY($1)
        OR upper(trim(coalesce(ex.name, ''))) = ANY($1)
    )
    AND trim(coalesce(i.symbol, '')) <> ''
ORDER BY
    i.updated_at DESC,
    symbol ASC
LIMIT $2`

	rows, err := pool.Query(queryCtx, q, aliases, maxSymbols)
	if err != nil {
		return nil, fmt.Errorf("query security master universe failed: %w", err)
	}
	defer rows.Close()

	capHint := maxSymbols
	if capHint <= 0 || capHint > 10000 {
		capHint = 10000
	}
	out := make([]securityMasterRow, 0, capHint)
	for rows.Next() {
		var row securityMasterRow
		if err := rows.Scan(&row.InstrumentID, &row.Symbol, &row.Exchange, &row.AssetClass, &row.Currency, &row.ExchangeTicker); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	_ = saveSecurityMasterUniverseRedisCache(ctx, postgresDSN, aliases, maxSymbols, out)
	_ = saveSecurityMasterUniverseCache(postgresDSN, aliases, maxSymbols, out)
	return out, nil
}

func normalizeUniverseExchanges(exchanges []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(exchanges))
	for _, ex := range exchanges {
		key := strings.ToUpper(strings.TrimSpace(ex))
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

func subscriptionSymbolForProvider(row securityMasterRow) string {
	return subscriptionSymbolForSource(row, "")
}

func subscriptionSymbolForSource(row securityMasterRow, source string) string {
	src := strings.ToLower(strings.TrimSpace(source))
	exchange := strings.ToUpper(strings.TrimSpace(row.Exchange))
	base := strings.ToUpper(strings.TrimSpace(row.Symbol))
	ticker := strings.ToUpper(strings.TrimSpace(row.ExchangeTicker))

	if src == "alpaca" {
		// Alpaca subscriptions expect canonical US symbols (for example AAPL, BRK.B).
		if normalized := normalizeProviderTickerSymbol(base); normalized != "" {
			return normalized
		}
		return normalizeProviderTickerSymbol(ticker)
	}

	switch exchange {
	case "NSE", "BSE", "XNSE", "XBOM":
		return normalizeProviderTickerSymbol(base)
	default:
		if normalized := normalizeProviderTickerSymbol(base); normalized != "" {
			return normalized
		}
		return normalizeProviderTickerSymbol(ticker)
	}
}

func expandUniverseExchangeAliases(exchanges []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(exchanges)*4)
	add := func(v string) {
		key := strings.ToUpper(strings.TrimSpace(v))
		if key == "" {
			return
		}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}

	for _, raw := range exchanges {
		ex := strings.ToUpper(strings.TrimSpace(raw))
		switch ex {
		case "NASDAQ", "XNAS":
			add("NASDAQ")
			add("XNAS")
			add("NASDAQ GLOBAL SELECT")
			add("NASDAQ GLOBAL MARKET")
			add("NASDAQ CAPITAL MARKET")
		case "NYSE", "XNYS":
			add("NYSE")
			add("XNYS")
			add("NEW YORK STOCK EXCHANGE")
		case "AMEX", "XASE":
			add("AMEX")
			add("XASE")
			add("NYSE MKT")
			add("NYSEMKT")
		case "ARCA", "ARCX":
			add("ARCA")
			add("ARCX")
			add("NYSE ARCA")
			add("NYSE_ARCA")
		case "BATS", "BZX":
			add("BATS")
			add("BZX")
			add("CBOE")
			add("CBOE BZX")
			add("CBOE BZX EXCHANGE")
		case "IEX", "IEXG":
			add("IEX")
			add("IEXG")
			add("INVESTORS EXCHANGE")
		case "MEMX", "XMEM":
			add("MEMX")
			add("XMEM")
			add("MEMBERS EXCHANGE")
		case "NSE":
			add("NSE")
			add("XNSE")
		case "BSE":
			add("BSE")
			add("XBOM")
		default:
			add(ex)
		}
	}
	return out
}

func normalizeProviderTickerSymbol(raw string) string {
	v := strings.ToUpper(strings.TrimSpace(raw))
	if v == "" {
		return ""
	}
	if parts := strings.SplitN(v, ":", 2); len(parts) == 2 {
		v = strings.TrimSpace(parts[1])
	}
	if parts := strings.Fields(v); len(parts) > 0 {
		v = strings.TrimSpace(parts[0])
	}
	return v
}

func securityMasterCacheTTL() time.Duration {
	raw := strings.TrimSpace(os.Getenv("SECURITY_MASTER_CACHE_TTL_SECONDS"))
	if raw == "" {
		return 5 * time.Minute
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 5 * time.Minute
	}
	return time.Duration(n) * time.Second
}

func securityMasterCachePath(postgresDSN string, aliases []string, maxSymbols int) string {
	key := securityMasterCacheBaseKey(postgresDSN, aliases, maxSymbols)
	sum := sha1.Sum([]byte(key))
	name := "security_master_universe_" + hex.EncodeToString(sum[:]) + ".json"
	dir, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(dir) == "" {
		dir = os.TempDir()
	}
	return filepath.Join(dir, "marketlens", name)
}

func securityMasterCacheBaseKey(postgresDSN string, aliases []string, maxSymbols int) string {
	version := strings.TrimSpace(os.Getenv("SECURITY_MASTER_CACHE_VERSION"))
	if version == "" {
		version = "v2"
	}
	return version + "|" + strings.TrimSpace(postgresDSN) + "|" + strings.Join(aliases, ",") + "|" + strconv.Itoa(maxSymbols)
}

func securityMasterBypassCache() bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("SECURITY_MASTER_BYPASS_CACHE")))
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}

func securityMasterRedisKey(postgresDSN string, aliases []string, maxSymbols int) string {
	sum := sha1.Sum([]byte(securityMasterCacheBaseKey(postgresDSN, aliases, maxSymbols)))
	return "marketlens:security_master_universe:" + hex.EncodeToString(sum[:])
}

func securityMasterRedisAddr() string {
	if v := strings.TrimSpace(os.Getenv("SECURITY_MASTER_CACHE_REDIS_ADDR")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("REDIS_ADDR")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("ALPACA_REDIS_ADDR")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("NSE_REDIS_ADDR")); v != "" {
		return v
	}
	return ""
}

func loadSecurityMasterUniverseRedisCache(ctx context.Context, postgresDSN string, aliases []string, maxSymbols int) ([]securityMasterRow, bool) {
	addr := securityMasterRedisAddr()
	if addr == "" {
		return nil, false
	}
	ttl := securityMasterCacheTTL()
	if ttl <= 0 {
		return nil, false
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	key := securityMasterRedisKey(postgresDSN, aliases, maxSymbols)
	readCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	raw, err := client.Get(readCtx, key).Bytes()
	if err != nil || len(raw) == 0 {
		return nil, false
	}
	var payload securityMasterUniverseCache
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, false
	}
	if len(payload.Rows) == 0 {
		return nil, false
	}
	return payload.Rows, true
}

func saveSecurityMasterUniverseRedisCache(ctx context.Context, postgresDSN string, aliases []string, maxSymbols int, rows []securityMasterRow) error {
	addr := securityMasterRedisAddr()
	if addr == "" {
		return nil
	}
	ttl := securityMasterCacheTTL()
	if ttl <= 0 {
		return nil
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	payload := securityMasterUniverseCache{
		GeneratedAt: time.Now().UTC(),
		Rows:        rows,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	key := securityMasterRedisKey(postgresDSN, aliases, maxSymbols)
	writeCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	return client.Set(writeCtx, key, raw, ttl).Err()
}

func loadSecurityMasterUniverseCache(postgresDSN string, aliases []string, maxSymbols int) ([]securityMasterRow, bool) {
	ttl := securityMasterCacheTTL()
	if ttl <= 0 {
		return nil, false
	}
	path := securityMasterCachePath(postgresDSN, aliases, maxSymbols)
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return nil, false
	}
	if time.Since(info.ModTime()) > ttl {
		return nil, false
	}
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 {
		return nil, false
	}
	var payload securityMasterUniverseCache
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, false
	}
	if len(payload.Rows) == 0 {
		return nil, false
	}
	return payload.Rows, true
}

func saveSecurityMasterUniverseCache(postgresDSN string, aliases []string, maxSymbols int, rows []securityMasterRow) error {
	path := securityMasterCachePath(postgresDSN, aliases, maxSymbols)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	payload := securityMasterUniverseCache{
		GeneratedAt: time.Now().UTC(),
		Rows:        rows,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}
