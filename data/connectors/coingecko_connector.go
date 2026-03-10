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
	"time"

	"github.com/redis/go-redis/v9"
)

type CoinGeckoConfig struct {
	RESTEndpoint string
	APIKey       string
	RedisAddr    string
	RedisTTL     time.Duration
	PostgresDSN  string
	ClickHouseEndpoint  string
	ClickHouseDatabase  string
	ClickHouseRestTable string
}

type CoinGeckoConnector struct {
	cfg    CoinGeckoConfig
	client *http.Client
	store  storage.RecordStore
	cache  *redis.Client
	initErr error
}

func NewCoinGeckoConnectorWithConfig(cfg CoinGeckoConfig) *CoinGeckoConnector {
	if cfg.RESTEndpoint == "" {
		cfg.RESTEndpoint = "https://api.coingecko.com/api/v3"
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

	redisStore := storage.NewRedisRecordStore(cfg.RedisAddr, cfg.RedisTTL)
	var (
		composed storage.RecordStore
		initErr  error
	)
	pgStore, err := storage.NewPostgresRecordStore(context.Background(), cfg.PostgresDSN)
	chStore := storage.NewClickHouseRecordStore(cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.ClickHouseRestTable)
	if err != nil {
		initErr = fmt.Errorf("coingecko postgres init failed: %w", err)
	} else if err := pgStore.Setup(context.Background()); err != nil {
		initErr = fmt.Errorf("coingecko postgres setup failed: %w", err)
	} else if err := chStore.Setup(context.Background()); err != nil {
		initErr = fmt.Errorf("coingecko clickhouse setup failed: %w", err)
	} else {
		composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
	}

	return &CoinGeckoConnector{
		cfg:    cfg,
		client: &http.Client{Timeout: 20 * time.Second},
		store:  composed,
		cache:  redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		initErr: initErr,
	}
}

func (c *CoinGeckoConnector) FetchCoinsMarkets(
	ctx context.Context,
	vsCurrency, order string,
	perPage, page int,
	sparkline bool,
	priceChangePercentage string,
) ([]map[string]any, error) {
	if vsCurrency == "" {
		vsCurrency = "usd"
	}
	if order == "" {
		order = "market_cap_desc"
	}
	if perPage <= 0 {
		perPage = 50
	}
	if page <= 0 {
		page = 1
	}

	params := map[string]string{
		"vs_currency": vsCurrency,
		"order":       order,
		"per_page":    fmt.Sprintf("%d", perPage),
		"page":        fmt.Sprintf("%d", page),
		"sparkline":   fmt.Sprintf("%t", sparkline),
	}
	if priceChangePercentage != "" {
		params["price_change_percentage"] = priceChangePercentage
	}

	var out []map[string]any
	err := c.getJSON(ctx, "/coins/markets", params, &out)
	if err == nil {
		if perr := c.persist(ctx, "market", "/coins/markets", strings.ToUpper(vsCurrency), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchCoinDetails(ctx context.Context, coinID string) (map[string]any, error) {
	if strings.TrimSpace(coinID) == "" {
		return nil, errors.New("coin id is required")
	}
	var out map[string]any
	path := "/coins/" + url.PathEscape(strings.ToLower(strings.TrimSpace(coinID)))
	err := c.getJSON(ctx, path, nil, &out)
	if err == nil {
		if perr := c.persist(ctx, "coin", "/coins/{id}", strings.ToLower(coinID), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchMarketChart(
	ctx context.Context,
	coinID, vsCurrency, days, interval string,
) (map[string]any, error) {
	if strings.TrimSpace(coinID) == "" {
		return nil, errors.New("coin id is required")
	}
	if vsCurrency == "" {
		vsCurrency = "usd"
	}
	if days == "" {
		days = "7"
	}
	params := map[string]string{
		"vs_currency": vsCurrency,
		"days":        days,
	}
	if interval != "" {
		params["interval"] = interval
	}

	var out map[string]any
	path := "/coins/" + url.PathEscape(strings.ToLower(strings.TrimSpace(coinID))) + "/market_chart"
	err := c.getJSON(ctx, path, params, &out)
	if err == nil {
		if perr := c.persist(ctx, "chart", "/coins/{id}/market_chart", strings.ToLower(coinID), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchExchanges(ctx context.Context, perPage, page int) ([]map[string]any, error) {
	params := map[string]string{}
	if perPage > 0 {
		params["per_page"] = fmt.Sprintf("%d", perPage)
	}
	if page > 0 {
		params["page"] = fmt.Sprintf("%d", page)
	}

	var out []map[string]any
	err := c.getJSON(ctx, "/exchanges", params, &out)
	if err == nil {
		if perr := c.persist(ctx, "exchange", "/exchanges", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchCoinTickers(
	ctx context.Context,
	coinID, exchangeIDs, includeExchangeLogo string,
	page int,
	order, depth string,
) (map[string]any, error) {
	if strings.TrimSpace(coinID) == "" {
		return nil, errors.New("coin id is required")
	}
	params := map[string]string{}
	if exchangeIDs != "" {
		params["exchange_ids"] = exchangeIDs
	}
	if includeExchangeLogo != "" {
		params["include_exchange_logo"] = includeExchangeLogo
	}
	if page > 0 {
		params["page"] = fmt.Sprintf("%d", page)
	}
	if order != "" {
		params["order"] = order
	}
	if depth != "" {
		params["depth"] = depth
	}

	var out map[string]any
	path := "/coins/" + url.PathEscape(strings.ToLower(strings.TrimSpace(coinID))) + "/tickers"
	err := c.getJSON(ctx, path, params, &out)
	if err == nil {
		if perr := c.persist(ctx, "market", "/coins/{id}/tickers", strings.ToLower(coinID), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchGlobal(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := c.getJSON(ctx, "/global", nil, &out)
	if err == nil {
		if perr := c.persist(ctx, "market", "/global", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchCategories(ctx context.Context) ([]map[string]any, error) {
	var out []map[string]any
	err := c.getJSON(ctx, "/coins/categories", nil, &out)
	if err == nil {
		if perr := c.persist(ctx, "category", "/coins/categories", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchTrending(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := c.getJSON(ctx, "/search/trending", nil, &out)
	if err == nil {
		if perr := c.persist(ctx, "trend", "/search/trending", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchCoinHistory(
	ctx context.Context,
	coinID, date, localization string,
) (map[string]any, error) {
	if strings.TrimSpace(coinID) == "" {
		return nil, errors.New("coin id is required")
	}
	if strings.TrimSpace(date) == "" {
		return nil, errors.New("date is required in dd-mm-yyyy")
	}
	params := map[string]string{
		"date": date,
	}
	if localization != "" {
		params["localization"] = localization
	}

	var out map[string]any
	path := "/coins/" + url.PathEscape(strings.ToLower(strings.TrimSpace(coinID))) + "/history"
	err := c.getJSON(ctx, path, params, &out)
	if err == nil {
		if perr := c.persist(ctx, "history", "/coins/{id}/history", strings.ToLower(coinID), out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) FetchStatusUpdates(
	ctx context.Context,
	category, projectType string,
	perPage, page int,
) (map[string]any, error) {
	params := map[string]string{}
	if category != "" {
		params["category"] = category
	}
	if projectType != "" {
		params["project_type"] = projectType
	}
	if perPage > 0 {
		params["per_page"] = fmt.Sprintf("%d", perPage)
	}
	if page > 0 {
		params["page"] = fmt.Sprintf("%d", page)
	}

	var out map[string]any
	err := c.getJSON(ctx, "/status_updates", params, &out)
	if err == nil {
		if perr := c.persist(ctx, "status", "/status_updates", "global", out); perr != nil {
			return nil, perr
		}
	}
	return out, err
}

func (c *CoinGeckoConnector) getJSON(ctx context.Context, path string, params map[string]string, out any) error {
	cacheKey := c.cacheKey(path, params)
	if c.cache != nil {
		if cached, err := c.cache.Get(ctx, cacheKey).Bytes(); err == nil && len(cached) > 0 {
			if err := json.Unmarshal(cached, out); err == nil {
				return nil
			}
		}
	}

	base := strings.TrimRight(c.cfg.RESTEndpoint, "/")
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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	if c.cfg.APIKey != "" {
		req.Header.Set("x-cg-pro-api-key", c.cfg.APIKey)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("coingecko request failed path=%s status=%d", path, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return err
	}
	if c.cache != nil && len(body) > 0 {
		_ = c.cache.Set(ctx, cacheKey, body, c.cfg.RedisTTL).Err()
	}
	return nil
}

func (c *CoinGeckoConnector) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if c.initErr != nil {
		return c.initErr
	}
	if c.store == nil {
		return errors.New("coingecko store is not initialized")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.store.Save(ctx, storage.MarketDataRecord{
		Provider: "coingecko",
		Category: category,
		Endpoint: endpoint,
		Symbol:   symbol,
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

func (c *CoinGeckoConnector) Close() error {
	if c.cache != nil {
		_ = c.cache.Close()
	}
	if c.store != nil {
		return c.store.Close()
	}
	return nil
}

func (c *CoinGeckoConnector) cacheKey(path string, params map[string]string) string {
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
		return "md:req:v1:coingecko:" + path
	}
	return "md:req:v1:coingecko:" + path + "?" + encoded
}
