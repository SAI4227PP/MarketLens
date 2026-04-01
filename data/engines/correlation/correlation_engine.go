package correlationengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type CorrelationEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type CorrelationEngine struct {
	cfg    CorrelationEngineConfig
	client *http.Client
}

func NewCorrelationEngineWithConfig(cfg CorrelationEngineConfig) *CorrelationEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &CorrelationEngine{
		cfg: cfg,
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}
}

func (c *CorrelationEngine) Correlation(ctx context.Context, rawSymbols, metric, period string) (map[string]any, error) {
	symbols, exchange, currency, err := parseCorrelationUniverse(rawSymbols)
	if err != nil {
		return nil, err
	}
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
	}
	if !strings.EqualFold(strings.TrimSpace(metric), "price") {
		return nil, fmt.Errorf("unsupported metric: %s", metric)
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	symbolExpr, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
		"exchange":  exchange,
		"currency":  currency,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	query := fmt.Sprintf(`SELECT
s1.symbol AS symbol1,
s2.symbol AS symbol2,
corrStable(r1.r, r2.r) AS correlation
FROM (
	SELECT arrayJoin(array(%s)) AS symbol
) s1
CROSS JOIN (
	SELECT arrayJoin(array(%s)) AS symbol
) s2
ANY INNER JOIN (
	SELECT symbol, d, r
	FROM %s.daily_returns
	PREWHERE symbol IN (%s)
	WHERE d >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
) r1 ON r1.symbol = s1.symbol
ANY INNER JOIN (
	SELECT symbol, d, r
	FROM %s.daily_returns
	PREWHERE symbol IN (%s)
	WHERE d >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
) r2 ON r2.symbol = s2.symbol AND r1.d = r2.d
WHERE s1.symbol <= s2.symbol
AND isFinite(r1.r)
AND isFinite(r2.r)
GROUP BY symbol1, symbol2
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr)

	rows, err := c.clickhouseQueryJSONEachRow(ctx, query, params, expectedPairCount(len(symbols)))
	if err != nil {
		rows, err = c.correlationRowsFallback(ctx, symbolExpr, params, expectedPairCount(len(symbols)))
		if err != nil {
			return nil, err
		}
	}

	matrix := make([][]float64, len(symbols))
	index := make(map[string]int, len(symbols))
	for i, s := range symbols {
		matrix[i] = make([]float64, len(symbols))
		matrix[i][i] = 1.0
		index[s] = i
	}

	pairs := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		s1 := asString(row["symbol1"])
		s2 := asString(row["symbol2"])
		v, ok := asFloat64(row["correlation"])
		if !ok {
			continue
		}
		i, ok1 := index[s1]
		j, ok2 := index[s2]
		if !ok1 || !ok2 {
			continue
		}
		matrix[i][j] = v
		matrix[j][i] = v
		pairs = append(pairs, map[string]any{
			"symbol1":     s1,
			"symbol2":     s2,
			"correlation": v,
		})
	}

	return map[string]any{
		"source": "clickhouse",
		"metric": "price",
		"correlationBasis": "returns",
		"period": resolvedPeriod,
		"exchange": exchange,
		"currency": currency,
		"symbols": symbols,
		"count":  len(symbols),
		"pairs":  pairs,
		"matrix": matrix,
	}, nil
}

func (c *CorrelationEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(c.cfg.ClickHouseEndpoint, "/")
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
	resp, err := c.client.Do(req)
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
		expectedRows = 256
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

func normalizeSymbols(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		s := strings.ToUpper(strings.TrimSpace(p))
		if s == "" || !isSafeSymbol(s) {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func isSafeSymbol(s string) bool {
	for _, r := range s {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

func isSafeFeatureName(s string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return false
	}
	return true
}

func resolvePeriod(raw string) (time.Time, string) {
	p := strings.ToLower(strings.TrimSpace(raw))
	now := time.Now().UTC()
	switch p {
	case "", "1y":
		return now.AddDate(-1, 0, 0), "1y"
	case "1m":
		return now.AddDate(0, -1, 0), "1m"
	case "3m":
		return now.AddDate(0, -3, 0), "3m"
	case "6m":
		return now.AddDate(0, -6, 0), "6m"
	case "3y":
		return now.AddDate(-3, 0, 0), "3y"
	case "5y":
		return now.AddDate(-5, 0, 0), "5y"
	case "10y":
		return now.AddDate(-10, 0, 0), "10y"
	case "ytd":
		return time.Date(now.Year(), 1, 1, 0, 0, 0, 0, time.UTC), "ytd"
	case "max":
		return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), "max"
	default:
		return now.AddDate(-1, 0, 0), "1y"
	}
}

func buildSymbolParams(symbols []string) (string, map[string]string) {
	predicates := make([]string, 0, len(symbols))
	params := make(map[string]string, len(symbols))
	for i, sym := range symbols {
		k := fmt.Sprintf("sym%d", i)
		predicates = append(predicates, fmt.Sprintf("{%s:String}", k))
		params[k] = sym
	}
	return strings.Join(predicates, ", "), params
}

func (c *CorrelationEngine) ResolveSymbolsFromFeature(ctx context.Context, featureName, exchange, currency string, limit int) (string, error) {
	f := strings.ToLower(strings.TrimSpace(featureName))
	if f == "" {
		return "", errors.New("feature_name is required")
	}
	if !isSafeFeatureName(f) {
		return "", fmt.Errorf("invalid feature_name: %s", featureName)
	}
	ex := strings.ToUpper(strings.TrimSpace(exchange))
	ccy := strings.ToUpper(strings.TrimSpace(currency))
	if limit <= 0 {
		limit = 20
	}
	if limit > 500 {
		limit = 500
	}
	query := fmt.Sprintf(`WITH (SELECT max(date) FROM %s.feature_store
	WHERE feature_name = {feature_name:String}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
) AS latest_date
SELECT
exchange,
symbol
FROM %s.feature_store
WHERE feature_name = {feature_name:String}
AND date = latest_date
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
ORDER BY feature_value DESC, symbol ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, c.cfg.ClickHouseDatabase, c.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": f,
		"exchange":     ex,
		"currency":     ccy,
		"limit":        strconv.Itoa(limit),
	}
	rows, err := c.clickhouseQueryJSONEachRow(ctx, query, params, limit)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("no feature symbols found for the selected feature_name")
	}
	out := make([]string, 0, len(rows))
	seen := map[string]struct{}{}
	for _, row := range rows {
		rex := strings.ToUpper(strings.TrimSpace(asString(row["exchange"])))
		rsym := strings.ToUpper(strings.TrimSpace(asString(row["symbol"])))
		if rex == "" || rsym == "" || !isSafeSymbol(rex) || !isSafeSymbol(rsym) {
			continue
		}
		label := rex + ":" + rsym
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		out = append(out, label)
	}
	if len(out) == 0 {
		return "", errors.New("no valid feature symbols found after filtering")
	}
	return strings.Join(out, ","), nil
}

func (c *CorrelationEngine) RollingCorrelation(ctx context.Context, rawSymbols, metric, period string, window int) (map[string]any, error) {
	symbols, exchange, currency, err := parseCorrelationUniverse(rawSymbols)
	if err != nil {
		return nil, err
	}
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
	}
	if !strings.EqualFold(strings.TrimSpace(metric), "price") {
		return nil, fmt.Errorf("unsupported metric: %s", metric)
	}
	if window <= 1 {
		window = 60
	}
	if window > 1000 {
		window = 1000
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	symbolExpr, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
		"exchange":  exchange,
		"currency":  currency,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	frame := window - 1
	query := fmt.Sprintf(`WITH pairwise AS (
	SELECT
		s1.symbol AS symbol1,
		s2.symbol AS symbol2,
		r1.d AS d,
		r1.r AS r1,
		r2.r AS r2
	FROM (
		SELECT arrayJoin(array(%s)) AS symbol
	) s1
	CROSS JOIN (
		SELECT arrayJoin(array(%s)) AS symbol
	) s2
	ANY INNER JOIN (
		SELECT symbol, d, r
		FROM %s.daily_returns
		PREWHERE symbol IN (%s)
		WHERE d >= {from_date:Date}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
	) r1 ON r1.symbol = s1.symbol
	ANY INNER JOIN (
		SELECT symbol, d, r
		FROM %s.daily_returns
		PREWHERE symbol IN (%s)
		WHERE d >= {from_date:Date}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
	) r2 ON r2.symbol = s2.symbol AND r1.d = r2.d
	WHERE s1.symbol < s2.symbol
	AND isFinite(r1.r)
	AND isFinite(r2.r)
)
SELECT
	symbol1,
	symbol2,
	toString(d) AS date,
	corrStable(r1, r2) OVER (
		PARTITION BY symbol1, symbol2
		ORDER BY d
		ROWS BETWEEN %d PRECEDING AND CURRENT ROW
	) AS correlation
FROM pairwise
ORDER BY symbol1 ASC, symbol2 ASC, d ASC
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, frame)

	rows, err := c.clickhouseQueryJSONEachRow(ctx, query, params, expectedPairCount(len(symbols))*window)
	if err != nil {
		rows, err = c.rollingRowsFallback(ctx, symbolExpr, params, frame, expectedPairCount(len(symbols))*window)
		if err != nil {
			return nil, err
		}
	}

	type pairKey struct {
		s1 string
		s2 string
	}
	pairSeries := map[pairKey][]map[string]any{}
	for _, row := range rows {
		s1 := asString(row["symbol1"])
		s2 := asString(row["symbol2"])
		d := asString(row["date"])
		v, ok := asFloat64(row["correlation"])
		if s1 == "" || s2 == "" || d == "" || !ok {
			continue
		}
		k := pairKey{s1: s1, s2: s2}
		pairSeries[k] = append(pairSeries[k], map[string]any{
			"date":        d,
			"correlation": v,
		})
	}

	if len(symbols) == 2 {
		k := pairKey{s1: symbols[0], s2: symbols[1]}
		if _, ok := pairSeries[k]; !ok {
			k = pairKey{s1: symbols[1], s2: symbols[0]}
		}
		return map[string]any{
			"source":           "clickhouse",
			"metric":           "price",
			"correlationBasis": "returns",
			"period":           resolvedPeriod,
			"exchange":         exchange,
			"currency":         currency,
			"window":           window,
			"symbols":          symbols,
			"count":            2,
			"data":             pairSeries[k],
		}, nil
	}

	series := make([]map[string]any, 0, len(pairSeries))
	for k, data := range pairSeries {
		series = append(series, map[string]any{
			"symbol1": k.s1,
			"symbol2": k.s2,
			"count":   len(data),
			"data":    data,
		})
	}
	return map[string]any{
		"source":           "clickhouse",
		"metric":           "price",
		"correlationBasis": "returns",
		"period":           resolvedPeriod,
		"exchange":         exchange,
		"currency":         currency,
		"window":           window,
		"symbols":          symbols,
		"seriesCount":      len(series),
		"series":           series,
	}, nil
}

func (c *CorrelationEngine) RollingCorrelationMulti(ctx context.Context, rawSymbols, metric, period string, windows []int) (map[string]any, error) {
	if len(windows) == 0 {
		return nil, errors.New("windows is required")
	}
	symbols, exchange, currency, err := parseCorrelationUniverse(rawSymbols)
	if err != nil {
		return nil, err
	}
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
	}
	if !strings.EqualFold(strings.TrimSpace(metric), "price") {
		return nil, fmt.Errorf("unsupported metric: %s", metric)
	}
	fromDate, resolvedPeriod := resolvePeriod(period)

	out := make([]map[string]any, 0, len(windows))
	for _, w := range windows {
		if w <= 1 || w > 1000 {
			return nil, fmt.Errorf("invalid window: %d", w)
		}
		one, err := c.RollingCorrelation(ctx, rawSymbols, metric, period, w)
		if err != nil {
			return nil, err
		}
		out = append(out, map[string]any{
			"window": w,
			"result": one,
		})
	}
	return map[string]any{
		"source":           "clickhouse",
		"metric":           "price",
		"correlationBasis": "returns",
		"period":           resolvedPeriod,
		"fromDate":         fromDate.Format("2006-01-02"),
		"exchange":         exchange,
		"currency":         currency,
		"symbols":          symbols,
		"windows":          windows,
		"results":          out,
	}, nil
}

func (c *CorrelationEngine) CorrelationFeature(ctx context.Context, rawSymbols, featureName, period string) (map[string]any, error) {
	symbols, exchange, currency, err := parseCorrelationUniverse(rawSymbols)
	if err != nil {
		return nil, err
	}
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
	}
	f := strings.ToLower(strings.TrimSpace(featureName))
	if !isSafeFeatureName(f) {
		return nil, fmt.Errorf("invalid feature_name: %s", featureName)
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	symbolExpr, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date":    fromDate.Format("2006-01-02"),
		"exchange":     exchange,
		"currency":     currency,
		"feature_name": f,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	query := fmt.Sprintf(`SELECT
s1.symbol AS symbol1,
s2.symbol AS symbol2,
corrStable(f1.v, f2.v) AS correlation
FROM (
	SELECT arrayJoin(array(%s)) AS symbol
) s1
CROSS JOIN (
	SELECT arrayJoin(array(%s)) AS symbol
) s2
ANY INNER JOIN (
	SELECT symbol, date, argMax(feature_value, ts) AS v
	FROM %s.feature_store
	PREWHERE symbol IN (%s)
	WHERE date >= {from_date:Date}
	AND feature_name = {feature_name:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, date
) f1 ON f1.symbol = s1.symbol
ANY INNER JOIN (
	SELECT symbol, date, argMax(feature_value, ts) AS v
	FROM %s.feature_store
	PREWHERE symbol IN (%s)
	WHERE date >= {from_date:Date}
	AND feature_name = {feature_name:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, date
) f2 ON f2.symbol = s2.symbol AND f1.date = f2.date
WHERE s1.symbol <= s2.symbol
AND isFinite(f1.v)
AND isFinite(f2.v)
GROUP BY symbol1, symbol2
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr)
	rows, err := c.clickhouseQueryJSONEachRow(ctx, query, params, expectedPairCount(len(symbols)))
	if err != nil {
		return nil, err
	}
	matrix := make([][]float64, len(symbols))
	index := make(map[string]int, len(symbols))
	for i, s := range symbols {
		matrix[i] = make([]float64, len(symbols))
		matrix[i][i] = 1.0
		index[s] = i
	}
	pairs := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		s1 := asString(row["symbol1"])
		s2 := asString(row["symbol2"])
		v, ok := asFloat64(row["correlation"])
		if !ok {
			continue
		}
		i, ok1 := index[s1]
		j, ok2 := index[s2]
		if !ok1 || !ok2 {
			continue
		}
		matrix[i][j] = v
		matrix[j][i] = v
		pairs = append(pairs, map[string]any{
			"symbol1":     s1,
			"symbol2":     s2,
			"correlation": v,
		})
	}
	return map[string]any{
		"source":           "clickhouse",
		"sourceMode":       "feature_store",
		"metric":           f,
		"correlationBasis": "feature_value",
		"period":           resolvedPeriod,
		"exchange":         exchange,
		"currency":         currency,
		"symbols":          symbols,
		"count":            len(symbols),
		"pairs":            pairs,
		"matrix":           matrix,
	}, nil
}

func (c *CorrelationEngine) RollingCorrelationFeature(ctx context.Context, rawSymbols, featureName, period string, window int) (map[string]any, error) {
	symbols, exchange, currency, err := parseCorrelationUniverse(rawSymbols)
	if err != nil {
		return nil, err
	}
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
	}
	f := strings.ToLower(strings.TrimSpace(featureName))
	if !isSafeFeatureName(f) {
		return nil, fmt.Errorf("invalid feature_name: %s", featureName)
	}
	if window <= 1 {
		window = 60
	}
	if window > 1000 {
		window = 1000
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	symbolExpr, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date":    fromDate.Format("2006-01-02"),
		"exchange":     exchange,
		"currency":     currency,
		"feature_name": f,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	frame := window - 1
	query := fmt.Sprintf(`WITH pairwise AS (
	SELECT
		s1.symbol AS symbol1,
		s2.symbol AS symbol2,
		f1.date AS d,
		f1.v AS v1,
		f2.v AS v2
	FROM (
		SELECT arrayJoin(array(%s)) AS symbol
	) s1
	CROSS JOIN (
		SELECT arrayJoin(array(%s)) AS symbol
	) s2
	ANY INNER JOIN (
		SELECT symbol, date, argMax(feature_value, ts) AS v
		FROM %s.feature_store
		PREWHERE symbol IN (%s)
		WHERE date >= {from_date:Date}
		AND feature_name = {feature_name:String}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
		GROUP BY symbol, date
	) f1 ON f1.symbol = s1.symbol
	ANY INNER JOIN (
		SELECT symbol, date, argMax(feature_value, ts) AS v
		FROM %s.feature_store
		PREWHERE symbol IN (%s)
		WHERE date >= {from_date:Date}
		AND feature_name = {feature_name:String}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
		GROUP BY symbol, date
	) f2 ON f2.symbol = s2.symbol AND f1.date = f2.date
	WHERE s1.symbol < s2.symbol
	AND isFinite(f1.v)
	AND isFinite(f2.v)
)
SELECT
	symbol1,
	symbol2,
	toString(d) AS date,
	corrStable(v1, v2) OVER (
		PARTITION BY symbol1, symbol2
		ORDER BY d
		ROWS BETWEEN %d PRECEDING AND CURRENT ROW
	) AS correlation
FROM pairwise
ORDER BY symbol1 ASC, symbol2 ASC, d ASC
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, frame)
	rows, err := c.clickhouseQueryJSONEachRow(ctx, query, params, expectedPairCount(len(symbols))*window)
	if err != nil {
		return nil, err
	}
	type pairKey struct {
		s1 string
		s2 string
	}
	pairSeries := map[pairKey][]map[string]any{}
	for _, row := range rows {
		s1 := asString(row["symbol1"])
		s2 := asString(row["symbol2"])
		d := asString(row["date"])
		v, ok := asFloat64(row["correlation"])
		if s1 == "" || s2 == "" || d == "" || !ok {
			continue
		}
		k := pairKey{s1: s1, s2: s2}
		pairSeries[k] = append(pairSeries[k], map[string]any{"date": d, "correlation": v})
	}
	if len(symbols) == 2 {
		k := pairKey{s1: symbols[0], s2: symbols[1]}
		if _, ok := pairSeries[k]; !ok {
			k = pairKey{s1: symbols[1], s2: symbols[0]}
		}
		return map[string]any{
			"source":           "clickhouse",
			"sourceMode":       "feature_store",
			"metric":           f,
			"correlationBasis": "feature_value",
			"period":           resolvedPeriod,
			"exchange":         exchange,
			"currency":         currency,
			"window":           window,
			"symbols":          symbols,
			"count":            2,
			"data":             pairSeries[k],
		}, nil
	}
	series := make([]map[string]any, 0, len(pairSeries))
	for k, data := range pairSeries {
		series = append(series, map[string]any{
			"symbol1": k.s1,
			"symbol2": k.s2,
			"count":   len(data),
			"data":    data,
		})
	}
	return map[string]any{
		"source":           "clickhouse",
		"sourceMode":       "feature_store",
		"metric":           f,
		"correlationBasis": "feature_value",
		"period":           resolvedPeriod,
		"exchange":         exchange,
		"currency":         currency,
		"window":           window,
		"symbols":          symbols,
		"seriesCount":      len(series),
		"series":           series,
	}, nil
}

func expectedPairCount(n int) int {
	if n <= 1 {
		return 1
	}
	return (n * (n + 1)) / 2
}

func (c *CorrelationEngine) correlationRowsFallback(ctx context.Context, symbolExpr string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	query := fmt.Sprintf(`SELECT
s1.symbol AS symbol1,
s2.symbol AS symbol2,
corrStable(r1.r, r2.r) AS correlation
FROM (
	SELECT arrayJoin(array(%s)) AS symbol
) s1
CROSS JOIN (
	SELECT arrayJoin(array(%s)) AS symbol
) s2
ANY INNER JOIN (
	SELECT
		symbol,
		d,
		(close_price / lagInFrame(close_price) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) - 1 AS r
	FROM %s.daily_candles
	PREWHERE symbol IN (%s)
	WHERE d >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
) r1 ON r1.symbol = s1.symbol
ANY INNER JOIN (
	SELECT
		symbol,
		d,
		(close_price / lagInFrame(close_price) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) - 1 AS r
	FROM %s.daily_candles
	PREWHERE symbol IN (%s)
	WHERE d >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
) r2 ON r2.symbol = s2.symbol AND r1.d = r2.d
WHERE s1.symbol <= s2.symbol
AND isFinite(r1.r)
AND isFinite(r2.r)
GROUP BY symbol1, symbol2
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr)
	return c.clickhouseQueryJSONEachRow(ctx, query, params, expectedRows)
}

func (c *CorrelationEngine) rollingRowsFallback(ctx context.Context, symbolExpr string, params map[string]string, frame int, expectedRows int) ([]map[string]any, error) {
	query := fmt.Sprintf(`WITH pairwise AS (
	SELECT
		s1.symbol AS symbol1,
		s2.symbol AS symbol2,
		r1.d AS d,
		r1.r AS r1,
		r2.r AS r2
	FROM (
		SELECT arrayJoin(array(%s)) AS symbol
	) s1
	CROSS JOIN (
		SELECT arrayJoin(array(%s)) AS symbol
	) s2
	ANY INNER JOIN (
		SELECT
			symbol,
			d,
			(close_price / lagInFrame(close_price) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) - 1 AS r
		FROM %s.daily_candles
		PREWHERE symbol IN (%s)
		WHERE d >= {from_date:Date}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
	) r1 ON r1.symbol = s1.symbol
	ANY INNER JOIN (
		SELECT
			symbol,
			d,
			(close_price / lagInFrame(close_price) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) - 1 AS r
		FROM %s.daily_candles
		PREWHERE symbol IN (%s)
		WHERE d >= {from_date:Date}
		AND exchange = {exchange:String}
		AND currency = {currency:String}
	) r2 ON r2.symbol = s2.symbol AND r1.d = r2.d
	WHERE s1.symbol < s2.symbol
	AND isFinite(r1.r)
	AND isFinite(r2.r)
)
SELECT
	symbol1,
	symbol2,
	toString(d) AS date,
	corrStable(r1, r2) OVER (
		PARTITION BY symbol1, symbol2
		ORDER BY d
		ROWS BETWEEN %d PRECEDING AND CURRENT ROW
	) AS correlation
FROM pairwise
ORDER BY symbol1 ASC, symbol2 ASC, d ASC
FORMAT JSONEachRow`, symbolExpr, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, c.cfg.ClickHouseDatabase, symbolExpr, frame)
	return c.clickhouseQueryJSONEachRow(ctx, query, params, expectedRows)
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

func asFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		f, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprintf("%v", v)), 64)
		return f, err == nil
	}
}

func parseCorrelationUniverse(raw string) ([]string, string, string, error) {
	parts := strings.Split(raw, ",")
	symbols := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	exchange := "NASDAQ"
	currency := "USD"
	for _, part := range parts {
		token := strings.ToUpper(strings.TrimSpace(part))
		if token == "" {
			continue
		}
		currentExchange := exchange
		currentSymbol := token
		if idx := strings.Index(token, ":"); idx > 0 && idx < len(token)-1 {
			currentExchange = strings.TrimSpace(token[:idx])
			currentSymbol = strings.TrimSpace(token[idx+1:])
		}
		if !isSafeSymbol(currentExchange) || !isSafeSymbol(currentSymbol) {
			continue
		}
		if exchange == "NASDAQ" && len(symbols) == 0 {
			exchange = currentExchange
			currency = defaultCurrencyForExchange(currentExchange)
		}
		if !strings.EqualFold(currentExchange, exchange) {
			return nil, "", "", errors.New("mixed exchanges are not supported in one correlation request")
		}
		if _, ok := seen[currentSymbol]; ok {
			continue
		}
		seen[currentSymbol] = struct{}{}
		symbols = append(symbols, currentSymbol)
	}
	return symbols, exchange, currency, nil
}

func defaultCurrencyForExchange(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "NSE", "BSE":
		return "INR"
	default:
		return "USD"
	}
}

