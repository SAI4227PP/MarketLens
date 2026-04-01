package timeseriesengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type TimeSeriesEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type TimeSeriesEngine struct {
	cfg    TimeSeriesEngineConfig
	client *http.Client
}

func NewTimeSeriesEngineWithConfig(cfg TimeSeriesEngineConfig) *TimeSeriesEngine {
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
	return &TimeSeriesEngine{
		cfg: cfg,
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}
}

func (t *TimeSeriesEngine) ResolveSymbolsFromAlpha(ctx context.Context, strategy, horizon, exchange, currency string, limit int) (string, error) {
	s := strings.ToLower(strings.TrimSpace(strategy))
	if s == "" {
		s = "momentum"
	}
	switch s {
	case "momentum", "quality", "value":
	default:
		return "", fmt.Errorf("invalid strategy: %s", strategy)
	}
	h := strings.ToLower(strings.TrimSpace(horizon))
	if h == "" {
		h = "daily"
	}
	switch h {
	case "intraday", "daily", "sector":
	default:
		return "", fmt.Errorf("invalid horizon: %s", horizon)
	}
	ex := strings.ToUpper(strings.TrimSpace(exchange))
	ccy := strings.ToUpper(strings.TrimSpace(currency))
	if limit <= 0 {
		limit = 20
	}
	if limit > 500 {
		limit = 500
	}
	query := fmt.Sprintf(`WITH (SELECT max(trade_date) FROM %s.alpha_signals
	WHERE strategy = {strategy:String}
	AND horizon = {horizon:String}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
) AS latest_date
SELECT
exchange,
symbol
FROM (
	SELECT
		exchange,
		symbol,
		argMax(signal, signal_ts) AS signal,
		argMax(confidence, signal_ts) AS confidence,
		argMax(score, signal_ts) AS score
	FROM %s.alpha_signals
	WHERE trade_date = latest_date
	AND strategy = {strategy:String}
	AND horizon = {horizon:String}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
	GROUP BY exchange, symbol
)
WHERE upper(signal) = 'LONG'
ORDER BY confidence DESC, abs(score) DESC, symbol ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, t.cfg.ClickHouseDatabase)
	params := map[string]string{
		"strategy": s,
		"horizon":  h,
		"exchange": ex,
		"currency": ccy,
		"limit":    strconv.Itoa(limit),
	}
	rows, err := t.clickhouseQueryJSONEachRow(ctx, query, params, limit)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("no alpha LONG symbols found for the selected strategy/horizon")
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
		return "", errors.New("no valid alpha symbols found after filtering")
	}
	return strings.Join(out, ","), nil
}

func (t *TimeSeriesEngine) ResolveSymbolsFromFeature(ctx context.Context, featureName, exchange, currency string, limit int) (string, error) {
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
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, t.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": f,
		"exchange":     ex,
		"currency":     ccy,
		"limit":        strconv.Itoa(limit),
	}
	rows, err := t.clickhouseQueryJSONEachRow(ctx, query, params, limit)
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

func (t *TimeSeriesEngine) Fetch(ctx context.Context, rawSymbols, metric, period, interval string, limit int, forwardFill bool) (map[string]any, error) {
	symbols, exchange, currency, err := parseTimeSeriesUniverse(rawSymbols)
	if len(symbols) == 0 {
		return nil, errors.New("symbol or symbols is required")
	}
	m := strings.ToLower(strings.TrimSpace(metric))
	if m == "" {
		return nil, errors.New("metric is required")
	}
	resolvedInterval, err := resolveInterval(interval)
	if err != nil {
		return nil, err
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	if limit <= 0 {
		limit = 5000
	}
	if limit > 50000 {
		limit = 50000
	}

	grouped, err := t.fetchMetricGrouped(ctx, symbols, exchange, currency, m, fromDate, resolvedInterval, limit, forwardFill)
	if err != nil {
		return nil, err
	}
	if forwardFill && resolvedInterval != "1d" {
		grouped = applyForwardFill(grouped, symbols, fromDate, resolvedInterval)
	}

	if len(symbols) == 1 {
		sym := symbols[0]
		data := grouped[sym]
		return map[string]any{
			"source":   "clickhouse",
			"symbol":   sym,
			"metric":   m,
			"exchange": exchange,
			"currency": currency,
			"period":   resolvedPeriod,
			"interval": resolvedInterval,
			"forwardFill": forwardFill,
			"count":    len(data),
			"data":     data,
		}, nil
	}

	series := make([]map[string]any, 0, len(symbols))
	totalPoints := 0
	for _, sym := range symbols {
		data := grouped[sym]
		totalPoints += len(data)
		series = append(series, map[string]any{
			"symbol": sym,
			"count":  len(data),
			"data":   data,
		})
	}
	return map[string]any{
		"source":      "clickhouse",
		"symbols":     symbols,
		"metric":      m,
		"exchange":    exchange,
		"currency":    currency,
		"period":      resolvedPeriod,
		"interval":    resolvedInterval,
		"forwardFill": forwardFill,
		"seriesCount": len(series),
		"totalPoints": totalPoints,
		"series":      series,
	}, nil
}

func (t *TimeSeriesEngine) FetchFeature(ctx context.Context, rawSymbols, featureName, period, interval string, limit int, forwardFill bool) (map[string]any, error) {
	symbols, exchange, currency, err := parseTimeSeriesUniverse(rawSymbols)
	if len(symbols) == 0 {
		return nil, errors.New("symbol or symbols is required")
	}
	feature := strings.ToLower(strings.TrimSpace(featureName))
	if feature == "" {
		return nil, errors.New("feature_name is required")
	}
	if !isSafeFeatureName(feature) {
		return nil, fmt.Errorf("invalid feature_name: %s", featureName)
	}
	resolvedInterval, err := resolveInterval(interval)
	if err != nil {
		return nil, err
	}
	if resolvedInterval == "1m" || resolvedInterval == "5m" || resolvedInterval == "1h" {
		return nil, fmt.Errorf("interval %s is supported only for source=factor/price", resolvedInterval)
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	if limit <= 0 {
		limit = 5000
	}
	if limit > 50000 {
		limit = 50000
	}
	grouped, err := t.fetchFeatureSeries(ctx, symbols, exchange, currency, feature, fromDate, resolvedInterval, limit, forwardFill)
	if err != nil {
		return nil, err
	}
	if forwardFill && resolvedInterval != "1d" {
		grouped = applyForwardFill(grouped, symbols, fromDate, resolvedInterval)
	}
	if len(symbols) == 1 {
		sym := symbols[0]
		data := grouped[sym]
		return map[string]any{
			"source":      "clickhouse",
			"sourceMode":  "feature_store",
			"symbol":      sym,
			"metric":      feature,
			"exchange":    exchange,
			"currency":    currency,
			"period":      resolvedPeriod,
			"interval":    resolvedInterval,
			"forwardFill": forwardFill,
			"count":       len(data),
			"data":        data,
		}, nil
	}
	series := make([]map[string]any, 0, len(symbols))
	totalPoints := 0
	for _, sym := range symbols {
		data := grouped[sym]
		totalPoints += len(data)
		series = append(series, map[string]any{
			"symbol": sym,
			"count":  len(data),
			"data":   data,
		})
	}
	return map[string]any{
		"source":      "clickhouse",
		"sourceMode":  "feature_store",
		"symbols":     symbols,
		"metric":      feature,
		"exchange":    exchange,
		"currency":    currency,
		"period":      resolvedPeriod,
		"interval":    resolvedInterval,
		"forwardFill": forwardFill,
		"seriesCount": len(series),
		"totalPoints": totalPoints,
		"series":      series,
	}, nil
}

func (t *TimeSeriesEngine) FetchMulti(ctx context.Context, rawSymbols, rawMetrics, period, interval string, limit int, forwardFill bool) (map[string]any, error) {
	symbols, exchange, currency, err := parseTimeSeriesUniverse(rawSymbols)
	if len(symbols) == 0 {
		return nil, errors.New("symbol or symbols is required")
	}
	metrics := normalizeMetrics(rawMetrics)
	if len(metrics) == 0 {
		return nil, errors.New("metrics is required")
	}
	resolvedInterval, err := resolveInterval(interval)
	if err != nil {
		return nil, err
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	if limit <= 0 {
		limit = 5000
	}
	if limit > 50000 {
		limit = 50000
	}

	seriesByMetric := make(map[string]map[string][]map[string]any, len(metrics))
	queryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs = make(chan error, len(metrics))
	)
	for _, metric := range metrics {
		metric := metric
		wg.Add(1)
		go func() {
			defer wg.Done()
			grouped, fetchErr := t.fetchMetricGrouped(queryCtx, symbols, exchange, currency, metric, fromDate, resolvedInterval, limit, forwardFill)
		if fetchErr != nil {
			select {
			case errs <- fetchErr:
			default:
			}
			cancel()
			return
		}
		if forwardFill && resolvedInterval != "1d" {
			grouped = applyForwardFill(grouped, symbols, fromDate, resolvedInterval)
		}
		mu.Lock()
		seriesByMetric[metric] = grouped
			mu.Unlock()
		}()
	}
	wg.Wait()
	select {
	case err = <-errs:
		return nil, err
	default:
	}

	if len(symbols) == 1 {
		sym := symbols[0]
		metricSeries := make(map[string]any, len(metrics))
		counts := make(map[string]int, len(metrics))
		totalPoints := 0
		for _, metric := range metrics {
			data := seriesByMetric[metric][sym]
			metricSeries[metric] = data
			counts[metric] = len(data)
			totalPoints += len(data)
		}
		return map[string]any{
			"source":      "clickhouse",
			"symbol":      sym,
			"metrics":     metrics,
			"exchange":    exchange,
			"currency":    currency,
			"period":      resolvedPeriod,
			"interval":    resolvedInterval,
			"forwardFill": forwardFill,
			"counts":      counts,
			"totalPoints": totalPoints,
			"series":      metricSeries,
		}, nil
	}

	outSeries := make([]map[string]any, 0, len(symbols))
	grandTotalPoints := 0
	for _, sym := range symbols {
		metricSeries := make(map[string]any, len(metrics))
		counts := make(map[string]int, len(metrics))
		totalPoints := 0
		for _, metric := range metrics {
			data := seriesByMetric[metric][sym]
			metricSeries[metric] = data
			counts[metric] = len(data)
			totalPoints += len(data)
		}
		grandTotalPoints += totalPoints
		outSeries = append(outSeries, map[string]any{
			"symbol":      sym,
			"counts":      counts,
			"totalPoints": totalPoints,
			"series":      metricSeries,
		})
	}

	return map[string]any{
		"source":      "clickhouse",
		"symbols":     symbols,
		"metrics":     metrics,
		"exchange":    exchange,
		"currency":    currency,
		"period":      resolvedPeriod,
		"interval":    resolvedInterval,
		"forwardFill": forwardFill,
		"seriesCount": len(outSeries),
		"totalPoints": grandTotalPoints,
		"series":      outSeries,
	}, nil
}

func (t *TimeSeriesEngine) FetchFeatureMulti(ctx context.Context, rawSymbols, rawFeatures, period, interval string, limit int, forwardFill bool) (map[string]any, error) {
	symbols, exchange, currency, err := parseTimeSeriesUniverse(rawSymbols)
	if len(symbols) == 0 {
		return nil, errors.New("symbol or symbols is required")
	}
	features := normalizeFeatureNames(rawFeatures)
	if len(features) == 0 {
		return nil, errors.New("features is required")
	}
	resolvedInterval, err := resolveInterval(interval)
	if err != nil {
		return nil, err
	}
	if resolvedInterval == "1m" || resolvedInterval == "5m" || resolvedInterval == "1h" {
		return nil, fmt.Errorf("interval %s is supported only for source=factor/price", resolvedInterval)
	}
	fromDate, resolvedPeriod := resolvePeriod(period)
	if limit <= 0 {
		limit = 5000
	}
	if limit > 50000 {
		limit = 50000
	}
	seriesByFeature := make(map[string]map[string][]map[string]any, len(features))
	for _, feature := range features {
		grouped, fetchErr := t.fetchFeatureSeries(ctx, symbols, exchange, currency, feature, fromDate, resolvedInterval, limit, forwardFill)
		if fetchErr != nil {
			return nil, fetchErr
		}
		if forwardFill && resolvedInterval != "1d" {
			grouped = applyForwardFill(grouped, symbols, fromDate, resolvedInterval)
		}
		seriesByFeature[feature] = grouped
	}
	if len(symbols) == 1 {
		sym := symbols[0]
		featureSeries := make(map[string]any, len(features))
		counts := make(map[string]int, len(features))
		totalPoints := 0
		for _, feature := range features {
			data := seriesByFeature[feature][sym]
			featureSeries[feature] = data
			counts[feature] = len(data)
			totalPoints += len(data)
		}
		return map[string]any{
			"source":      "clickhouse",
			"sourceMode":  "feature_store",
			"symbol":      sym,
			"metrics":     features,
			"exchange":    exchange,
			"currency":    currency,
			"period":      resolvedPeriod,
			"interval":    resolvedInterval,
			"forwardFill": forwardFill,
			"counts":      counts,
			"totalPoints": totalPoints,
			"series":      featureSeries,
		}, nil
	}
	outSeries := make([]map[string]any, 0, len(symbols))
	grandTotalPoints := 0
	for _, sym := range symbols {
		featureSeries := make(map[string]any, len(features))
		counts := make(map[string]int, len(features))
		totalPoints := 0
		for _, feature := range features {
			data := seriesByFeature[feature][sym]
			featureSeries[feature] = data
			counts[feature] = len(data)
			totalPoints += len(data)
		}
		grandTotalPoints += totalPoints
		outSeries = append(outSeries, map[string]any{
			"symbol":      sym,
			"counts":      counts,
			"totalPoints": totalPoints,
			"series":      featureSeries,
		})
	}
	return map[string]any{
		"source":      "clickhouse",
		"sourceMode":  "feature_store",
		"symbols":     symbols,
		"metrics":     features,
		"exchange":    exchange,
		"currency":    currency,
		"period":      resolvedPeriod,
		"interval":    resolvedInterval,
		"forwardFill": forwardFill,
		"seriesCount": len(outSeries),
		"totalPoints": grandTotalPoints,
		"series":      outSeries,
	}, nil
}

func (t *TimeSeriesEngine) fetchMetricGrouped(ctx context.Context, symbols []string, exchange, currency string, metric string, fromDate time.Time, interval string, limit int, forwardFill bool) (map[string][]map[string]any, error) {
	var (
		rows []map[string]any
		err  error
	)
	if metric == "price" {
		rows, err = t.fetchPriceSeries(ctx, symbols, exchange, currency, fromDate, interval, limit, forwardFill)
	} else {
		column, ok := metricColumn(metric)
		if !ok {
			return nil, fmt.Errorf("unsupported metric: %s", metric)
		}
		if interval == "1m" || interval == "5m" || interval == "1h" {
			return nil, fmt.Errorf("interval %s is supported only for metric=price", interval)
		}
		rows, err = t.fetchFactorSeries(ctx, symbols, exchange, currency, column, fromDate, interval, limit, forwardFill)
	}
	if err != nil {
		return nil, err
	}
	grouped := make(map[string][]map[string]any, len(symbols))
	for _, row := range rows {
		sym := asString(row["symbol"])
		if sym == "" {
			continue
		}
		grouped[sym] = append(grouped[sym], map[string]any{
			"date":  asString(row["date"]),
			"value": row["value"],
		})
	}
	return grouped, nil
}

func (t *TimeSeriesEngine) fetchPriceSeries(ctx context.Context, symbols []string, exchange, currency string, fromDate time.Time, interval string, limit int, forwardFill bool) ([]map[string]any, error) {
	symbolInClause, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
		"from_ts":   fromDate.Format("2006-01-02 15:04:05"),
		"limit":     strconv.FormatInt(int64(limit), 10),
		"exchange":  exchange,
		"currency":  currency,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	var query string
	if forwardFill && interval == "1d" {
		query = fmt.Sprintf(`WITH
syms AS (
	SELECT arrayJoin(array(%s)) AS symbol
),
cal AS (
	SELECT toDate({from_date:Date}) + number AS d
	FROM numbers(dateDiff('day', toDate({from_date:Date}), today()) + 1)
),
grid AS (
	SELECT s.symbol AS symbol, c.d AS d
	FROM syms s
	CROSS JOIN cal c
),
joined AS (
	SELECT
		g.symbol AS symbol,
		g.d AS d,
		p.close_price AS value
	FROM grid g
	LEFT JOIN %s.daily_candles p
		ON p.symbol = g.symbol AND p.d = g.d
		AND p.exchange = {exchange:String}
		AND p.currency = {currency:String}
)
SELECT
	symbol,
	toString(d) AS date,
	value
FROM (
	SELECT
		symbol,
		d,
		anyLast(value) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS value
	FROM joined
)
WHERE value IS NOT NULL
ORDER BY symbol ASC, d ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, symbolInClause, t.cfg.ClickHouseDatabase)
		return t.clickhouseQueryJSONEachRow(ctx, query, params, expectedRowsForSymbols(limit, len(symbols)))
	}
	switch interval {
	case "1m":
		query = fmt.Sprintf(`SELECT
symbol,
toString(bucket) AS date,
avgMerge(price_avg_state) AS value
FROM %s.factor_agg_1m
PREWHERE symbol IN (%s)
WHERE bucket >= {from_ts:DateTime}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, bucket
ORDER BY symbol ASC, bucket ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	case "5m":
		query = fmt.Sprintf(`SELECT
symbol,
toString(bucket) AS date,
avgMerge(price_avg_state) AS value
FROM %s.factor_agg_5m
PREWHERE symbol IN (%s)
WHERE bucket >= {from_ts:DateTime}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, bucket
ORDER BY symbol ASC, bucket ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	case "1h":
		query = fmt.Sprintf(`SELECT
symbol,
toString(bucket) AS date,
avgMerge(price_avg_state) AS value
FROM %s.factor_agg_1h
PREWHERE symbol IN (%s)
WHERE bucket >= {from_ts:DateTime}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, bucket
ORDER BY symbol ASC, bucket ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	case "1w":
		query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfWeek(d)) AS date,
argMax(close_price, d) AS value
FROM %s.daily_candles
PREWHERE symbol IN (%s)
WHERE d >= {from_date:Date}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, toStartOfWeek(d)
ORDER BY symbol ASC, toStartOfWeek(d) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	case "1mo":
		query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfMonth(d)) AS date,
argMax(close_price, d) AS value
FROM %s.daily_candles
PREWHERE symbol IN (%s)
WHERE d >= {from_date:Date}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, toStartOfMonth(d)
ORDER BY symbol ASC, toStartOfMonth(d) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	default:
		query = fmt.Sprintf(`SELECT
symbol,
toString(d) AS date,
close_price AS value
FROM %s.daily_candles
PREWHERE symbol IN (%s)
WHERE d >= {from_date:Date}
AND exchange = {exchange:String}
AND currency = {currency:String}
ORDER BY symbol ASC, d ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
	}
	return t.clickhouseQueryJSONEachRow(ctx, query, params, expectedRowsForSymbols(limit, len(symbols)))
}

func (t *TimeSeriesEngine) fetchFactorSeries(ctx context.Context, symbols []string, exchange, currency string, column string, fromDate time.Time, interval string, limit int, forwardFill bool) ([]map[string]any, error) {
	symbolInClause, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
		"limit":     strconv.FormatInt(int64(limit), 10),
		"exchange":  exchange,
		"currency":  currency,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	var query string
	if forwardFill && interval == "1d" {
		query = fmt.Sprintf(`WITH
syms AS (
	SELECT arrayJoin(array(%s)) AS symbol
),
cal AS (
	SELECT toDate({from_date:Date}) + number AS d
	FROM numbers(dateDiff('day', toDate({from_date:Date}), today()) + 1)
),
grid AS (
	SELECT s.symbol AS symbol, c.d AS d
	FROM syms s
	CROSS JOIN cal c
),
base AS (
	SELECT
		symbol,
		as_of_date AS d,
		argMax(%s, ts) AS value
	FROM %s.factor_timeseries
	PREWHERE symbol IN (%s)
	WHERE as_of_date >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, as_of_date
),
joined AS (
	SELECT
		g.symbol AS symbol,
		g.d AS d,
		b.value AS value
	FROM grid g
	LEFT JOIN base b
		ON b.symbol = g.symbol AND b.d = g.d
)
SELECT
	symbol,
	toString(d) AS date,
	value
FROM (
	SELECT
		symbol,
		d,
		anyLast(value) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS value
	FROM joined
)
WHERE value IS NOT NULL
ORDER BY symbol ASC, d ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, symbolInClause, column, t.cfg.ClickHouseDatabase, symbolInClause)
		return t.clickhouseQueryJSONEachRow(ctx, query, params, expectedRowsForSymbols(limit, len(symbols)))
	}
	switch interval {
	case "1w":
		query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfWeek(as_of_date)) AS date,
argMax(%s, as_of_date) AS value
FROM (
	SELECT
		symbol,
		as_of_date,
		argMax(%s, ts) AS %s
	FROM %s.factor_timeseries
	PREWHERE symbol IN (%s)
	WHERE as_of_date >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, as_of_date
)
GROUP BY symbol, toStartOfWeek(as_of_date)
ORDER BY symbol ASC, toStartOfWeek(as_of_date) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, column, column, column, t.cfg.ClickHouseDatabase, symbolInClause)
	case "1mo":
		query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfMonth(as_of_date)) AS date,
argMax(%s, as_of_date) AS value
FROM (
	SELECT
		symbol,
		as_of_date,
		argMax(%s, ts) AS %s
	FROM %s.factor_timeseries
	PREWHERE symbol IN (%s)
	WHERE as_of_date >= {from_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, as_of_date
)
GROUP BY symbol, toStartOfMonth(as_of_date)
ORDER BY symbol ASC, toStartOfMonth(as_of_date) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, column, column, column, t.cfg.ClickHouseDatabase, symbolInClause)
	default:
		query = fmt.Sprintf(`SELECT
symbol,
toString(as_of_date) AS date,
argMax(%s, ts) AS value
FROM %s.factor_timeseries
PREWHERE symbol IN (%s)
WHERE as_of_date >= {from_date:Date}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, as_of_date
ORDER BY symbol ASC, as_of_date ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, column, t.cfg.ClickHouseDatabase, symbolInClause)
	}
	return t.clickhouseQueryJSONEachRow(ctx, query, params, expectedRowsForSymbols(limit, len(symbols)))
}

func (t *TimeSeriesEngine) fetchFeatureSeries(ctx context.Context, symbols []string, exchange, currency, featureName string, fromDate time.Time, interval string, limit int, forwardFill bool) (map[string][]map[string]any, error) {
	symbolInClause, symbolParams := buildSymbolParams(symbols)
	params := map[string]string{
		"from_date":    fromDate.Format("2006-01-02"),
		"limit":        strconv.FormatInt(int64(limit), 10),
		"exchange":     exchange,
		"currency":     currency,
		"feature_name": featureName,
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	var query string
	if forwardFill && interval == "1d" {
		query = fmt.Sprintf(`WITH
syms AS (
	SELECT arrayJoin(array(%s)) AS symbol
),
cal AS (
	SELECT toDate({from_date:Date}) + number AS d
	FROM numbers(dateDiff('day', toDate({from_date:Date}), today()) + 1)
),
grid AS (
	SELECT s.symbol AS symbol, c.d AS d
	FROM syms s
	CROSS JOIN cal c
),
base AS (
	SELECT
		symbol,
		date AS d,
		argMax(feature_value, ts) AS value
	FROM %s.feature_store
	PREWHERE symbol IN (%s)
	WHERE date >= {from_date:Date}
	AND feature_name = {feature_name:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, date
),
joined AS (
	SELECT
		g.symbol AS symbol,
		g.d AS d,
		b.value AS value
	FROM grid g
	LEFT JOIN base b
		ON b.symbol = g.symbol AND b.d = g.d
)
SELECT
	symbol,
	toString(d) AS date,
	value
FROM (
	SELECT
		symbol,
		d,
		anyLast(value) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS value
	FROM joined
)
WHERE value IS NOT NULL
ORDER BY symbol ASC, d ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, symbolInClause, t.cfg.ClickHouseDatabase, symbolInClause)
	} else {
		switch interval {
		case "1w":
			query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfWeek(date)) AS date,
argMax(feature_value, date) AS value
FROM (
	SELECT
		symbol,
		date,
		argMax(feature_value, ts) AS feature_value
	FROM %s.feature_store
	PREWHERE symbol IN (%s)
	WHERE date >= {from_date:Date}
	AND feature_name = {feature_name:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, date
)
GROUP BY symbol, toStartOfWeek(date)
ORDER BY symbol ASC, toStartOfWeek(date) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
		case "1mo":
			query = fmt.Sprintf(`SELECT
symbol,
toString(toStartOfMonth(date)) AS date,
argMax(feature_value, date) AS value
FROM (
	SELECT
		symbol,
		date,
		argMax(feature_value, ts) AS feature_value
	FROM %s.feature_store
	PREWHERE symbol IN (%s)
	WHERE date >= {from_date:Date}
	AND feature_name = {feature_name:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	GROUP BY symbol, date
)
GROUP BY symbol, toStartOfMonth(date)
ORDER BY symbol ASC, toStartOfMonth(date) ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
		default:
			query = fmt.Sprintf(`SELECT
symbol,
toString(date) AS date,
argMax(feature_value, ts) AS value
FROM %s.feature_store
PREWHERE symbol IN (%s)
WHERE date >= {from_date:Date}
AND feature_name = {feature_name:String}
AND exchange = {exchange:String}
AND currency = {currency:String}
GROUP BY symbol, date
ORDER BY symbol ASC, date ASC
LIMIT {limit:UInt32} BY symbol
FORMAT JSONEachRow`, t.cfg.ClickHouseDatabase, symbolInClause)
		}
	}
	rows, err := t.clickhouseQueryJSONEachRow(ctx, query, params, expectedRowsForSymbols(limit, len(symbols)))
	if err != nil {
		return nil, err
	}
	grouped := make(map[string][]map[string]any, len(symbols))
	for _, row := range rows {
		sym := asString(row["symbol"])
		if sym == "" {
			continue
		}
		grouped[sym] = append(grouped[sym], map[string]any{
			"date":  asString(row["date"]),
			"value": row["value"],
		})
	}
	return grouped, nil
}

func (t *TimeSeriesEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(t.cfg.ClickHouseEndpoint, "/")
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
	resp, err := t.client.Do(req)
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
		expectedRows = 500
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

func parseTimeSeriesUniverse(raw string) ([]string, string, string, error) {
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
			currency = defaultCurrencyForTimeSeriesExchange(currentExchange)
		}
		if !strings.EqualFold(currentExchange, exchange) {
			return nil, "", "", errors.New("mixed exchanges are not supported in one timeseries request")
		}
		if _, ok := seen[currentSymbol]; ok {
			continue
		}
		seen[currentSymbol] = struct{}{}
		symbols = append(symbols, currentSymbol)
	}
	return symbols, exchange, currency, nil
}

func defaultCurrencyForTimeSeriesExchange(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "NSE", "BSE":
		return "INR"
	default:
		return "USD"
	}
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

func metricColumn(metric string) (string, bool) {
	m := strings.ToLower(strings.TrimSpace(metric))
	allowed := map[string]string{
		"price":                "price",
		"market_cap":           "market_cap",
		"pe":                   "pe",
		"pb":                   "pb",
		"roe":                  "roe",
		"roa":                  "roa",
		"debt_to_equity":       "debt_to_equity",
		"revenue_growth":       "revenue_growth",
		"eps_growth":           "eps_growth",
		"profit_margin":        "profit_margin",
		"asset_turnover":       "asset_turnover",
		"shares_outstanding":   "shares_outstanding",
		"revenue":              "revenue",
		"net_income":           "net_income",
		"assets":               "assets",
		"liabilities":          "liabilities",
		"equity":               "equity",
		"eps":                  "eps",
		"book_value_per_share": "book_value_per_share",
	}
	col, ok := allowed[m]
	return col, ok
}

func normalizeMetrics(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		m := strings.ToLower(strings.TrimSpace(p))
		if m == "" {
			continue
		}
		if _, ok := metricColumn(m); !ok {
			continue
		}
		if _, ok := seen[m]; ok {
			continue
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	return out
}

func normalizeFeatureNames(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		f := strings.ToLower(strings.TrimSpace(p))
		if !isSafeFeatureName(f) {
			continue
		}
		if _, ok := seen[f]; ok {
			continue
		}
		seen[f] = struct{}{}
		out = append(out, f)
	}
	return out
}

func resolvePeriod(raw string) (time.Time, string) {
	p := strings.ToLower(strings.TrimSpace(raw))
	now := time.Now().UTC()
	switch p {
	case "", "5y":
		return now.AddDate(-5, 0, 0), "5y"
	case "1m":
		return now.AddDate(0, -1, 0), "1m"
	case "3m":
		return now.AddDate(0, -3, 0), "3m"
	case "6m":
		return now.AddDate(0, -6, 0), "6m"
	case "1y":
		return now.AddDate(-1, 0, 0), "1y"
	case "3y":
		return now.AddDate(-3, 0, 0), "3y"
	case "10y":
		return now.AddDate(-10, 0, 0), "10y"
	case "ytd":
		return time.Date(now.Year(), 1, 1, 0, 0, 0, 0, time.UTC), "ytd"
	case "max":
		return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), "max"
	default:
		return now.AddDate(-5, 0, 0), "5y"
	}
}

func resolveInterval(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return "1d", nil
	}
	switch v {
	case "1m", "5m", "1h", "1d", "1w", "1mo":
		return v, nil
	default:
		return "", fmt.Errorf("unsupported interval: %s", raw)
	}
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

func expectedRowsForSymbols(perSymbolLimit, symbolCount int) int {
	if perSymbolLimit <= 0 || symbolCount <= 0 {
		return 500
	}
	total := perSymbolLimit * symbolCount
	const maxPrealloc = 250000
	if total > maxPrealloc {
		return maxPrealloc
	}
	return total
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

func applyForwardFill(grouped map[string][]map[string]any, symbols []string, fromDate time.Time, interval string) map[string][]map[string]any {
	if interval != "1d" && interval != "1w" && interval != "1mo" {
		return grouped
	}
	out := make(map[string][]map[string]any, len(grouped))
	for _, sym := range symbols {
		out[sym] = forwardFillSeries(grouped[sym], fromDate, interval)
	}
	return out
}

func forwardFillSeries(data []map[string]any, fromDate time.Time, interval string) []map[string]any {
	if len(data) == 0 {
		return data
	}
	points := make([]map[string]any, 0, len(data))
	byDate := make(map[string]any, len(data))
	for _, p := range data {
		date := asString(p["date"])
		if date == "" {
			continue
		}
		byDate[date] = p["value"]
	}
	start := alignIntervalStart(fromDate.UTC(), interval)
	end := alignIntervalStart(time.Now().UTC(), interval)
	last, hasLast := any(nil), false
	for d := start; !d.After(end); d = nextInterval(d, interval) {
		k := formatIntervalDate(d, interval)
		if v, ok := byDate[k]; ok {
			last = v
			hasLast = true
		}
		if hasLast {
			points = append(points, map[string]any{
				"date":  k,
				"value": last,
			})
		}
	}
	return points
}

func alignIntervalStart(t time.Time, interval string) time.Time {
	d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	switch interval {
	case "1w":
		weekday := int(d.Weekday())
		if weekday == 0 {
			weekday = 7
		}
		return d.AddDate(0, 0, -(weekday - 1))
	case "1mo":
		return time.Date(d.Year(), d.Month(), 1, 0, 0, 0, 0, time.UTC)
	default:
		return d
	}
}

func nextInterval(t time.Time, interval string) time.Time {
	switch interval {
	case "1w":
		return t.AddDate(0, 0, 7)
	case "1mo":
		return t.AddDate(0, 1, 0)
	default:
		return t.AddDate(0, 0, 1)
	}
}

func formatIntervalDate(t time.Time, interval string) string {
	switch interval {
	case "1d", "1w", "1mo":
		return t.Format("2006-01-02")
	default:
		return t.Format("2006-01-02 15:04:05")
	}
}

