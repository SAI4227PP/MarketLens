package backtestengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type BacktestEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type BacktestRequest struct {
	Source    string
	FeatureName string
	Factor    string
	Model     string
	Strategy  string
	Horizon   string
	Exchange  string
	Currency  string
	ROEWeight float64
	EMWeight  float64
	PEWeight  float64
	Normalize bool
	Top       int
	Weighting string
	Neutralize string
	Benchmark string
	Rebalance string
	Period    string
	StartDate string
	EndDate   string
}

type BacktestEngine struct {
	cfg    BacktestEngineConfig
	client *http.Client
}

func NewBacktestEngineWithConfig(cfg BacktestEngineConfig) *BacktestEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 15 * time.Second
	}
	return &BacktestEngine{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.RequestTimeout},
	}
}

func (b *BacktestEngine) Run(ctx context.Context, req BacktestRequest) (map[string]any, error) {
	useAlphaSignals := strings.EqualFold(strings.TrimSpace(req.Source), "alpha")
	useFeatureStore := strings.EqualFold(strings.TrimSpace(req.Source), "feature")
	factorExpr := ""
	factorLabel := ""
	factorMode := ""
	modelROEW := 0.0
	modelEMW := 0.0
	modelPEW := 0.0
	var err error
	if useAlphaSignals {
		factorLabel, factorMode, err = resolveAlphaSignalConfig(req.Strategy, req.Horizon)
		if err != nil {
			return nil, err
		}
	} else if useFeatureStore {
		factorLabel, factorMode, err = resolveFeatureStoreConfig(req.FeatureName)
		if err != nil {
			return nil, err
		}
	} else {
		factorExpr, factorLabel, factorMode, modelROEW, modelEMW, modelPEW, err = resolveFactorExpression(req)
		if err != nil {
			return nil, err
		}
	}
	top := req.Top
	if top <= 0 {
		top = 50
	}
	if top > 1000 {
		top = 1000
	}
	rebalanceExpr, rebal, periodsPerYear, forwardPeriods, err := resolveRebalance(req.Rebalance)
	if err != nil {
		return nil, err
	}
	neutralCfg, err := resolveNeutralization(req.Neutralize, "rebal_date")
	if err != nil {
		return nil, err
	}
	weightExpr := ""
	weighting := ""
	if useAlphaSignals {
		weighting, err = resolveAlphaSignalWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	} else if useFeatureStore {
		weightExpr, weighting, err = resolveWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	} else {
		weightExpr, weighting, err = resolveWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	}
	fromDate, toDate, resolvedPeriod, err := resolveDateRange(req.StartDate, req.EndDate, req.Period)
	if err != nil {
		return nil, err
	}
	exchange := strings.ToUpper(strings.TrimSpace(req.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if exchange == "" {
		exchange = parseBacktestExchange(req.Benchmark)
	}
	if currency == "" {
		currency = parseBacktestCurrency(exchange)
	}

	params := map[string]string{
		"from_date": fromDate,
		"to_date":   toDate,
		"top":       strconv.FormatInt(int64(top), 10),
		"exchange":  exchange,
		"currency":  currency,
	}

	rows := make([]map[string]any, 0, 512)
	if useAlphaSignals {
		rows, err = b.queryAlphaSignalRows(ctx, factorLabel, factorMode, exchange, currency, rebalanceExpr, forwardPeriods, top, weighting, fromDate, toDate)
		if err != nil {
			return nil, err
		}
	} else if useFeatureStore {
		rows, err = b.queryFeatureRows(ctx, factorLabel, exchange, currency, rebalanceExpr, top, weightExpr, neutralCfg, forwardPeriods, fromDate, toDate)
		if err != nil {
			return nil, err
		}
	} else {
		rows, err = b.queryPrecomputedRows(ctx, factorLabel, factorMode, req.Normalize, req.Neutralize, weighting, forwardPeriods, params)
	}
	if !useAlphaSignals && !useFeatureStore && (err != nil || len(rows) == 0) {
		scoreExpr := "raw_factor"
		if req.Normalize {
			// Normalization is evaluated in the `scored` CTE, where `rebal_date` is
			// already materialized by the preceding `tagged` CTE.
			if factorMode == "multi_factor" {
				roeWStr := strconv.FormatFloat(modelROEW, 'f', -1, 64)
				emWStr := strconv.FormatFloat(modelEMW, 'f', -1, 64)
				peWStr := strconv.FormatFloat(modelPEW, 'f', -1, 64)
				scoreExpr = fmt.Sprintf(`(%s * ifNull((roe - avg(roe) OVER (PARTITION BY rebal_date)) / nullIf(stddevSamp(roe) OVER (PARTITION BY rebal_date), 0), 0))
 + (%s * ifNull((earnings_momentum - avg(earnings_momentum) OVER (PARTITION BY rebal_date)) / nullIf(stddevSamp(earnings_momentum) OVER (PARTITION BY rebal_date), 0), 0))
 + (%s * ifNull((pe - avg(pe) OVER (PARTITION BY rebal_date)) / nullIf(stddevSamp(pe) OVER (PARTITION BY rebal_date), 0), 0))`, roeWStr, emWStr, peWStr)
			} else {
				scoreExpr = "(raw_factor - avg(raw_factor) OVER (PARTITION BY rebal_date)) / nullIf(stddevSamp(raw_factor) OVER (PARTITION BY rebal_date), 0)"
			}
		}
		query := fmt.Sprintf(`WITH base AS (
	SELECT
		date,
		symbol,
		%s AS raw_factor,
		roe,
		earnings_momentum,
		pe,
		sector,
		industry,
		market_cap,
		(leadInFrame(price, %d) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) / nullIf(price, 0)) - 1 AS next_return
	FROM %s.factor_snapshot
	PREWHERE date >= {from_date:Date}
	WHERE date <= {to_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
), tagged AS (
	SELECT
		%s AS rebal_date,
		symbol,
		raw_factor,
		roe,
		earnings_momentum,
		pe,
		sector,
		industry,
		market_cap,
		next_return
	FROM base
	WHERE raw_factor IS NOT NULL
	AND next_return IS NOT NULL
), scored AS (
	SELECT
		rebal_date,
		symbol,
		%s AS factor_value,
		raw_factor,
		roe,
		earnings_momentum,
		pe,
		sector,
		industry,
		market_cap,
		next_return
	FROM tagged
), neutralized AS (
	SELECT
		rebal_date,
		symbol,
		factor_value,
		raw_factor,
		roe,
		earnings_momentum,
		pe,
		ifNull(sector, 'unknown') AS neutral_sector,
		ifNull(industry, 'unknown') AS neutral_industry,
		ntile(10) OVER (PARTITION BY rebal_date ORDER BY market_cap ASC) AS neutral_mcap_bucket,
		market_cap,
		next_return
	FROM scored
), ranked AS (
	SELECT
		rebal_date,
		symbol,
		factor_value,
		raw_factor,
		roe,
		earnings_momentum,
		pe,
		neutral_sector,
		neutral_industry,
		neutral_mcap_bucket,
		market_cap,
		next_return,
		rank() OVER (PARTITION BY %s ORDER BY factor_value DESC) AS factor_rank
	FROM neutralized
	WHERE factor_value IS NOT NULL
)
SELECT
	toString(rebal_date) AS date,
	%s AS portfolio_return
FROM ranked
WHERE factor_rank <= {top:UInt32}
GROUP BY rebal_date
ORDER BY rebal_date ASC
FORMAT JSONEachRow`, factorExpr, forwardPeriods, b.cfg.ClickHouseDatabase, rebalanceExpr, scoreExpr, neutralCfg.RankPartition, weightExpr)

		rows, err = b.clickhouseQueryJSONEachRow(ctx, query, params, 512)
		if err != nil {
			return nil, err
		}
	}

	returns := make([]map[string]any, 0, len(rows))
	series := make([]float64, 0, len(rows))
	for _, row := range rows {
		d := asString(row["date"])
		r, ok := asFloat64(row["portfolio_return"])
		if d == "" || !ok {
			continue
		}
		returns = append(returns, map[string]any{
			"date":   d,
			"return": r,
		})
		series = append(series, r)
	}

	totalReturn, annualReturn, sharpe, sortino, volatility, maxDrawdown, calmar, winRate := computeStats(series, periodsPerYear)
	benchmark := strings.ToUpper(strings.TrimSpace(req.Benchmark))
	if idx := strings.Index(benchmark, ":"); idx > 0 && idx < len(benchmark)-1 {
		benchmark = strings.TrimSpace(benchmark[idx+1:])
	}
	informationRatio := 0.0
	if benchmark != "" && isSafeSymbol(benchmark) {
		benchmarkRows, bErr := b.queryBenchmarkRows(ctx, benchmark, exchange, currency, rebalanceExpr, forwardPeriods, fromDate, toDate)
		if bErr == nil && len(benchmarkRows) > 0 {
			benchByDate := make(map[string]float64, len(benchmarkRows))
			for _, row := range benchmarkRows {
				d := asString(row["date"])
				v, ok := asFloat64(row["benchmark_return"])
				if d == "" || !ok {
					continue
				}
				benchByDate[d] = v
			}
			excess := make([]float64, 0, len(series))
			for _, p := range returns {
				d := asString(p["date"])
				pr, ok1 := asFloat64(p["return"])
				br, ok2 := benchByDate[d]
				if ok1 && ok2 {
					excess = append(excess, pr-br)
				}
			}
			informationRatio = computeInformationRatio(excess)
		}
	}

	return map[string]any{
		"source":      "clickhouse",
		"sourceMode":  func() string {
			if useAlphaSignals {
				return "alpha_signals"
			}
			if useFeatureStore {
				return "feature_store"
			}
			return "factor_snapshot"
		}(),
		"factor":      factorLabel,
		"mode":        factorMode,
		"factorMode":  factorMode,
		"top":         top,
		"weighting":   weighting,
		"rebalance":   rebal,
		"neutralizedBy": neutralCfg.Fields,
		"forwardPeriods": forwardPeriods,
		"normalizedFactors": req.Normalize,
		"period":      resolvedPeriod,
		"exchange":    exchange,
		"currency":    currency,
		"startDate":   fromDate,
		"endDate":     toDate,
		"count":       len(returns),
		"returns":     returns,
		"totalReturn": totalReturn,
		"annualReturn": annualReturn,
		"sharpe":      sharpe,
		"sortino":     sortino,
		"volatility":  volatility,
		"maxDrawdown": maxDrawdown,
		"calmar":      calmar,
		"winRate":     winRate,
		"benchmark":   benchmark,
		"informationRatio": informationRatio,
		"modelWeights": map[string]float64{
			"roe":               modelROEW,
			"earnings_momentum": modelEMW,
			"pe":                modelPEW,
		},
	}, nil
}

func (b *BacktestEngine) RunDecay(ctx context.Context, req BacktestRequest) (map[string]any, error) {
	useAlphaSignals := strings.EqualFold(strings.TrimSpace(req.Source), "alpha")
	useFeatureStore := strings.EqualFold(strings.TrimSpace(req.Source), "feature")
	factorExpr := ""
	factorLabel := ""
	factorMode := ""
	modelROEW := 0.0
	modelEMW := 0.0
	modelPEW := 0.0
	var err error
	if useAlphaSignals {
		factorLabel, factorMode, err = resolveAlphaSignalConfig(req.Strategy, req.Horizon)
		if err != nil {
			return nil, err
		}
	} else if useFeatureStore {
		factorLabel, factorMode, err = resolveFeatureStoreConfig(req.FeatureName)
		if err != nil {
			return nil, err
		}
	} else {
		factorExpr, factorLabel, factorMode, modelROEW, modelEMW, modelPEW, err = resolveFactorExpression(req)
		if err != nil {
			return nil, err
		}
	}
	top := req.Top
	if top <= 0 {
		top = 50
	}
	if top > 1000 {
		top = 1000
	}
	weightExpr := ""
	weighting := ""
	if useAlphaSignals {
		weighting, err = resolveAlphaSignalWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	} else if useFeatureStore {
		weightExpr, weighting, err = resolveWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	} else {
		weightExpr, weighting, err = resolveWeighting(req.Weighting)
		if err != nil {
			return nil, err
		}
	}
	neutralCfg, err := resolveNeutralization(req.Neutralize, "date")
	if err != nil {
		return nil, err
	}
	fromDate, toDate, resolvedPeriod, err := resolveDateRange(req.StartDate, req.EndDate, req.Period)
	if err != nil {
		return nil, err
	}
	exchange := strings.ToUpper(strings.TrimSpace(req.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if exchange == "" {
		exchange = parseBacktestExchange(req.Benchmark)
	}
	if currency == "" {
		currency = parseBacktestCurrency(exchange)
	}
	horizons := []int{1, 5, 21, 63}
	out := make([]map[string]any, 0, len(horizons))
	for _, fp := range horizons {
		params := map[string]string{
			"from_date": fromDate,
			"to_date":   toDate,
			"top":       strconv.FormatInt(int64(top), 10),
			"exchange":  exchange,
			"currency":  currency,
		}
		var rows []map[string]any
		if useAlphaSignals {
			rows, err = b.queryAlphaSignalRows(ctx, factorLabel, factorMode, exchange, currency, "date", fp, top, weighting, fromDate, toDate)
			if err != nil {
				return nil, err
			}
		} else if useFeatureStore {
			rows, err = b.queryFeatureRows(ctx, factorLabel, exchange, currency, "date", top, weightExpr, neutralCfg, fp, fromDate, toDate)
			if err != nil {
				return nil, err
			}
		} else {
			scoreExpr := "raw_factor"
			if req.Normalize {
				if factorMode == "multi_factor" {
					roeWStr := strconv.FormatFloat(modelROEW, 'f', -1, 64)
					emWStr := strconv.FormatFloat(modelEMW, 'f', -1, 64)
					peWStr := strconv.FormatFloat(modelPEW, 'f', -1, 64)
					scoreExpr = fmt.Sprintf(`(%s * ifNull((roe - avg(roe) OVER (PARTITION BY date)) / nullIf(stddevSamp(roe) OVER (PARTITION BY date), 0), 0))
 + (%s * ifNull((earnings_momentum - avg(earnings_momentum) OVER (PARTITION BY date)) / nullIf(stddevSamp(earnings_momentum) OVER (PARTITION BY date), 0), 0))
 + (%s * ifNull((pe - avg(pe) OVER (PARTITION BY date)) / nullIf(stddevSamp(pe) OVER (PARTITION BY date), 0), 0))`, roeWStr, emWStr, peWStr)
				} else {
					scoreExpr = "(raw_factor - avg(raw_factor) OVER (PARTITION BY date)) / nullIf(stddevSamp(raw_factor) OVER (PARTITION BY date), 0)"
				}
			}
			query := fmt.Sprintf(`WITH base AS (
	SELECT
		date,
		symbol,
		%s AS raw_factor,
		roe,
		earnings_momentum,
		pe,
		sector,
		industry,
		market_cap,
		(leadInFrame(price, %d) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) / nullIf(price, 0)) - 1 AS next_return
	FROM %s.factor_snapshot
	PREWHERE date >= {from_date:Date}
	WHERE date <= {to_date:Date}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
), scored AS (
	SELECT
		date,
		symbol,
		%s AS factor_value,
		sector,
		industry,
		market_cap,
		next_return
	FROM base
	WHERE raw_factor IS NOT NULL
	AND next_return IS NOT NULL
), ranked AS (
	SELECT
		date,
		symbol,
		factor_value,
		ifNull(sector, 'unknown') AS neutral_sector,
		ifNull(industry, 'unknown') AS neutral_industry,
		ntile(10) OVER (PARTITION BY date ORDER BY market_cap ASC) AS neutral_mcap_bucket,
		market_cap,
		next_return,
		rank() OVER (PARTITION BY %s ORDER BY factor_value DESC) AS factor_rank
	FROM scored
	WHERE factor_value IS NOT NULL
)
SELECT
	%s AS portfolio_return
FROM ranked
WHERE factor_rank <= {top:UInt32}
FORMAT JSONEachRow`, factorExpr, fp, b.cfg.ClickHouseDatabase, scoreExpr, neutralCfg.RankPartition, weightExpr)
			rows, err = b.clickhouseQueryJSONEachRow(ctx, query, params, 1)
			if err != nil {
				return nil, err
			}
		}
		mean := 0.0
		if len(rows) > 0 {
			if v, ok := asFloat64(rows[0]["portfolio_return"]); ok {
				mean = v
			}
		}
		out = append(out, map[string]any{
			"horizon": fmt.Sprintf("%dd", fp),
			"return":  mean,
		})
	}
	return map[string]any{
		"source":      "clickhouse",
		"sourceMode":  func() string {
			if useAlphaSignals {
				return "alpha_signals"
			}
			if useFeatureStore {
				return "feature_store"
			}
			return "factor_snapshot"
		}(),
		"factor":      factorLabel,
		"mode":        factorMode,
		"top":         top,
		"weighting":   weighting,
		"neutralizedBy": neutralCfg.Fields,
		"period":      resolvedPeriod,
		"exchange":    exchange,
		"currency":    currency,
		"startDate":   fromDate,
		"endDate":     toDate,
		"normalizedFactors": req.Normalize,
		"decay":       out,
	}, nil
}

func (b *BacktestEngine) queryBenchmarkRows(ctx context.Context, benchmark, exchange, currency, rebalanceExpr string, forwardPeriods int, fromDate, toDate string) ([]map[string]any, error) {
	query := fmt.Sprintf(`WITH base AS (
	SELECT
		d AS date,
		(leadInFrame(close_price, %d) OVER (ORDER BY d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) / nullIf(close_price, 0)) - 1 AS next_return
	FROM %s.daily_candles
	PREWHERE symbol = {benchmark:String}
	AND exchange = {exchange:String}
	AND currency = {currency:String}
	AND d >= {from_date:Date}
	WHERE d <= {to_date:Date}
)
SELECT
	toString(%s) AS date,
	avg(next_return) AS benchmark_return
FROM base
WHERE next_return IS NOT NULL
GROUP BY %s
ORDER BY %s ASC
FORMAT JSONEachRow`, forwardPeriods, b.cfg.ClickHouseDatabase, rebalanceExpr, rebalanceExpr, rebalanceExpr)
	params := map[string]string{
		"benchmark": benchmark,
		"exchange":  exchange,
		"currency":  currency,
		"from_date": fromDate,
		"to_date":   toDate,
	}
	return b.clickhouseQueryJSONEachRow(ctx, query, params, 512)
}

func (b *BacktestEngine) queryPrecomputedRows(
	ctx context.Context,
	factorLabel string,
	factorMode string,
	normalized bool,
	neutralize string,
	weighting string,
	forwardPeriods int,
	baseParams map[string]string,
) ([]map[string]any, error) {
	if factorMode != "single_factor" || normalized || strings.TrimSpace(neutralize) != "" {
		return nil, errors.New("precomputed path not applicable")
	}
	returnCol, err := resolveForwardReturnColumn(forwardPeriods)
	if err != nil {
		return nil, err
	}
	weightExpr, _, err := resolveWeightingWithReturnColumn(weighting, returnCol)
	if err != nil {
		return nil, err
	}
	params := map[string]string{
		"from_date":   baseParams["from_date"],
		"to_date":     baseParams["to_date"],
		"top":         baseParams["top"],
		"exchange":    baseParams["exchange"],
		"currency":    baseParams["currency"],
		"factor_name": factorLabel,
	}
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
%s AS portfolio_return
FROM %s.factor_rank_snapshot
PREWHERE factor_name = {factor_name:String}
AND exchange = {exchange:String}
AND currency = {currency:String}
AND date >= {from_date:Date}
WHERE date <= {to_date:Date}
AND factor_rank <= {top:UInt32}
GROUP BY date
ORDER BY date ASC
FORMAT JSONEachRow`, weightExpr, b.cfg.ClickHouseDatabase)
	return b.clickhouseQueryJSONEachRow(ctx, query, params, 512)
}

func (b *BacktestEngine) queryAlphaSignalRows(
	ctx context.Context,
	strategy, horizon, exchange, currency, rebalanceExpr string,
	forwardPeriods int,
	top int,
	weighting string,
	fromDate, toDate string,
) ([]map[string]any, error) {
	weightExpr, err := alphaSignalWeightExpr(weighting, "next_return")
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`WITH ranked_signals AS (
	SELECT
		trade_date AS date,
		symbol,
		signal,
		score,
		confidence,
		signal_ts,
		row_number() OVER (
			PARTITION BY trade_date, upper(signal)
			ORDER BY confidence DESC, abs(score) DESC, symbol ASC
		) AS side_rank
	FROM %s.alpha_signals
	PREWHERE strategy = {strategy:String}
	AND horizon = {horizon:String}
	AND trade_date >= {from_date:Date}
	WHERE trade_date <= {to_date:Date}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
), dedup AS (
	SELECT
		date,
		symbol,
		argMax(signal, signal_ts) AS signal,
		argMax(confidence, signal_ts) AS confidence,
		argMax(score, signal_ts) AS score
	FROM ranked_signals
	WHERE side_rank <= {top:UInt32}
	GROUP BY date, symbol
), px AS (
	SELECT
		d AS date,
		symbol,
		(leadInFrame(close_price, %d) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) / nullIf(close_price, 0)) - 1 AS next_return
	FROM %s.daily_candles
	PREWHERE d >= {from_date:Date}
	WHERE d <= {to_date:Date}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
), joined AS (
	SELECT
		%s AS rebal_date,
		if(upper(d.signal) = 'LONG', 1.0, -1.0) AS signal_dir,
		greatest(0.0, toFloat64(d.confidence)) AS confidence,
		abs(toFloat64(d.score)) AS abs_score,
		px.next_return AS next_return
	FROM dedup AS d
	ANY INNER JOIN px
	ON px.date = d.date AND px.symbol = d.symbol
	WHERE px.next_return IS NOT NULL
)
SELECT
	toString(rebal_date) AS date,
	%s AS portfolio_return
FROM joined
GROUP BY rebal_date
ORDER BY rebal_date ASC
FORMAT JSONEachRow`, b.cfg.ClickHouseDatabase, forwardPeriods, b.cfg.ClickHouseDatabase, rebalanceExpr, weightExpr)
	params := map[string]string{
		"strategy": strategy,
		"horizon":  horizon,
		"from_date": fromDate,
		"to_date":   toDate,
		"exchange":  strings.ToUpper(strings.TrimSpace(exchange)),
		"currency":  strings.ToUpper(strings.TrimSpace(currency)),
		"top":       strconv.Itoa(top),
	}
	return b.clickhouseQueryJSONEachRow(ctx, query, params, 512)
}

func (b *BacktestEngine) queryFeatureRows(
	ctx context.Context,
	featureName, exchange, currency, rebalanceExpr string,
	top int,
	weightExpr string,
	neutralCfg neutralizationConfig,
	forwardPeriods int,
	fromDate, toDate string,
) ([]map[string]any, error) {
	query := fmt.Sprintf(`WITH base AS (
	SELECT
		f.date AS date,
		f.symbol AS symbol,
		f.feature_value AS factor_value,
		ifNull(s.sector, 'unknown') AS neutral_sector,
		ifNull(s.industry, 'unknown') AS neutral_industry,
		ntile(10) OVER (PARTITION BY f.date ORDER BY ifNull(s.market_cap, 0) ASC) AS neutral_mcap_bucket,
		ifNull(s.market_cap, 0) AS market_cap,
		(leadInFrame(p.close_price, %d) OVER (PARTITION BY f.symbol ORDER BY p.d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) / nullIf(p.close_price, 0)) - 1 AS next_return
	FROM %s.feature_store AS f
	ANY INNER JOIN %s.daily_candles AS p
	ON p.symbol = f.symbol
	AND p.d = f.date
	AND p.exchange = f.exchange
	AND p.currency = f.currency
	ANY LEFT JOIN %s.factor_snapshot AS s
	ON s.symbol = f.symbol
	AND s.date = f.date
	AND s.exchange = f.exchange
	AND s.currency = f.currency
	WHERE f.feature_name = {feature_name:String}
	AND f.date >= {from_date:Date}
	AND f.date <= {to_date:Date}
	AND ({exchange:String} = '' OR upper(f.exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(f.currency) = upper({currency:String}))
), ranked AS (
	SELECT
		%s AS rebal_date,
		symbol,
		factor_value,
		neutral_sector,
		neutral_industry,
		neutral_mcap_bucket,
		market_cap,
		next_return,
		rank() OVER (PARTITION BY %s ORDER BY factor_value DESC) AS factor_rank
	FROM base
	WHERE factor_value IS NOT NULL
	AND next_return IS NOT NULL
)
SELECT
	toString(rebal_date) AS date,
	%s AS portfolio_return
FROM ranked
WHERE factor_rank <= {top:UInt32}
GROUP BY rebal_date
ORDER BY rebal_date ASC
FORMAT JSONEachRow`, forwardPeriods, b.cfg.ClickHouseDatabase, b.cfg.ClickHouseDatabase, b.cfg.ClickHouseDatabase, rebalanceExpr, neutralCfg.RankPartition, weightExpr)
	params := map[string]string{
		"feature_name": featureName,
		"from_date":    fromDate,
		"to_date":      toDate,
		"exchange":     exchange,
		"currency":     currency,
		"top":          strconv.Itoa(top),
	}
	return b.clickhouseQueryJSONEachRow(ctx, query, params, 512)
}

func (b *BacktestEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(b.cfg.ClickHouseEndpoint, "/")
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
	resp, err := b.client.Do(req)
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

func factorColumn(raw string) (string, bool) {
	m := strings.ToLower(strings.TrimSpace(raw))
	allowed := map[string]string{
		"roe":              "roe",
		"roa":              "roa",
		"pe":               "pe",
		"pb":               "pb",
		"market_cap":       "market_cap",
		"profit_margin":    "profit_margin",
		"revenue_growth":   "revenue_growth",
		"debt_to_equity":   "debt_to_equity",
		"earnings_momentum": "earnings_momentum",
	}
	col, ok := allowed[m]
	return col, ok
}

func resolveRebalance(raw string) (expr, resolved string, periodsPerYear float64, forwardPeriods int, err error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "monthly", "1mo":
		return "toStartOfMonth(date)", "monthly", 12.0, 21, nil
	case "weekly", "1w":
		return "toStartOfWeek(date)", "weekly", 52.0, 5, nil
	case "daily", "1d":
		return "date", "daily", 252.0, 1, nil
	default:
		return "", "", 0, 0, fmt.Errorf("unsupported rebalance: %s", raw)
	}
}

func resolveWeighting(raw string) (expr, resolved string, err error) {
	return resolveWeightingWithReturnColumn(raw, "next_return")
}

func resolveAlphaSignalConfig(rawStrategy, rawHorizon string) (strategy, horizon string, err error) {
	strategy = strings.ToLower(strings.TrimSpace(rawStrategy))
	if strategy == "" {
		strategy = "momentum"
	}
	switch strategy {
	case "momentum", "quality", "value":
	default:
		return "", "", fmt.Errorf("invalid strategy for alpha source: %s", rawStrategy)
	}
	horizon = strings.ToLower(strings.TrimSpace(rawHorizon))
	if horizon == "" {
		horizon = "daily"
	}
	switch horizon {
	case "intraday", "daily", "sector":
	default:
		return "", "", fmt.Errorf("invalid horizon for alpha source: %s", rawHorizon)
	}
	return strategy, horizon, nil
}

func resolveFeatureStoreConfig(rawFeatureName string) (featureName, mode string, err error) {
	featureName = strings.ToLower(strings.TrimSpace(rawFeatureName))
	if featureName == "" {
		return "", "", errors.New("feature_name is required when source=feature")
	}
	if !isSafeFeatureName(featureName) {
		return "", "", fmt.Errorf("invalid feature_name: %s", rawFeatureName)
	}
	return featureName, "feature_store", nil
}

func isSafeFeatureName(s string) bool {
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return false
	}
	return s != ""
}

func resolveAlphaSignalWeighting(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", "equal", "equal_weight", "1/n":
		return "equal", nil
	case "factor", "factor_weight", "confidence":
		return "confidence", nil
	case "score", "abs_score":
		return "score", nil
	case "market_cap", "marketcap", "mcap":
		return "", errors.New("market_cap weighting is not supported for alpha source")
	default:
		return "", fmt.Errorf("unsupported weighting for alpha source: %s", raw)
	}
}

func alphaSignalWeightExpr(weighting, returnCol string) (string, error) {
	rc := strings.TrimSpace(returnCol)
	if rc == "" {
		rc = "next_return"
	}
	switch strings.ToLower(strings.TrimSpace(weighting)) {
	case "", "equal":
		return fmt.Sprintf("avg(signal_dir * %s)", rc), nil
	case "confidence":
		return fmt.Sprintf("sum(signal_dir * %s * confidence) / nullIf(sum(confidence), 0)", rc), nil
	case "score":
		return fmt.Sprintf("sum(signal_dir * %s * abs_score) / nullIf(sum(abs_score), 0)", rc), nil
	default:
		return "", fmt.Errorf("unsupported alpha source weighting: %s", weighting)
	}
}

func resolveWeightingWithReturnColumn(raw string, returnCol string) (expr, resolved string, err error) {
	rc := strings.TrimSpace(returnCol)
	if rc == "" {
		rc = "next_return"
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "equal", "equal_weight", "1/n":
		return fmt.Sprintf("avg(%s)", rc), "equal", nil
	case "market_cap", "marketcap", "mcap":
		return fmt.Sprintf("sum(%s * if(market_cap > 0, market_cap, 0)) / nullIf(sum(if(market_cap > 0, market_cap, 0)), 0)", rc), "market_cap", nil
	case "factor", "factor_weight":
		return fmt.Sprintf("sum(%s * if(factor_value > 0, factor_value, 0)) / nullIf(sum(if(factor_value > 0, factor_value, 0)), 0)", rc), "factor", nil
	default:
		return "", "", fmt.Errorf("unsupported weighting: %s", raw)
	}
}

func resolveForwardReturnColumn(forwardPeriods int) (string, error) {
	switch forwardPeriods {
	case 1:
		return "forward_return_1d", nil
	case 5:
		return "forward_return_5d", nil
	case 21:
		return "forward_return_21d", nil
	default:
		return "", fmt.Errorf("unsupported forward periods for snapshot: %d", forwardPeriods)
	}
}

type neutralizationConfig struct {
	Fields        []string
	RankPartition string
}

func resolveNeutralization(raw string, basePartition string) (neutralizationConfig, error) {
	cfg := neutralizationConfig{
		Fields:        []string{},
		RankPartition: basePartition,
	}
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return cfg, nil
	}
	parts := strings.Split(v, ",")
	for _, p := range parts {
		key := strings.TrimSpace(p)
		switch key {
		case "", "none":
			continue
		case "sector":
			cfg.Fields = appendIfMissing(cfg.Fields, "sector")
			cfg.RankPartition += ", neutral_sector"
		case "industry":
			cfg.Fields = appendIfMissing(cfg.Fields, "industry")
			cfg.RankPartition += ", neutral_industry"
		case "market_cap", "mcap", "size":
			cfg.Fields = appendIfMissing(cfg.Fields, "market_cap")
			cfg.RankPartition += ", neutral_mcap_bucket"
		case "beta":
			return cfg, errors.New("beta neutralization is not supported yet")
		default:
			return cfg, fmt.Errorf("unsupported neutralization: %s", key)
		}
	}
	return cfg, nil
}

func appendIfMissing(in []string, item string) []string {
	for _, x := range in {
		if x == item {
			return in
		}
	}
	return append(in, item)
}

func resolveFactorExpression(req BacktestRequest) (expr string, label string, mode string, roeW float64, emW float64, peW float64, err error) {
	model := strings.ToLower(strings.TrimSpace(req.Model))
	if model != "" {
		switch model {
		case "quality_value":
			return "(0.4 * ifNull(roe, 0)) + (0.3 * ifNull(earnings_momentum, 0)) + (-0.3 * ifNull(pe, 0))", "quality_value", "multi_factor", 0.4, 0.3, -0.3, nil
		case "quality":
			return "(0.7 * ifNull(roe, 0)) + (0.3 * ifNull(earnings_momentum, 0))", "quality", "multi_factor", 0.7, 0.3, 0.0, nil
		case "weighted":
			if req.ROEWeight == 0 && req.EMWeight == 0 && req.PEWeight == 0 {
				return "", "", "", 0, 0, 0, errors.New("model=weighted requires at least one of roe_w/em_w/pe_w")
			}
			return fmt.Sprintf(
				"(%s * ifNull(roe, 0)) + (%s * ifNull(earnings_momentum, 0)) + (%s * ifNull(pe, 0))",
				strconv.FormatFloat(req.ROEWeight, 'f', -1, 64),
				strconv.FormatFloat(req.EMWeight, 'f', -1, 64),
				strconv.FormatFloat(req.PEWeight, 'f', -1, 64),
			), "weighted", "multi_factor", req.ROEWeight, req.EMWeight, req.PEWeight, nil
		default:
			return "", "", "", 0, 0, 0, fmt.Errorf("unsupported model: %s", req.Model)
		}
	}

	if req.ROEWeight != 0 || req.EMWeight != 0 || req.PEWeight != 0 {
		return fmt.Sprintf(
			"(%s * ifNull(roe, 0)) + (%s * ifNull(earnings_momentum, 0)) + (%s * ifNull(pe, 0))",
			strconv.FormatFloat(req.ROEWeight, 'f', -1, 64),
			strconv.FormatFloat(req.EMWeight, 'f', -1, 64),
			strconv.FormatFloat(req.PEWeight, 'f', -1, 64),
		), "custom_weighted", "multi_factor", req.ROEWeight, req.EMWeight, req.PEWeight, nil
	}

	factorCol, ok := factorColumn(req.Factor)
	if !ok {
		return "", "", "", 0, 0, 0, fmt.Errorf("unsupported factor: %s", req.Factor)
	}
	return factorCol, strings.ToLower(strings.TrimSpace(req.Factor)), "single_factor", 0, 0, 0, nil
}

func resolveDateRange(startDate, endDate, period string) (string, string, string, error) {
	now := time.Now().UTC()
	end := strings.TrimSpace(endDate)
	if end == "" {
		end = now.Format("2006-01-02")
	}
	if _, err := time.Parse("2006-01-02", end); err != nil {
		return "", "", "", errors.New("end_date must be YYYY-MM-DD")
	}
	start := strings.TrimSpace(startDate)
	if start != "" {
		if _, err := time.Parse("2006-01-02", start); err != nil {
			return "", "", "", errors.New("start_date must be YYYY-MM-DD")
		}
		return start, end, "custom", nil
	}
	from, resolved := resolvePeriod(period)
	return from.Format("2006-01-02"), end, resolved, nil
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

func computeStats(returns []float64, periodsPerYear float64) (float64, float64, float64, float64, float64, float64, float64, float64) {
	if len(returns) == 0 {
		return 0, 0, 0, 0, 0, 0, 0, 0
	}
	equity := 1.0
	peak := 1.0
	maxDD := 0.0
	for _, r := range returns {
		equity *= (1 + r)
		if equity > peak {
			peak = equity
		}
		dd := (equity / peak) - 1
		if dd < maxDD {
			maxDD = dd
		}
	}
	totalReturn := equity - 1
	annualReturn := 0.0
	if periodsPerYear > 0 && len(returns) > 0 && (1+totalReturn) > 0 {
		annualReturn = math.Pow(1+totalReturn, periodsPerYear/float64(len(returns))) - 1
	}

	mean := 0.0
	for _, r := range returns {
		mean += r
	}
	mean /= float64(len(returns))

	variance := 0.0
	for _, r := range returns {
		d := r - mean
		variance += d * d
	}
	if len(returns) > 1 {
		variance /= float64(len(returns) - 1)
	}
	std := math.Sqrt(variance)
	sharpe := 0.0
	if std > 0 {
		sharpe = (mean / std) * math.Sqrt(periodsPerYear)
	}
	volatility := 0.0
	if std > 0 {
		volatility = std * math.Sqrt(periodsPerYear)
	}

	downsideSum := 0.0
	downsideCount := 0
	wins := 0
	for _, r := range returns {
		if r > 0 {
			wins++
		}
		if r < 0 {
			downsideSum += r * r
			downsideCount++
		}
	}
	sortino := 0.0
	if downsideCount > 0 {
		downsideStd := math.Sqrt(downsideSum / float64(downsideCount))
		if downsideStd > 0 {
			sortino = (mean / downsideStd) * math.Sqrt(periodsPerYear)
		}
	}
	calmar := 0.0
	if maxDD < 0 {
		calmar = annualReturn / math.Abs(maxDD)
	}
	winRate := float64(wins) / float64(len(returns))
	return totalReturn, annualReturn, sharpe, sortino, volatility, maxDD, calmar, winRate
}

func computeInformationRatio(excess []float64) float64 {
	if len(excess) < 2 {
		return 0
	}
	mean := 0.0
	for _, x := range excess {
		mean += x
	}
	mean /= float64(len(excess))
	variance := 0.0
	for _, x := range excess {
		d := x - mean
		variance += d * d
	}
	variance /= float64(len(excess) - 1)
	std := math.Sqrt(variance)
	if std <= 0 {
		return 0
	}
	return mean / std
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

func parseBacktestExchange(rawBenchmark string) string {
	token := strings.ToUpper(strings.TrimSpace(rawBenchmark))
	if idx := strings.Index(token, ":"); idx > 0 && idx < len(token)-1 {
		exchange := strings.TrimSpace(token[:idx])
		if isSafeSymbol(exchange) {
			return exchange
		}
	}
	return "NASDAQ"
}

func parseBacktestCurrency(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "NSE", "BSE":
		return "INR"
	default:
		return "USD"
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

