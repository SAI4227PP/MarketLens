package portfolioengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"marketlens/data/storage"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type PortfolioEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type PortfolioEngine struct {
	cfg         PortfolioEngineConfig
	queryClient *storage.ClickHouseQueryClient
}

type portfolioAsset struct {
	Exchange string
	Symbol   string
	Label    string
}

func NewPortfolioEngineWithConfig(cfg PortfolioEngineConfig) *PortfolioEngine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		15*time.Second,
	)
	queryClient := storage.NewClickHouseQueryClient(storage.ClickHouseQueryClientConfig{
		Endpoint:            cfg.ClickHouseEndpoint,
		RequestTimeout:      cfg.RequestTimeout,
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	})
	return &PortfolioEngine{
		cfg:         cfg,
		queryClient: queryClient,
	}
}

func (p *PortfolioEngine) ResolveSymbolsFromAlpha(ctx context.Context, strategy, horizon, exchange, currency string, limit int) (string, error) {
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
FORMAT JSONEachRow`, p.cfg.ClickHouseDatabase, p.cfg.ClickHouseDatabase)
	params := map[string]string{
		"strategy": s,
		"horizon":  h,
		"exchange": ex,
		"currency": ccy,
		"limit":    strconv.Itoa(limit),
	}
	rows, err := p.queryClient.QueryJSONEachRow(ctx, query, params, limit)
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
		if rex == "" || rsym == "" || !isSafePortfolioSymbol(rex) || !isSafePortfolioSymbol(rsym) {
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

func (p *PortfolioEngine) ResolveSymbolsFromFeature(ctx context.Context, featureName, exchange, currency string, limit int) (string, error) {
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
FORMAT JSONEachRow`, p.cfg.ClickHouseDatabase, p.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": f,
		"exchange":     ex,
		"currency":     ccy,
		"limit":        strconv.Itoa(limit),
	}
	rows, err := p.queryClient.QueryJSONEachRow(ctx, query, params, limit)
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
		if rex == "" || rsym == "" || !isSafePortfolioSymbol(rex) || !isSafePortfolioSymbol(rsym) {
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

func (p *PortfolioEngine) Optimize(ctx context.Context, rawSymbols, source, period string, riskFreeRate float64, frontierPoints int, shrinkageAlpha float64, maxWeight float64, turnoverLambda float64, prevWeightsRaw string) (map[string]any, error) {
	useStrategyReturns := strings.EqualFold(strings.TrimSpace(source), "strategy")
	sourceMode := "daily_returns"
	var symbols []string
	var rows []map[string]any
	var err error
	if useStrategyReturns {
		symbols = normalizeStrategyIDs(rawSymbols)
		if len(symbols) < 2 {
			return nil, errors.New("at least two strategy_ids are required when source=strategy")
		}
		sourceMode = "strategy_returns"
	} else {
		assets := normalizePortfolioAssets(rawSymbols)
		if len(assets) < 2 {
			return nil, errors.New("at least two symbols are required")
		}
		symbols = assetLabels(assets)
	}
	if frontierPoints <= 0 {
		frontierPoints = 20
	}
	if frontierPoints > 100 {
		frontierPoints = 100
	}
	if riskFreeRate < -1 {
		riskFreeRate = 0
	}
	if shrinkageAlpha < 0 || shrinkageAlpha > 1 {
		shrinkageAlpha = 0.1
	}
	if maxWeight <= 0 || maxWeight > 1 {
		maxWeight = 1.0
	}
	if maxWeight*float64(len(symbols)) < 1.0 {
		return nil, fmt.Errorf("max_weight %.4f is infeasible for %d symbols", maxWeight, len(symbols))
	}
	if turnoverLambda < 0 {
		turnoverLambda = 0
	}
	prevWeights, hasPrev, err := parsePrevWeights(prevWeightsRaw, len(symbols), maxWeight)
	if err != nil {
		return nil, err
	}
	if !hasPrev {
		prevWeights = equalWeights(len(symbols))
	}
	fromDate, resolvedPeriod := resolvePortfolioPeriod(period)
	if useStrategyReturns {
		rows, err = p.queryStrategyReturns(ctx, symbols, fromDate)
		if err != nil {
			return nil, err
		}
	} else {
		assets := normalizePortfolioAssets(rawSymbols)
		rows, err = p.queryDailyReturns(ctx, assets, fromDate)
		if err != nil {
			return nil, err
		}
	}
	matrix, dates := buildReturnMatrixBySymbol(rows, symbols)
	portfolioCurrency, err := detectPortfolioCurrencyBySymbol(rows, symbols)
	if err != nil {
		return nil, err
	}
	if len(matrix) < 20 {
		return nil, fmt.Errorf("insufficient aligned return rows: %d", len(matrix))
	}

	mu := meanVector(matrix, 252.0)
	clampVectorAbs(mu, 5.0)
	sampleCov := covarianceMatrix(matrix, 252.0)
	cov := shrinkCovariance(sampleCov, shrinkageAlpha)
	conditionCovarianceDiagonal(cov, 1e-6)
	corr := correlationFromCovariance(cov)

	wMinVar := optimizeMinVariance(cov, 600, 0.05, maxWeight, turnoverLambda, prevWeights)
	retMinVar, volMinVar, sharpeMinVar := portfolioStats(wMinVar, mu, cov, riskFreeRate)
	rcMinVar := riskContributions(wMinVar, cov)
	turnoverMinVar := turnover(wMinVar, prevWeights)
	diversificationMinVar := diversificationRatio(wMinVar, cov)
	hhiMinVar := herfindahlIndex(wMinVar)

	wMaxSharpe := optimizeMaxSharpe(mu, cov, riskFreeRate, 1000, 0.03, maxWeight, turnoverLambda, prevWeights)
	retMaxSharpe, volMaxSharpe, sharpeMaxSharpe := portfolioStats(wMaxSharpe, mu, cov, riskFreeRate)
	rcMaxSharpe := riskContributions(wMaxSharpe, cov)
	turnoverMaxSharpe := turnover(wMaxSharpe, prevWeights)
	diversificationMaxSharpe := diversificationRatio(wMaxSharpe, cov)
	hhiMaxSharpe := herfindahlIndex(wMaxSharpe)

	frontier := buildEfficientFrontier(symbols, mu, cov, riskFreeRate, frontierPoints, maxWeight, turnoverLambda, prevWeights)

	return map[string]any{
		"source":            "clickhouse",
		"sourceMode":        sourceMode,
		"period":            resolvedPeriod,
		"fromDate":          fromDate.Format("2006-01-02"),
		"symbols":           symbols,
		"count":             len(symbols),
		"currency":          portfolioCurrency,
		"observations":      len(matrix),
		"dateRange":         map[string]any{"start": dates[0], "end": dates[len(dates)-1]},
		"riskFreeRate":      riskFreeRate,
		"shrinkageAlpha":    shrinkageAlpha,
		"constraints": map[string]any{
			"maxWeight":              maxWeight,
			"transactionCostLambda":  turnoverLambda,
			"hasPreviousWeights":     hasPrev,
		},
		"previousWeights":   vectorBySymbol(symbols, prevWeights),
		"expectedReturns":   vectorBySymbol(symbols, mu),
		"covarianceMatrix":  cov,
		"sampleCovarianceMatrix": sampleCov,
		"correlationMatrix": corr,
		"portfolioMetrics": map[string]any{
			"maxSharpeReturn":   retMaxSharpe,
			"maxSharpeVol":      volMaxSharpe,
			"minVarianceReturn": retMinVar,
			"minVarianceVol":    volMinVar,
		},
		"maxSharpe": map[string]any{
			"expectedReturn": retMaxSharpe,
			"volatility":     volMaxSharpe,
			"sharpe":         sharpeMaxSharpe,
			"weights":        vectorBySymbol(symbols, wMaxSharpe),
			"turnover":       turnoverMaxSharpe,
			"riskContribution": vectorBySymbol(symbols, rcMaxSharpe),
			"diversificationRatio": diversificationMaxSharpe,
			"hhi":                  hhiMaxSharpe,
		},
		"minVariance": map[string]any{
			"expectedReturn": retMinVar,
			"volatility":     volMinVar,
			"sharpe":         sharpeMinVar,
			"weights":        vectorBySymbol(symbols, wMinVar),
			"turnover":       turnoverMinVar,
			"riskContribution": vectorBySymbol(symbols, rcMinVar),
			"diversificationRatio": diversificationMinVar,
			"hhi":                  hhiMinVar,
		},
		"frontier": frontier,
	}, nil
}

func (p *PortfolioEngine) Backtest(ctx context.Context, rawSymbols, source, rawWeights, period, rebalance string, initialCapital, riskFreeRate float64) (map[string]any, error) {
	useStrategyReturns := strings.EqualFold(strings.TrimSpace(source), "strategy")
	sourceMode := "daily_returns"
	var symbols []string
	var rows []map[string]any
	var err error
	if useStrategyReturns {
		symbols = normalizeStrategyIDs(rawSymbols)
		if len(symbols) < 1 {
			return nil, errors.New("at least one strategy_id is required when source=strategy")
		}
		sourceMode = "strategy_returns"
	} else {
		assets := normalizePortfolioAssets(rawSymbols)
		if len(assets) < 2 {
			return nil, errors.New("at least two symbols are required")
		}
		symbols = assetLabels(assets)
	}
	if initialCapital <= 0 {
		initialCapital = 100000
	}
	if riskFreeRate < -1 {
		riskFreeRate = 0
	}
	targetWeights, hasWeights, err := parseBacktestWeights(rawWeights, len(symbols))
	if err != nil {
		return nil, err
	}
	if !hasWeights {
		targetWeights = equalWeights(len(symbols))
	}
	rebal, err := resolveBacktestRebalance(rebalance)
	if err != nil {
		return nil, err
	}

	fromDate, resolvedPeriod := resolvePortfolioPeriod(period)
	if useStrategyReturns {
		rows, err = p.queryStrategyReturns(ctx, symbols, fromDate)
		if err != nil {
			return nil, err
		}
	} else {
		assets := normalizePortfolioAssets(rawSymbols)
		rows, err = p.queryDailyReturns(ctx, assets, fromDate)
		if err != nil {
			return nil, err
		}
	}
	matrix, dates := buildReturnMatrixBySymbol(rows, symbols)
	portfolioCurrency, err := detectPortfolioCurrencyBySymbol(rows, symbols)
	if err != nil {
		return nil, err
	}
	if len(matrix) < 20 {
		return nil, fmt.Errorf("insufficient aligned return rows: %d", len(matrix))
	}

	weights := make([]float64, len(targetWeights))
	copy(weights, targetWeights)
	equity := initialCapital
	curve := make([]map[string]any, 0, len(matrix))
	rets := make([]float64, 0, len(matrix))
	rebalanceCount := 0

	for i := 0; i < len(matrix); i++ {
		if i > 0 && shouldRebalanceOnDate(dates[i-1], dates[i], rebal) {
			copy(weights, targetWeights)
			rebalanceCount++
		}
		row := matrix[i]
		rp := dot(weights, row)
		if !isFinite(rp) {
			continue
		}
		rets = append(rets, rp)
		equity *= (1 + rp)
		curve = append(curve, map[string]any{
			"date":   dates[i],
			"return": rp,
			"equity": equity,
		})

		den := 1 + rp
		if den <= 1e-12 {
			continue
		}
		sumW := 0.0
		for j := range weights {
			weights[j] = weights[j] * (1 + row[j]) / den
			if weights[j] < 0 {
				weights[j] = 0
			}
			sumW += weights[j]
		}
		if sumW > 0 {
			for j := range weights {
				weights[j] /= sumW
			}
		} else {
			copy(weights, targetWeights)
		}
	}

	if len(rets) < 2 {
		return nil, errors.New("insufficient backtest observations")
	}
	totalReturn := equity/initialCapital - 1
	years := float64(len(rets)) / 252.0
	cagr := 0.0
	if years > 0 && equity > 0 && initialCapital > 0 {
		cagr = math.Pow(equity/initialCapital, 1.0/years) - 1
	}
	vol := annualizedVolatility(rets, 252.0)
	sharpe := 0.0
	if vol > 0 {
		annualMeanReturn := 0.0
		if len(rets) > 0 {
			sum := 0.0
			for _, r := range rets {
				sum += r
			}
			annualMeanReturn = (sum / float64(len(rets))) * 252.0
		}
		sharpe = (annualMeanReturn - riskFreeRate) / vol
	}
	sortino := annualizedSortino(rets, riskFreeRate, 252.0)
	maxDD := computeMaxDrawdownFromReturns(rets)

	return map[string]any{
		"source":          "clickhouse",
		"sourceMode":      sourceMode,
		"period":          resolvedPeriod,
		"fromDate":        fromDate.Format("2006-01-02"),
		"symbols":         symbols,
		"count":           len(symbols),
		"currency":        portfolioCurrency,
		"observations":    len(rets),
		"dateRange":       map[string]any{"start": dates[0], "end": dates[len(dates)-1]},
		"rebalance":       rebal,
		"rebalances":      rebalanceCount,
		"initialCapital":  initialCapital,
		"finalEquity":     equity,
		"riskFreeRate":    riskFreeRate,
		"targetWeights":   vectorBySymbol(symbols, targetWeights),
		"currentWeights":  vectorBySymbol(symbols, weights),
		"performance": map[string]any{
			"totalReturn": totalReturn,
			"cagr":        cagr,
			"meanReturn":  func() float64 {
				if len(rets) == 0 {
					return 0
				}
				sum := 0.0
				for _, r := range rets {
					sum += r
				}
				return (sum / float64(len(rets))) * 252.0
			}(),
			"volatility":  vol,
			"sharpe":      sharpe,
			"sortino":     sortino,
			"maxDrawdown": maxDD,
		},
		"equityCurve": curve,
	}, nil
}

func (p *PortfolioEngine) queryDailyReturns(ctx context.Context, assets []portfolioAsset, fromDate time.Time) ([]map[string]any, error) {
	assetExpr, assetParams := buildPortfolioAssetTupleParams(assets)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
	}
	for k, v := range assetParams {
		params[k] = v
	}
query := fmt.Sprintf(`SELECT
toString(d) AS date,
exchange,
symbol,
currency,
r AS ret
FROM %s.daily_returns
PREWHERE (exchange, symbol) IN (%s)
WHERE d >= {from_date:Date}
AND isFinite(r)
ORDER BY d ASC, exchange ASC, symbol ASC
FORMAT JSONEachRow`, p.cfg.ClickHouseDatabase, assetExpr)
	return p.queryClient.QueryJSONEachRow(ctx, query, params, 120000)
}

func (p *PortfolioEngine) queryStrategyReturns(ctx context.Context, strategyIDs []string, fromDate time.Time) ([]map[string]any, error) {
	if len(strategyIDs) == 0 {
		return nil, nil
	}
	parts := make([]string, 0, len(strategyIDs))
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
	}
	for i, id := range strategyIDs {
		k := fmt.Sprintf("sid%d", i)
		parts = append(parts, fmt.Sprintf("lowerUTF8({%s:String})", k))
		params[k] = strings.ToLower(strings.TrimSpace(id))
	}
	query := fmt.Sprintf(`SELECT
toString(date) AS date,
lowerUTF8(strategy_id) AS symbol,
ret AS ret,
'' AS currency
FROM %s.strategy_returns
PREWHERE lowerUTF8(strategy_id) IN (%s)
WHERE date >= {from_date:Date}
AND isFinite(ret)
ORDER BY date ASC, strategy_id ASC
FORMAT JSONEachRow`, p.cfg.ClickHouseDatabase, strings.Join(parts, ", "))
	return p.queryClient.QueryJSONEachRow(ctx, query, params, 120000)
}

func buildReturnMatrixBySymbol(rows []map[string]any, symbols []string) ([][]float64, []string) {
	byDate := map[string]map[string]float64{}
	for _, row := range rows {
		d := asString(row["date"])
		s := resolvePortfolioSymbolKey(row)
		r, ok := asFloat64(row["ret"])
		if d == "" || s == "" || !ok {
			continue
		}
		if _, ok := byDate[d]; !ok {
			byDate[d] = map[string]float64{}
		}
		byDate[d][s] = r
	}

	dates := make([]string, 0, len(byDate))
	for d := range byDate {
		dates = append(dates, d)
	}
	sort.Strings(dates)
	mat := make([][]float64, 0, len(dates))
	outDates := make([]string, 0, len(dates))
	for _, d := range dates {
		row := byDate[d]
		vec := make([]float64, len(symbols))
		ok := true
		for i, sym := range symbols {
			v, exists := row[sym]
			if !exists || !isFinite(v) {
				ok = false
				break
			}
			vec[i] = v
		}
		if ok {
			mat = append(mat, vec)
			outDates = append(outDates, d)
		}
	}
	return mat, outDates
}

func detectPortfolioCurrencyBySymbol(rows []map[string]any, symbols []string) (string, error) {
	allowed := map[string]struct{}{}
	for _, s := range symbols {
		allowed[s] = struct{}{}
	}
	currencies := map[string]struct{}{}
	for _, row := range rows {
		label := resolvePortfolioSymbolKey(row)
		if _, ok := allowed[label]; !ok {
			continue
		}
		c := strings.ToUpper(strings.TrimSpace(asString(row["currency"])))
		if c == "" {
			continue
		}
		currencies[c] = struct{}{}
	}
	if len(currencies) == 0 {
		return "", nil
	}
	if len(currencies) > 1 {
		return "", errors.New("mixed currencies detected in portfolio universe; use a single currency universe")
	}
	for c := range currencies {
		return c, nil
	}
	return "", nil
}

func resolvePortfolioSymbolKey(row map[string]any) string {
	exchange := strings.TrimSpace(asString(row["exchange"]))
	symbol := strings.TrimSpace(asString(row["symbol"]))
	if exchange != "" {
		return portfolioAssetLabel(exchange, symbol)
	}
	return strings.ToLower(symbol)
}

func meanVector(matrix [][]float64, annualization float64) []float64 {
	if len(matrix) == 0 {
		return nil
	}
	n := len(matrix[0])
	out := make([]float64, n)
	for _, r := range matrix {
		for i := 0; i < n; i++ {
			out[i] += r[i]
		}
	}
	scale := annualization / float64(len(matrix))
	for i := 0; i < n; i++ {
		out[i] *= scale
	}
	return out
}

func covarianceMatrix(matrix [][]float64, annualization float64) [][]float64 {
	nObs := len(matrix)
	if nObs < 2 {
		return nil
	}
	n := len(matrix[0])
	means := make([]float64, n)
	for _, r := range matrix {
		for i := 0; i < n; i++ {
			means[i] += r[i]
		}
	}
	for i := 0; i < n; i++ {
		means[i] /= float64(nObs)
	}
	cov := make([][]float64, n)
	for i := 0; i < n; i++ {
		cov[i] = make([]float64, n)
	}
	for _, r := range matrix {
		for i := 0; i < n; i++ {
			di := r[i] - means[i]
			for j := i; j < n; j++ {
				v := di * (r[j] - means[j])
				cov[i][j] += v
			}
		}
	}
	scale := annualization / float64(nObs-1)
	for i := 0; i < n; i++ {
		for j := i; j < n; j++ {
			c := cov[i][j] * scale
			cov[i][j] = c
			cov[j][i] = c
		}
	}
	return cov
}

func correlationFromCovariance(cov [][]float64) [][]float64 {
	n := len(cov)
	out := make([][]float64, n)
	for i := 0; i < n; i++ {
		out[i] = make([]float64, n)
	}
	vol := make([]float64, n)
	for i := 0; i < n; i++ {
		vol[i] = math.Sqrt(maxFloat(cov[i][i], 0))
	}
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			den := vol[i] * vol[j]
			if den > 0 {
				out[i][j] = cov[i][j] / den
			} else if i == j {
				out[i][j] = 1
			}
		}
	}
	return out
}

func shrinkCovariance(sampleCov [][]float64, alpha float64) [][]float64 {
	if len(sampleCov) == 0 {
		return sampleCov
	}
	if alpha <= 0 {
		return sampleCov
	}
	if alpha > 1 {
		alpha = 1
	}
	n := len(sampleCov)
	out := make([][]float64, n)
	for i := 0; i < n; i++ {
		out[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			target := 0.0
			if i == j {
				target = sampleCov[i][i]
			}
			out[i][j] = alpha*target + (1-alpha)*sampleCov[i][j]
		}
	}
	return out
}

func optimizeMinVariance(cov [][]float64, iterations int, step float64, maxWeight float64, turnoverLambda float64, prevWeights []float64) []float64 {
	n := len(cov)
	w := equalWeights(n)
	if len(prevWeights) == n {
		w = make([]float64, n)
		copy(w, prevWeights)
	}
	for it := 0; it < iterations; it++ {
		grad := matVec(cov, w)
		for i := range grad {
			grad[i] *= 2
			if turnoverLambda > 0 && len(prevWeights) == n {
				grad[i] += turnoverLambda * sign(w[i]-prevWeights[i])
			}
			if math.Abs(grad[i]) > 1e6 {
				grad[i] = math.Copysign(1e6, grad[i])
			}
		}
		lr := step / math.Sqrt(float64(it+1))
		for i := 0; i < n; i++ {
			w[i] -= lr * grad[i]
		}
		w = projectToCappedSimplex(w, maxWeight)
	}
	return w
}

func optimizeMaxSharpe(mu []float64, cov [][]float64, riskFree float64, iterations int, step float64, maxWeight float64, turnoverLambda float64, prevWeights []float64) []float64 {
	n := len(mu)
	w := equalWeights(n)
	if len(prevWeights) == n {
		w = make([]float64, n)
		copy(w, prevWeights)
	}
	for it := 0; it < iterations; it++ {
		ret, vol, _ := portfolioStats(w, mu, cov, riskFree)
		if vol <= 1e-8 {
			break
		}
		excess := ret - riskFree
		cw := matVec(cov, w)
		grad := make([]float64, n)
		for i := 0; i < n; i++ {
			gradSharpe := (mu[i]*vol - excess*cw[i]/vol) / (vol * vol)
			if !isFinite(gradSharpe) {
				gradSharpe = 0
			}
			grad[i] = -gradSharpe
			if turnoverLambda > 0 && len(prevWeights) == n {
				grad[i] += turnoverLambda * sign(w[i]-prevWeights[i])
			}
			if math.Abs(grad[i]) > 1e6 {
				grad[i] = math.Copysign(1e6, grad[i])
			}
		}
		lr := step / math.Sqrt(float64(it+1))
		for i := 0; i < n; i++ {
			w[i] -= lr * grad[i]
		}
		w = projectToCappedSimplex(w, maxWeight)
	}
	return w
}

func buildEfficientFrontier(symbols []string, mu []float64, cov [][]float64, riskFree float64, points int, maxWeight float64, turnoverLambda float64, prevWeights []float64) []map[string]any {
	if points < 2 {
		points = 2
	}
	wMinRet := extremeReturnWeights(mu, maxWeight, true)
	wMaxRet := extremeReturnWeights(mu, maxWeight, false)
	muMin := dot(mu, wMinRet)
	muMax := dot(mu, wMaxRet)
	if muMax <= muMin {
		muMax = muMin + 1e-9
	}
	type frontierPoint struct {
		idx    int
		target float64
		ret    float64
		vol    float64
		sharpe float64
		w      []float64
		valid  bool
	}
	results := make([]frontierPoint, points)
	var wg sync.WaitGroup
	for i := 0; i < points; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			a := float64(i) / float64(points-1)
			target := muMin + (muMax-muMin)*a
			w := optimizeTargetReturn(mu, cov, target, 600, 0.05, 30.0, maxWeight, turnoverLambda, prevWeights)
			r, v, s := portfolioStats(w, mu, cov, riskFree)
			results[i] = frontierPoint{
				idx:    i,
				target: target,
				ret:    r,
				vol:    v,
				sharpe: s,
				w:      w,
				valid:  isFinite(r) && isFinite(v) && isFinite(s) && v > 0,
			}
		}()
	}
	wg.Wait()

	out := make([]map[string]any, 0, points)
	seen := map[string]struct{}{}
	for i := 0; i < points; i++ {
		fp := results[i]
		if !fp.valid {
			continue
		}
		k := fmt.Sprintf("%.8f|%.8f", fp.ret, fp.vol)
		if _, exists := seen[k]; exists {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, map[string]any{
			"targetReturn":   fp.target,
			"expectedReturn": fp.ret,
			"volatility":     fp.vol,
			"sharpe":         fp.sharpe,
			"weights":        vectorBySymbol(symbols, fp.w),
		})
	}
	return out
}

func optimizeTargetReturn(mu []float64, cov [][]float64, target float64, iterations int, step, penalty, maxWeight, turnoverLambda float64, prevWeights []float64) []float64 {
	n := len(mu)
	w := equalWeights(n)
	if len(prevWeights) == n {
		w = make([]float64, n)
		copy(w, prevWeights)
	}
	for it := 0; it < iterations; it++ {
		cw := matVec(cov, w)
		ret := dot(mu, w)
		grad := make([]float64, n)
		for i := 0; i < n; i++ {
			grad[i] = 2*cw[i] + 2*penalty*(ret-target)*mu[i]
			if turnoverLambda > 0 && len(prevWeights) == n {
				grad[i] += turnoverLambda * sign(w[i]-prevWeights[i])
			}
		}
		lr := step / math.Sqrt(float64(it+1))
		for i := 0; i < n; i++ {
			w[i] -= lr * grad[i]
		}
		w = projectToCappedSimplex(w, maxWeight)
	}
	return w
}

func portfolioStats(w, mu []float64, cov [][]float64, riskFree float64) (float64, float64, float64) {
	ret := dot(w, mu)
	cw := matVec(cov, w)
	variance := dot(w, cw)
	if variance < 1e-12 {
		variance = 0
	}
	vol := math.Sqrt(variance)
	sharpe := 0.0
	if vol > 0 {
		sharpe = (ret - riskFree) / vol
	}
	return ret, vol, sharpe
}

func equalWeights(n int) []float64 {
	w := make([]float64, n)
	if n == 0 {
		return w
	}
	v := 1.0 / float64(n)
	for i := range w {
		w[i] = v
	}
	return w
}

func projectToSimplex(v []float64) []float64 {
	n := len(v)
	if n == 0 {
		return v
	}
	u := make([]float64, n)
	copy(u, v)
	sort.Sort(sort.Reverse(sort.Float64Slice(u)))
	csum := 0.0
	rho := -1
	for i := 0; i < n; i++ {
		csum += u[i]
		t := (csum - 1.0) / float64(i+1)
		if u[i]-t > 0 {
			rho = i
		}
	}
	if rho < 0 {
		return equalWeights(n)
	}
	sumRho := 0.0
	for i := 0; i <= rho; i++ {
		sumRho += u[i]
	}
	theta := (sumRho - 1.0) / float64(rho+1)
	out := make([]float64, n)
	for i := 0; i < n; i++ {
		out[i] = maxFloat(v[i]-theta, 0)
	}
	return out
}

func projectToCappedSimplex(v []float64, cap float64) []float64 {
	n := len(v)
	if n == 0 {
		return v
	}
	if cap >= 1 {
		return projectToSimplex(v)
	}
	if cap <= 0 || cap*float64(n) < 1 {
		return equalWeights(n)
	}

	lo := math.Inf(1)
	hi := math.Inf(-1)
	for _, x := range v {
		if x-cap < lo {
			lo = x - cap
		}
		if x > hi {
			hi = x
		}
	}
	if !isFinite(lo) || !isFinite(hi) {
		return equalWeights(n)
	}
	for iter := 0; iter < 80; iter++ {
		mid := 0.5 * (lo + hi)
		sum := 0.0
		for _, x := range v {
			y := x - mid
			if y < 0 {
				y = 0
			}
			if y > cap {
				y = cap
			}
			sum += y
		}
		if sum > 1 {
			lo = mid
		} else {
			hi = mid
		}
	}
	lambda := 0.5 * (lo + hi)
	out := make([]float64, n)
	sum := 0.0
	for i, x := range v {
		y := x - lambda
		if y < 0 {
			y = 0
		}
		if y > cap {
			y = cap
		}
		out[i] = y
		sum += y
	}
	if sum <= 0 {
		return equalWeights(n)
	}
	for i := range out {
		out[i] /= sum
	}
	return out
}

func vectorBySymbol(symbols []string, values []float64) map[string]float64 {
	out := make(map[string]float64, len(symbols))
	for i, s := range symbols {
		if i < len(values) {
			out[s] = values[i]
		}
	}
	return out
}

func dot(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	out := 0.0
	for i := 0; i < n; i++ {
		out += a[i] * b[i]
	}
	return out
}

func matVec(m [][]float64, v []float64) []float64 {
	out := make([]float64, len(m))
	for i := 0; i < len(m); i++ {
		out[i] = dot(m[i], v)
	}
	return out
}

func riskContributions(w []float64, cov [][]float64) []float64 {
	rc := make([]float64, len(w))
	cw := matVec(cov, w)
	variance := dot(w, cw)
	if variance <= 0 {
		return rc
	}
	for i := range w {
		rc[i] = (w[i] * cw[i]) / variance
	}
	return rc
}

func turnover(newW, oldW []float64) float64 {
	n := len(newW)
	if len(oldW) < n {
		n = len(oldW)
	}
	out := 0.0
	for i := 0; i < n; i++ {
		out += math.Abs(newW[i] - oldW[i])
	}
	return out
}

func diversificationRatio(w []float64, cov [][]float64) float64 {
	if len(w) == 0 || len(cov) == 0 {
		return 0
	}
	sigma := make([]float64, len(w))
	for i := range w {
		if i < len(cov) && i < len(cov[i]) {
			sigma[i] = math.Sqrt(maxFloat(cov[i][i], 0))
		}
	}
	numerator := dot(w, sigma)
	_, vol, _ := portfolioStats(w, nil, cov, 0)
	if vol <= 0 {
		return 0
	}
	return numerator / vol
}

func herfindahlIndex(w []float64) float64 {
	out := 0.0
	for _, wi := range w {
		out += wi * wi
	}
	return out
}

func sign(v float64) float64 {
	if v > 0 {
		return 1
	}
	if v < 0 {
		return -1
	}
	return 0
}

func parsePrevWeights(raw string, n int, maxWeight float64) ([]float64, bool, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false, nil
	}
	parts := strings.Split(s, ",")
	if len(parts) != n {
		return nil, false, fmt.Errorf("prev_weights must have %d entries", n)
	}
	w := make([]float64, n)
	sum := 0.0
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return nil, false, fmt.Errorf("invalid prev_weights value: %s", strings.TrimSpace(p))
		}
		if v < 0 {
			return nil, false, fmt.Errorf("prev_weights must be non-negative")
		}
		w[i] = v
		sum += v
	}
	if sum <= 0 {
		return nil, false, errors.New("prev_weights sum must be > 0")
	}
	for i := range w {
		w[i] /= sum
	}
	w = projectToCappedSimplex(w, maxWeight)
	return w, true, nil
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func parseBacktestWeights(raw string, n int) ([]float64, bool, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false, nil
	}
	parts := strings.Split(s, ",")
	if len(parts) != n {
		return nil, false, fmt.Errorf("weights must have %d entries", n)
	}
	w := make([]float64, n)
	sum := 0.0
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || v < 0 {
			return nil, false, fmt.Errorf("invalid weight: %s", strings.TrimSpace(p))
		}
		w[i] = v
		sum += v
	}
	if sum <= 0 {
		return nil, false, errors.New("weights sum must be > 0")
	}
	for i := range w {
		w[i] /= sum
	}
	return w, true, nil
}

func resolveBacktestRebalance(raw string) (string, error) {
	r := strings.ToLower(strings.TrimSpace(raw))
	switch r {
	case "", "monthly":
		return "monthly", nil
	case "daily", "weekly", "quarterly":
		return r, nil
	default:
		return "", errors.New("invalid rebalance; use daily, weekly, monthly, or quarterly")
	}
}

func shouldRebalanceOnDate(prevDate, curDate, rebalance string) bool {
	if prevDate == "" || curDate == "" || rebalance == "daily" {
		return true
	}
	prev, err1 := time.Parse("2006-01-02", prevDate)
	cur, err2 := time.Parse("2006-01-02", curDate)
	if err1 != nil || err2 != nil {
		return true
	}
	switch rebalance {
	case "weekly":
		pYear, pWeek := prev.ISOWeek()
		cYear, cWeek := cur.ISOWeek()
		return pYear != cYear || pWeek != cWeek
	case "quarterly":
		pq := (int(prev.Month())-1)/3 + 1
		cq := (int(cur.Month())-1)/3 + 1
		return prev.Year() != cur.Year() || pq != cq
	default:
		return prev.Year() != cur.Year() || prev.Month() != cur.Month()
	}
}

func annualizedVolatility(returns []float64, periodsPerYear float64) float64 {
	if len(returns) < 2 {
		return 0
	}
	m := 0.0
	for _, r := range returns {
		m += r
	}
	m /= float64(len(returns))
	variance := 0.0
	for _, r := range returns {
		d := r - m
		variance += d * d
	}
	variance /= float64(len(returns) - 1)
	if variance < 1e-12 {
		return 0
	}
	return math.Sqrt(variance) * math.Sqrt(periodsPerYear)
}

func annualizedSortino(returns []float64, riskFreeRate, periodsPerYear float64) float64 {
	if len(returns) < 2 || periodsPerYear <= 0 {
		return 0
	}
	rfPerPeriod := riskFreeRate / periodsPerYear
	sumExcess := 0.0
	downside := 0.0
	for _, r := range returns {
		excess := r - rfPerPeriod
		sumExcess += excess
		if excess < 0 {
			downside += excess * excess
		}
	}
	meanExcessAnnual := (sumExcess / float64(len(returns))) * periodsPerYear
	downsideDev := math.Sqrt(downside / float64(len(returns)-1))
	downsideAnnual := downsideDev * math.Sqrt(periodsPerYear)
	if downsideAnnual <= 0 {
		return 0
	}
	return meanExcessAnnual / downsideAnnual
}

func conditionCovarianceDiagonal(cov [][]float64, minDiag float64) {
	if len(cov) == 0 {
		return
	}
	if minDiag <= 0 {
		minDiag = 1e-6
	}
	for i := range cov {
		if i >= len(cov[i]) || !isFinite(cov[i][i]) || cov[i][i] <= 1e-12 {
			cov[i][i] = minDiag
		}
	}
}

func clampVectorAbs(values []float64, limit float64) {
	if limit <= 0 {
		return
	}
	for i := range values {
		if math.Abs(values[i]) > limit {
			values[i] = math.Copysign(limit, values[i])
		}
	}
}

func extremeReturnWeights(mu []float64, maxWeight float64, ascending bool) []float64 {
	n := len(mu)
	w := make([]float64, n)
	if n == 0 {
		return w
	}
	if maxWeight <= 0 || maxWeight*float64(n) < 1 {
		return equalWeights(n)
	}
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(i, j int) bool {
		if ascending {
			return mu[idx[i]] < mu[idx[j]]
		}
		return mu[idx[i]] > mu[idx[j]]
	})
	remaining := 1.0
	for _, id := range idx {
		if remaining <= 0 {
			break
		}
		alloc := maxWeight
		if alloc > remaining {
			alloc = remaining
		}
		w[id] = alloc
		remaining -= alloc
	}
	if remaining > 1e-12 {
		return equalWeights(n)
	}
	return w
}

func computeMaxDrawdownFromReturns(returns []float64) float64 {
	equity := 1.0
	peak := 1.0
	maxDD := 0.0
	for _, r := range returns {
		equity *= (1 + r)
		if equity > peak {
			peak = equity
		}
		if peak <= 0 {
			continue
		}
		dd := (peak - equity) / peak
		if dd > maxDD {
			maxDD = dd
		}
	}
	return maxDD
}

func normalizePortfolioAssets(raw string) []portfolioAsset {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]portfolioAsset, 0, len(parts))
	for _, p := range parts {
		asset, ok := parsePortfolioAsset(p)
		if !ok {
			continue
		}
		s := asset.Label
		if s == "" || !isSafePortfolioSymbol(asset.Symbol) || !isSafePortfolioSymbol(asset.Exchange) {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, asset)
	}
	return out
}

func parsePortfolioAsset(raw string) (portfolioAsset, bool) {
	token := strings.ToUpper(strings.TrimSpace(raw))
	if token == "" {
		return portfolioAsset{}, false
	}
	exchange := "NASDAQ"
	symbol := token
	if idx := strings.Index(token, ":"); idx > 0 && idx < len(token)-1 {
		exchange = strings.TrimSpace(token[:idx])
		symbol = strings.TrimSpace(token[idx+1:])
	}
	if exchange == "" || symbol == "" || !isSafePortfolioSymbol(exchange) || !isSafePortfolioSymbol(symbol) {
		return portfolioAsset{}, false
	}
	return portfolioAsset{
		Exchange: exchange,
		Symbol:   symbol,
		Label:    portfolioAssetLabel(exchange, symbol),
	}, true
}

func portfolioAssetLabel(exchange, symbol string) string {
	return strings.ToUpper(strings.TrimSpace(exchange)) + ":" + strings.ToUpper(strings.TrimSpace(symbol))
}

func assetLabels(assets []portfolioAsset) []string {
	out := make([]string, 0, len(assets))
	for _, a := range assets {
		out = append(out, a.Label)
	}
	return out
}

func isSafePortfolioSymbol(s string) bool {
	for _, r := range s {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

func normalizeStrategyIDs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		id := strings.ToLower(strings.TrimSpace(p))
		if id == "" || !isSafeStrategyID(id) {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func isSafeStrategyID(s string) bool {
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' {
			continue
		}
		return false
	}
	return strings.TrimSpace(s) != ""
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

func resolvePortfolioPeriod(raw string) (time.Time, string) {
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

func buildPortfolioAssetTupleParams(assets []portfolioAsset) (string, map[string]string) {
	predicates := make([]string, 0, len(assets))
	params := make(map[string]string, len(assets)*2)
	for i, a := range assets {
		ek := fmt.Sprintf("ex%d", i)
		sk := fmt.Sprintf("sym%d", i)
		predicates = append(predicates, fmt.Sprintf("({%s:String}, {%s:String})", ek, sk))
		params[ek] = a.Exchange
		params[sk] = a.Symbol
	}
	return strings.Join(predicates, ", "), params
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
