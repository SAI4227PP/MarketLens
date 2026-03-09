package riskengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"marketlens/data/storage"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

type RiskEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type RiskEngine struct {
	cfg         RiskEngineConfig
	queryClient *storage.ClickHouseQueryClient
}

type riskAsset struct {
	Exchange string
	Symbol   string
	Label    string
}

type RiskLimits struct {
	MaxVaR            float64
	MaxDrawdown       float64
	MaxBeta           float64
	MaxSectorExposure float64
	MaxPositionSize   float64
}

func NewRiskEngineWithConfig(cfg RiskEngineConfig) *RiskEngine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		15*time.Second,
	)
	return &RiskEngine{
		cfg: cfg,
		queryClient: storage.NewClickHouseQueryClient(storage.ClickHouseQueryClientConfig{
			Endpoint:            cfg.ClickHouseEndpoint,
			RequestTimeout:      cfg.RequestTimeout,
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
		}),
	}
}

// Risk is kept for backward compatibility and preserves the legacy response shape.
func (r *RiskEngine) Risk(ctx context.Context, rawSymbols, source, rawWeights, benchmark, period string, confidence float64) (map[string]any, error) {
	return nil, errors.New("Risk() is deprecated; use RiskWithLimits with risk limit parameters")
}

func (r *RiskEngine) RiskWithLimits(
	ctx context.Context,
	rawSymbols, source, rawWeights, benchmark, period string,
	confidence float64,
	limits RiskLimits,
) (map[string]any, error) {
	limits = normalizeRiskLimits(limits)
	if !hasAnyRiskLimit(limits) {
		return nil, errors.New("risk limits are required: provide at least one of max_var, max_drawdown, max_beta, max_sector_exposure, max_position_size")
	}
	return r.riskInternal(ctx, rawSymbols, source, rawWeights, benchmark, period, confidence, limits, true)
}

func (r *RiskEngine) riskInternal(
	ctx context.Context,
	rawSymbols, source, rawWeights, benchmark, period string,
	confidence float64,
	limits RiskLimits,
	includeRiskGuard bool,
) (map[string]any, error) {
	useStrategyReturns := strings.EqualFold(strings.TrimSpace(source), "strategy")
	sourceMode := "daily_returns"
	var symbols []string
	var assetRows []map[string]any
	var err error
	limits = normalizeRiskLimits(limits)
	if useStrategyReturns {
		symbols = normalizeRiskStrategyIDs(rawSymbols)
		if len(symbols) < 1 {
			return nil, errors.New("at least one strategy_id is required when source=strategy")
		}
		sourceMode = "strategy_returns"
	} else {
		assets := normalizeRiskAssets(rawSymbols)
		if len(assets) < 1 {
			return nil, errors.New("at least one symbol is required")
		}
		symbols = riskAssetLabels(assets)
	}
	weights, hasWeights, err := parseWeights(rawWeights, len(symbols))
	if err != nil {
		return nil, err
	}
	if !hasWeights {
		weights = equalWeights(len(symbols))
	}
	if confidence <= 0 || confidence >= 1 {
		confidence = 0.95
	}
	fromDate, resolvedPeriod := resolvePeriod(period)

	if useStrategyReturns {
		assetRows, err = r.queryStrategyReturns(ctx, symbols, fromDate)
		if err != nil {
			return nil, err
		}
	} else {
		assets := normalizeRiskAssets(rawSymbols)
		assetRows, err = r.queryReturns(ctx, assets, fromDate)
		if err != nil {
			return nil, err
		}
	}
	portfolioSeries, dateLabels := buildPortfolioReturnSeriesBySymbol(assetRows, symbols, weights)
	assetCurrency, err := detectRiskCurrencyBySymbol(assetRows, symbols)
	if err != nil {
		return nil, err
	}
	if len(portfolioSeries) < 20 {
		return nil, fmt.Errorf("insufficient portfolio return observations: %d", len(portfolioSeries))
	}

	benchByDate := map[string]float64{}
	benchCurrency := ""
	bench := strings.TrimSpace(benchmark)
	if useStrategyReturns {
		if bench != "" {
			benchID := normalizeRiskStrategyIDs(bench)
			if len(benchID) == 1 {
				bench = benchID[0]
				benchRows, bErr := r.queryStrategyReturns(ctx, []string{bench}, fromDate)
				if bErr != nil {
					return nil, bErr
				}
				for _, row := range benchRows {
					d := asString(row["date"])
					s := strings.ToLower(strings.TrimSpace(asString(row["symbol"])))
					v, ok := asFloat64(row["ret"])
					if !ok || d == "" || s != bench {
						continue
					}
					benchByDate[d] = v
				}
			} else if bench != "" {
				benchAsset, ok := parseRiskAsset(bench)
				if !ok {
					return nil, errors.New("invalid benchmark")
				}
				bench = benchAsset.Label
				benchRows, bErr := r.queryReturns(ctx, []riskAsset{benchAsset}, fromDate)
				if bErr != nil {
					return nil, bErr
				}
				benchCurrency, err = detectRiskCurrencyBySymbol(benchRows, []string{bench})
				if err != nil {
					return nil, err
				}
				for _, row := range benchRows {
					d := asString(row["date"])
					s := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
					v, ok := asFloat64(row["ret"])
					if !ok || d == "" || s != bench {
						continue
					}
					benchByDate[d] = v
				}
			}
		}
	} else {
		benchAsset, ok := parseRiskAsset(bench)
		if bench == "" {
			benchAsset, ok = parseRiskAsset("NASDAQ:SPY")
		}
		if !ok {
			return nil, errors.New("invalid benchmark")
		}
		bench = benchAsset.Label
		benchRows, bErr := r.queryReturns(ctx, []riskAsset{benchAsset}, fromDate)
		if bErr != nil {
			return nil, bErr
		}
		benchCurrency, err = detectRiskCurrencyBySymbol(benchRows, []string{bench})
		if err != nil {
			return nil, err
		}
		for _, row := range benchRows {
			d := asString(row["date"])
			s := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
			v, ok := asFloat64(row["ret"])
			if !ok || d == "" || s != bench {
				continue
			}
			benchByDate[d] = v
		}
	}
	if assetCurrency != "" && benchCurrency != "" && !strings.EqualFold(assetCurrency, benchCurrency) {
		return nil, fmt.Errorf("benchmark currency mismatch: portfolio=%s benchmark=%s", assetCurrency, benchCurrency)
	}
	portfolioAligned := make([]float64, 0, len(portfolioSeries))
	benchmarkAligned := make([]float64, 0, len(portfolioSeries))
	alignedDates := make([]string, 0, len(portfolioSeries))
	for i, d := range dateLabels {
		b, ok := benchByDate[d]
		if !ok {
			continue
		}
		portfolioAligned = append(portfolioAligned, portfolioSeries[i])
		benchmarkAligned = append(benchmarkAligned, b)
		alignedDates = append(alignedDates, d)
	}
	if len(benchByDate) == 0 {
		portfolioAligned = append(portfolioAligned[:0], portfolioSeries...)
		alignedDates = append(alignedDates[:0], dateLabels...)
	}
	if len(portfolioAligned) < 20 {
		return nil, fmt.Errorf("insufficient portfolio return observations: %d", len(portfolioAligned))
	}
	beta := 0.0
	te := 0.0
	ir := 0.0
	if len(benchmarkAligned) >= 20 {
		beta = computeBeta(portfolioAligned, benchmarkAligned)
		te = trackingError(portfolioAligned, benchmarkAligned)
		ir = informationRatio(portfolioAligned, benchmarkAligned)
	}
	maxDD := computeMaxDrawdown(portfolioAligned)
	portfolioReturn := mean(portfolioAligned) * 252
	skew := computeSkewness(portfolioAligned)
	kurt := computeExcessKurtosis(portfolioAligned)

	factorRows := []map[string]any{}
	if !useStrategyReturns {
		assets := normalizeRiskAssets(rawSymbols)
		factorRows, err = r.queryLatestFactorSnapshot(ctx, assets)
		if err != nil {
			return nil, err
		}
	}
	factorExposure := map[string]float64{}
	sectorExposure := map[string]float64{}
	factorRisk := map[string]any{
		"totalRisk":         0.0,
		"marketRisk":        0.0,
		"factorRisk":        0.0,
		"idiosyncraticRisk": 0.0,
	}
	if !useStrategyReturns {
		factorExposure, sectorExposure = computeExposures(factorRows, symbols, weights)
		factorRisk = computeFactorRiskDecomposition(assetRows, factorRows, symbols, weights, portfolioAligned, benchmarkAligned, beta, alignedDates)
	}

	var95, es95 := computeVaRExpectedShortfall(portfolioAligned, confidence)
	volAnnual := annualizedVolatility(portfolioAligned, 252)
	riskGuard := evaluateRiskGuard(
		symbols,
		weights,
		limits,
		var95,
		maxDD,
		beta,
		sectorExposure,
		factorRows,
	)

	out := map[string]any{
		"source":      "clickhouse",
		"sourceMode":  sourceMode,
		"period":      resolvedPeriod,
		"fromDate":    fromDate.Format("2006-01-02"),
		"symbols":     symbols,
		"weights":     vectorBySymbol(symbols, weights),
		"benchmark":   bench,
		"currency":    firstNonEmpty(assetCurrency, benchCurrency),
		"count":       len(portfolioAligned),
		"beta":        beta,
		"trackingError": te,
		"informationRatio": ir,
		"expectedReturn": portfolioReturn,
		"volatility":  volAnnual,
		"maxDrawdown": maxDD,
		"factorExposure": factorExposure,
		"sectorExposure": sectorExposure,
		"factorRiskDecomposition": factorRisk,
		"riskMetrics": map[string]any{
			"confidence":      confidence,
			"valueAtRisk":     var95,
			"expectedShortfall": es95,
			"skewness":         skew,
			"excessKurtosis":   kurt,
		},
	}
	if includeRiskGuard {
		out["riskLimits"] = map[string]any{
			"max_var":             limits.MaxVaR,
			"max_drawdown":        limits.MaxDrawdown,
			"max_beta":            limits.MaxBeta,
			"max_sector_exposure": limits.MaxSectorExposure,
			"max_position_size":   limits.MaxPositionSize,
		}
		out["riskGuard"] = riskGuard
	}
	return out, nil
}

func (r *RiskEngine) ResolveSymbolsFromFeature(ctx context.Context, featureName, exchange, currency string, limit int) (string, error) {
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
FORMAT JSONEachRow`, r.cfg.ClickHouseDatabase, r.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": f,
		"exchange":     ex,
		"currency":     ccy,
		"limit":        strconv.Itoa(limit),
	}
	rows, err := r.queryClient.QueryJSONEachRow(ctx, query, params, limit)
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

func (r *RiskEngine) queryReturns(ctx context.Context, assets []riskAsset, fromDate time.Time) ([]map[string]any, error) {
	symbolExpr, symbolParams := buildRiskAssetTupleParams(assets)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
	}
	for k, v := range symbolParams {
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
FORMAT JSONEachRow`, r.cfg.ClickHouseDatabase, symbolExpr)
	return r.queryClient.QueryJSONEachRow(ctx, query, params, 120000)
}

func (r *RiskEngine) queryStrategyReturns(ctx context.Context, strategyIDs []string, fromDate time.Time) ([]map[string]any, error) {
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
FORMAT JSONEachRow`, r.cfg.ClickHouseDatabase, strings.Join(parts, ", "))
	return r.queryClient.QueryJSONEachRow(ctx, query, params, 120000)
}

func (r *RiskEngine) queryLatestFactorSnapshot(ctx context.Context, assets []riskAsset) ([]map[string]any, error) {
	symbolExpr, symbolParams := buildRiskAssetTupleParams(assets)
	params := map[string]string{}
	for k, v := range symbolParams {
		params[k] = v
	}
	query := fmt.Sprintf(`SELECT
exchange,
symbol,
argMax(currency, date) AS currency,
argMax(roe, date) AS roe,
argMax(pe, date) AS pe,
argMax(pb, date) AS pb,
argMax(market_cap, date) AS market_cap,
argMax(debt_to_equity, date) AS debt_to_equity,
argMax(profit_margin, date) AS profit_margin,
argMax(revenue_growth, date) AS revenue_growth,
argMax(earnings_momentum, date) AS earnings_momentum,
argMax(sector, date) AS sector
FROM %s.factor_snapshot
PREWHERE (exchange, symbol) IN (%s)
GROUP BY exchange, symbol
FORMAT JSONEachRow`, r.cfg.ClickHouseDatabase, symbolExpr)
	return r.queryClient.QueryJSONEachRow(ctx, query, params, 1024)
}

func buildPortfolioReturnSeriesBySymbol(rows []map[string]any, symbols []string, weights []float64) ([]float64, []string) {
	byDate := map[string]map[string]float64{}
	for _, row := range rows {
		d := asString(row["date"])
		s := resolveRiskSymbolKey(row)
		v, ok := asFloat64(row["ret"])
		if !ok || d == "" || s == "" {
			continue
		}
		if _, exists := byDate[d]; !exists {
			byDate[d] = map[string]float64{}
		}
		byDate[d][s] = v
	}
	dates := make([]string, 0, len(byDate))
	for d := range byDate {
		dates = append(dates, d)
	}
	sort.Strings(dates)
	out := make([]float64, 0, len(dates))
	outDates := make([]string, 0, len(dates))
	for _, d := range dates {
		row := byDate[d]
		sum := 0.0
		ok := true
		for i, sym := range symbols {
			v, exists := row[sym]
			if !exists {
				ok = false
				break
			}
			sum += weights[i] * v
		}
		if ok {
			out = append(out, sum)
			outDates = append(outDates, d)
		}
	}
	return out, outDates
}

func resolveRiskSymbolKey(row map[string]any) string {
	exchange := strings.TrimSpace(asString(row["exchange"]))
	symbol := strings.TrimSpace(asString(row["symbol"]))
	if exchange != "" {
		return riskAssetLabel(exchange, symbol)
	}
	return strings.ToLower(symbol)
}

func computeBeta(portfolioReturns, benchmarkReturns []float64) float64 {
	n := len(portfolioReturns)
	if len(benchmarkReturns) < n {
		n = len(benchmarkReturns)
	}
	if n < 2 {
		return 0
	}
	p := portfolioReturns[:n]
	b := benchmarkReturns[:n]
	mp := mean(p)
	mb := mean(b)
	cov := 0.0
	varB := 0.0
	for i := 0; i < n; i++ {
		dp := p[i] - mp
		db := b[i] - mb
		cov += dp * db
		varB += db * db
	}
	cov /= float64(n - 1)
	varB /= float64(n - 1)
	if varB <= 1e-12 {
		return 0
	}
	return cov / varB
}

func computeExposures(rows []map[string]any, symbols []string, weights []float64) (map[string]float64, map[string]float64) {
	type snapshot struct {
		roe              float64
		pe               float64
		pb               float64
		marketCap        float64
		debtToEquity     float64
		profitMargin     float64
		revenueGrowth    float64
		earningsMomentum float64
		sector           string
	}
	bySymbol := map[string]snapshot{}
	for _, row := range rows {
		sym := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
		if sym == "" {
			continue
		}
		bySymbol[sym] = snapshot{
			roe:              asFloat64OrZero(row["roe"]),
			pe:               asFloat64OrZero(row["pe"]),
			pb:               asFloat64OrZero(row["pb"]),
			marketCap:        asFloat64OrZero(row["market_cap"]),
			debtToEquity:     asFloat64OrZero(row["debt_to_equity"]),
			profitMargin:     asFloat64OrZero(row["profit_margin"]),
			revenueGrowth:    asFloat64OrZero(row["revenue_growth"]),
			earningsMomentum: asFloat64OrZero(row["earnings_momentum"]),
			sector:           asString(row["sector"]),
		}
	}
	factors := map[string]float64{
		"roe":               0,
		"pe":                0,
		"pb":                0,
		"market_cap":        0,
		"debt_to_equity":    0,
		"profit_margin":     0,
		"revenue_growth":    0,
		"earnings_momentum": 0,
	}
	sectors := map[string]float64{}
	for i, sym := range symbols {
		w := weights[i]
		snap, ok := bySymbol[sym]
		if !ok {
			continue
		}
		factors["roe"] += w * snap.roe
		factors["pe"] += w * snap.pe
		factors["pb"] += w * snap.pb
		factors["market_cap"] += w * snap.marketCap
		factors["debt_to_equity"] += w * snap.debtToEquity
		factors["profit_margin"] += w * snap.profitMargin
		factors["revenue_growth"] += w * snap.revenueGrowth
		factors["earnings_momentum"] += w * snap.earningsMomentum
		sector := snap.sector
		if strings.TrimSpace(sector) == "" {
			sector = "unknown"
		}
		sectors[sector] += w
	}
	return factors, sectors
}

func computeVaRExpectedShortfall(returns []float64, confidence float64) (float64, float64) {
	if len(returns) < 10 {
		return 0, 0
	}
	sorted := make([]float64, len(returns))
	copy(sorted, returns)
	sort.Float64s(sorted)
	alpha := 1 - confidence
	idx := int(math.Floor(alpha * float64(len(sorted))))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	varPoint := -sorted[idx]
	tailCount := idx + 1
	if tailCount <= 0 {
		tailCount = 1
	}
	sumTail := 0.0
	for i := 0; i < tailCount; i++ {
		sumTail += sorted[i]
	}
	es := -sumTail / float64(tailCount)
	return varPoint, es
}

func trackingError(portfolioReturns, benchmarkReturns []float64) float64 {
	n := len(portfolioReturns)
	if len(benchmarkReturns) < n {
		n = len(benchmarkReturns)
	}
	if n < 2 {
		return 0
	}
	diff := make([]float64, n)
	for i := 0; i < n; i++ {
		diff[i] = portfolioReturns[i] - benchmarkReturns[i]
	}
	return annualizedVolatility(diff, 252)
}

func informationRatio(portfolioReturns, benchmarkReturns []float64) float64 {
	const periodsPerYear = 252.0
	n := len(portfolioReturns)
	if len(benchmarkReturns) < n {
		n = len(benchmarkReturns)
	}
	if n < 2 {
		return 0
	}
	diff := make([]float64, n)
	for i := 0; i < n; i++ {
		diff[i] = portfolioReturns[i] - benchmarkReturns[i]
	}
	te := annualizedVolatility(diff, periodsPerYear)
	if te == 0 {
		return 0
	}
	return (mean(diff) * periodsPerYear) / te
}

func annualizedVolatility(returns []float64, periodsPerYear float64) float64 {
	if len(returns) < 2 {
		return 0
	}
	m := mean(returns)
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

func computeMaxDrawdown(returns []float64) float64 {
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

func computeSkewness(values []float64) float64 {
	n := len(values)
	if n < 3 {
		return 0
	}
	m := mean(values)
	m2 := 0.0
	m3 := 0.0
	for _, v := range values {
		d := v - m
		d2 := d * d
		m2 += d2
		m3 += d2 * d
	}
	m2 /= float64(n - 1)
	m3 /= float64(n - 1)
	if m2 <= 1e-18 {
		return 0
	}
	return m3 / math.Pow(m2, 1.5)
}

func computeExcessKurtosis(values []float64) float64 {
	n := len(values)
	if n < 4 {
		return 0
	}
	m := mean(values)
	m2 := 0.0
	m4 := 0.0
	for _, v := range values {
		d := v - m
		d2 := d * d
		m2 += d2
		m4 += d2 * d2
	}
	m2 /= float64(n)
	m4 /= float64(n)
	if m2 <= 1e-18 {
		return 0
	}
	return (m4 / (m2 * m2)) - 3.0
}

func parseWeights(raw string, n int) ([]float64, bool, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false, nil
	}
	parts := strings.Split(s, ",")
	if len(parts) != n {
		return nil, false, fmt.Errorf("weights must have %d entries", n)
	}
	out := make([]float64, n)
	sum := 0.0
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || v < 0 {
			return nil, false, fmt.Errorf("invalid weight: %s", strings.TrimSpace(p))
		}
		out[i] = v
		sum += v
	}
	if sum <= 0 {
		return nil, false, errors.New("weights sum must be > 0")
	}
	for i := range out {
		out[i] /= sum
	}
	return out, true, nil
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := 0.0
	for _, v := range values {
		s += v
	}
	return s / float64(len(values))
}

func equalWeights(n int) []float64 {
	out := make([]float64, n)
	if n <= 0 {
		return out
	}
	v := 1.0 / float64(n)
	for i := range out {
		out[i] = v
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

func buildRiskAssetTupleParams(assets []riskAsset) (string, map[string]string) {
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

func normalizeRiskAssets(raw string) []riskAsset {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]riskAsset, 0, len(parts))
	for _, p := range parts {
		a, ok := parseRiskAsset(p)
		if !ok {
			continue
		}
		s := a.Label
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, a)
	}
	return out
}

func normalizeRiskStrategyIDs(raw string) []string {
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

func parseRiskAsset(raw string) (riskAsset, bool) {
	token := strings.ToUpper(strings.TrimSpace(raw))
	if token == "" {
		return riskAsset{}, false
	}
	exchange := "NASDAQ"
	symbol := token
	if idx := strings.Index(token, ":"); idx > 0 && idx < len(token)-1 {
		exchange = strings.TrimSpace(token[:idx])
		symbol = strings.TrimSpace(token[idx+1:])
	}
	if !isSafeSymbol(exchange) || !isSafeSymbol(symbol) {
		return riskAsset{}, false
	}
	return riskAsset{
		Exchange: exchange,
		Symbol:   symbol,
		Label:    riskAssetLabel(exchange, symbol),
	}, true
}

func riskAssetLabel(exchange, symbol string) string {
	return strings.ToUpper(strings.TrimSpace(exchange)) + ":" + strings.ToUpper(strings.TrimSpace(symbol))
}

func riskAssetLabels(assets []riskAsset) []string {
	out := make([]string, 0, len(assets))
	for _, a := range assets {
		out = append(out, a.Label)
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

func asFloat64OrZero(v any) float64 {
	f, ok := asFloat64(v)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0
	}
	return f
}

func computeFactorRiskDecomposition(
	assetRows []map[string]any,
	factorRows []map[string]any,
	symbols []string,
	weights []float64,
	portfolioAligned []float64,
	benchmarkAligned []float64,
	beta float64,
	dates []string,
) map[string]any {
	if len(portfolioAligned) < 2 || len(symbols) == 0 {
		return map[string]any{
			"marketRisk":      0.0,
			"factorRisk":      0.0,
			"idiosyncraticRisk": 0.0,
		}
	}
	assetByDate := map[string]map[string]float64{}
	for _, row := range assetRows {
		d := asString(row["date"])
		s := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
		v, ok := asFloat64(row["ret"])
		if d == "" || s == "" || !ok {
			continue
		}
		if _, exists := assetByDate[d]; !exists {
			assetByDate[d] = map[string]float64{}
		}
		assetByDate[d][s] = v
	}
	if len(dates) < 2 {
		totalVar := annualizedVariance(portfolioAligned, 252)
		marketVar := beta * beta * annualizedVariance(benchmarkAligned, 252)
		if marketVar < 0 {
			marketVar = 0
		}
		idVar := totalVar - marketVar
		if idVar < 0 {
			idVar = 0
		}
		return buildRiskDecompositionPayload(totalVar, marketVar, 0, idVar, nil)
	}
	assetMatrix := make([][]float64, 0, len(dates))
	for _, d := range dates {
		row := assetByDate[d]
		if len(row) == 0 {
			continue
		}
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
		if !ok {
			continue
		}
		assetMatrix = append(assetMatrix, vec)
	}
	if len(assetMatrix) < 2 {
		totalVar := annualizedVariance(portfolioAligned, 252)
		marketVar := beta * beta * annualizedVariance(benchmarkAligned, 252)
		if marketVar < 0 {
			marketVar = 0
		}
		idVar := totalVar - marketVar
		if idVar < 0 {
			idVar = 0
		}
		return buildRiskDecompositionPayload(totalVar, marketVar, 0, idVar, nil)
	}

	factorNames := []string{
		"roe", "pe", "pb", "market_cap", "debt_to_equity", "profit_margin", "revenue_growth", "earnings_momentum",
	}
	exposureBySymbol := map[string]map[string]float64{}
	for _, row := range factorRows {
		s := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
		if s == "" {
			continue
		}
		exposureBySymbol[s] = map[string]float64{
			"roe":               asFloat64OrZero(row["roe"]),
			"pe":                asFloat64OrZero(row["pe"]),
			"pb":                asFloat64OrZero(row["pb"]),
			"market_cap":        asFloat64OrZero(row["market_cap"]),
			"debt_to_equity":    asFloat64OrZero(row["debt_to_equity"]),
			"profit_margin":     asFloat64OrZero(row["profit_margin"]),
			"revenue_growth":    asFloat64OrZero(row["revenue_growth"]),
			"earnings_momentum": asFloat64OrZero(row["earnings_momentum"]),
		}
	}

	zByFactor := map[string][]float64{}
	for _, f := range factorNames {
		raw := make([]float64, len(symbols))
		for i, sym := range symbols {
			if exp, ok := exposureBySymbol[sym]; ok {
				raw[i] = exp[f]
			}
		}
		zByFactor[f] = zScore(raw)
	}
	factorLoadings := make([]float64, 0, len(factorNames))
	factorReturns := make([][]float64, 0, len(factorNames))
	activeFactors := make([]string, 0, len(factorNames))
	for _, f := range factorNames {
		z := zByFactor[f]
		den := sumAbs(z)
		if den <= 1e-12 {
			continue
		}
		loading := dot(weights, z)
		series := make([]float64, 0, len(assetMatrix))
		for _, row := range assetMatrix {
			if den > 1e-12 {
				series = append(series, dot(z, row)/den)
			}
		}
		factorLoadings = append(factorLoadings, loading)
		factorReturns = append(factorReturns, series)
		activeFactors = append(activeFactors, f)
	}

	totalVar := annualizedVariance(portfolioAligned, 252)
	marketVar := beta * beta * annualizedVariance(benchmarkAligned, 252)
	if marketVar < 0 {
		marketVar = 0
	}
	factorVar := 0.0
	contrib := map[string]float64{}
	if len(activeFactors) > 0 {
		cov := covarianceFromSeries(factorReturns, 252)
		if len(cov) > 0 {
			cw := matVec(cov, factorLoadings)
			factorVar = dot(factorLoadings, cw)
			if factorVar < 0 {
				factorVar = 0
			}
			if factorVar > 0 {
				for i, name := range activeFactors {
					contrib[name] = (factorLoadings[i] * cw[i]) / factorVar
				}
			}
		}
	}
	idVar := totalVar - marketVar - factorVar
	if idVar < 0 {
		idVar = 0
	}
	return buildRiskDecompositionPayload(totalVar, marketVar, factorVar, idVar, contrib)
}

func buildRiskDecompositionPayload(totalVar, marketVar, factorVar, idVar float64, factorContrib map[string]float64) map[string]any {
	totalRisk := math.Sqrt(maxFloat(totalVar, 0))
	marketRisk := math.Sqrt(maxFloat(marketVar, 0))
	factorRisk := math.Sqrt(maxFloat(factorVar, 0))
	idRisk := math.Sqrt(maxFloat(idVar, 0))
	share := func(v float64) float64 {
		if totalVar <= 0 {
			return 0
		}
		return v / totalVar
	}
	orderedContrib := make([]map[string]any, 0, len(factorContrib))
	if len(factorContrib) > 0 {
		keys := make([]string, 0, len(factorContrib))
		for k := range factorContrib {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			orderedContrib = append(orderedContrib, map[string]any{
				"factor":       k,
				"contribution": factorContrib[k],
			})
		}
	}
	return map[string]any{
		"totalRisk":         totalRisk,
		"marketRisk":        marketRisk,
		"factorRisk":        factorRisk,
		"idiosyncraticRisk": idRisk,
		"variance": map[string]float64{
			"total":         totalVar,
			"market":        marketVar,
			"factor":        factorVar,
			"idiosyncratic": idVar,
		},
		"varianceShare": map[string]float64{
			"market":        share(marketVar),
			"factor":        share(factorVar),
			"idiosyncratic": share(idVar),
		},
		"factorContribution":        factorContrib,
		"factorContributionOrdered": orderedContrib,
	}
}

func annualizedVariance(returns []float64, periodsPerYear float64) float64 {
	v := annualizedVolatility(returns, periodsPerYear)
	return v * v
}

func zScore(values []float64) []float64 {
	out := make([]float64, len(values))
	if len(values) == 0 {
		return out
	}
	m := mean(values)
	variance := 0.0
	for _, v := range values {
		d := v - m
		variance += d * d
	}
	if len(values) > 1 {
		variance /= float64(len(values) - 1)
	}
	std := math.Sqrt(variance)
	if std <= 1e-12 {
		return out
	}
	for i, v := range values {
		out[i] = (v - m) / std
	}
	return out
}

func sumAbs(values []float64) float64 {
	out := 0.0
	for _, v := range values {
		out += math.Abs(v)
	}
	return out
}

func covarianceFromSeries(series [][]float64, annualization float64) [][]float64 {
	n := len(series)
	if n == 0 {
		return nil
	}
	t := len(series[0])
	if t < 2 {
		return nil
	}
	for i := 1; i < n; i++ {
		if len(series[i]) < t {
			t = len(series[i])
		}
	}
	if t < 2 {
		return nil
	}
	means := make([]float64, n)
	for i := 0; i < n; i++ {
		sum := 0.0
		for k := 0; k < t; k++ {
			sum += series[i][k]
		}
		means[i] = sum / float64(t)
	}
	cov := make([][]float64, n)
	for i := 0; i < n; i++ {
		cov[i] = make([]float64, n)
	}
	for i := 0; i < n; i++ {
		for j := i; j < n; j++ {
			sum := 0.0
			for k := 0; k < t; k++ {
				sum += (series[i][k] - means[i]) * (series[j][k] - means[j])
			}
			v := (sum / float64(t-1)) * annualization
			cov[i][j] = v
			cov[j][i] = v
		}
	}
	return cov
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

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func detectRiskCurrencyBySymbol(rows []map[string]any, labels []string) (string, error) {
	allowed := map[string]struct{}{}
	for _, l := range labels {
		allowed[l] = struct{}{}
	}
	currencies := map[string]struct{}{}
	for _, row := range rows {
		label := resolveRiskSymbolKey(row)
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
		return "", errors.New("mixed currencies detected in risk universe; use a single currency universe")
	}
	for c := range currencies {
		return c, nil
	}
	return "", nil
}

func normalizeRiskLimits(in RiskLimits) RiskLimits {
	out := in
	clip := func(v float64) float64 {
		if !isFinite(v) || v <= 0 {
			return 0
		}
		return v
	}
	out.MaxVaR = clip(out.MaxVaR)
	out.MaxDrawdown = clip(out.MaxDrawdown)
	out.MaxBeta = clip(out.MaxBeta)
	out.MaxSectorExposure = clip(out.MaxSectorExposure)
	out.MaxPositionSize = clip(out.MaxPositionSize)
	if out.MaxSectorExposure > 1 {
		out.MaxSectorExposure = 1
	}
	if out.MaxPositionSize > 1 {
		out.MaxPositionSize = 1
	}
	return out
}

func hasAnyRiskLimit(in RiskLimits) bool {
	return in.MaxVaR > 0 || in.MaxDrawdown > 0 || in.MaxBeta > 0 || in.MaxSectorExposure > 0 || in.MaxPositionSize > 0
}

func evaluateRiskGuard(
	symbols []string,
	weights []float64,
	limits RiskLimits,
	valueAtRisk float64,
	maxDrawdown float64,
	beta float64,
	sectorExposure map[string]float64,
	factorRows []map[string]any,
) map[string]any {
	enabled := limits.MaxVaR > 0 || limits.MaxDrawdown > 0 || limits.MaxBeta > 0 || limits.MaxSectorExposure > 0 || limits.MaxPositionSize > 0
	breaches := make([]map[string]any, 0, 8)
	addBreach := func(limit string, value, threshold float64, action string) {
		severity := 0.0
		if threshold > 0 {
			severity = value/threshold - 1.0
		}
		breaches = append(breaches, map[string]any{
			"limit":     limit,
			"value":     value,
			"threshold": threshold,
			"severity":  severity,
			"action":    action,
		})
	}
	if limits.MaxVaR > 0 && valueAtRisk > limits.MaxVaR {
		addBreach("max_var", valueAtRisk, limits.MaxVaR, "de-risk")
	}
	if limits.MaxDrawdown > 0 && maxDrawdown > limits.MaxDrawdown {
		addBreach("max_drawdown", maxDrawdown, limits.MaxDrawdown, "de-risk")
	}
	if limits.MaxBeta > 0 && math.Abs(beta) > limits.MaxBeta {
		addBreach("max_beta", math.Abs(beta), limits.MaxBeta, "de-risk")
	}
	if limits.MaxSectorExposure > 0 {
		maxSector := 0.0
		maxSectorName := ""
		for sector, v := range sectorExposure {
			if v > maxSector {
				maxSector = v
				maxSectorName = sector
			}
		}
		if maxSector > limits.MaxSectorExposure {
			addBreach("max_sector_exposure", maxSector, limits.MaxSectorExposure, "rebalance_sector:"+maxSectorName)
		}
	}
	if limits.MaxPositionSize > 0 {
		maxPos := 0.0
		maxSymbol := ""
		for i, w := range weights {
			if w > maxPos {
				maxPos = w
				if i < len(symbols) {
					maxSymbol = symbols[i]
				}
			}
		}
		if maxPos > limits.MaxPositionSize {
			addBreach("max_position_size", maxPos, limits.MaxPositionSize, "cut_position:"+maxSymbol)
		}
	}
	recommendedWeights := make([]float64, len(weights))
	copy(recommendedWeights, weights)
	cashWeight := 0.0
	if enabled && len(recommendedWeights) > 0 {
		if limits.MaxPositionSize > 0 {
			recommendedWeights = applyMaxPositionSize(recommendedWeights, limits.MaxPositionSize)
		}
		if limits.MaxSectorExposure > 0 && len(factorRows) > 0 {
			recommendedWeights = applyMaxSectorExposure(symbols, recommendedWeights, limits.MaxSectorExposure, factorRows)
		}
		scale := 1.0
		if limits.MaxVaR > 0 && valueAtRisk > limits.MaxVaR && valueAtRisk > 0 {
			scale = math.Min(scale, limits.MaxVaR/valueAtRisk)
		}
		if limits.MaxDrawdown > 0 && maxDrawdown > limits.MaxDrawdown && maxDrawdown > 0 {
			scale = math.Min(scale, limits.MaxDrawdown/maxDrawdown)
		}
		if limits.MaxBeta > 0 && math.Abs(beta) > limits.MaxBeta && math.Abs(beta) > 0 {
			scale = math.Min(scale, limits.MaxBeta/math.Abs(beta))
		}
		scale = math.Max(0, math.Min(1, scale))
		if scale < 0.999 {
			for i := range recommendedWeights {
				recommendedWeights[i] *= scale
			}
		}
		cashWeight = 1.0 - sumFloatSlice(recommendedWeights)
		if cashWeight < 0 {
			cashWeight = 0
		}
	}
	action := "none"
	if len(breaches) > 0 {
		action = "rebalance"
		if hasCriticalBreach(breaches) {
			action = "de-risk"
		}
		if cashWeight > 0.25 {
			action = "halt_or_manual_review"
		}
	}
	return map[string]any{
		"enabled":             enabled,
		"breached":            len(breaches) > 0,
		"breachCount":         len(breaches),
		"breaches":            breaches,
		"recommendedAction":   action,
		"adjustedWeights":     vectorBySymbol(symbols, recommendedWeights),
		"cashWeight":          cashWeight,
		"rebalanceRequired":   len(breaches) > 0,
		"positionCutRequired": containsLimitBreach(breaches, "max_position_size"),
		"disableSuggested":    cashWeight > 0.4 || containsLimitBreach(breaches, "max_drawdown"),
	}
}

func applyMaxPositionSize(weights []float64, maxPosition float64) []float64 {
	if len(weights) == 0 || maxPosition <= 0 {
		return weights
	}
	out := make([]float64, len(weights))
	copy(out, weights)
	for i := range out {
		if out[i] > maxPosition {
			out[i] = maxPosition
		}
	}
	return out
}

func applyMaxSectorExposure(symbols []string, weights []float64, maxSector float64, factorRows []map[string]any) []float64 {
	if len(weights) == 0 || maxSector <= 0 {
		return weights
	}
	symbolSector := map[string]string{}
	for _, row := range factorRows {
		sym := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
		if sym == ":" {
			continue
		}
		sector := strings.TrimSpace(asString(row["sector"]))
		if sector == "" {
			sector = "unknown"
		}
		symbolSector[sym] = sector
	}
	sectorWeight := map[string]float64{}
	for i, sym := range symbols {
		sector := symbolSector[sym]
		if strings.TrimSpace(sector) == "" {
			sector = "unknown"
		}
		sectorWeight[sector] += weights[i]
	}
	out := make([]float64, len(weights))
	copy(out, weights)
	for i, sym := range symbols {
		sector := symbolSector[sym]
		if strings.TrimSpace(sector) == "" {
			sector = "unknown"
		}
		sw := sectorWeight[sector]
		if sw > maxSector && sw > 0 {
			scale := maxSector / sw
			out[i] *= scale
		}
	}
	return out
}

func sumFloatSlice(values []float64) float64 {
	out := 0.0
	for _, v := range values {
		out += v
	}
	return out
}

func containsLimitBreach(breaches []map[string]any, key string) bool {
	for _, b := range breaches {
		if strings.EqualFold(strings.TrimSpace(asString(b["limit"])), key) {
			return true
		}
	}
	return false
}

func hasCriticalBreach(breaches []map[string]any) bool {
	for _, b := range breaches {
		limit := strings.TrimSpace(asString(b["limit"]))
		if limit == "max_var" || limit == "max_drawdown" || limit == "max_beta" {
			return true
		}
	}
	return false
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
