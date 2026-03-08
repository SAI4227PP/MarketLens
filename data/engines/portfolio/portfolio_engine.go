package portfolioengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type PortfolioEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type PortfolioEngine struct {
	cfg    PortfolioEngineConfig
	client *http.Client
}

func NewPortfolioEngineWithConfig(cfg PortfolioEngineConfig) *PortfolioEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "finnhub_market"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 15 * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &PortfolioEngine{
		cfg: cfg,
		client: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: transport,
		},
	}
}

func (p *PortfolioEngine) Optimize(ctx context.Context, rawSymbols, period string, riskFreeRate float64, frontierPoints int, shrinkageAlpha float64, maxWeight float64) (map[string]any, error) {
	symbols := normalizePortfolioSymbols(rawSymbols)
	if len(symbols) < 2 {
		return nil, errors.New("at least two symbols are required")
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
	fromDate, resolvedPeriod := resolvePortfolioPeriod(period)
	rows, err := p.queryDailyReturns(ctx, symbols, fromDate)
	if err != nil {
		return nil, err
	}
	matrix, dates := buildReturnMatrix(rows, symbols)
	if len(matrix) < 20 {
		return nil, fmt.Errorf("insufficient aligned return rows: %d", len(matrix))
	}

	mu := meanVector(matrix, 252.0)
	sampleCov := covarianceMatrix(matrix, 252.0)
	cov := shrinkCovariance(sampleCov, shrinkageAlpha)
	corr := correlationFromCovariance(cov)

	wMinVar := optimizeMinVariance(cov, 600, 0.05, maxWeight)
	retMinVar, volMinVar, sharpeMinVar := portfolioStats(wMinVar, mu, cov, riskFreeRate)

	wMaxSharpe := optimizeMaxSharpe(mu, cov, riskFreeRate, 1000, 0.03, maxWeight)
	retMaxSharpe, volMaxSharpe, sharpeMaxSharpe := portfolioStats(wMaxSharpe, mu, cov, riskFreeRate)

	frontier := buildEfficientFrontier(mu, cov, riskFreeRate, frontierPoints, maxWeight)

	return map[string]any{
		"source":            "clickhouse",
		"period":            resolvedPeriod,
		"fromDate":          fromDate.Format("2006-01-02"),
		"symbols":           symbols,
		"count":             len(symbols),
		"observations":      len(matrix),
		"dateRange":         map[string]any{"start": dates[0], "end": dates[len(dates)-1]},
		"riskFreeRate":      riskFreeRate,
		"shrinkageAlpha":    shrinkageAlpha,
		"constraints": map[string]any{
			"maxWeight": maxWeight,
		},
		"expectedReturns":   vectorBySymbol(symbols, mu),
		"covarianceMatrix":  cov,
		"sampleCovarianceMatrix": sampleCov,
		"correlationMatrix": corr,
		"maxSharpe": map[string]any{
			"expectedReturn": retMaxSharpe,
			"volatility":     volMaxSharpe,
			"sharpe":         sharpeMaxSharpe,
			"weights":        vectorBySymbol(symbols, wMaxSharpe),
		},
		"minVariance": map[string]any{
			"expectedReturn": retMinVar,
			"volatility":     volMinVar,
			"sharpe":         sharpeMinVar,
			"weights":        vectorBySymbol(symbols, wMinVar),
		},
		"frontier": frontier,
	}, nil
}

func (p *PortfolioEngine) queryDailyReturns(ctx context.Context, symbols []string, fromDate time.Time) ([]map[string]any, error) {
	symbolExpr, symbolParams := buildPortfolioSymbolParams(symbols)
	params := map[string]string{
		"from_date": fromDate.Format("2006-01-02"),
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	query := fmt.Sprintf(`SELECT
toString(d) AS date,
symbol,
r AS ret
FROM %s.daily_returns
PREWHERE symbol IN (%s)
WHERE d >= {from_date:Date}
AND isFinite(r)
ORDER BY d ASC, symbol ASC
FORMAT JSONEachRow`, p.cfg.ClickHouseDatabase, symbolExpr)
	return p.clickhouseQueryJSONEachRow(ctx, query, params, 120000)
}

func buildReturnMatrix(rows []map[string]any, symbols []string) ([][]float64, []string) {
	byDate := map[string]map[string]float64{}
	for _, row := range rows {
		d := asString(row["date"])
		s := asString(row["symbol"])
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
	sortStrings(dates)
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
	trace := 0.0
	for i := 0; i < n; i++ {
		trace += sampleCov[i][i]
	}
	avgVar := 0.0
	if n > 0 {
		avgVar = trace / float64(n)
	}
	out := make([][]float64, n)
	for i := 0; i < n; i++ {
		out[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			target := 0.0
			if i == j {
				target = avgVar
			}
			out[i][j] = alpha*target + (1-alpha)*sampleCov[i][j]
		}
	}
	return out
}

func optimizeMinVariance(cov [][]float64, iterations int, step float64, maxWeight float64) []float64 {
	n := len(cov)
	w := equalWeights(n)
	for it := 0; it < iterations; it++ {
		grad := matVec(cov, w)
		for i := range grad {
			grad[i] *= 2
		}
		for i := 0; i < n; i++ {
			w[i] -= step * grad[i]
		}
		w = projectToCappedSimplex(w, maxWeight)
	}
	return w
}

func optimizeMaxSharpe(mu []float64, cov [][]float64, riskFree float64, iterations int, step float64, maxWeight float64) []float64 {
	n := len(mu)
	w := equalWeights(n)
	for it := 0; it < iterations; it++ {
		ret, vol, _ := portfolioStats(w, mu, cov, riskFree)
		if vol <= 1e-12 {
			break
		}
		excess := ret - riskFree
		cw := matVec(cov, w)
		grad := make([]float64, n)
		vol3 := vol * vol * vol
		for i := 0; i < n; i++ {
			grad[i] = (mu[i]*vol - excess*cw[i]/vol) / (vol * vol)
			if !isFinite(grad[i]) {
				grad[i] = 0
			}
			if math.Abs(grad[i]) > 1e6 {
				grad[i] = math.Copysign(1e6, grad[i])
			}
			if !isFinite(vol3) || vol3 <= 0 {
				continue
			}
		}
		lr := step / math.Sqrt(float64(it+1))
		for i := 0; i < n; i++ {
			w[i] += lr * grad[i]
		}
		w = projectToCappedSimplex(w, maxWeight)
	}
	return w
}

func buildEfficientFrontier(mu []float64, cov [][]float64, riskFree float64, points int, maxWeight float64) []map[string]any {
	if points < 2 {
		points = 2
	}
	muMin := mu[0]
	muMax := mu[0]
	for _, v := range mu {
		if v < muMin {
			muMin = v
		}
		if v > muMax {
			muMax = v
		}
	}
	if muMax <= muMin {
		muMax = muMin + 1e-9
	}
	out := make([]map[string]any, 0, points)
	for i := 0; i < points; i++ {
		a := float64(i) / float64(points-1)
		target := muMin + (muMax-muMin)*a
		w := optimizeTargetReturn(mu, cov, target, 600, 0.05, 30.0, maxWeight)
		r, v, s := portfolioStats(w, mu, cov, riskFree)
		out = append(out, map[string]any{
			"targetReturn":   target,
			"expectedReturn": r,
			"volatility":     v,
			"sharpe":         s,
		})
	}
	return out
}

func optimizeTargetReturn(mu []float64, cov [][]float64, target float64, iterations int, step, penalty, maxWeight float64) []float64 {
	n := len(mu)
	w := equalWeights(n)
	for it := 0; it < iterations; it++ {
		cw := matVec(cov, w)
		ret := dot(mu, w)
		grad := make([]float64, n)
		for i := 0; i < n; i++ {
			grad[i] = 2*cw[i] + 2*penalty*(ret-target)*mu[i]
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
	if variance < 0 {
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
	sortFloat64Desc(u)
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

func sortStrings(values []string) {
	sort.Strings(values)
}

func sortFloat64Desc(values []float64) {
	sort.Sort(sort.Reverse(sort.Float64Slice(values)))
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

func normalizePortfolioSymbols(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := map[string]struct{}{}
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		s := strings.ToUpper(strings.TrimSpace(p))
		if s == "" || !isSafePortfolioSymbol(s) {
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

func isSafePortfolioSymbol(s string) bool {
	for _, r := range s {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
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

func buildPortfolioSymbolParams(symbols []string) (string, map[string]string) {
	predicates := make([]string, 0, len(symbols))
	params := make(map[string]string, len(symbols))
	for i, sym := range symbols {
		k := fmt.Sprintf("sym%d", i)
		predicates = append(predicates, fmt.Sprintf("{%s:String}", k))
		params[k] = sym
	}
	return strings.Join(predicates, ", "), params
}

func (p *PortfolioEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(p.cfg.ClickHouseEndpoint, "/")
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
	resp, err := p.client.Do(req)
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
