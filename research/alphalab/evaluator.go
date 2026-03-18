package alphalab

import (
	"context"
	"fmt"
	backtestengine "marketlens/data/engines/backtest"
	"math"
	"sort"
	"strings"
)

type StrategyReturnPoint struct {
	Date   string
	Return float64
}

type StrategyEvalResult struct {
	Candidate    StrategyCandidate
	EffectiveModel string
	EffectiveFactor string
	Sharpe       float64
	MaxDrawdown  float64
	WinRate      float64
	AnnualReturn float64
	Volatility   float64
	ResearchScore float64
	WindowCount   int
	TrainSharpe   float64
	TestSharpeStd float64
	ReturnSeries  []StrategyReturnPoint
	Error        string
}

func (l *AlphaLab) evaluateCandidate(ctx context.Context, req RunRequest, c StrategyCandidate) StrategyEvalResult {
	source, model, factor, featureName, roeW, emW, peW := resolveCandidateForBacktest(c)
	btReq := backtestengine.BacktestRequest{
		Source:     source,
		Factor:     factor,
		FeatureName: featureName,
		Model:      model,
		ROEWeight:  roeW,
		EMWeight:   emW,
		PEWeight:   peW,
		Top:        req.Top,
		Weighting:  "factor",
		Neutralize: req.Neutralize,
		Rebalance:  req.Rebalance,
		Period:     req.Period,
		StartDate:  req.StartDate,
		EndDate:    req.EndDate,
		Exchange:   req.Exchange,
		Currency:   req.Currency,
	}
	if req.WalkForward {
		return l.evaluateCandidateWalkForward(ctx, req, c, btReq)
	}
	out, err := l.backtest.Run(ctx, btReq)
	if err != nil {
		return StrategyEvalResult{
			Candidate: c,
			EffectiveModel: model,
			EffectiveFactor: effectiveFactorForResult(source, factor, featureName),
			Error:     err.Error(),
		}
	}
	sharpe := asFloat(out["sharpe"])
	maxDD := asFloat(out["maxDrawdown"])
	winRate := asFloat(out["winRate"])
	annualReturn := asFloat(out["annualReturn"])
	volatility := asFloat(out["volatility"])
	// Higher is better. Drawdown is treated as a positive loss magnitude.
	researchScore := (0.5 * sharpe) - (0.3 * maxDD) + (0.2 * winRate)
	return StrategyEvalResult{
		Candidate:     c,
		EffectiveModel: model,
		EffectiveFactor: effectiveFactorForResult(source, factor, featureName),
		Sharpe:        sharpe,
		MaxDrawdown:   maxDD,
		WinRate:       winRate,
		AnnualReturn:  annualReturn,
		Volatility:    volatility,
		ResearchScore: researchScore,
		WindowCount:   1,
		ReturnSeries:  extractBacktestReturnSeries(out),
	}
}

func resolveCandidateForBacktest(c StrategyCandidate) (source, model, factor, featureName string, roeW, emW, peW float64) {
	source = strings.ToLower(strings.TrimSpace(c.Source))
	if source == "feature" {
		featureName = strings.TrimSpace(c.FeatureName)
		if featureName != "" {
			return source, "", "", featureName, 0, 0, 0
		}
	}
	source = "factor"
	model = strings.TrimSpace(c.Model)
	factor = strings.TrimSpace(c.Factor)
	roeW = c.ROEW
	emW = c.EMW
	peW = c.PEW

	// Weighted/single-factor candidates can run with explicit model/factor/weights.
	if model != "" || factor != "" || roeW != 0 || emW != 0 || peW != 0 {
		return source, model, factor, featureName, roeW, emW, peW
	}

	// Safety fallback for incomplete candidates.
	return source, "quality_value", "", featureName, 0, 0, 0
}

func effectiveFactorForResult(source, factor, featureName string) string {
	if strings.EqualFold(strings.TrimSpace(source), "feature") {
		return strings.TrimSpace(featureName)
	}
	return strings.TrimSpace(factor)
}

func (l *AlphaLab) evaluateCandidateWalkForward(ctx context.Context, req RunRequest, c StrategyCandidate, base backtestengine.BacktestRequest) StrategyEvalResult {
	windows, err := buildWalkForwardWindows(req)
	if err != nil {
		return StrategyEvalResult{Candidate: c, EffectiveModel: base.Model, EffectiveFactor: effectiveFactorForResult(base.Source, base.Factor, base.FeatureName), Error: err.Error()}
	}
	if len(windows) == 0 {
		return StrategyEvalResult{Candidate: c, EffectiveModel: base.Model, EffectiveFactor: effectiveFactorForResult(base.Source, base.Factor, base.FeatureName), Error: "walk-forward produced no windows"}
	}
	trainSharpes := make([]float64, 0, len(windows))
	testSharpes := make([]float64, 0, len(windows))
	testDrawdowns := make([]float64, 0, len(windows))
	testWinRates := make([]float64, 0, len(windows))
	testAnnualReturns := make([]float64, 0, len(windows))
	testVols := make([]float64, 0, len(windows))
	returnSums := make(map[string]float64)
	returnCounts := make(map[string]int)
	for _, w := range windows {
		trainReq := base
		trainReq.StartDate = w.TrainStart
		trainReq.EndDate = w.TrainEnd
		trainOut, trainErr := l.backtest.Run(ctx, trainReq)
		if trainErr != nil {
			continue
		}
		testReq := base
		testReq.StartDate = w.TestStart
		testReq.EndDate = w.TestEnd
		testOut, testErr := l.backtest.Run(ctx, testReq)
		if testErr != nil {
			continue
		}
		trainSharpes = append(trainSharpes, asFloat(trainOut["sharpe"]))
		testSharpes = append(testSharpes, asFloat(testOut["sharpe"]))
		testDrawdowns = append(testDrawdowns, asFloat(testOut["maxDrawdown"]))
		testWinRates = append(testWinRates, asFloat(testOut["winRate"]))
		testAnnualReturns = append(testAnnualReturns, asFloat(testOut["annualReturn"]))
		testVols = append(testVols, asFloat(testOut["volatility"]))
		for _, p := range extractBacktestReturnSeries(testOut) {
			returnSums[p.Date] += p.Return
			returnCounts[p.Date]++
		}
	}
	if len(testSharpes) == 0 {
		return StrategyEvalResult{Candidate: c, EffectiveModel: base.Model, EffectiveFactor: effectiveFactorForResult(base.Source, base.Factor, base.FeatureName), Error: "walk-forward evaluation failed for all windows"}
	}
	avgSharpe := avg(testSharpes)
	avgDrawdown := avg(testDrawdowns)
	avgWinRate := avg(testWinRates)
	avgAnnual := avg(testAnnualReturns)
	avgVol := avg(testVols)
	trainSharpe := avg(trainSharpes)
	sharpeStd := stddev(testSharpes)
	// Add small stability penalty for highly unstable OOS sharpe.
	researchScore := (0.5 * avgSharpe) - (0.3 * avgDrawdown) + (0.2 * avgWinRate) - (0.05 * sharpeStd)
	return StrategyEvalResult{
		Candidate:     c,
		EffectiveModel: base.Model,
		EffectiveFactor: effectiveFactorForResult(base.Source, base.Factor, base.FeatureName),
		Sharpe:        avgSharpe,
		MaxDrawdown:   avgDrawdown,
		WinRate:       avgWinRate,
		AnnualReturn:  avgAnnual,
		Volatility:    avgVol,
		ResearchScore: researchScore,
		WindowCount:   len(testSharpes),
		TrainSharpe:   trainSharpe,
		TestSharpeStd: sharpeStd,
		ReturnSeries:  averageReturnSeries(returnSums, returnCounts),
	}
}

func extractBacktestReturnSeries(out map[string]any) []StrategyReturnPoint {
	raw, ok := out["returns"]
	if !ok || raw == nil {
		return nil
	}
	points := make([]StrategyReturnPoint, 0, 64)
	switch items := raw.(type) {
	case []map[string]any:
		points = make([]StrategyReturnPoint, 0, len(items))
		for _, row := range items {
			date := strings.TrimSpace(asStringValue(row["date"]))
			if date == "" {
				continue
			}
			points = append(points, StrategyReturnPoint{
				Date:   date,
				Return: asFloat(row["return"]),
			})
		}
	case []any:
		points = make([]StrategyReturnPoint, 0, len(items))
		for _, it := range items {
			row, ok := it.(map[string]any)
			if !ok {
				continue
			}
			date := strings.TrimSpace(asStringValue(row["date"]))
			if date == "" {
				continue
			}
			points = append(points, StrategyReturnPoint{
				Date:   date,
				Return: asFloat(row["return"]),
			})
		}
	default:
		return nil
	}
	sort.Slice(points, func(i, j int) bool {
		return points[i].Date < points[j].Date
	})
	return points
}

func averageReturnSeries(sums map[string]float64, counts map[string]int) []StrategyReturnPoint {
	if len(sums) == 0 || len(counts) == 0 {
		return nil
	}
	points := make([]StrategyReturnPoint, 0, len(sums))
	for date, sum := range sums {
		c := counts[date]
		if c <= 0 {
			continue
		}
		points = append(points, StrategyReturnPoint{
			Date:   date,
			Return: sum / float64(c),
		})
	}
	sort.Slice(points, func(i, j int) bool {
		return points[i].Date < points[j].Date
	})
	return points
}

func avg(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func stddev(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}
	m := avg(values)
	ss := 0.0
	for _, v := range values {
		d := v - m
		ss += d * d
	}
	return math.Sqrt(ss / float64(len(values)-1))
}

func asFloat(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case string:
		f := strings.TrimSpace(x)
		if f == "" {
			return 0
		}
		var out float64
		_, _ = fmt.Sscanf(f, "%f", &out)
		return out
	default:
		return 0
	}
}

func asStringValue(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", v))
	}
}
