package metastrategy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"marketlens/data/storage"
)

type Config struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type SelectRequest struct {
	RunID           string
	SelectN         int
	CandidatePool   int
	MaxCorrelation  float64
	LookbackDays    int
	MinSharpe       float64
	MaxDrawdown     float64
	MinCapacity     float64
}

type OptimizeRequest struct {
	RunID          string
	SelectN        int
	CandidatePool  int
	MaxCorrelation float64
	LookbackDays   int
	MinSharpe      float64
	MaxDrawdown    float64
	MinCapacity    float64
	Objective      string
	RiskFreeRate   float64
	ShrinkageAlpha float64
	MaxWeight      float64
	TurnoverLambda float64
	PrevWeights    string
	Persist        bool
	ApplyHealth    bool
}

type Engine struct {
	cfg   Config
	query *storage.ClickHouseQueryClient
}

type strategyRow struct {
	StrategyID    string
	StrategyHash  string
	StrategyName  string
	RunID         string
	Generation    int
	Sharpe        float64
	MaxDrawdown   float64
	ResearchScore float64
	AnnualReturn  float64
	Volatility    float64
	Capacity      float64
	AlphaDecay    float64
	Turnover      float64
	HealthStatus        string
	AllocationMultiplier float64
	DecayScore          float64
}

func NewWithConfig(cfg Config) *Engine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		20*time.Second,
	)
	return &Engine{
		cfg: cfg,
		query: storage.NewClickHouseQueryClient(storage.ClickHouseQueryClientConfig{
			Endpoint:            cfg.ClickHouseEndpoint,
			RequestTimeout:      cfg.RequestTimeout,
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     60 * time.Second,
		}),
	}
}

func (e *Engine) Select(ctx context.Context, req SelectRequest) (map[string]any, error) {
	if req.SelectN <= 0 {
		req.SelectN = 10
	}
	if req.SelectN > 100 {
		req.SelectN = 100
	}
	if req.CandidatePool <= 0 {
		req.CandidatePool = 200
	}
	if req.CandidatePool < req.SelectN {
		req.CandidatePool = req.SelectN
	}
	if req.CandidatePool > 5000 {
		req.CandidatePool = 5000
	}
	if req.MaxCorrelation <= 0 {
		req.MaxCorrelation = 0.75
	}
	if req.MaxCorrelation > 0.99 {
		req.MaxCorrelation = 0.99
	}
	if req.LookbackDays <= 0 {
		req.LookbackDays = 252
	}
	if req.LookbackDays > 3000 {
		req.LookbackDays = 3000
	}

	candidates, err := e.loadCandidates(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no candidate strategies found")
	}
	returnsByID, err := e.loadReturns(ctx, candidates, req.LookbackDays)
	if err != nil {
		return nil, err
	}

	selected := make([]strategyRow, 0, req.SelectN)
	for _, c := range candidates {
		if len(selected) >= req.SelectN {
			break
		}
		if strings.EqualFold(strings.TrimSpace(c.HealthStatus), "disabled") {
			continue
		}
		if c.Sharpe < req.MinSharpe {
			continue
		}
		if req.MaxDrawdown > 0 && c.MaxDrawdown > req.MaxDrawdown {
			continue
		}
		if req.MinCapacity > 0 && c.Capacity < req.MinCapacity {
			continue
		}
		if !passesCorrelationGate(c, selected, returnsByID, req.MaxCorrelation) {
			continue
		}
		selected = append(selected, c)
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("no strategies passed selection constraints")
	}

	avgCorr := averagePairwiseCorrelation(selected, returnsByID)
	outRows := make([]map[string]any, 0, len(selected))
	for _, x := range selected {
		outRows = append(outRows, map[string]any{
			"strategy_id":    x.StrategyID,
			"strategy_hash":  x.StrategyHash,
			"strategy_name":  x.StrategyName,
			"run_id":         x.RunID,
			"generation":     x.Generation,
			"research_score": x.ResearchScore,
			"sharpe":         x.Sharpe,
			"max_drawdown":   x.MaxDrawdown,
			"annual_return":  x.AnnualReturn,
			"volatility":     x.Volatility,
			"capacity":       x.Capacity,
			"alpha_decay":    x.AlphaDecay,
			"turnover":       x.Turnover,
			"health_status":  x.HealthStatus,
			"allocation_multiplier": x.AllocationMultiplier,
			"decay_score":    x.DecayScore,
		})
	}

	return map[string]any{
		"source":             "meta_strategy",
		"database":           e.cfg.ClickHouseDatabase,
		"run_id":             strings.TrimSpace(req.RunID),
		"requested":          req.SelectN,
		"candidate_pool":     len(candidates),
		"selected":           len(selected),
		"max_correlation":    req.MaxCorrelation,
		"lookback_days":      req.LookbackDays,
		"average_correlation": avgCorr,
		"rows":               outRows,
	}, nil
}

func (e *Engine) Optimize(ctx context.Context, req OptimizeRequest) (map[string]any, error) {
	selReq := SelectRequest{
		RunID:          req.RunID,
		SelectN:        req.SelectN,
		CandidatePool:  req.CandidatePool,
		MaxCorrelation: req.MaxCorrelation,
		LookbackDays:   req.LookbackDays,
		MinSharpe:      req.MinSharpe,
		MaxDrawdown:    req.MaxDrawdown,
		MinCapacity:    req.MinCapacity,
	}
	if selReq.SelectN <= 0 {
		selReq.SelectN = 10
	}
	if selReq.CandidatePool <= 0 {
		selReq.CandidatePool = 200
	}
	if selReq.MaxCorrelation <= 0 {
		selReq.MaxCorrelation = 0.75
	}
	if selReq.LookbackDays <= 0 {
		selReq.LookbackDays = 252
	}
	objective := strings.ToLower(strings.TrimSpace(req.Objective))
	if objective == "" {
		objective = "max_sharpe"
	}
	if objective != "max_sharpe" && objective != "min_variance" {
		return nil, fmt.Errorf("invalid objective: %s", req.Objective)
	}
	if req.ShrinkageAlpha < 0 || req.ShrinkageAlpha > 1 {
		req.ShrinkageAlpha = 0.10
	}
	if req.MaxWeight <= 0 || req.MaxWeight > 1 {
		req.MaxWeight = 1.0
	}
	if req.TurnoverLambda < 0 {
		req.TurnoverLambda = 0
	}

	candidates, err := e.loadCandidates(ctx, selReq)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no candidate strategies found")
	}
	returnsByID, err := e.loadReturns(ctx, candidates, selReq.LookbackDays)
	if err != nil {
		return nil, err
	}
	selected := make([]strategyRow, 0, selReq.SelectN)
	for _, c := range candidates {
		if len(selected) >= selReq.SelectN {
			break
		}
		if strings.EqualFold(strings.TrimSpace(c.HealthStatus), "disabled") {
			continue
		}
		if c.Sharpe < selReq.MinSharpe {
			continue
		}
		if selReq.MaxDrawdown > 0 && c.MaxDrawdown > selReq.MaxDrawdown {
			continue
		}
		if selReq.MinCapacity > 0 && c.Capacity < selReq.MinCapacity {
			continue
		}
		if !passesCorrelationGate(c, selected, returnsByID, selReq.MaxCorrelation) {
			continue
		}
		selected = append(selected, c)
	}
	if len(selected) < 2 {
		return nil, fmt.Errorf("at least two strategies are required for ensemble optimization")
	}
	if req.MaxWeight*float64(len(selected)) < 1.0 {
		return nil, fmt.Errorf("max_weight %.4f is infeasible for %d selected strategies", req.MaxWeight, len(selected))
	}

	ids := make([]string, 0, len(selected))
	for _, s := range selected {
		ids = append(ids, s.StrategyID)
	}
	matrix, dates := buildAlignedReturnMatrix(returnsByID, ids)
	if len(matrix) < 20 {
		return nil, fmt.Errorf("insufficient aligned return rows: %d", len(matrix))
	}
	mu := annualizedMeanVector(matrix, 252.0)
	covSample := annualizedCovariance(matrix, 252.0)
	cov := shrinkCov(covSample, req.ShrinkageAlpha)
	ensureDiag(cov, 1e-6)
	corr := correlationFromCov(cov)

	prev, hasPrev, err := parsePrevWeights(req.PrevWeights, len(ids), req.MaxWeight)
	if err != nil {
		return nil, err
	}
	if !hasPrev {
		prev = equalWeights(len(ids))
	}
	var weights []float64
	switch objective {
	case "min_variance":
		weights = optimizeMinVariancePGD(cov, 700, 0.05, req.MaxWeight, req.TurnoverLambda, prev)
	default:
		weights = optimizeMaxSharpePGD(mu, cov, req.RiskFreeRate, 1000, 0.03, req.MaxWeight, req.TurnoverLambda, prev)
	}
	selectedByID := make(map[string]strategyRow, len(selected))
	for _, x := range selected {
		selectedByID[x.StrategyID] = x
	}
	effectiveWeights := make([]float64, len(weights))
	copy(effectiveWeights, weights)
	healthOverlay := make([]map[string]any, 0, len(ids))
	disabledStrategies := make([]string, 0, len(ids))
	cashWeight := 0.0
	if req.ApplyHealth {
		for i, id := range ids {
			s, ok := selectedByID[id]
			multiplier := 1.0
			status := "unknown"
			decayScore := 0.0
			if ok {
				status = strings.TrimSpace(s.HealthStatus)
				if status == "" {
					status = "unknown"
				}
				decayScore = s.DecayScore
				if s.AllocationMultiplier > 0 {
					multiplier = s.AllocationMultiplier
				}
				if strings.EqualFold(status, "disabled") {
					multiplier = 0
				}
			}
			rawW := 0.0
			if i < len(weights) {
				rawW = weights[i]
			}
			adjW := rawW * multiplier
			if i < len(effectiveWeights) {
				effectiveWeights[i] = adjW
			}
			if strings.EqualFold(status, "disabled") && rawW > 0 {
				disabledStrategies = append(disabledStrategies, id)
			}
			healthOverlay = append(healthOverlay, map[string]any{
				"strategy_id":          id,
				"health_status":        status,
				"allocation_multiplier": multiplier,
				"decay_score":          decayScore,
				"raw_weight":           rawW,
				"effective_weight":     adjW,
			})
		}
		cashWeight = 1.0 - sumFloat(effectiveWeights)
		if cashWeight < 0 {
			cashWeight = 0
		}
	}
	usedWeights := weights
	if req.ApplyHealth {
		usedWeights = effectiveWeights
	}
	expReturn, vol, sharpe := portfolioStats(usedWeights, mu, cov, req.RiskFreeRate)
	rc := riskContributions(usedWeights, cov)
	turnover := turnover(usedWeights, prev)
	hhi := herfindahlIndex(usedWeights)
	divRatio := diversificationRatio(usedWeights, cov)
	avgCorr := averagePairwiseCorrelation(selected, returnsByID)

	selectedRows := make([]map[string]any, 0, len(selected))
	for _, x := range selected {
		selectedRows = append(selectedRows, map[string]any{
			"strategy_id":    x.StrategyID,
			"strategy_hash":  x.StrategyHash,
			"strategy_name":  x.StrategyName,
			"run_id":         x.RunID,
			"generation":     x.Generation,
			"research_score": x.ResearchScore,
			"sharpe":         x.Sharpe,
			"max_drawdown":   x.MaxDrawdown,
			"annual_return":  x.AnnualReturn,
			"volatility":     x.Volatility,
			"capacity":       x.Capacity,
			"alpha_decay":    x.AlphaDecay,
			"turnover":       x.Turnover,
			"health_status":  x.HealthStatus,
			"allocation_multiplier": x.AllocationMultiplier,
			"decay_score":    x.DecayScore,
		})
	}
	weightRows := make([]map[string]any, 0, len(ids))
	for i, id := range ids {
		w := 0.0
		rawW := 0.0
		if i < len(weights) {
			rawW = weights[i]
		}
		if i < len(usedWeights) {
			w = usedWeights[i]
		}
		row := map[string]any{
			"strategy_id": id,
			"weight":      w,
			"raw_weight":  rawW,
		}
		if s, ok := selectedByID[id]; ok {
			row["sharpe"] = s.Sharpe
			row["research_score"] = s.ResearchScore
			row["max_drawdown"] = s.MaxDrawdown
			row["health_status"] = s.HealthStatus
			row["allocation_multiplier"] = s.AllocationMultiplier
			row["decay_score"] = s.DecayScore
		}
		weightRows = append(weightRows, row)
	}
	sort.Slice(weightRows, func(i, j int) bool {
		wi := asFloat(weightRows[i]["weight"])
		wj := asFloat(weightRows[j]["weight"])
		if wi == wj {
			return asString(weightRows[i]["strategy_id"]) < asString(weightRows[j]["strategy_id"])
		}
		return wi > wj
	})

	optimizationID := fmt.Sprintf("metaopt_%s", time.Now().UTC().Format("20060102_150405"))
	if req.Persist {
		if err := e.saveStrategyAllocations(ctx, req.RunID, optimizationID, objective, ids, usedWeights, expReturn, vol, sharpe); err != nil {
			return nil, err
		}
	}
	return map[string]any{
		"source":             "meta_strategy",
		"database":           e.cfg.ClickHouseDatabase,
		"run_id":             strings.TrimSpace(req.RunID),
		"optimization_id":    optimizationID,
		"persisted":          req.Persist,
		"objective":          objective,
		"selected":           len(selected),
		"candidate_pool":     len(candidates),
		"max_correlation":    selReq.MaxCorrelation,
		"lookback_days":      selReq.LookbackDays,
		"average_correlation": avgCorr,
		"observations":       len(matrix),
		"date_range":         map[string]any{"start": dates[0], "end": dates[len(dates)-1]},
		"constraints": map[string]any{
			"risk_free_rate":   req.RiskFreeRate,
			"shrinkage_alpha":  req.ShrinkageAlpha,
			"max_weight":       req.MaxWeight,
			"turnover_lambda":  req.TurnoverLambda,
			"has_prev_weights": hasPrev,
		},
		"selected_rows": selectedRows,
		"weight_rows":   weightRows,
		"weights":       vectorByID(ids, usedWeights),
		"weights_raw":   vectorByID(ids, weights),
		"portfolio_expected_return": expReturn,
		"portfolio_volatility":      vol,
		"portfolio_sharpe":          sharpe,
		"health_overlay_applied": req.ApplyHealth,
		"health_overlay":         healthOverlay,
		"disabled_strategies":    disabledStrategies,
		"cash_weight":            cashWeight,
		"risk_contribution": vectorByID(ids, rc),
		"metrics": map[string]any{
			"expected_return":      expReturn,
			"volatility":           vol,
			"sharpe":               sharpe,
			"turnover":             turnover,
			"diversification_ratio": divRatio,
			"hhi":                  hhi,
		},
		"expected_returns":      vectorByID(ids, mu),
		"covariance_matrix":     cov,
		"sample_covariance_matrix": covSample,
		"correlation_matrix":    corr,
	}, nil
}

func (e *Engine) loadCandidates(ctx context.Context, req SelectRequest) ([]strategyRow, error) {
	q := fmt.Sprintf(`SELECT
s.strategy_id AS strategy_id,
s.strategy_hash AS strategy_hash,
s.strategy_name AS strategy_name,
s.run_id AS run_id,
toUInt32(s.generation) AS generation,
s.sharpe AS sharpe,
s.max_drawdown AS max_drawdown,
s.research_score AS research_score,
s.annual_return AS annual_return,
s.volatility AS volatility,
ifNull(m.capacity, 0.0) AS capacity,
ifNull(m.alpha_decay, 0.0) AS alpha_decay,
ifNull(m.turnover, 0.0) AS turnover,
ifNull(h.health_status, 'unknown') AS health_status,
ifNull(h.allocation_multiplier, 1.0) AS allocation_multiplier,
ifNull(h.decay_score, 0.0) AS decay_score
FROM %s.alpha_strategies s
LEFT JOIN (
	SELECT
		strategy_hash,
		argMax(capacity, created_at) AS capacity,
		argMax(alpha_decay, created_at) AS alpha_decay,
		argMax(turnover, created_at) AS turnover
	FROM %s.strategy_metrics
	GROUP BY strategy_hash
) m
ON m.strategy_hash = s.strategy_hash
LEFT JOIN (
	SELECT
		run_id,
		strategy_id,
		argMax(health_status, updated_at) AS health_status,
		argMax(allocation_multiplier, updated_at) AS allocation_multiplier,
		argMax(decay_score, updated_at) AS decay_score
	FROM %s.strategy_health
	GROUP BY run_id, strategy_id
) h
ON h.run_id = s.run_id AND h.strategy_id = s.strategy_id
WHERE ({run_id:String} = '' OR s.run_id = {run_id:String})
ORDER BY
	(s.research_score + (0.2 * s.sharpe) - (0.1 * abs(s.max_drawdown)) + (0.1 * ifNull(m.capacity, 0.0)) - (0.1 * ifNull(m.alpha_decay, 0.0))) DESC,
	s.created_at DESC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, e.cfg.ClickHouseDatabase, e.cfg.ClickHouseDatabase, e.cfg.ClickHouseDatabase)

	rows, err := e.query.QueryJSONEachRow(ctx, q, map[string]string{
		"run_id": strings.TrimSpace(req.RunID),
		"limit":  strconv.Itoa(req.CandidatePool),
	}, req.CandidatePool)
	if err != nil {
		return nil, err
	}
	out := make([]strategyRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, strategyRow{
			StrategyID:    asString(r["strategy_id"]),
			StrategyHash:  asString(r["strategy_hash"]),
			StrategyName:  asString(r["strategy_name"]),
			RunID:         asString(r["run_id"]),
			Generation:    int(asFloat(r["generation"])),
			Sharpe:        asFloat(r["sharpe"]),
			MaxDrawdown:   asFloat(r["max_drawdown"]),
			ResearchScore: asFloat(r["research_score"]),
			AnnualReturn:  asFloat(r["annual_return"]),
			Volatility:    asFloat(r["volatility"]),
			Capacity:      asFloat(r["capacity"]),
			AlphaDecay:    asFloat(r["alpha_decay"]),
			Turnover:      asFloat(r["turnover"]),
			HealthStatus:  asString(r["health_status"]),
			AllocationMultiplier: asFloat(r["allocation_multiplier"]),
			DecayScore:    asFloat(r["decay_score"]),
		})
	}
	return out, nil
}

func (e *Engine) loadReturns(ctx context.Context, candidates []strategyRow, lookbackDays int) (map[string]map[string]float64, error) {
	if len(candidates) == 0 {
		return map[string]map[string]float64{}, nil
	}
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		id := sanitizeSQLString(c.StrategyID)
		if id == "" {
			continue
		}
		ids = append(ids, "'"+id+"'")
	}
	if len(ids) == 0 {
		return map[string]map[string]float64{}, nil
	}
	q := fmt.Sprintf(`SELECT
strategy_id,
toString(date) AS date,
ret
FROM %s.strategy_returns
WHERE strategy_id IN (%s)
AND date >= addDays(today(), -%d)
ORDER BY strategy_id, date
FORMAT JSONEachRow`, e.cfg.ClickHouseDatabase, strings.Join(ids, ","), lookbackDays)

	rows, err := e.query.QueryJSONEachRow(ctx, q, nil, len(candidates)*lookbackDays)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]float64, len(candidates))
	for _, r := range rows {
		id := asString(r["strategy_id"])
		d := asString(r["date"])
		if id == "" || d == "" {
			continue
		}
		if _, ok := out[id]; !ok {
			out[id] = map[string]float64{}
		}
		out[id][d] = asFloat(r["ret"])
	}
	return out, nil
}

func passesCorrelationGate(candidate strategyRow, selected []strategyRow, returnsByID map[string]map[string]float64, maxCorr float64) bool {
	if len(selected) == 0 {
		return true
	}
	cRet := returnsByID[candidate.StrategyID]
	for _, s := range selected {
		sRet := returnsByID[s.StrategyID]
		corr := pearsonByDate(cRet, sRet)
		if math.Abs(corr) > maxCorr {
			return false
		}
	}
	return true
}

func averagePairwiseCorrelation(selected []strategyRow, returnsByID map[string]map[string]float64) float64 {
	if len(selected) < 2 {
		return 0
	}
	sum := 0.0
	n := 0
	for i := 0; i < len(selected); i++ {
		for j := i + 1; j < len(selected); j++ {
			a := returnsByID[selected[i].StrategyID]
			b := returnsByID[selected[j].StrategyID]
			sum += pearsonByDate(a, b)
			n++
		}
	}
	if n == 0 {
		return 0
	}
	return sum / float64(n)
}

func pearsonByDate(a map[string]float64, b map[string]float64) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	x := make([]float64, 0, minInt(len(a), len(b)))
	y := make([]float64, 0, minInt(len(a), len(b)))
	for d, av := range a {
		bv, ok := b[d]
		if !ok {
			continue
		}
		x = append(x, av)
		y = append(y, bv)
	}
	if len(x) < 3 {
		return 0
	}
	mx, my := mean(x), mean(y)
	num := 0.0
	denX := 0.0
	denY := 0.0
	for i := range x {
		dx := x[i] - mx
		dy := y[i] - my
		num += dx * dy
		denX += dx * dx
		denY += dy * dy
	}
	if denX <= 0 || denY <= 0 {
		return 0
	}
	return num / math.Sqrt(denX*denY)
}

func mean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sum := 0.0
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func sanitizeSQLString(s string) string {
	v := strings.TrimSpace(s)
	if v == "" {
		return ""
	}
	return strings.ReplaceAll(v, "'", "''")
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
	case uint64:
		return float64(x)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return 0
		}
		return f
	default:
		return 0
	}
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", x))
	}
}

func (e *Engine) saveStrategyAllocations(
	ctx context.Context,
	runID, optimizationID, objective string,
	strategyIDs []string,
	weights []float64,
	expectedReturn, volatility, sharpe float64,
) error {
	if len(strategyIDs) == 0 || len(weights) == 0 {
		return nil
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.strategy_allocations FORMAT JSONEachRow", e.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	for i, strategyID := range strategyIDs {
		if i >= len(weights) {
			break
		}
		obj := map[string]any{
			"run_id":           strings.TrimSpace(runID),
			"optimization_id":  strings.TrimSpace(optimizationID),
			"strategy_id":      strings.TrimSpace(strategyID),
			"objective":        strings.TrimSpace(objective),
			"weight":           weights[i],
			"expected_return":  expectedReturn,
			"volatility":       volatility,
			"sharpe":           sharpe,
			"created_at":       now,
		}
		b, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		body.Write(b)
		body.WriteByte('\n')
	}
	if body.Len() == 0 {
		return nil
	}
	return e.query.Execute(ctx, insertQ, nil, body.Bytes())
}

func buildAlignedReturnMatrix(returnsByID map[string]map[string]float64, ids []string) ([][]float64, []string) {
	if len(ids) == 0 {
		return nil, nil
	}
	dateSet := map[string]struct{}{}
	for _, id := range ids {
		for d := range returnsByID[id] {
			dateSet[d] = struct{}{}
		}
	}
	dates := make([]string, 0, len(dateSet))
	for d := range dateSet {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	matrix := make([][]float64, 0, len(dates))
	alignedDates := make([]string, 0, len(dates))
	for _, d := range dates {
		row := make([]float64, len(ids))
		ok := true
		for i, id := range ids {
			v, exists := returnsByID[id][d]
			if !exists || !isFinite(v) {
				ok = false
				break
			}
			row[i] = v
		}
		if ok {
			matrix = append(matrix, row)
			alignedDates = append(alignedDates, d)
		}
	}
	return matrix, alignedDates
}

func annualizedMeanVector(matrix [][]float64, annualization float64) []float64 {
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
	for i := range out {
		out[i] *= scale
	}
	return out
}

func annualizedCovariance(matrix [][]float64, annualization float64) [][]float64 {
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
				cov[i][j] += di * (r[j] - means[j])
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

func shrinkCov(sample [][]float64, alpha float64) [][]float64 {
	if len(sample) == 0 {
		return sample
	}
	if alpha <= 0 {
		return sample
	}
	if alpha > 1 {
		alpha = 1
	}
	n := len(sample)
	out := make([][]float64, n)
	for i := 0; i < n; i++ {
		out[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			target := 0.0
			if i == j {
				target = sample[i][i]
			}
			out[i][j] = alpha*target + (1-alpha)*sample[i][j]
		}
	}
	return out
}

func ensureDiag(cov [][]float64, minDiag float64) {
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

func correlationFromCov(cov [][]float64) [][]float64 {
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

func optimizeMinVariancePGD(cov [][]float64, iterations int, step, maxWeight, turnoverLambda float64, prev []float64) []float64 {
	n := len(cov)
	w := equalWeights(n)
	if len(prev) == n {
		copy(w, prev)
	}
	for it := 0; it < iterations; it++ {
		grad := matVec(cov, w)
		for i := range grad {
			grad[i] *= 2
			if turnoverLambda > 0 && len(prev) == n {
				grad[i] += turnoverLambda * sign(w[i]-prev[i])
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

func optimizeMaxSharpePGD(mu []float64, cov [][]float64, riskFree float64, iterations int, step, maxWeight, turnoverLambda float64, prev []float64) []float64 {
	n := len(mu)
	w := equalWeights(n)
	if len(prev) == n {
		copy(w, prev)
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
			g := (mu[i]*vol - excess*cw[i]/vol) / (vol * vol)
			if !isFinite(g) {
				g = 0
			}
			grad[i] = -g
			if turnoverLambda > 0 && len(prev) == n {
				grad[i] += turnoverLambda * sign(w[i]-prev[i])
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

func matVec(m [][]float64, v []float64) []float64 {
	out := make([]float64, len(m))
	for i := 0; i < len(m); i++ {
		out[i] = dot(m[i], v)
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

func sign(v float64) float64 {
	if v > 0 {
		return 1
	}
	if v < 0 {
		return -1
	}
	return 0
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
		return nil, false, fmt.Errorf("prev_weights sum must be > 0")
	}
	for i := range w {
		w[i] /= sum
	}
	w = projectToCappedSimplex(w, maxWeight)
	return w, true, nil
}

func vectorByID(ids []string, values []float64) map[string]float64 {
	out := make(map[string]float64, len(ids))
	for i, id := range ids {
		if i < len(values) {
			out[id] = values[i]
		}
	}
	return out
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

func sumFloat(values []float64) float64 {
	out := 0.0
	for _, v := range values {
		out += v
	}
	return out
}
