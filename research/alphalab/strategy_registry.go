package alphalab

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
)

func (l *AlphaLab) saveTopStrategies(ctx context.Context, runID string, req RunRequest, rows []StrategyEvalResult) error {
	if len(rows) == 0 {
		return nil
	}
	strategyIDs, err := l.insertTopStrategies(ctx, runID, req, rows)
	if err != nil {
		return err
	}
	if err := l.saveStrategyReturns(ctx, runID, strategyIDs, rows); err != nil {
		return err
	}
	if err := l.saveStrategyGenomes(ctx, rows); err != nil {
		return err
	}
	return l.saveStrategyMetrics(ctx, runID, rows)
}

func (l *AlphaLab) insertTopStrategies(ctx context.Context, runID string, req RunRequest, rows []StrategyEvalResult) ([]string, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.alpha_strategies FORMAT JSONEachRow", l.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	strategyIDs := make([]string, 0, len(rows))
	for i, row := range rows {
		strategyID := fmt.Sprintf("%s_%05d", runID, i+1)
		strategyIDs = append(strategyIDs, strategyID)
		obj := map[string]any{
			"strategy_id":     strategyID,
			"run_id":          runID,
			"strategy_name":   row.Candidate.Name,
			"strategy_hash":   row.Candidate.StrategyHash,
			"factor_formula":  row.Candidate.Formula,
			"generation":      clampUInt16(row.Candidate.Generation),
			"parent_a":        strings.TrimSpace(row.Candidate.ParentA),
			"parent_b":        strings.TrimSpace(row.Candidate.ParentB),
			"mutation_rate":   row.Candidate.MutationRate,
			"model":           strings.TrimSpace(row.EffectiveModel),
			"effective_factor": strings.TrimSpace(row.EffectiveFactor),
			"candidate_factor": strings.TrimSpace(row.Candidate.Factor),
			"horizon":         "daily",
			"source_mode":     candidateSourceMode(row.Candidate),
			"period":          req.Period,
			"rebalance":       req.Rebalance,
			"exchange":        req.Exchange,
			"currency":        req.Currency,
			"sharpe":          row.Sharpe,
			"max_drawdown":    row.MaxDrawdown,
			"win_rate":        row.WinRate,
			"annual_return":   row.AnnualReturn,
			"volatility":      row.Volatility,
			"research_score":  row.ResearchScore,
			"walk_forward":    boolToUInt8(req.WalkForward),
			"window_count":    clampUInt16(row.WindowCount),
			"train_sharpe":    row.TrainSharpe,
			"test_sharpe_std": row.TestSharpeStd,
			"wf_train_months": clampUInt16(req.WFTrainMonths),
			"wf_test_months":  clampUInt16(req.WFTestMonths),
			"wf_step_months":  clampUInt16(req.WFStepMonths),
			"metadata_json": map[string]any{
				"source": row.Candidate.Source,
				"feature_name": row.Candidate.FeatureName,
				"factor": row.Candidate.Factor,
				"effective_factor": row.EffectiveFactor,
				"roe_w": row.Candidate.ROEW,
				"em_w":  row.Candidate.EMW,
				"pe_w":  row.Candidate.PEW,
				"generation": row.Candidate.Generation,
				"parent_a": row.Candidate.ParentA,
				"parent_b": row.Candidate.ParentB,
				"mutation_rate": row.Candidate.MutationRate,
				"walk_forward": req.WalkForward,
				"window_count": row.WindowCount,
				"train_sharpe": row.TrainSharpe,
				"test_sharpe_std": row.TestSharpeStd,
				"wf_train_months": req.WFTrainMonths,
				"wf_test_months": req.WFTestMonths,
				"wf_step_months": req.WFStepMonths,
			},
			"created_at": now,
		}
		b, err := json.Marshal(obj)
		if err != nil {
			return nil, err
		}
		body.Write(b)
		body.WriteByte('\n')
	}
	if err := l.query.Execute(ctx, insertQ, nil, body.Bytes()); err != nil {
		return nil, err
	}
	return strategyIDs, nil
}

func (l *AlphaLab) saveStrategyReturns(ctx context.Context, runID string, strategyIDs []string, rows []StrategyEvalResult) error {
	if len(rows) == 0 {
		return nil
	}
	if len(strategyIDs) != len(rows) {
		return fmt.Errorf("strategy id count mismatch: ids=%d rows=%d", len(strategyIDs), len(rows))
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.strategy_returns FORMAT JSONEachRow", l.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	for i, row := range rows {
		series := buildStrategyPerformanceSeries(row.ReturnSeries)
		for _, p := range series {
			obj := map[string]any{
				"strategy_id": strategyIDs[i],
				"run_id":      runID,
				"date":        p.Date,
				"ret":         p.Return,
				"drawdown":    p.Drawdown,
				"equity":      p.Equity,
				"ingested_at": now,
			}
			b, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			body.Write(b)
			body.WriteByte('\n')
		}
	}
	if body.Len() == 0 {
		return nil
	}
	return l.query.Execute(ctx, insertQ, nil, body.Bytes())
}

func (l *AlphaLab) saveStrategyGenomes(ctx context.Context, rows []StrategyEvalResult) error {
	if len(rows) == 0 {
		return nil
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.strategy_genomes FORMAT JSONEachRow", l.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	seen := map[string]struct{}{}
	for _, row := range rows {
		h := strings.TrimSpace(row.Candidate.StrategyHash)
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		seen[h] = struct{}{}
		obj := map[string]any{
			"strategy_hash":   h,
			"generation":      clampUInt16(row.Candidate.Generation),
			"roe_weight":      row.Candidate.ROEW,
			"momentum_weight": row.Candidate.EMW,
			"pe_weight":       row.Candidate.PEW,
			"parent_a":        strings.TrimSpace(row.Candidate.ParentA),
			"parent_b":        strings.TrimSpace(row.Candidate.ParentB),
			"mutation_rate":   row.Candidate.MutationRate,
			"created_at":      now,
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
	return l.query.Execute(ctx, insertQ, nil, body.Bytes())
}

func (l *AlphaLab) saveStrategyMetrics(ctx context.Context, runID string, rows []StrategyEvalResult) error {
	if len(rows) == 0 {
		return nil
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.strategy_metrics FORMAT JSONEachRow", l.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	for _, row := range rows {
		h := strings.TrimSpace(row.Candidate.StrategyHash)
		if h == "" {
			continue
		}
		turnover := estimateTurnover(row.ReturnSeries)
		alphaDecay := estimateAlphaDecay(row.ReturnSeries)
		obj := map[string]any{
			"strategy_hash": h,
			"run_id":        runID,
			"generation":    clampUInt16(row.Candidate.Generation),
			"sharpe":        row.Sharpe,
			"max_drawdown":  row.MaxDrawdown,
			"win_rate":      row.WinRate,
			"annual_return": row.AnnualReturn,
			"volatility":    row.Volatility,
			"turnover":      turnover,
			"capacity":      estimateCapacity(row),
			"alpha_decay":   alphaDecay,
			"created_at":    now,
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
	return l.query.Execute(ctx, insertQ, nil, body.Bytes())
}

type strategyPerformancePoint struct {
	Date     string
	Return   float64
	Drawdown float64
	Equity   float64
}

func buildStrategyPerformanceSeries(in []StrategyReturnPoint) []strategyPerformancePoint {
	if len(in) == 0 {
		return nil
	}
	points := make([]StrategyReturnPoint, 0, len(in))
	for _, p := range in {
		d := strings.TrimSpace(p.Date)
		if d == "" {
			continue
		}
		points = append(points, StrategyReturnPoint{
			Date:   d,
			Return: p.Return,
		})
	}
	if len(points) == 0 {
		return nil
	}
	sort.Slice(points, func(i, j int) bool {
		return points[i].Date < points[j].Date
	})

	out := make([]strategyPerformancePoint, 0, len(points))
	equity := 1.0
	peak := 1.0
	for _, p := range points {
		equity *= (1.0 + p.Return)
		if equity > peak {
			peak = equity
		}
		drawdown := 0.0
		if peak > 0 {
			drawdown = (equity / peak) - 1.0
		}
		out = append(out, strategyPerformancePoint{
			Date:     p.Date,
			Return:   p.Return,
			Drawdown: drawdown,
			Equity:   equity,
		})
	}
	return out
}

func (l *AlphaLab) ListStrategies(ctx context.Context, runID string, limit int) (map[string]any, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 1000 {
		limit = 1000
	}
	q := fmt.Sprintf(`SELECT
s.strategy_id,
s.run_id,
s.strategy_name,
s.strategy_hash,
s.factor_formula,
s.generation,
s.parent_a,
s.parent_b,
s.mutation_rate,
s.model,
s.effective_factor,
s.candidate_factor,
s.horizon,
s.source_mode,
s.period,
s.rebalance,
s.exchange,
s.currency,
s.sharpe,
s.max_drawdown,
s.win_rate,
s.annual_return,
s.volatility,
s.research_score,
s.walk_forward,
s.window_count,
s.train_sharpe,
s.test_sharpe_std,
s.wf_train_months,
s.wf_test_months,
s.wf_step_months,
ifNull(h.health_status, 'unknown') AS health_status,
ifNull(h.allocation_multiplier, 1.0) AS allocation_multiplier,
ifNull(h.decay_score, 0.0) AS decay_score,
ifNull(a.latest_weight, 0.0) AS latest_alloc_weight,
ifNull(a.optimization_id, '') AS latest_optimization_id,
toString(s.metadata_json) AS metadata_json,
toString(s.created_at) AS created_at
FROM %s.alpha_strategies s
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
LEFT JOIN (
	SELECT
		run_id,
		strategy_id,
		argMax(weight, created_at) AS latest_weight,
		argMax(optimization_id, created_at) AS optimization_id
	FROM %s.strategy_allocations
	GROUP BY run_id, strategy_id
) a
ON a.run_id = s.run_id AND a.strategy_id = s.strategy_id
WHERE ({run_id:String} = '' OR s.run_id = {run_id:String})
ORDER BY s.created_at DESC, s.research_score DESC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, l.cfg.ClickHouseDatabase, l.cfg.ClickHouseDatabase, l.cfg.ClickHouseDatabase)
	rows, err := l.query.QueryJSONEachRow(ctx, q, map[string]string{
		"run_id": strings.TrimSpace(runID),
		"limit":  strconv.Itoa(limit),
	}, limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source": "clickhouse",
		"count":  len(rows),
		"rows":   rows,
	}, nil
}

func sortByResearchScoreDesc(results []StrategyEvalResult) {
	sort.Slice(results, func(i, j int) bool {
		return results[i].ResearchScore > results[j].ResearchScore
	})
}

func boolToUInt8(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}

func clampUInt16(v int) uint16 {
	if v <= 0 {
		return 0
	}
	if v > 65535 {
		return 65535
	}
	return uint16(v)
}

func candidateSourceMode(c StrategyCandidate) string {
	if strings.EqualFold(strings.TrimSpace(c.Source), "feature") {
		return "feature_store"
	}
	return "factor_snapshot"
}

func estimateTurnover(returns []StrategyReturnPoint) float64 {
	if len(returns) == 0 {
		return 0
	}
	absSum := 0.0
	for _, p := range returns {
		absSum += math.Abs(p.Return)
	}
	return absSum / float64(len(returns))
}

func estimateAlphaDecay(returns []StrategyReturnPoint) float64 {
	n := len(returns)
	if n < 4 {
		return 0
	}
	mid := n / 2
	first := returns[:mid]
	second := returns[mid:]
	firstMean := 0.0
	secondMean := 0.0
	for _, p := range first {
		firstMean += p.Return
	}
	for _, p := range second {
		secondMean += p.Return
	}
	firstMean /= float64(len(first))
	secondMean /= float64(len(second))
	decay := firstMean - secondMean
	if decay < 0 {
		return 0
	}
	return decay
}

func estimateCapacity(row StrategyEvalResult) float64 {
	vol := row.Volatility
	if vol <= 1e-8 {
		return 0
	}
	// Heuristic placeholder until a market-impact model is added.
	raw := (row.AnnualReturn / vol) * (1 - math.Min(math.Abs(row.MaxDrawdown), 1))
	if raw < 0 {
		return 0
	}
	return raw
}
