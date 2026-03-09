package metastrategy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

type HealthRequest struct {
	RunID         string
	CandidatePool int
	LookbackDays  int
	Persist       bool
}

func (e *Engine) StrategyHealth(ctx context.Context, req HealthRequest) (map[string]any, error) {
	if req.CandidatePool <= 0 {
		req.CandidatePool = 200
	}
	if req.CandidatePool > 5000 {
		req.CandidatePool = 5000
	}
	if req.LookbackDays <= 0 {
		req.LookbackDays = 252
	}
	if req.LookbackDays > 3000 {
		req.LookbackDays = 3000
	}

	candidates, err := e.loadCandidates(ctx, SelectRequest{
		RunID:         req.RunID,
		SelectN:       req.CandidatePool,
		CandidatePool: req.CandidatePool,
		LookbackDays:  req.LookbackDays,
		MinSharpe:     -999,
	})
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no strategies found")
	}

	returnsByID, err := e.loadReturns(ctx, candidates, req.LookbackDays)
	if err != nil {
		return nil, err
	}

	rows := make([]map[string]any, 0, len(candidates))
	healthyCount := 0
	degradingCount := 0
	disabledCount := 0
	for _, c := range candidates {
		series := sortedReturnSeries(returnsByID[c.StrategyID])
		if len(series) < 20 {
			continue
		}
		sh30 := rollingSharpe(series, 30)
		sh60 := rollingSharpe(series, 60)
		sh90 := rollingSharpe(series, 90)
		sh180 := rollingSharpe(series, 180)
		liveDD := maxDrawdownFromReturns(series)
		drawdownRatio := 0.0
		if math.Abs(c.MaxDrawdown) > 1e-6 {
			drawdownRatio = math.Abs(liveDD) / math.Abs(c.MaxDrawdown)
		} else {
			drawdownRatio = math.Abs(liveDD) / 0.01
		}
		sharpeRatio := 0.0
		if math.Abs(c.Sharpe) > 1e-6 {
			sharpeRatio = sh90 / c.Sharpe
		}
		slope := rollingSharpeSlope(series, 30)
		score := computeDecayScore(sh90, drawdownRatio, slope)
		status, multiplier := classifyHealth(score, sh60, sh90, sharpeRatio, drawdownRatio)
		reason := healthReason(status, sh60, sh90, sharpeRatio, drawdownRatio, score)
		switch status {
		case "healthy":
			healthyCount++
		case "disabled":
			disabledCount++
		default:
			degradingCount++
		}
		rows = append(rows, map[string]any{
			"strategy_id":           c.StrategyID,
			"run_id":                c.RunID,
			"rolling_sharpe_30":     sh30,
			"rolling_sharpe_60":     sh60,
			"rolling_sharpe_90":     sh90,
			"rolling_sharpe_180":    sh180,
			"research_sharpe":       c.Sharpe,
			"research_score":        c.ResearchScore,
			"research_max_drawdown": c.MaxDrawdown,
			"research_capacity":     c.Capacity,
			"research_alpha_decay":  c.AlphaDecay,
			"research_turnover":     c.Turnover,
			"live_drawdown":         liveDD,
			"drawdown_ratio":        drawdownRatio,
			"sharpe_ratio":          sharpeRatio,
			"decay_slope":           slope,
			"decay_score":           score,
			"health_status":         status,
			"status_reason":         reason,
			"allocation_multiplier": multiplier,
		})
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("insufficient strategy return history")
	}
	sort.Slice(rows, func(i, j int) bool {
		si := asFloat(rows[i]["decay_score"])
		sj := asFloat(rows[j]["decay_score"])
		if si == sj {
			return asString(rows[i]["strategy_id"]) < asString(rows[j]["strategy_id"])
		}
		return si < sj
	})

	if req.Persist {
		if err := e.saveStrategyHealth(ctx, rows); err != nil {
			return nil, err
		}
	}

	return map[string]any{
		"source":         "strategy_health",
		"database":       e.cfg.ClickHouseDatabase,
		"run_id":         strings.TrimSpace(req.RunID),
		"lookback_days":  req.LookbackDays,
		"evaluated":      len(rows),
		"persisted":      req.Persist,
		"healthy":        healthyCount,
		"degrading":      degradingCount,
		"disabled":       disabledCount,
		"rows":           rows,
		"disable_policy": "score<0.4 OR sharpe_90<-0.5 OR drawdown_ratio>2.0",
	}, nil
}

func saveStatusMultiplier(status string, score float64) float64 {
	switch status {
	case "healthy":
		return 1.0
	case "disabled":
		return 0.0
	default:
		v := score
		if v < 0.3 {
			v = 0.3
		}
		if v > 0.8 {
			v = 0.8
		}
		return v
	}
}

func classifyHealth(score, sharpe60, sharpe90, sharpeRatio, drawdownRatio float64) (string, float64) {
	status := "healthy"
	if score < 0.4 {
		status = "disabled"
	} else if score < 0.7 {
		status = "degrading"
	}
	if sharpe90 < -0.5 || drawdownRatio > 2.0 {
		status = "disabled"
	}
	if status == "healthy" && (sharpe60 < 0 || sharpeRatio < 0.3) {
		status = "degrading"
	}
	return status, saveStatusMultiplier(status, score)
}

func healthReason(status string, sharpe60, sharpe90, sharpeRatio, drawdownRatio, score float64) string {
	if status == "disabled" {
		if sharpe90 < -0.5 {
			return "disabled: rolling_sharpe_90 below -0.5"
		}
		if drawdownRatio > 2.0 {
			return "disabled: live drawdown exceeds 2x research drawdown"
		}
		return "disabled: decay_score below 0.4"
	}
	if status == "degrading" {
		if sharpe60 < 0 {
			return "degrading: rolling_sharpe_60 below 0"
		}
		if sharpeRatio < 0.3 {
			return "degrading: live/research sharpe ratio below 0.3"
		}
		return "degrading: decay_score between 0.4 and 0.7"
	}
	if score > 0.85 {
		return "healthy: strong decay score"
	}
	return "healthy: within risk thresholds"
}

func computeDecayScore(rollingSharpe90, drawdownRatio, slope float64) float64 {
	sharpeComponent := clamp01((rollingSharpe90 + 1.5) / 3.0)
	stabilityComponent := clamp01(0.5 + (100.0 * slope))
	drawdownComponent := clamp01(1.0 - math.Max(0.0, drawdownRatio-1.0))
	return (0.5 * sharpeComponent) + (0.3 * stabilityComponent) + (0.2 * drawdownComponent)
}

func rollingSharpe(returns []float64, window int) float64 {
	if len(returns) == 0 {
		return 0
	}
	if window <= 2 {
		window = 3
	}
	start := len(returns) - window
	if start < 0 {
		start = 0
	}
	s := returns[start:]
	if len(s) < 3 {
		return 0
	}
	m := mean(s)
	variance := 0.0
	for _, r := range s {
		d := r - m
		variance += d * d
	}
	variance /= float64(len(s) - 1)
	if variance <= 1e-12 {
		return 0
	}
	return (m / math.Sqrt(variance)) * math.Sqrt(252.0)
}

func rollingSharpeSlope(returns []float64, window int) float64 {
	if len(returns) < window+5 {
		return 0
	}
	series := make([]float64, 0, len(returns)-window+1)
	for i := window; i <= len(returns); i++ {
		series = append(series, rollingSharpe(returns[:i], window))
	}
	return linearSlope(series)
}

func linearSlope(y []float64) float64 {
	n := len(y)
	if n < 2 {
		return 0
	}
	meanX := float64(n-1) / 2.0
	meanY := mean(y)
	num := 0.0
	den := 0.0
	for i, yi := range y {
		x := float64(i)
		dx := x - meanX
		num += dx * (yi - meanY)
		den += dx * dx
	}
	if den <= 0 {
		return 0
	}
	return num / den
}

func maxDrawdownFromReturns(returns []float64) float64 {
	if len(returns) == 0 {
		return 0
	}
	equity := 1.0
	peak := 1.0
	maxDD := 0.0
	for _, r := range returns {
		equity *= (1 + r)
		if equity > peak {
			peak = equity
		}
		if peak > 0 {
			dd := (equity / peak) - 1.0
			if dd < maxDD {
				maxDD = dd
			}
		}
	}
	return maxDD
}

func sortedReturnSeries(in map[string]float64) []float64 {
	if len(in) == 0 {
		return nil
	}
	dates := make([]string, 0, len(in))
	for d := range in {
		dates = append(dates, d)
	}
	sort.Strings(dates)
	out := make([]float64, 0, len(dates))
	for _, d := range dates {
		v := in[d]
		if !isFinite(v) {
			continue
		}
		out = append(out, v)
	}
	return out
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func (e *Engine) saveStrategyHealth(ctx context.Context, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	insertQ := fmt.Sprintf("INSERT INTO %s.strategy_health FORMAT JSONEachRow", e.cfg.ClickHouseDatabase)
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	var body bytes.Buffer
	for _, row := range rows {
		obj := map[string]any{
			"strategy_id":           asString(row["strategy_id"]),
			"run_id":                asString(row["run_id"]),
			"rolling_sharpe_30":     asFloat(row["rolling_sharpe_30"]),
			"rolling_sharpe_60":     asFloat(row["rolling_sharpe_60"]),
			"rolling_sharpe_90":     asFloat(row["rolling_sharpe_90"]),
			"rolling_sharpe_180":    asFloat(row["rolling_sharpe_180"]),
			"research_sharpe":       asFloat(row["research_sharpe"]),
			"live_drawdown":         asFloat(row["live_drawdown"]),
			"drawdown_ratio":        asFloat(row["drawdown_ratio"]),
			"sharpe_ratio":          asFloat(row["sharpe_ratio"]),
			"decay_slope":           asFloat(row["decay_slope"]),
			"decay_score":           asFloat(row["decay_score"]),
			"health_status":         asString(row["health_status"]),
			"allocation_multiplier": asFloat(row["allocation_multiplier"]),
			"updated_at":            now,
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
