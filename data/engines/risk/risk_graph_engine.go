package riskengine

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"
)

func (r *RiskEngine) RiskGraph(
	ctx context.Context,
	rawSymbols, source, period string,
	minAbsCorr float64,
	maxEdges int,
) (map[string]any, error) {
	useStrategyReturns := strings.EqualFold(strings.TrimSpace(source), "strategy")
	sourceMode := "daily_returns"
	var symbols []string
	if useStrategyReturns {
		symbols = normalizeRiskStrategyIDs(rawSymbols)
		if len(symbols) < 2 {
			return nil, errors.New("at least two strategy_ids are required when source=strategy")
		}
		sourceMode = "strategy_returns"
	} else {
		assets := normalizeRiskAssets(rawSymbols)
		if len(assets) < 2 {
			return nil, errors.New("at least two symbols are required")
		}
		symbols = riskAssetLabels(assets)
	}
	if minAbsCorr <= 0 || minAbsCorr > 1 {
		minAbsCorr = 0.5
	}
	if maxEdges <= 0 {
		maxEdges = 1500
	}
	if maxEdges > 20000 {
		maxEdges = 20000
	}
	fromDate, resolvedPeriod := resolvePeriod(period)

	var (
		rows []map[string]any
		err  error
	)
	if useStrategyReturns {
		rows, err = r.queryStrategyReturns(ctx, symbols, fromDate)
	} else {
		rows, err = r.queryReturns(ctx, normalizeRiskAssets(rawSymbols), fromDate)
	}
	if err != nil {
		return nil, err
	}
	returnsBySymbol := map[string]map[string]float64{}
	for _, s := range symbols {
		returnsBySymbol[s] = map[string]float64{}
	}
	for _, row := range rows {
		d := asString(row["date"])
		if d == "" {
			continue
		}
		s := resolveRiskSymbolKey(row)
		if useStrategyReturns {
			s = strings.ToLower(strings.TrimSpace(asString(row["symbol"])))
		}
		v, ok := asFloat64(row["ret"])
		if !ok || !isFinite(v) {
			continue
		}
		if _, exists := returnsBySymbol[s]; !exists {
			continue
		}
		returnsBySymbol[s][d] = v
	}

	nodes := make([]map[string]any, 0, len(symbols)+32)
	for _, s := range symbols {
		nType := "asset"
		if useStrategyReturns {
			nType = "strategy"
		}
		nodes = append(nodes, map[string]any{
			"id":   s,
			"type": nType,
		})
	}

	edges := make([]map[string]any, 0, maxEdges)
	crowdingByNode := map[string]float64{}
	returnCorrEdgeCount := 0
	hiddenRiskScoreSum := 0.0
	hiddenRiskN := 0
	for i := 0; i < len(symbols); i++ {
		for j := i + 1; j < len(symbols); j++ {
			a := symbols[i]
			b := symbols[j]
			corr, overlap := pairwisePearsonByDate(returnsBySymbol[a], returnsBySymbol[b])
			if overlap < 20 || math.Abs(corr) < minAbsCorr {
				continue
			}
			edges = append(edges, map[string]any{
				"source":  a,
				"target":  b,
				"type":    "return_corr",
				"weight":  corr,
				"absWeight": math.Abs(corr),
				"overlap": overlap,
			})
			returnCorrEdgeCount++
			hiddenRiskScoreSum += math.Abs(corr)
			hiddenRiskN++
			if corr > 0.8 {
				crowdingByNode[a] += 1
				crowdingByNode[b] += 1
			}
		}
	}

	factorSimilarityEdgeCount := 0
	factorLoadingEdgeCount := 0
	if !useStrategyReturns {
		factorRows, fErr := r.queryLatestFactorSnapshot(ctx, normalizeRiskAssets(rawSymbols))
		if fErr != nil {
			return nil, fErr
		}
		factorNames := []string{
			"roe", "pe", "pb", "market_cap", "debt_to_equity", "profit_margin", "revenue_growth", "earnings_momentum",
		}
		factorVec := map[string][]float64{}
		for _, s := range symbols {
			factorVec[s] = make([]float64, len(factorNames))
		}
		for _, row := range factorRows {
			s := riskAssetLabel(asString(row["exchange"]), asString(row["symbol"]))
			vec, ok := factorVec[s]
			if !ok {
				continue
			}
			for i, f := range factorNames {
				vec[i] = asFloat64OrZero(row[f])
			}
		}

		for _, f := range factorNames {
			nodes = append(nodes, map[string]any{
				"id":   "factor:" + f,
				"type": "factor",
			})
		}
		for fi, f := range factorNames {
			col := make([]float64, len(symbols))
			for i, s := range symbols {
				col[i] = factorVec[s][fi]
			}
			z := zScore(col)
			for i, s := range symbols {
				if math.Abs(z[i]) < 0.5 {
					continue
				}
				edges = append(edges, map[string]any{
					"source":    s,
					"target":    "factor:" + f,
					"type":      "factor_loading",
					"weight":    z[i],
					"absWeight": math.Abs(z[i]),
					"overlap":   len(symbols),
				})
				factorLoadingEdgeCount++
			}
		}

		for i := 0; i < len(symbols); i++ {
			for j := i + 1; j < len(symbols); j++ {
				a := symbols[i]
				b := symbols[j]
				sim := cosineSimilarity(factorVec[a], factorVec[b])
				if math.Abs(sim) < minAbsCorr {
					continue
				}
				edges = append(edges, map[string]any{
					"source":    a,
					"target":    b,
					"type":      "factor_similarity",
					"weight":    sim,
					"absWeight": math.Abs(sim),
					"overlap":   len(factorNames),
				})
				factorSimilarityEdgeCount++
			}
		}
	}

	sort.Slice(edges, func(i, j int) bool {
		ai := asFloat64OrZero(edges[i]["absWeight"])
		aj := asFloat64OrZero(edges[j]["absWeight"])
		if ai == aj {
			return asString(edges[i]["type"]) < asString(edges[j]["type"])
		}
		return ai > aj
	})
	if len(edges) > maxEdges {
		edges = edges[:maxEdges]
	}

	crowding := make([]map[string]any, 0, len(crowdingByNode))
	for node, score := range crowdingByNode {
		if score <= 0 {
			continue
		}
		crowding = append(crowding, map[string]any{
			"node":      node,
			"crowding":  score,
			"normalized": score / math.Max(1, float64(len(symbols)-1)),
		})
	}
	sort.Slice(crowding, func(i, j int) bool {
		return asFloat64OrZero(crowding[i]["crowding"]) > asFloat64OrZero(crowding[j]["crowding"])
	})

	hiddenRiskScore := 0.0
	if hiddenRiskN > 0 {
		hiddenRiskScore = hiddenRiskScoreSum / float64(hiddenRiskN)
	}
	return map[string]any{
		"source":        "risk_graph",
		"sourceMode":    sourceMode,
		"period":        resolvedPeriod,
		"fromDate":      fromDate.Format("2006-01-02"),
		"minAbsCorr":    minAbsCorr,
		"maxEdges":      maxEdges,
		"nodeCount":     len(nodes),
		"edgeCount":     len(edges),
		"hiddenRiskScore": hiddenRiskScore,
		"graphStats": map[string]any{
			"returnCorrEdges":      returnCorrEdgeCount,
			"factorSimilarityEdges": factorSimilarityEdgeCount,
			"factorLoadingEdges":   factorLoadingEdgeCount,
		},
		"crowding": crowding,
		"nodes":    nodes,
		"edges":    edges,
	}, nil
}

func pairwisePearsonByDate(a, b map[string]float64) (float64, int) {
	if len(a) == 0 || len(b) == 0 {
		return 0, 0
	}
	x := make([]float64, 0, minInt(len(a), len(b)))
	y := make([]float64, 0, minInt(len(a), len(b)))
	for d, av := range a {
		bv, ok := b[d]
		if !ok || !isFinite(av) || !isFinite(bv) {
			continue
		}
		x = append(x, av)
		y = append(y, bv)
	}
	n := len(x)
	if n < 3 {
		return 0, n
	}
	mx := mean(x)
	my := mean(y)
	num := 0.0
	denX := 0.0
	denY := 0.0
	for i := 0; i < n; i++ {
		dx := x[i] - mx
		dy := y[i] - my
		num += dx * dy
		denX += dx * dx
		denY += dy * dy
	}
	if denX <= 1e-12 || denY <= 1e-12 {
		return 0, n
	}
	return num / math.Sqrt(denX*denY), n
}

func cosineSimilarity(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n == 0 {
		return 0
	}
	dot := 0.0
	normA := 0.0
	normB := 0.0
	for i := 0; i < n; i++ {
		av := a[i]
		bv := b[i]
		dot += av * bv
		normA += av * av
		normB += bv * bv
	}
	if normA <= 1e-12 || normB <= 1e-12 {
		return 0
	}
	return dot / math.Sqrt(normA*normB)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
