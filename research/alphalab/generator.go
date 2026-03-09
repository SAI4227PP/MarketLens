package alphalab

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"time"
)

type StrategyCandidate struct {
	Name         string
	Source       string
	FeatureName  string
	Model        string
	Factor       string
	ROEW         float64
	EMW          float64
	PEW          float64
	Formula      string
	StrategyHash string
}

func generateCandidates(count int, seed int64, factors []string) []StrategyCandidate {
	if count <= 0 {
		count = 200
	}
	if count > 10000 {
		count = 10000
	}
	if seed == 0 {
		seed = time.Now().UTC().UnixNano()
	}
	r := rand.New(rand.NewSource(seed))
	allowed := normalizeCandidateFactors(factors)
	if len(allowed) == 0 {
		allowed = []string{
			"roe",
			"pe",
			"pb",
			"market_cap",
			"profit_margin",
			"revenue_growth",
			"debt_to_equity",
			"earnings_momentum",
		}
	}

	candidates := make([]StrategyCandidate, 0, count)
	candidates = append(candidates,
		StrategyCandidate{
			Name:    "quality_value",
			Source:  "factor",
			Model:   "quality_value",
			Formula: "(0.4*roe)+(0.3*earnings_momentum)-(0.3*pe)",
		},
		StrategyCandidate{
			Name:    "quality",
			Source:  "factor",
			Model:   "quality",
			Formula: "(0.7*roe)+(0.3*earnings_momentum)",
		},
	)
	for _, f := range allowed {
		candidates = append(candidates, StrategyCandidate{
			Name:    "single_" + f,
			Source:  "factor",
			Factor:  f,
			Formula: f,
		})
	}
	graphBudget := min(maxInt(count/3, 24), 600)
	if graphBudget > 0 {
		graph := generateGraphCandidates(allowed, graphBudget, r)
		candidates = append(candidates, graph...)
	}
	for len(candidates) < count {
		roe := (r.Float64() * 2.0) - 1.0
		em := (r.Float64() * 2.0) - 1.0
		pe := (r.Float64() * 2.0) - 1.0
		n := math.Abs(roe) + math.Abs(em) + math.Abs(pe)
		if n < 1e-8 {
			continue
		}
		roe /= n
		em /= n
		pe /= n
		name := fmt.Sprintf("weighted_%04d", len(candidates)+1)
		formula := fmt.Sprintf("(%0.6f*roe)+(%0.6f*earnings_momentum)+(%0.6f*pe)", roe, em, pe)
		candidates = append(candidates, StrategyCandidate{
			Name:    name,
			Source:  "factor",
			Model:   "weighted",
			ROEW:    roe,
			EMW:     em,
			PEW:     pe,
			Formula: formula,
		})
	}
	return dedupeAndLimitCandidates(candidates, count)
}

func generateGraphCandidates(factors []string, limit int, r *rand.Rand) []StrategyCandidate {
	if limit <= 0 || len(factors) == 0 || r == nil {
		return nil
	}
	if len(factors) == 1 {
		return []StrategyCandidate{
			{
				Name:    "graph_single_0001",
				Source:  "feature",
				Formula: fmt.Sprintf("log(abs(ifNull(%s,0))+1)", factors[0]),
			},
		}
	}
	out := make([]StrategyCandidate, 0, limit)
	nextName := func() string {
		return fmt.Sprintf("graph_%04d", len(out)+1)
	}

	// Deterministic pairwise graph seeds.
	for i := 0; i < len(factors) && len(out) < limit; i++ {
		for j := i + 1; j < len(factors) && len(out) < limit; j++ {
			a := factors[i]
			b := factors[j]
			base := []string{
				fmt.Sprintf("(ifNull(%s,0)+ifNull(%s,0))", a, b),
				fmt.Sprintf("(ifNull(%s,0)-ifNull(%s,0))", a, b),
				fmt.Sprintf("(ifNull(%s,0)*ifNull(%s,0))", a, b),
				fmt.Sprintf("(ifNull(%s,0)/nullIf(abs(ifNull(%s,0)),0.000001))", a, b),
			}
			for _, f := range base {
				if len(out) >= limit {
					break
				}
				out = append(out, StrategyCandidate{
					Name:    nextName(),
					Source:  "feature",
					Formula: f,
				})
			}
			transformed := []string{
				fmt.Sprintf("log(abs(%s)+1)", base[0]),
				fmt.Sprintf("sqrt(abs(%s))", base[2]),
			}
			for _, f := range transformed {
				if len(out) >= limit {
					break
				}
				out = append(out, StrategyCandidate{
					Name:    nextName(),
					Source:  "feature",
					Formula: f,
				})
			}
		}
	}

	// Random deeper compositions to expand the graph without exploding expression size.
	for len(out) < limit {
		a := factors[r.Intn(len(factors))]
		b := factors[r.Intn(len(factors))]
		c := factors[r.Intn(len(factors))]
		if a == "" || b == "" || c == "" {
			continue
		}
		inner := fmt.Sprintf("(ifNull(%s,0)+ifNull(%s,0))", a, b)
		formula := fmt.Sprintf("(%s/nullIf(log(abs(ifNull(%s,0))+1),0.000001))", inner, c)
		out = append(out, StrategyCandidate{
			Name:    nextName(),
			Source:  "feature",
			Formula: formula,
		})
	}
	return out
}

func normalizeCandidateFactors(factors []string) []string {
	allowed := map[string]struct{}{
		"roe": {}, "pe": {}, "pb": {}, "market_cap": {}, "profit_margin": {}, "revenue_growth": {}, "debt_to_equity": {}, "earnings_momentum": {},
	}
	out := make([]string, 0, len(factors))
	seen := map[string]struct{}{}
	for _, x := range factors {
		f := strings.ToLower(strings.TrimSpace(x))
		if f == "" {
			continue
		}
		if _, ok := allowed[f]; !ok {
			continue
		}
		if _, ok := seen[f]; ok {
			continue
		}
		seen[f] = struct{}{}
		out = append(out, f)
	}
	sort.Strings(out)
	return out
}

func dedupeAndLimitCandidates(in []StrategyCandidate, limit int) []StrategyCandidate {
	if limit <= 0 {
		limit = len(in)
	}
	out := make([]StrategyCandidate, 0, min(limit, len(in)))
	seen := map[string]struct{}{}
	for _, c := range in {
		h := strategyHash(c.Formula)
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		c.StrategyHash = h
		if strings.TrimSpace(c.Source) == "" {
			c.Source = "factor"
		}
		if c.Source == "feature" && strings.TrimSpace(c.FeatureName) == "" {
			short := h
			if len(short) > 16 {
				short = short[:16]
			}
			c.FeatureName = "ag_" + short
		}
		seen[h] = struct{}{}
		out = append(out, c)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func strategyHash(formula string) string {
	f := strings.TrimSpace(strings.ToLower(formula))
	if f == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(f))
	return hex.EncodeToString(sum[:])
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
