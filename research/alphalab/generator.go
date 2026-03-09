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
	Generation   int
	ParentA      string
	ParentB      string
	MutationRate float64
}

func generateCandidates(count int, seed int64, factors []string, req RunRequest) []StrategyCandidate {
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
	graphRatio := req.GraphRatio
	if graphRatio <= 0 {
		graphRatio = 0.33
	}
	if graphRatio > 0.95 {
		graphRatio = 0.95
	}
	graphTarget := int(math.Round(float64(count) * graphRatio))
	graphTarget = maxInt(graphTarget, 0)
	if req.GraphBudget > 0 && graphTarget > req.GraphBudget {
		graphTarget = req.GraphBudget
	}
	if graphTarget > 0 {
		graph := generateGraphCandidates(
			allowed,
			graphTarget,
			r,
			req.GraphDepth,
			parseGraphOps(req.GraphOps),
		)
		candidates = append(candidates, graph...)
	}
	for len(candidates) < count {
		roe, em, pe := randomWeightTriplet(r)
		name := fmt.Sprintf("weighted_%04d", len(candidates)+1)
		candidates = append(candidates, newWeightedCandidate(name, roe, em, pe, 0, "", "", 0))
	}
	return dedupeAndLimitCandidates(candidates, count)
}

func randomWeightTriplet(r *rand.Rand) (float64, float64, float64) {
	if r == nil {
		r = rand.New(rand.NewSource(time.Now().UTC().UnixNano()))
	}
	for {
		roe := (r.Float64() * 2.0) - 1.0
		em := (r.Float64() * 2.0) - 1.0
		pe := (r.Float64() * 2.0) - 1.0
		n := math.Abs(roe) + math.Abs(em) + math.Abs(pe)
		if n < 1e-8 {
			continue
		}
		return roe / n, em / n, pe / n
	}
}

func newWeightedCandidate(name string, roe, em, pe float64, generation int, parentA, parentB string, mutationRate float64) StrategyCandidate {
	return StrategyCandidate{
		Name:         name,
		Source:       "factor",
		Model:        "weighted",
		ROEW:         roe,
		EMW:          em,
		PEW:          pe,
		Formula:      fmt.Sprintf("(%0.6f*roe)+(%0.6f*earnings_momentum)+(%0.6f*pe)", roe, em, pe),
		Generation:   generation,
		ParentA:      strings.TrimSpace(parentA),
		ParentB:      strings.TrimSpace(parentB),
		MutationRate: mutationRate,
	}
}

type graphOps struct {
	Add  bool
	Sub  bool
	Mul  bool
	Div  bool
	Log  bool
	Sqrt bool
}

func parseGraphOps(raw string) graphOps {
	out := graphOps{
		Add:  true,
		Sub:  true,
		Mul:  true,
		Div:  true,
		Log:  true,
		Sqrt: true,
	}
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return out
	}
	out = graphOps{}
	for _, part := range strings.Split(s, ",") {
		switch strings.TrimSpace(part) {
		case "add", "+":
			out.Add = true
		case "sub", "-":
			out.Sub = true
		case "mul", "*":
			out.Mul = true
		case "div", "/":
			out.Div = true
		case "log":
			out.Log = true
		case "sqrt":
			out.Sqrt = true
		}
	}
	// Fallback to sane defaults if caller passed only unsupported tokens.
	if !out.Add && !out.Sub && !out.Mul && !out.Div && !out.Log && !out.Sqrt {
		return graphOps{Add: true, Sub: true, Mul: true, Div: true, Log: true, Sqrt: true}
	}
	return out
}

func generateGraphCandidates(factors []string, limit int, r *rand.Rand, depth int, ops graphOps) []StrategyCandidate {
	if limit <= 0 || len(factors) == 0 || r == nil {
		return nil
	}
	if depth <= 0 {
		depth = 1
	}
	if depth > 4 {
		depth = 4
	}
	if len(factors) == 1 {
		base := fmt.Sprintf("ifNull(%s,0)", factors[0])
		formula := base
		if ops.Log {
			formula = fmt.Sprintf("log(abs(%s)+1)", base)
		} else if ops.Sqrt {
			formula = fmt.Sprintf("sqrt(abs(%s))", base)
		}
		return []StrategyCandidate{
			{
				Name:    "graph_single_0001",
				Source:  "feature",
				Formula: formula,
			},
		}
	}
	out := make([]StrategyCandidate, 0, limit)
	nextName := func() string {
		return fmt.Sprintf("graph_%04d", len(out)+1)
	}
	addExpr := func(expr string) {
		if strings.TrimSpace(expr) == "" || len(out) >= limit {
			return
		}
		out = append(out, StrategyCandidate{
			Name:    nextName(),
			Source:  "feature",
			Formula: expr,
		})
	}
	bases := make([]string, 0, limit)

	// Deterministic depth-1 pairwise graph seeds.
	for i := 0; i < len(factors) && len(out) < limit; i++ {
		for j := i + 1; j < len(factors) && len(out) < limit; j++ {
			a := factors[i]
			b := factors[j]
			if ops.Add {
				expr := fmt.Sprintf("(ifNull(%s,0)+ifNull(%s,0))", a, b)
				bases = append(bases, expr)
				addExpr(expr)
			}
			if ops.Sub {
				expr := fmt.Sprintf("(ifNull(%s,0)-ifNull(%s,0))", a, b)
				bases = append(bases, expr)
				addExpr(expr)
			}
			if ops.Mul {
				expr := fmt.Sprintf("(ifNull(%s,0)*ifNull(%s,0))", a, b)
				bases = append(bases, expr)
				addExpr(expr)
			}
			if ops.Div {
				expr := fmt.Sprintf("(ifNull(%s,0)/nullIf(abs(ifNull(%s,0)),0.000001))", a, b)
				bases = append(bases, expr)
				addExpr(expr)
			}
		}
	}

	if len(bases) == 0 {
		bases = append(bases, "ifNull(roe,0)")
	}

	// Optional unary transforms over depth-1 outputs.
	if depth >= 2 {
		for _, base := range bases {
			if len(out) >= limit {
				break
			}
			if ops.Log {
				addExpr(fmt.Sprintf("log(abs(%s)+1)", base))
			}
			if len(out) >= limit {
				break
			}
			if ops.Sqrt {
				addExpr(fmt.Sprintf("sqrt(abs(%s))", base))
			}
		}
	}

	// Random deeper compositions (depth >= 3).
	for depth >= 3 && len(out) < limit {
		a := bases[r.Intn(len(bases))]
		b := factors[r.Intn(len(factors))]
		exprB := fmt.Sprintf("ifNull(%s,0)", b)
		choice := r.Intn(4)
		switch choice {
		case 0:
			if ops.Mul {
				addExpr(fmt.Sprintf("(%s*%s)", a, exprB))
			}
		case 1:
			if ops.Div {
				addExpr(fmt.Sprintf("(%s/nullIf(abs(%s),0.000001))", a, exprB))
			}
		case 2:
			if ops.Add {
				addExpr(fmt.Sprintf("(%s+%s)", a, exprB))
			}
		default:
			if ops.Sub {
				addExpr(fmt.Sprintf("(%s-%s)", a, exprB))
			}
		}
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
