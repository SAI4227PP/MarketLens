package alphalab

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	backtestengine "marketlens/data/engines/backtest"
	featurestoreengine "marketlens/data/engines/featurestore"
	"marketlens/data/storage"
	"strings"
	"sync"
	"time"
)

type AlphaLabConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type RunRequest struct {
	Count       int
	Mode        string
	Top         int
	TopK        int
	Period      string
	StartDate   string
	EndDate     string
	Rebalance   string
	Neutralize  string
	Exchange    string
	Currency    string
	Concurrency int
	Seed        int64
	PersistTopN int
	WalkForward bool
	WFTrainMonths int
	WFTestMonths  int
	WFStepMonths  int
	GraphDepth    int
	GraphRatio    float64
	GraphOps      string
	GraphBudget   int
	Generations   int
	Population    int
	EliteCount    int
	MutationRate  float64
	MutationScale float64
}

type AlphaLab struct {
	cfg      AlphaLabConfig
	backtest *backtestengine.BacktestEngine
	features *featurestoreengine.FeatureStoreEngine
	query    *storage.ClickHouseQueryClient
}

func NewAlphaLabWithConfig(cfg AlphaLabConfig) *AlphaLab {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		30*time.Second,
	)
	return &AlphaLab{
		cfg: cfg,
		backtest: backtestengine.NewBacktestEngineWithConfig(backtestengine.BacktestEngineConfig{
			ClickHouseEndpoint: cfg.ClickHouseEndpoint,
			ClickHouseDatabase: cfg.ClickHouseDatabase,
			RequestTimeout:     cfg.RequestTimeout,
		}),
		features: featurestoreengine.NewFeatureStoreEngineWithConfig(featurestoreengine.FeatureStoreConfig{
			ClickHouseEndpoint: cfg.ClickHouseEndpoint,
			ClickHouseDatabase: cfg.ClickHouseDatabase,
			RequestTimeout:     cfg.RequestTimeout,
		}),
		query: storage.NewClickHouseQueryClient(storage.ClickHouseQueryClientConfig{
			Endpoint:            cfg.ClickHouseEndpoint,
			RequestTimeout:      cfg.RequestTimeout,
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 32,
			IdleConnTimeout:     60 * time.Second,
		}),
	}
}

func (l *AlphaLab) Run(ctx context.Context, req RunRequest) (map[string]any, error) {
	if req.Count <= 0 {
		req.Count = 500
	}
	if req.Count > 10000 {
		req.Count = 10000
	}
	req.Mode = strings.ToLower(strings.TrimSpace(req.Mode))
	if req.Mode == "" {
		req.Mode = "default"
	}
	if req.Top <= 0 {
		req.Top = 50
	}
	if req.Top > 1000 {
		req.Top = 1000
	}
	if strings.TrimSpace(req.Period) == "" {
		req.Period = "1y"
	}
	if strings.TrimSpace(req.Rebalance) == "" {
		req.Rebalance = "monthly"
	}
	if req.WFTrainMonths <= 0 {
		req.WFTrainMonths = 24
	}
	if req.WFTestMonths <= 0 {
		req.WFTestMonths = 6
	}
	if req.WFStepMonths <= 0 {
		req.WFStepMonths = req.WFTestMonths
	}
	if req.Concurrency <= 0 {
		req.Concurrency = 8
	}
	if req.Concurrency > 64 {
		req.Concurrency = 64
	}
	if req.GraphDepth <= 0 {
		req.GraphDepth = 2
	}
	if req.GraphDepth > 4 {
		req.GraphDepth = 4
	}
	if req.GraphRatio <= 0 {
		req.GraphRatio = 0.33
	}
	if req.GraphRatio > 0.95 {
		req.GraphRatio = 0.95
	}
	if strings.TrimSpace(req.GraphOps) == "" {
		req.GraphOps = "add,sub,mul,div,log,sqrt"
	}
	if req.GraphBudget <= 0 {
		req.GraphBudget = min(600, req.Count)
	}
	if req.GraphBudget > req.Count {
		req.GraphBudget = req.Count
	}
	if req.Population <= 0 {
		req.Population = min(200, req.Count)
	}
	if req.Population > 2000 {
		req.Population = 2000
	}
	if req.Generations <= 0 {
		req.Generations = 20
	}
	if req.Generations > 200 {
		req.Generations = 200
	}
	if req.EliteCount <= 0 {
		req.EliteCount = maxInt(2, req.Population/5)
	}
	if req.EliteCount > req.Population {
		req.EliteCount = req.Population
	}
	if req.MutationRate <= 0 {
		req.MutationRate = 0.2
	}
	if req.MutationRate > 1 {
		req.MutationRate = 1
	}
	if req.MutationScale <= 0 {
		req.MutationScale = 0.15
	}
	if req.MutationScale > 1 {
		req.MutationScale = 1
	}
	if req.PersistTopN <= 0 {
		req.PersistTopN = 20
	}
	if req.PersistTopN > req.Count {
		req.PersistTopN = req.Count
	}
	req.Exchange = strings.ToUpper(strings.TrimSpace(req.Exchange))
	req.Currency = strings.ToUpper(strings.TrimSpace(req.Currency))

	dynamicFactors, err := l.loadEnabledFactorUniverse(ctx)
	if err != nil {
		return nil, err
	}
	if req.Mode == "genetic" {
		return l.runGenetic(ctx, req, dynamicFactors)
	}
	candidates := generateCandidates(req.Count, req.Seed, dynamicFactors, req)
	graphPrepared, graphPrepFailed := 0, 0
	graphPrepErrors := map[string]string{}
	if len(candidates) > 0 {
		graphPrepared, graphPrepErrors, err = l.materializeGraphCandidates(ctx, req, candidates)
		if err != nil {
			return nil, err
		}
		graphPrepFailed = len(graphPrepErrors)
	}
	results := l.evaluateCandidates(ctx, req, candidates, graphPrepErrors)

	success := make([]StrategyEvalResult, 0, len(results))
	failed := 0
	for _, r := range results {
		if strings.TrimSpace(r.Error) != "" {
			failed++
			continue
		}
		success = append(success, r)
	}
	if len(success) == 0 {
		return nil, fmt.Errorf("all strategy evaluations failed")
	}
	sortByResearchScoreDesc(success)
	topN := req.PersistTopN
	if topN > len(success) {
		topN = len(success)
	}
	runID := fmt.Sprintf("alphalab_%s", time.Now().UTC().Format("20060102_150405"))
	if err := l.saveTopStrategies(ctx, runID, req, success[:topN]); err != nil {
		return nil, err
	}

	best := success[0]
	return map[string]any{
		"source":              "alphalab",
		"mode":                req.Mode,
		"run_id":              runID,
		"factor_universe_size": len(dynamicFactors),
		"generated":           len(candidates),
		"graph_depth":         req.GraphDepth,
		"graph_ratio":         req.GraphRatio,
		"graph_ops":           req.GraphOps,
		"graph_budget":        req.GraphBudget,
		"graph_features_prepared": graphPrepared,
		"graph_features_failed":   graphPrepFailed,
		"evaluated":           len(results),
		"successful":          len(success),
		"failed":              failed,
		"walk_forward":        req.WalkForward,
		"wf_train_months":     req.WFTrainMonths,
		"wf_test_months":      req.WFTestMonths,
		"wf_step_months":      req.WFStepMonths,
		"persisted_top_n":     topN,
		"best_strategy_name":  best.Candidate.Name,
		"best_strategy_score": best.ResearchScore,
		"best_sharpe":         best.Sharpe,
		"best_drawdown":       best.MaxDrawdown,
		"best_win_rate":       best.WinRate,
	}, nil
}

func (l *AlphaLab) evaluateCandidates(ctx context.Context, req RunRequest, candidates []StrategyCandidate, graphPrepErrors map[string]string) []StrategyEvalResult {
	results := make([]StrategyEvalResult, 0, len(candidates))
	var mu sync.Mutex
	sem := make(chan struct{}, req.Concurrency)
	var wg sync.WaitGroup
	for _, c := range candidates {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if prepErr, ok := graphPrepErrors[c.StrategyHash]; ok {
				item := StrategyEvalResult{
					Candidate:       c,
					EffectiveModel:  "feature",
					EffectiveFactor: c.FeatureName,
					Error:           prepErr,
				}
				mu.Lock()
				results = append(results, item)
				mu.Unlock()
				return
			}
			item := l.evaluateCandidate(ctx, req, c)
			mu.Lock()
			results = append(results, item)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return results
}

func (l *AlphaLab) runGenetic(ctx context.Context, req RunRequest, dynamicFactors []string) (map[string]any, error) {
	seed := req.Seed
	if seed == 0 {
		seed = time.Now().UTC().UnixNano()
	}
	rng := rand.New(rand.NewSource(seed))
	population := l.initialGeneticPopulation(req, rng)
	if len(population) == 0 {
		return nil, fmt.Errorf("genetic population is empty")
	}

	generationBest := make([]map[string]any, 0, req.Generations)
	successAll := make([]StrategyEvalResult, 0, req.Generations*req.Population)
	failedAll := 0
	for gen := 1; gen <= req.Generations; gen++ {
		for i := range population {
			population[i].Generation = gen
		}
		results := l.evaluateCandidates(ctx, req, population, nil)
		success := make([]StrategyEvalResult, 0, len(results))
		for _, row := range results {
			if strings.TrimSpace(row.Error) != "" {
				failedAll++
				continue
			}
			success = append(success, row)
		}
		if len(success) == 0 {
			return nil, fmt.Errorf("genetic generation %d produced no successful evaluations", gen)
		}
		sortByResearchScoreDesc(success)
		best := success[0]
		generationBest = append(generationBest, map[string]any{
			"generation":     gen,
			"strategy_name":  best.Candidate.Name,
			"strategy_hash":  best.Candidate.StrategyHash,
			"research_score": best.ResearchScore,
			"sharpe":         best.Sharpe,
			"max_drawdown":   best.MaxDrawdown,
			"win_rate":       best.WinRate,
		})
		successAll = append(successAll, success...)
		if gen == req.Generations {
			break
		}
		population = l.evolveNextPopulation(req, rng, success, gen+1)
	}

	if len(successAll) == 0 {
		return nil, fmt.Errorf("all genetic strategy evaluations failed")
	}
	sortByResearchScoreDesc(successAll)
	topN := req.PersistTopN
	if topN > len(successAll) {
		topN = len(successAll)
	}
	runID := fmt.Sprintf("alphalab_genetic_%s", time.Now().UTC().Format("20060102_150405"))
	if err := l.saveTopStrategies(ctx, runID, req, successAll[:topN]); err != nil {
		return nil, err
	}
	best := successAll[0]
	return map[string]any{
		"source":               "alphalab",
		"mode":                 "genetic",
		"run_id":               runID,
		"factor_universe_size": len(dynamicFactors),
		"generations":          req.Generations,
		"population":           req.Population,
		"elite_count":          req.EliteCount,
		"mutation_rate":        req.MutationRate,
		"mutation_scale":       req.MutationScale,
		"seed":                 seed,
		"evaluated":            len(successAll) + failedAll,
		"successful":           len(successAll),
		"failed":               failedAll,
		"persisted_top_n":      topN,
		"best_by_generation":   generationBest,
		"best_strategy_name":   best.Candidate.Name,
		"best_strategy_score":  best.ResearchScore,
		"best_sharpe":          best.Sharpe,
		"best_drawdown":        best.MaxDrawdown,
		"best_win_rate":        best.WinRate,
	}, nil
}

func (l *AlphaLab) initialGeneticPopulation(req RunRequest, rng *rand.Rand) []StrategyCandidate {
	pop := make([]StrategyCandidate, 0, req.Population)
	pop = append(pop, newWeightedCandidate("gen_qv_seed", 0.4, 0.3, -0.3, 1, "", "", 0))
	pop = append(pop, newWeightedCandidate("gen_quality_seed", 0.7, 0.3, 0.0, 1, "", "", 0))
	for len(pop) < req.Population {
		roe, em, pe := randomWeightTriplet(rng)
		pop = append(pop, newWeightedCandidate(
			fmt.Sprintf("gen_0001_%04d", len(pop)+1),
			roe,
			em,
			pe,
			1,
			"",
			"",
			0,
		))
	}
	return dedupeAndLimitCandidates(pop, req.Population)
}

func (l *AlphaLab) evolveNextPopulation(req RunRequest, rng *rand.Rand, success []StrategyEvalResult, targetGeneration int) []StrategyCandidate {
	if len(success) == 0 {
		return l.initialGeneticPopulation(req, rng)
	}
	eliteN := req.EliteCount
	if eliteN > len(success) {
		eliteN = len(success)
	}
	elites := success[:eliteN]
	next := make([]StrategyCandidate, 0, req.Population)
	for i := 0; i < eliteN; i++ {
		e := elites[i].Candidate
		e.Generation = targetGeneration
		next = append(next, e)
	}
	attempts := 0
	for len(next) < req.Population && attempts < req.Population*20 {
		attempts++
		parentA := elites[rng.Intn(len(elites))].Candidate
		parentB := elites[rng.Intn(len(elites))].Candidate
		if parentA.StrategyHash == parentB.StrategyHash && len(elites) > 1 {
			continue
		}
		alpha := rng.Float64()
		roe := (alpha * parentA.ROEW) + ((1 - alpha) * parentB.ROEW)
		em := (alpha * parentA.EMW) + ((1 - alpha) * parentB.EMW)
		pe := (alpha * parentA.PEW) + ((1 - alpha) * parentB.PEW)
		roe, em, pe = mutateWeights(roe, em, pe, req.MutationRate, req.MutationScale, rng)
		child := newWeightedCandidate(
			fmt.Sprintf("gen_%04d_%04d", targetGeneration, len(next)+1),
			roe,
			em,
			pe,
			targetGeneration,
			parentA.StrategyHash,
			parentB.StrategyHash,
			req.MutationRate,
		)
		next = append(next, child)
	}
	if len(next) < req.Population {
		for len(next) < req.Population {
			roe, em, pe := randomWeightTriplet(rng)
			next = append(next, newWeightedCandidate(
				fmt.Sprintf("gen_%04d_%04d", targetGeneration, len(next)+1),
				roe,
				em,
				pe,
				targetGeneration,
				"",
				"",
				req.MutationRate,
			))
		}
	}
	return dedupeAndLimitCandidates(next, req.Population)
}

func mutateWeights(roe, em, pe, mutationRate, mutationScale float64, rng *rand.Rand) (float64, float64, float64) {
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UTC().UnixNano()))
	}
	if mutationRate > 0 && rng.Float64() < mutationRate {
		roe += (rng.NormFloat64() * mutationScale)
	}
	if mutationRate > 0 && rng.Float64() < mutationRate {
		em += (rng.NormFloat64() * mutationScale)
	}
	if mutationRate > 0 && rng.Float64() < mutationRate {
		pe += (rng.NormFloat64() * mutationScale)
	}
	roe = clampFloat64(roe, -1, 1)
	em = clampFloat64(em, -1, 1)
	pe = clampFloat64(pe, -1, 1)
	n := math.Abs(roe) + math.Abs(em) + math.Abs(pe)
	if n < 1e-8 {
		return 0.4, 0.3, -0.3
	}
	return roe / n, em / n, pe / n
}

func clampFloat64(v, minV, maxV float64) float64 {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}
