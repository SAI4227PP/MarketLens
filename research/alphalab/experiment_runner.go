package alphalab

import (
	"context"
	"fmt"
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
