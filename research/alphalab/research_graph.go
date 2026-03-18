package alphalab

import (
	"context"
	featurestoreengine "marketlens/data/engines/featurestore"
	"strings"
	"sync"
)

func (l *AlphaLab) materializeGraphCandidates(ctx context.Context, req RunRequest, candidates []StrategyCandidate) (int, map[string]string, error) {
	errByHash := map[string]string{}
	if l.features == nil || len(candidates) == 0 {
		return 0, errByHash, nil
	}

	graph := make([]StrategyCandidate, 0, len(candidates))
	for _, c := range candidates {
		if !strings.EqualFold(strings.TrimSpace(c.Source), "feature") {
			continue
		}
		if strings.TrimSpace(c.FeatureName) == "" || strings.TrimSpace(c.Formula) == "" || strings.TrimSpace(c.StrategyHash) == "" {
			errByHash[c.StrategyHash] = "invalid graph candidate metadata"
			continue
		}
		graph = append(graph, c)
	}
	if len(graph) == 0 {
		return 0, errByHash, nil
	}
	budget := req.GraphBudget
	if budget <= 0 {
		budget = len(graph)
	}
	if budget > len(graph) {
		budget = len(graph)
	}
	for i := budget; i < len(graph); i++ {
		errByHash[graph[i].StrategyHash] = "graph materialization budget exceeded"
	}
	graph = graph[:budget]

	sem := make(chan struct{}, maxInt(1, min(req.Concurrency, 16)))
	var wg sync.WaitGroup
	var mu sync.Mutex
	success := 0
	for _, c := range graph {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			def := featurestoreengine.FeatureDefinition{
				FeatureName:    c.FeatureName,
				Expression:     c.Formula,
				Frequency:      "daily",
				Category:       "alpha_graph",
				SourceTable:    "factor_snapshot",
				Enabled:        true,
				LookbackWindow: 252,
			}
			if _, err := l.features.UpsertDefinition(ctx, def); err != nil {
				mu.Lock()
				errByHash[c.StrategyHash] = err.Error()
				mu.Unlock()
				return
			}
			_, err := l.features.ComputeFeature(ctx, featurestoreengine.FeatureComputeRequest{
				FeatureName: c.FeatureName,
				FromDate:    strings.TrimSpace(req.StartDate),
				ToDate:      strings.TrimSpace(req.EndDate),
				Exchange:    strings.TrimSpace(req.Exchange),
				Currency:    strings.TrimSpace(req.Currency),
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errByHash[c.StrategyHash] = err.Error()
				return
			}
			success++
		}()
	}
	wg.Wait()
	return success, errByHash, nil
}
