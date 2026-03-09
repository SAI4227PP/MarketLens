package routes

import (
	"context"
	"errors"
	alphalab "marketlens/research/alphalab"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	alphaLabOnce sync.Once
	alphaLabInst *alphalab.AlphaLab
	alphaLabErr  error
)

func getAlphaLab() (*alphalab.AlphaLab, error) {
	alphaLabOnce.Do(func() {
		cfg := alphalab.AlphaLabConfig{
			ClickHouseEndpoint: envOrDefault("ALPHALAB_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("ALPHALAB_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("ALPHALAB_TIMEOUT_SECONDS", 60),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			alphaLabErr = errors.New("clickhouse endpoint is required")
			return
		}
		alphaLabInst = alphalab.NewAlphaLabWithConfig(cfg)
	})
	return alphaLabInst, alphaLabErr
}

func withAlphaLab(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *alphalab.AlphaLab) (any, error),
) {
	lab, err := getAlphaLab()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 600*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, lab)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func AlphaLabRunHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	req := alphalab.RunRequest{
		Count:       intQueryOrDefault(r, "count", 500),
		Mode:        strings.TrimSpace(r.URL.Query().Get("mode")),
		Top:         intQueryOrDefault(r, "top", 50),
		TopK:        intQueryOrDefault(r, "top_k", 20),
		Period:      strings.TrimSpace(r.URL.Query().Get("period")),
		StartDate:   strings.TrimSpace(r.URL.Query().Get("start_date")),
		EndDate:     strings.TrimSpace(r.URL.Query().Get("end_date")),
		Rebalance:   strings.TrimSpace(r.URL.Query().Get("rebalance")),
		Neutralize:  strings.TrimSpace(r.URL.Query().Get("neutralize")),
		Exchange:    strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency:    strings.TrimSpace(r.URL.Query().Get("currency")),
		Concurrency: intQueryOrDefault(r, "concurrency", 8),
		PersistTopN: intQueryOrDefault(r, "persist_top_n", 20),
		WalkForward: parseBool(r.URL.Query().Get("walk_forward")),
		WFTrainMonths: intQueryOrDefault(r, "wf_train_months", 24),
		WFTestMonths:  intQueryOrDefault(r, "wf_test_months", 6),
		WFStepMonths:  intQueryOrDefault(r, "wf_step_months", 6),
		GraphDepth:    intQueryOrDefault(r, "graph_depth", 2),
		GraphRatio:    floatQueryOrDefault(r, "graph_ratio", 0.33),
		GraphOps:      strings.TrimSpace(r.URL.Query().Get("graph_ops")),
		GraphBudget:   intQueryOrDefault(r, "graph_budget", 600),
		Generations:   intQueryOrDefault(r, "generations", 20),
		Population:    intQueryOrDefault(r, "population", 200),
		EliteCount:    intQueryOrDefault(r, "elite_count", 40),
		MutationRate:  floatQueryOrDefault(r, "mutation_rate", 0.2),
		MutationScale: floatQueryOrDefault(r, "mutation_scale", 0.15),
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("seed")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			req.Seed = n
		}
	}
	withAlphaLab(w, r, func(ctx context.Context, l *alphalab.AlphaLab) (any, error) {
		return l.Run(ctx, req)
	})
}

func floatQueryOrDefault(r *http.Request, key string, fallback float64) float64 {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fallback
	}
	return v
}

func AlphaLabStrategiesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	runID := strings.TrimSpace(r.URL.Query().Get("run_id"))
	limit := intQueryOrDefault(r, "limit", 50)
	withAlphaLab(w, r, func(ctx context.Context, l *alphalab.AlphaLab) (any, error) {
		return l.ListStrategies(ctx, runID, limit)
	})
}
