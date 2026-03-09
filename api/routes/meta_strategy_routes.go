package routes

import (
	"context"
	"errors"
	metastrategy "marketlens/research/metastrategy"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	metaStrategyOnce sync.Once
	metaStrategyInst *metastrategy.Engine
	metaStrategyErr  error
)

func getMetaStrategyEngine() (*metastrategy.Engine, error) {
	metaStrategyOnce.Do(func() {
		cfg := metastrategy.Config{
			ClickHouseEndpoint: envOrDefault("METASTRATEGY_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("METASTRATEGY_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("METASTRATEGY_TIMEOUT_SECONDS", 20),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			metaStrategyErr = errors.New("clickhouse endpoint is required")
			return
		}
		metaStrategyInst = metastrategy.NewWithConfig(cfg)
	})
	return metaStrategyInst, metaStrategyErr
}

func withMetaStrategyEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *metastrategy.Engine) (any, error),
) {
	engine, err := getMetaStrategyEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func MetaStrategySelectHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	req := metastrategy.SelectRequest{
		RunID:          strings.TrimSpace(r.URL.Query().Get("run_id")),
		SelectN:        intQueryOrDefault(r, "select_n", 10),
		CandidatePool:  intQueryOrDefault(r, "candidate_pool", 200),
		MaxCorrelation: floatQueryOrDefault(r, "max_correlation", 0.75),
		LookbackDays:   intQueryOrDefault(r, "lookback_days", 252),
		MinSharpe:      floatQueryOrDefault(r, "min_sharpe", -999),
		MaxDrawdown:    floatQueryOrDefault(r, "max_drawdown", 0),
		MinCapacity:    floatQueryOrDefault(r, "min_capacity", 0),
	}
	withMetaStrategyEngine(w, r, func(ctx context.Context, e *metastrategy.Engine) (any, error) {
		return e.Select(ctx, req)
	})
}

func MetaStrategyOptimizeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	req := metastrategy.OptimizeRequest{
		RunID:          strings.TrimSpace(r.URL.Query().Get("run_id")),
		SelectN:        intQueryOrDefault(r, "select_n", 10),
		CandidatePool:  intQueryOrDefault(r, "candidate_pool", 200),
		MaxCorrelation: floatQueryOrDefault(r, "max_correlation", 0.75),
		LookbackDays:   intQueryOrDefault(r, "lookback_days", 252),
		MinSharpe:      floatQueryOrDefault(r, "min_sharpe", -999),
		MaxDrawdown:    floatQueryOrDefault(r, "max_drawdown", 0),
		MinCapacity:    floatQueryOrDefault(r, "min_capacity", 0),
		Objective:      strings.TrimSpace(r.URL.Query().Get("objective")),
		RiskFreeRate:   floatQueryOrDefault(r, "risk_free_rate", 0.02),
		ShrinkageAlpha: floatQueryOrDefault(r, "shrinkage_alpha", 0.10),
		MaxWeight:      floatQueryOrDefault(r, "max_weight", 1.0),
		TurnoverLambda: floatQueryOrDefault(r, "turnover_lambda", 0.0),
		PrevWeights:    strings.TrimSpace(r.URL.Query().Get("prev_weights")),
		Persist:        true,
		ApplyHealth:    true,
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("persist")); raw != "" {
		req.Persist = parseBool(raw)
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("apply_health")); raw != "" {
		req.ApplyHealth = parseBool(raw)
	}
	withMetaStrategyEngine(w, r, func(ctx context.Context, e *metastrategy.Engine) (any, error) {
		return e.Optimize(ctx, req)
	})
}

func StrategyHealthHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	req := metastrategy.HealthRequest{
		RunID:         strings.TrimSpace(r.URL.Query().Get("run_id")),
		CandidatePool: intQueryOrDefault(r, "candidate_pool", 200),
		LookbackDays:  intQueryOrDefault(r, "lookback_days", 252),
		Persist:       true,
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("persist")); raw != "" {
		req.Persist = parseBool(raw)
	}
	withMetaStrategyEngine(w, r, func(ctx context.Context, e *metastrategy.Engine) (any, error) {
		return e.StrategyHealth(ctx, req)
	})
}
