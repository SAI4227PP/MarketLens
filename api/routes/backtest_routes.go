package routes

import (
	"context"
	"errors"
	backtestengine "marketlens/data/engines/backtest"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	backtestEngineOnce sync.Once
	backtestEngineInst *backtestengine.BacktestEngine
	backtestEngineErr  error
)

func getBacktestEngine() (*backtestengine.BacktestEngine, error) {
	backtestEngineOnce.Do(func() {
		cfg := backtestengine.BacktestEngineConfig{
			ClickHouseEndpoint: envOrDefault("BACKTEST_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("BACKTEST_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("BACKTEST_TIMEOUT_SECONDS", 15),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			backtestEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		backtestEngineInst = backtestengine.NewBacktestEngineWithConfig(cfg)
	})
	return backtestEngineInst, backtestEngineErr
}

func withBacktestEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *backtestengine.BacktestEngine) (any, error),
) {
	engine, err := getBacktestEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func BacktestHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	factor := strings.TrimSpace(r.URL.Query().Get("factor"))
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	strategy := strings.TrimSpace(r.URL.Query().Get("strategy"))
	horizon := strings.TrimSpace(r.URL.Query().Get("horizon"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	roeW, roeWSet := parseOptionalFloat(r.URL.Query().Get("roe_w"))
	emW, emWSet := parseOptionalFloat(r.URL.Query().Get("em_w"))
	peW, peWSet := parseOptionalFloat(r.URL.Query().Get("pe_w"))
	useAlpha := strings.EqualFold(source, "alpha")
	useFeature := strings.EqualFold(source, "feature")
	if !useAlpha && !useFeature && factor == "" && model == "" && !(roeWSet || emWSet || peWSet) {
		writeError(w, http.StatusBadRequest, "factor or model or custom weights are required")
		return
	}
	top := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("top")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			top = n
		}
	}
	rebalance := strings.TrimSpace(r.URL.Query().Get("rebalance"))
	weighting := strings.TrimSpace(r.URL.Query().Get("weighting"))
	neutralize := strings.TrimSpace(r.URL.Query().Get("neutralize"))
	benchmark := strings.TrimSpace(r.URL.Query().Get("benchmark"))
	normalize := parseBool(r.URL.Query().Get("normalize"))
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	startDate := strings.TrimSpace(r.URL.Query().Get("start_date"))
	endDate := strings.TrimSpace(r.URL.Query().Get("end_date"))

	req := backtestengine.BacktestRequest{
		Source:    source,
		FeatureName: featureName,
		Factor:    factor,
		Model:     model,
		Strategy:  strategy,
		Horizon:   horizon,
		Exchange:  exchange,
		Currency:  currency,
		ROEWeight: roeW,
		EMWeight:  emW,
		PEWeight:  peW,
		Top:       top,
		Weighting: weighting,
		Neutralize: neutralize,
		Benchmark: benchmark,
		Rebalance: rebalance,
		Normalize: normalize,
		Period:    period,
		StartDate: startDate,
		EndDate:   endDate,
	}
	withBacktestEngine(w, r, func(ctx context.Context, e *backtestengine.BacktestEngine) (any, error) {
		return e.Run(ctx, req)
	})
}

func BacktestDecayHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	factor := strings.TrimSpace(r.URL.Query().Get("factor"))
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	strategy := strings.TrimSpace(r.URL.Query().Get("strategy"))
	horizon := strings.TrimSpace(r.URL.Query().Get("horizon"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	roeW, roeWSet := parseOptionalFloat(r.URL.Query().Get("roe_w"))
	emW, emWSet := parseOptionalFloat(r.URL.Query().Get("em_w"))
	peW, peWSet := parseOptionalFloat(r.URL.Query().Get("pe_w"))
	useAlpha := strings.EqualFold(source, "alpha")
	useFeature := strings.EqualFold(source, "feature")
	if !useAlpha && !useFeature && factor == "" && model == "" && !(roeWSet || emWSet || peWSet) {
		writeError(w, http.StatusBadRequest, "factor or model or custom weights are required")
		return
	}
	top := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("top")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			top = n
		}
	}
	weighting := strings.TrimSpace(r.URL.Query().Get("weighting"))
	neutralize := strings.TrimSpace(r.URL.Query().Get("neutralize"))
	normalize := parseBool(r.URL.Query().Get("normalize"))
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	startDate := strings.TrimSpace(r.URL.Query().Get("start_date"))
	endDate := strings.TrimSpace(r.URL.Query().Get("end_date"))

	req := backtestengine.BacktestRequest{
		Source:    source,
		FeatureName: featureName,
		Factor:    factor,
		Model:     model,
		Strategy:  strategy,
		Horizon:   horizon,
		Exchange:  exchange,
		Currency:  currency,
		ROEWeight: roeW,
		EMWeight:  emW,
		PEWeight:  peW,
		Top:       top,
		Weighting: weighting,
		Neutralize: neutralize,
		Normalize: normalize,
		Period:    period,
		StartDate: startDate,
		EndDate:   endDate,
	}
	withBacktestEngine(w, r, func(ctx context.Context, e *backtestengine.BacktestEngine) (any, error) {
		return e.RunDecay(ctx, req)
	})
}

func parseOptionalFloat(raw string) (float64, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

func parseBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
