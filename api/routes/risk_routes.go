package routes

import (
	"context"
	"errors"
	"net/http"
	riskengine "marketlens/data/engines/risk"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	riskEngineOnce sync.Once
	riskEngineInst *riskengine.RiskEngine
	riskEngineErr  error
)

func getRiskEngine() (*riskengine.RiskEngine, error) {
	riskEngineOnce.Do(func() {
		cfg := riskengine.RiskEngineConfig{
			ClickHouseEndpoint: envOrDefault("RISK_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("RISK_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("RISK_TIMEOUT_SECONDS", 20),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			riskEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		riskEngineInst = riskengine.NewRiskEngineWithConfig(cfg)
	})
	return riskEngineInst, riskEngineErr
}

func withRiskEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *riskengine.RiskEngine) (any, error),
) {
	engine, err := getRiskEngine()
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

func PortfolioRiskHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	if symbols == "" {
		symbols = strings.TrimSpace(r.URL.Query().Get("strategy_ids"))
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useFeature := strings.EqualFold(source, "feature")
	useStrategy := strings.EqualFold(source, "strategy")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	featureN := intQueryOrDefault(r, "feature_n", 20)
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	if !useFeature && !useStrategy && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	weights := strings.TrimSpace(r.URL.Query().Get("weights"))
	benchmark := strings.TrimSpace(r.URL.Query().Get("benchmark"))
	period := strings.TrimSpace(r.URL.Query().Get("period"))

	confidence := 0.95
	if raw := strings.TrimSpace(r.URL.Query().Get("confidence")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed <= 0 || parsed >= 1 {
			writeError(w, http.StatusBadRequest, "invalid confidence")
			return
		}
		confidence = parsed
	}
	limits := riskengine.RiskLimits{
		MaxVaR:            floatQueryOrDefault(r, "max_var", 0),
		MaxDrawdown:       floatQueryOrDefault(r, "max_drawdown", 0),
		MaxBeta:           floatQueryOrDefault(r, "max_beta", 0),
		MaxSectorExposure: floatQueryOrDefault(r, "max_sector_exposure", 0),
		MaxPositionSize:   floatQueryOrDefault(r, "max_position_size", 0),
	}

	withRiskEngine(w, r, func(ctx context.Context, e *riskengine.RiskEngine) (any, error) {
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		return e.RiskWithLimits(ctx, symbols, source, weights, benchmark, period, confidence, limits)
	})
}

func PortfolioRiskGraphHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	if symbols == "" {
		symbols = strings.TrimSpace(r.URL.Query().Get("strategy_ids"))
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useFeature := strings.EqualFold(source, "feature")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	featureN := intQueryOrDefault(r, "feature_n", 20)
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	minAbsCorr := floatQueryOrDefault(r, "min_abs_corr", 0.5)
	maxEdges := intQueryOrDefault(r, "max_edges", 1500)
	if !useFeature && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	withRiskEngine(w, r, func(ctx context.Context, e *riskengine.RiskEngine) (any, error) {
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		return e.RiskGraph(ctx, symbols, source, period, minAbsCorr, maxEdges)
	})
}
