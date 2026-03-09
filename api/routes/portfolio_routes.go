package routes

import (
	"context"
	"errors"
	"net/http"
	portfolioengine "marketlens/data/engines/portfolio"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	portfolioEngineOnce sync.Once
	portfolioEngineInst *portfolioengine.PortfolioEngine
	portfolioEngineErr  error
)

func getPortfolioEngine() (*portfolioengine.PortfolioEngine, error) {
	portfolioEngineOnce.Do(func() {
		cfg := portfolioengine.PortfolioEngineConfig{
			ClickHouseEndpoint: envOrDefault("PORTFOLIO_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("PORTFOLIO_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("PORTFOLIO_TIMEOUT_SECONDS", 20),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			portfolioEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		portfolioEngineInst = portfolioengine.NewPortfolioEngineWithConfig(cfg)
	})
	return portfolioEngineInst, portfolioEngineErr
}

func withPortfolioEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *portfolioengine.PortfolioEngine) (any, error),
) {
	engine, err := getPortfolioEngine()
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

func PortfolioOptimizeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	if symbols == "" {
		symbols = strings.TrimSpace(r.URL.Query().Get("strategy_ids"))
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useAlpha := strings.EqualFold(source, "alpha")
	useFeature := strings.EqualFold(source, "feature")
	useStrategy := strings.EqualFold(source, "strategy")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	strategy := strings.TrimSpace(r.URL.Query().Get("strategy"))
	horizon := strings.TrimSpace(r.URL.Query().Get("horizon"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	alphaN := intQueryOrDefault(r, "alpha_n", 20)
	featureN := intQueryOrDefault(r, "feature_n", alphaN)
	if !useAlpha && !useFeature && !useStrategy && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	riskFreeRate := 0.02
	if raw := strings.TrimSpace(r.URL.Query().Get("risk_free_rate")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid risk_free_rate")
			return
		}
		riskFreeRate = parsed
	}
	frontierPoints := 20
	if raw := strings.TrimSpace(r.URL.Query().Get("frontier_points")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 1 {
			writeError(w, http.StatusBadRequest, "invalid frontier_points")
			return
		}
		frontierPoints = parsed
	}
	shrinkageAlpha := 0.10
	if raw := strings.TrimSpace(r.URL.Query().Get("shrinkage_alpha")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed < 0 || parsed > 1 {
			writeError(w, http.StatusBadRequest, "invalid shrinkage_alpha")
			return
		}
		shrinkageAlpha = parsed
	}
	maxWeight := 1.0
	if raw := strings.TrimSpace(r.URL.Query().Get("max_weight")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed <= 0 || parsed > 1 {
			writeError(w, http.StatusBadRequest, "invalid max_weight")
			return
		}
		maxWeight = parsed
	}
	transactionCostLambda := 0.0
	if raw := strings.TrimSpace(r.URL.Query().Get("transaction_cost_lambda")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed < 0 {
			writeError(w, http.StatusBadRequest, "invalid transaction_cost_lambda")
			return
		}
		transactionCostLambda = parsed
	}
	prevWeights := strings.TrimSpace(r.URL.Query().Get("prev_weights"))
	withPortfolioEngine(w, r, func(ctx context.Context, e *portfolioengine.PortfolioEngine) (any, error) {
		if useAlpha && symbols == "" {
			resolved, err := e.ResolveSymbolsFromAlpha(ctx, strategy, horizon, exchange, currency, alphaN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		return e.Optimize(ctx, symbols, source, period, riskFreeRate, frontierPoints, shrinkageAlpha, maxWeight, transactionCostLambda, prevWeights)
	})
}

func PortfolioBacktestHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	if symbols == "" {
		symbols = strings.TrimSpace(r.URL.Query().Get("strategy_ids"))
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useAlpha := strings.EqualFold(source, "alpha")
	useFeature := strings.EqualFold(source, "feature")
	useStrategy := strings.EqualFold(source, "strategy")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	strategy := strings.TrimSpace(r.URL.Query().Get("strategy"))
	horizon := strings.TrimSpace(r.URL.Query().Get("horizon"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	alphaN := intQueryOrDefault(r, "alpha_n", 20)
	featureN := intQueryOrDefault(r, "feature_n", alphaN)
	if !useAlpha && !useFeature && !useStrategy && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	weights := strings.TrimSpace(r.URL.Query().Get("weights"))
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	rebalance := strings.TrimSpace(r.URL.Query().Get("rebalance"))

	initialCapital := 100000.0
	if raw := strings.TrimSpace(r.URL.Query().Get("initial_capital")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "invalid initial_capital")
			return
		}
		initialCapital = parsed
	}
	riskFreeRate := 0.0
	if raw := strings.TrimSpace(r.URL.Query().Get("risk_free_rate")); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid risk_free_rate")
			return
		}
		riskFreeRate = parsed
	}

	withPortfolioEngine(w, r, func(ctx context.Context, e *portfolioengine.PortfolioEngine) (any, error) {
		if useAlpha && symbols == "" {
			resolved, err := e.ResolveSymbolsFromAlpha(ctx, strategy, horizon, exchange, currency, alphaN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		return e.Backtest(ctx, symbols, source, weights, period, rebalance, initialCapital, riskFreeRate)
	})
}
