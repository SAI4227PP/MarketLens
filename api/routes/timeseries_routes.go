package routes

import (
	"context"
	"errors"
	timeseriesengine "marketlens/data/engines/timeseries"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	timeSeriesEngineOnce sync.Once
	timeSeriesEngineInst *timeseriesengine.TimeSeriesEngine
	timeSeriesEngineErr  error
)

func getTimeSeriesEngine() (*timeseriesengine.TimeSeriesEngine, error) {
	timeSeriesEngineOnce.Do(func() {
		cfg := timeseriesengine.TimeSeriesEngineConfig{
			ClickHouseEndpoint: envOrDefault("TIMESERIES_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("TIMESERIES_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("TIMESERIES_TIMEOUT_SECONDS", 10),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			timeSeriesEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		timeSeriesEngineInst = timeseriesengine.NewTimeSeriesEngineWithConfig(cfg)
	})
	return timeSeriesEngineInst, timeSeriesEngineErr
}

func withTimeSeriesEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *timeseriesengine.TimeSeriesEngine) (any, error),
) {
	engine, err := getTimeSeriesEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func TimeSeriesHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	metric := strings.TrimSpace(r.URL.Query().Get("metric"))
	metrics := strings.TrimSpace(r.URL.Query().Get("metrics"))
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	if symbols == "" {
		symbol := strings.TrimSpace(r.URL.Query().Get("symbol"))
		if symbol != "" {
			symbols = symbol
		}
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useAlpha := strings.EqualFold(source, "alpha")
	useFeature := strings.EqualFold(source, "feature")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	if metric == "" && metrics == "" && (!useFeature || featureName == "") {
		writeError(w, http.StatusBadRequest, "metric or metrics is required")
		return
	}
	strategy := strings.TrimSpace(r.URL.Query().Get("strategy"))
	horizon := strings.TrimSpace(r.URL.Query().Get("horizon"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	alphaN := intQueryOrDefault(r, "alpha_n", 20)
	featureN := intQueryOrDefault(r, "feature_n", alphaN)
	if !useAlpha && !useFeature && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbol or symbols is required")
		return
	}
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	interval := strings.TrimSpace(r.URL.Query().Get("interval"))
	forwardFill := parseBoolQuery(r.URL.Query().Get("forward_fill"))
	limit := 5000
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			limit = n
		}
	}
	withTimeSeriesEngine(w, r, func(ctx context.Context, e *timeseriesengine.TimeSeriesEngine) (any, error) {
		if useAlpha && symbols == "" {
			resolved, err := e.ResolveSymbolsFromAlpha(ctx, strategy, horizon, exchange, currency, alphaN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature && symbols == "" {
			seedFeature := featureName
			if seedFeature == "" {
				if metric != "" {
					seedFeature = metric
				} else {
					parts := strings.Split(metrics, ",")
					if len(parts) > 0 {
						seedFeature = strings.TrimSpace(parts[0])
					}
				}
			}
			resolved, err := e.ResolveSymbolsFromFeature(ctx, seedFeature, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature {
			if metrics != "" {
				return e.FetchFeatureMulti(ctx, symbols, metrics, period, interval, limit, forwardFill)
			}
			featureMetric := metric
			if strings.TrimSpace(featureMetric) == "" {
				featureMetric = featureName
			}
			return e.FetchFeature(ctx, symbols, featureMetric, period, interval, limit, forwardFill)
		}
		if metrics != "" {
			return e.FetchMulti(ctx, symbols, metrics, period, interval, limit, forwardFill)
		}
		return e.Fetch(ctx, symbols, metric, period, interval, limit, forwardFill)
	})
}

func parseBoolQuery(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
