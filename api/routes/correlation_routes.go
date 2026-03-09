package routes

import (
	"context"
	"errors"
	"fmt"
	correlationengine "marketlens/data/engines/correlation"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	correlationEngineOnce sync.Once
	correlationEngineInst *correlationengine.CorrelationEngine
	correlationEngineErr  error
)

func getCorrelationEngine() (*correlationengine.CorrelationEngine, error) {
	correlationEngineOnce.Do(func() {
		cfg := correlationengine.CorrelationEngineConfig{
			ClickHouseEndpoint: envOrDefault("CORRELATION_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("CORRELATION_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("CORRELATION_TIMEOUT_SECONDS", 10),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			correlationEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		correlationEngineInst = correlationengine.NewCorrelationEngineWithConfig(cfg)
	})
	return correlationEngineInst, correlationEngineErr
}

func withCorrelationEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *correlationengine.CorrelationEngine) (any, error),
) {
	engine, err := getCorrelationEngine()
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

func CorrelationHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useFeature := strings.EqualFold(source, "feature")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	featureN := intQueryOrDefault(r, "feature_n", 20)
	if !useFeature && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	metric := strings.TrimSpace(r.URL.Query().Get("metric"))
	if metric == "" && !useFeature {
		metric = "price"
	}
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	withCorrelationEngine(w, r, func(ctx context.Context, e *correlationengine.CorrelationEngine) (any, error) {
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature {
			targetFeature := featureName
			if targetFeature == "" {
				targetFeature = metric
			}
			return e.CorrelationFeature(ctx, symbols, targetFeature, period)
		}
		return e.Correlation(ctx, symbols, metric, period)
	})
}

func CorrelationRollingHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	symbols := strings.TrimSpace(r.URL.Query().Get("symbols"))
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	useFeature := strings.EqualFold(source, "feature")
	featureName := strings.TrimSpace(r.URL.Query().Get("feature_name"))
	exchange := strings.TrimSpace(r.URL.Query().Get("exchange"))
	currency := strings.TrimSpace(r.URL.Query().Get("currency"))
	featureN := intQueryOrDefault(r, "feature_n", 20)
	if !useFeature && symbols == "" {
		writeError(w, http.StatusBadRequest, "symbols is required")
		return
	}
	metric := strings.TrimSpace(r.URL.Query().Get("metric"))
	if metric == "" && !useFeature {
		metric = "price"
	}
	period := strings.TrimSpace(r.URL.Query().Get("period"))
	if rawWindows := strings.TrimSpace(r.URL.Query().Get("windows")); rawWindows != "" {
		parts := strings.Split(rawWindows, ",")
		windows := make([]int, 0, len(parts))
		seen := map[int]struct{}{}
		for _, part := range parts {
			token := strings.TrimSpace(part)
			if token == "" {
				continue
			}
			parsed, err := strconv.Atoi(token)
			if err != nil || parsed <= 1 || parsed > 1000 {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid window: %s", token))
				return
			}
			if _, ok := seen[parsed]; ok {
				continue
			}
			seen[parsed] = struct{}{}
			windows = append(windows, parsed)
		}
		if len(windows) == 0 {
			writeError(w, http.StatusBadRequest, "windows is required")
			return
		}
		withCorrelationEngine(w, r, func(ctx context.Context, e *correlationengine.CorrelationEngine) (any, error) {
			if useFeature && symbols == "" {
				resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
				if err != nil {
					return nil, err
				}
				symbols = resolved
			}
			if useFeature {
				results := make([]map[string]any, 0, len(windows))
				for _, w := range windows {
					item, err := e.RollingCorrelationFeature(ctx, symbols, firstNonEmptyFeature(featureName, metric), period, w)
					if err != nil {
						return nil, err
					}
					results = append(results, map[string]any{
						"window": w,
						"result": item,
					})
				}
				return map[string]any{
					"source":      "clickhouse",
					"sourceMode":  "feature_store",
					"metric":      firstNonEmptyFeature(featureName, metric),
					"symbols":     strings.Split(symbols, ","),
					"windows":     windows,
					"results":     results,
				}, nil
			}
			return e.RollingCorrelationMulti(ctx, symbols, metric, period, windows)
		})
		return
	}
	window := 60
	if raw := strings.TrimSpace(r.URL.Query().Get("window")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 1 || parsed > 1000 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid window: %s", raw))
			return
		}
		window = parsed
	}
	withCorrelationEngine(w, r, func(ctx context.Context, e *correlationengine.CorrelationEngine) (any, error) {
		if useFeature && symbols == "" {
			resolved, err := e.ResolveSymbolsFromFeature(ctx, featureName, exchange, currency, featureN)
			if err != nil {
				return nil, err
			}
			symbols = resolved
		}
		if useFeature {
			return e.RollingCorrelationFeature(ctx, symbols, firstNonEmptyFeature(featureName, metric), period, window)
		}
		return e.RollingCorrelation(ctx, symbols, metric, period, window)
	})
}

func firstNonEmptyFeature(featureName, metric string) string {
	f := strings.TrimSpace(featureName)
	if f != "" {
		return f
	}
	return strings.TrimSpace(metric)
}
