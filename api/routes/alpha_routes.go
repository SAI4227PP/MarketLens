package routes

import (
	"context"
	"errors"
	alphaengine "marketlens/data/engines/alpha"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	alphaEngineOnce sync.Once
	alphaEngineInst *alphaengine.AlphaEngine
	alphaEngineErr  error
)

func getAlphaEngine() (*alphaengine.AlphaEngine, error) {
	alphaEngineOnce.Do(func() {
		cfg := alphaengine.AlphaEngineConfig{
			ClickHouseEndpoint: envOrDefault("ALPHA_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("ALPHA_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("ALPHA_TIMEOUT_SECONDS", 15),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			alphaEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		alphaEngineInst = alphaengine.NewAlphaEngineWithConfig(cfg)
	})
	return alphaEngineInst, alphaEngineErr
}

func withAlphaEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *alphaengine.AlphaEngine) (any, error),
) {
	engine, err := getAlphaEngine()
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

func AlphaSignalsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	req := alphaengine.AlphaSignalRequest{
		Source:      strings.TrimSpace(strings.ToLower(r.URL.Query().Get("source"))),
		FeatureName: strings.TrimSpace(strings.ToLower(r.URL.Query().Get("feature_name"))),
		Strategy:    strings.TrimSpace(strings.ToLower(r.URL.Query().Get("strategy"))),
		Horizon:     strings.TrimSpace(strings.ToLower(r.URL.Query().Get("horizon"))),
		RunID:       strings.TrimSpace(r.URL.Query().Get("run_id")),
		ApplyHealth: parseBool(r.URL.Query().Get("apply_health")),
		Exchange:    strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency:    strings.TrimSpace(r.URL.Query().Get("currency")),
		Sector:      strings.TrimSpace(r.URL.Query().Get("sector")),
		LongN:       intQueryOrDefault(r, "long_n", 20),
		ShortN:      intQueryOrDefault(r, "short_n", 20),
		Persist:     parseBool(r.URL.Query().Get("persist")),
	}
	withAlphaEngine(w, r, func(ctx context.Context, e *alphaengine.AlphaEngine) (any, error) {
		return e.GenerateSignals(ctx, req)
	})
}
