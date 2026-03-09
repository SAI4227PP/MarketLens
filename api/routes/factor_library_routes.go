package routes

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	factorlibengine "marketlens/data/engines/factorlib"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	factorLibraryEngineOnce sync.Once
	factorLibraryEngineInst *factorlibengine.FactorLibraryEngine
	factorLibraryEngineErr  error
)

func getFactorLibraryEngine() (*factorlibengine.FactorLibraryEngine, error) {
	factorLibraryEngineOnce.Do(func() {
		cfg := factorlibengine.FactorLibraryConfig{
			ClickHouseEndpoint: envOrDefault("FACTORLIB_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("FACTORLIB_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("FACTORLIB_TIMEOUT_SECONDS", 20),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			factorLibraryEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		factorLibraryEngineInst = factorlibengine.NewFactorLibraryEngineWithConfig(cfg)
	})
	return factorLibraryEngineInst, factorLibraryEngineErr
}

func withFactorLibraryEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *factorlibengine.FactorLibraryEngine) (any, error),
) {
	engine, err := getFactorLibraryEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func FactorDefinitionsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		enabledOnly := parseBool(strings.TrimSpace(r.URL.Query().Get("enabled")))
		withFactorLibraryEngine(w, r, func(ctx context.Context, e *factorlibengine.FactorLibraryEngine) (any, error) {
			return e.ListDefinitions(ctx, enabledOnly)
		})
	case http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}
		defer r.Body.Close()
		var def factorlibengine.FactorDefinition
		if err := json.Unmarshal(body, &def); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		withFactorLibraryEngine(w, r, func(ctx context.Context, e *factorlibengine.FactorLibraryEngine) (any, error) {
			return e.UpsertDefinition(ctx, def)
		})
	default:
		w.Header().Set("Allow", "GET, POST")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func FactorComputeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	req := factorlibengine.FactorComputeRequest{
		FactorName: strings.TrimSpace(r.URL.Query().Get("factor_name")),
		FromDate:   strings.TrimSpace(r.URL.Query().Get("from_date")),
		ToDate:     strings.TrimSpace(r.URL.Query().Get("to_date")),
		Exchange:   strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency:   strings.TrimSpace(r.URL.Query().Get("currency")),
	}
	withFactorLibraryEngine(w, r, func(ctx context.Context, e *factorlibengine.FactorLibraryEngine) (any, error) {
		return e.ComputeFactor(ctx, req)
	})
}

func FactorComputeAllHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	req := factorlibengine.FactorComputeRequest{
		FromDate: strings.TrimSpace(r.URL.Query().Get("from_date")),
		ToDate:   strings.TrimSpace(r.URL.Query().Get("to_date")),
		Exchange: strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency: strings.TrimSpace(r.URL.Query().Get("currency")),
	}
	withFactorLibraryEngine(w, r, func(ctx context.Context, e *factorlibengine.FactorLibraryEngine) (any, error) {
		return e.ComputeFactor(ctx, req)
	})
}
