package routes

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	featurestoreengine "marketlens/data/engines/featurestore"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	featureStoreEngineOnce sync.Once
	featureStoreEngineInst *featurestoreengine.FeatureStoreEngine
	featureStoreEngineErr  error
)

func getFeatureStoreEngine() (*featurestoreengine.FeatureStoreEngine, error) {
	featureStoreEngineOnce.Do(func() {
		cfg := featurestoreengine.FeatureStoreConfig{
			ClickHouseEndpoint: envOrDefault("FEATURESTORE_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("FEATURESTORE_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("FEATURESTORE_TIMEOUT_SECONDS", 20),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			featureStoreEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		featureStoreEngineInst = featurestoreengine.NewFeatureStoreEngineWithConfig(cfg)
	})
	return featureStoreEngineInst, featureStoreEngineErr
}

func withFeatureStoreEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *featurestoreengine.FeatureStoreEngine) (any, error),
) {
	engine, err := getFeatureStoreEngine()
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

func FeatureDefinitionsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		enabledOnly := parseBool(strings.TrimSpace(r.URL.Query().Get("enabled")))
		withFeatureStoreEngine(w, r, func(ctx context.Context, e *featurestoreengine.FeatureStoreEngine) (any, error) {
			return e.ListDefinitions(ctx, enabledOnly)
		})
	case http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}
		defer r.Body.Close()
		var def featurestoreengine.FeatureDefinition
		if err := json.Unmarshal(body, &def); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		withFeatureStoreEngine(w, r, func(ctx context.Context, e *featurestoreengine.FeatureStoreEngine) (any, error) {
			return e.UpsertDefinition(ctx, def)
		})
	default:
		w.Header().Set("Allow", "GET, POST")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func FeatureStoreHandler(w http.ResponseWriter, r *http.Request) {
	action := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("action")))
	switch r.Method {
	case http.MethodGet:
		if action == "" {
			action = "query"
		}
		switch action {
		case "definitions":
			FeatureDefinitionsHandler(w, r)
			return
		case "query":
			FeatureQueryHandler(w, r)
			return
		default:
			writeError(w, http.StatusBadRequest, "invalid action for GET: use definitions or query")
			return
		}
	case http.MethodPost:
		if action == "" {
			action = "compute"
		}
		switch action {
		case "definitions":
			FeatureDefinitionsHandler(w, r)
			return
		case "compute":
			FeatureComputeHandler(w, r)
			return
		case "compute-all":
			FeatureComputeAllHandler(w, r)
			return
		default:
			writeError(w, http.StatusBadRequest, "invalid action for POST: use definitions, compute, or compute-all")
			return
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func FeatureComputeHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	req := featurestoreengine.FeatureComputeRequest{
		FeatureName: strings.TrimSpace(r.URL.Query().Get("feature_name")),
		FromDate:    strings.TrimSpace(r.URL.Query().Get("from_date")),
		ToDate:      strings.TrimSpace(r.URL.Query().Get("to_date")),
		Exchange:    strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency:    strings.TrimSpace(r.URL.Query().Get("currency")),
	}
	withFeatureStoreEngine(w, r, func(ctx context.Context, e *featurestoreengine.FeatureStoreEngine) (any, error) {
		return e.ComputeFeature(ctx, req)
	})
}

func FeatureComputeAllHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	req := featurestoreengine.FeatureComputeRequest{
		FromDate: strings.TrimSpace(r.URL.Query().Get("from_date")),
		ToDate:   strings.TrimSpace(r.URL.Query().Get("to_date")),
		Exchange: strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency: strings.TrimSpace(r.URL.Query().Get("currency")),
	}
	withFeatureStoreEngine(w, r, func(ctx context.Context, e *featurestoreengine.FeatureStoreEngine) (any, error) {
		return e.ComputeFeature(ctx, req)
	})
}

func FeatureQueryHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	limit := 1000
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			limit = n
		}
	}
	req := featurestoreengine.FeatureQueryRequest{
		Features: strings.TrimSpace(r.URL.Query().Get("features")),
		Symbols:  strings.TrimSpace(r.URL.Query().Get("symbols")),
		FromDate: strings.TrimSpace(r.URL.Query().Get("from_date")),
		ToDate:   strings.TrimSpace(r.URL.Query().Get("to_date")),
		Exchange: strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency: strings.TrimSpace(r.URL.Query().Get("currency")),
		Limit:    limit,
	}
	withFeatureStoreEngine(w, r, func(ctx context.Context, e *featurestoreengine.FeatureStoreEngine) (any, error) {
		return e.QueryFeatures(ctx, req)
	})
}
