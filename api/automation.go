package main

import (
	"context"
	"encoding/json"
	"log"
	"marketlens/api/automationstate"
	factorlibengine "marketlens/data/engines/factorlib"
	featurestoreengine "marketlens/data/engines/featurestore"
	"net/http"
	"marketlens/data/storage"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type featureFactorAutomation struct {
	cfg automationConfig
}

type automationConfig struct {
	Enabled            bool
	RunOnStart         bool
	Interval           time.Duration
	LookbackDays       int
	RealtimeFeatures   bool
	FeatureOverlapDays int
	Exchange           string
	Currency           string
	ComputeFeatures    bool
	ComputeFactors     bool
	EnsureSchemaOnBoot bool
	ClickHouseEndpoint string
	ClickHouseDatabase string
}

func loadAutomationConfig() automationConfig {
	endpoint := strings.TrimSpace(os.Getenv("FEATURE_AUTOMATION_CLICKHOUSE_ENDPOINT"))
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("FINNHUB_CLICKHOUSE_ENDPOINT"))
	}
	if endpoint == "" {
		endpoint = "http://localhost:8123"
	}
	database := strings.TrimSpace(os.Getenv("FEATURE_AUTOMATION_CLICKHOUSE_DATABASE"))
	if database == "" {
		database = strings.TrimSpace(os.Getenv("FINNHUB_CLICKHOUSE_DATABASE"))
	}
	if database == "" {
		database = "market_data"
	}
	intervalMinutes := intEnvOrDefault("FEATURE_AUTOMATION_INTERVAL_MINUTES", 60)
	if intervalMinutes <= 0 {
		intervalMinutes = 60
	}
	interval := time.Duration(intervalMinutes) * time.Minute
	intervalSeconds := intEnvOrDefault("FEATURE_AUTOMATION_INTERVAL_SECONDS", 0)
	if intervalSeconds > 0 {
		interval = time.Duration(intervalSeconds) * time.Second
	}
	lookbackDays := intEnvOrDefault("FEATURE_AUTOMATION_LOOKBACK_DAYS", 30)
	if lookbackDays <= 0 {
		lookbackDays = 30
	}
	featureOverlapDays := intEnvOrDefault("FEATURE_AUTOMATION_FEATURE_OVERLAP_DAYS", 2)
	if featureOverlapDays <= 0 {
		featureOverlapDays = 2
	}
	return automationConfig{
		Enabled:            boolEnvOrDefault("FEATURE_AUTOMATION_ENABLED", false),
		RunOnStart:         boolEnvOrDefault("FEATURE_AUTOMATION_RUN_ON_START", true),
		Interval:           interval,
		LookbackDays:       lookbackDays,
		RealtimeFeatures:   boolEnvOrDefault("FEATURE_AUTOMATION_REALTIME_FEATURES", true),
		FeatureOverlapDays: featureOverlapDays,
		Exchange:           strings.ToUpper(strings.TrimSpace(os.Getenv("FEATURE_AUTOMATION_EXCHANGE"))),
		Currency:           strings.ToUpper(strings.TrimSpace(os.Getenv("FEATURE_AUTOMATION_CURRENCY"))),
		ComputeFeatures:    boolEnvOrDefault("FEATURE_AUTOMATION_COMPUTE_FEATURES", true),
		ComputeFactors:     boolEnvOrDefault("FEATURE_AUTOMATION_COMPUTE_FACTORS", true),
		EnsureSchemaOnBoot: boolEnvOrDefault("FEATURE_AUTOMATION_ENSURE_SCHEMA", true),
		ClickHouseEndpoint: endpoint,
		ClickHouseDatabase: database,
	}
}

func startFeatureFactorAutomation(ctx context.Context, cfg automationConfig) {
	automationstate.Init(automationstate.ConfigSnapshot{
		Enabled:            cfg.Enabled,
		RunOnStart:         cfg.RunOnStart,
		IntervalSeconds:    int64(cfg.Interval.Seconds()),
		RealtimeFeatures:   cfg.RealtimeFeatures,
		FeatureOverlapDays: cfg.FeatureOverlapDays,
		Exchange:           cfg.Exchange,
		Currency:           cfg.Currency,
		ComputeFeatures:    cfg.ComputeFeatures,
		ComputeFactors:     cfg.ComputeFactors,
		EnsureSchemaOnBoot: cfg.EnsureSchemaOnBoot,
	})
	if !cfg.Enabled {
		log.Print("feature automation disabled")
		return
	}
	a := &featureFactorAutomation{cfg: cfg}
	a.start(ctx)
}

func (a *featureFactorAutomation) start(ctx context.Context) {
	log.Printf(
		"feature automation enabled interval=%s lookback_days=%d realtime_features=%t overlap_days=%d exchange=%q currency=%q features=%t factors=%t",
		a.cfg.Interval.String(),
		a.cfg.LookbackDays,
		a.cfg.RealtimeFeatures,
		a.cfg.FeatureOverlapDays,
		a.cfg.Exchange,
		a.cfg.Currency,
		a.cfg.ComputeFeatures,
		a.cfg.ComputeFactors,
	)
	if a.cfg.EnsureSchemaOnBoot {
		schemaCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		store := storage.NewClickHouseRecordStore(a.cfg.ClickHouseEndpoint, a.cfg.ClickHouseDatabase, "rest_data")
		if err := store.Setup(schemaCtx); err != nil {
			log.Printf("feature automation schema setup warning: %v", err)
		} else {
			log.Print("feature automation schema setup complete")
		}
		cancel()
	}

	featureEngine := featurestoreengine.NewFeatureStoreEngineWithConfig(featurestoreengine.FeatureStoreConfig{
		ClickHouseEndpoint: a.cfg.ClickHouseEndpoint,
		ClickHouseDatabase: a.cfg.ClickHouseDatabase,
		RequestTimeout:     20 * time.Second,
	})
	factorEngine := factorlibengine.NewFactorLibraryEngineWithConfig(factorlibengine.FactorLibraryConfig{
		ClickHouseEndpoint: a.cfg.ClickHouseEndpoint,
		ClickHouseDatabase: a.cfg.ClickHouseDatabase,
		RequestTimeout:     30 * time.Second,
	})

	var running int32
	runOnce := func(trigger string) {
		if !atomic.CompareAndSwapInt32(&running, 0, 1) {
			log.Printf("feature automation skipped (%s): previous run still active", trigger)
			automationstate.MarkSkip(trigger, "previous run still active")
			return
		}
		defer atomic.StoreInt32(&running, 0)
		started := time.Now().UTC()
		automationstate.MarkStart(trigger)

		now := time.Now().UTC()
		from := now.AddDate(0, 0, -a.cfg.LookbackDays).Format("2006-01-02")
		to := now.Format("2006-01-02")
		if a.cfg.RealtimeFeatures {
			from = ""
		}
		jobCtx, cancel := context.WithTimeout(ctx, a.cfg.Interval)
		defer cancel()

		featureErrMsg := ""
		factorErrMsg := ""
		if a.cfg.ComputeFeatures {
			out, err := featureEngine.ComputeFeature(jobCtx, featurestoreengine.FeatureComputeRequest{
				FromDate: from,
				ToDate:   to,
				Exchange: a.cfg.Exchange,
				Currency: a.cfg.Currency,
				Incremental: a.cfg.RealtimeFeatures,
				OverlapDays: a.cfg.FeatureOverlapDays,
			})
			if err != nil {
				log.Printf("feature automation features failed (%s): %v", trigger, err)
				featureErrMsg = err.Error()
			} else {
				log.Printf("feature automation features done (%s): %v", trigger, out)
			}
		}
		if a.cfg.ComputeFactors {
			out, err := factorEngine.ComputeFactor(jobCtx, factorlibengine.FactorComputeRequest{
				FromDate: from,
				ToDate:   to,
				Exchange: a.cfg.Exchange,
				Currency: a.cfg.Currency,
			})
			if err != nil {
				log.Printf("feature automation factors failed (%s): %v", trigger, err)
				factorErrMsg = err.Error()
			} else {
				log.Printf("feature automation factors done (%s): %v", trigger, out)
			}
		}
		automationstate.MarkFinish(trigger, started, featureErrMsg, factorErrMsg)
	}

	if a.cfg.RunOnStart {
		runOnce("startup")
	}
	go func() {
		ticker := time.NewTicker(a.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				log.Print("feature automation stopped")
				return
			case <-ticker.C:
				runOnce("ticker")
			}
		}
	}()
}

func boolEnvOrDefault(key string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if raw == "" {
		return fallback
	}
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func intEnvOrDefault(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return n
}

func FeatureAutomationStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		automationWriteJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}

	automationWriteJSON(w, http.StatusOK, map[string]any{
		"source": "in-process",
		"status": automationstate.Get(),
	})
}

func automationWriteJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}
