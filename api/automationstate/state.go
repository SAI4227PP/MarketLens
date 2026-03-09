package automationstate

import (
	"sync"
	"time"
)

type ConfigSnapshot struct {
	Enabled            bool   `json:"enabled"`
	RunOnStart         bool   `json:"run_on_start"`
	IntervalSeconds    int64  `json:"interval_seconds"`
	RealtimeFeatures   bool   `json:"realtime_features"`
	FeatureOverlapDays int    `json:"feature_overlap_days"`
	Exchange           string `json:"exchange"`
	Currency           string `json:"currency"`
	ComputeFeatures    bool   `json:"compute_features"`
	ComputeFactors     bool   `json:"compute_factors"`
	EnsureSchemaOnBoot bool   `json:"ensure_schema_on_boot"`
}

type Snapshot struct {
	Config         ConfigSnapshot `json:"config"`
	Running        bool           `json:"running"`
	LastStatus     string         `json:"last_status"`
	LastTrigger    string         `json:"last_trigger"`
	LastError      string         `json:"last_error"`
	LastStartedAt  string         `json:"last_started_at"`
	LastFinishedAt string         `json:"last_finished_at"`
	LastDurationMs int64          `json:"last_duration_ms"`
	LastFeatureErr string         `json:"last_feature_error"`
	LastFactorErr  string         `json:"last_factor_error"`
	RunsTotal      uint64         `json:"runs_total"`
	SuccessTotal   uint64         `json:"success_total"`
	FailedTotal    uint64         `json:"failed_total"`
	SkippedTotal   uint64         `json:"skipped_total"`
}

var (
	mu    sync.Mutex
	state = Snapshot{
		LastStatus: "idle",
	}
)

func Init(cfg ConfigSnapshot) {
	mu.Lock()
	defer mu.Unlock()
	state.Config = cfg
	if !cfg.Enabled {
		state.LastStatus = "disabled"
	}
}

func MarkStart(trigger string) {
	mu.Lock()
	defer mu.Unlock()
	state.Running = true
	state.LastStatus = "running"
	state.LastTrigger = trigger
	state.LastError = ""
	state.LastFeatureErr = ""
	state.LastFactorErr = ""
	state.LastStartedAt = time.Now().UTC().Format(time.RFC3339)
}

func MarkSkip(trigger, reason string) {
	mu.Lock()
	defer mu.Unlock()
	state.LastStatus = "skipped"
	state.LastTrigger = trigger
	state.LastError = reason
	state.SkippedTotal++
}

func MarkFinish(trigger string, started time.Time, featureErr, factorErr string) {
	mu.Lock()
	defer mu.Unlock()
	now := time.Now().UTC()
	state.Running = false
	state.LastTrigger = trigger
	state.LastFinishedAt = now.Format(time.RFC3339)
	state.LastDurationMs = time.Since(started).Milliseconds()
	state.LastFeatureErr = featureErr
	state.LastFactorErr = factorErr
	state.RunsTotal++

	if featureErr != "" || factorErr != "" {
		state.LastStatus = "failed"
		state.FailedTotal++
		if featureErr != "" && factorErr != "" {
			state.LastError = "features: " + featureErr + "; factors: " + factorErr
		} else if featureErr != "" {
			state.LastError = "features: " + featureErr
		} else {
			state.LastError = "factors: " + factorErr
		}
		return
	}

	state.LastStatus = "ok"
	state.LastError = ""
	state.SuccessTotal++
}

func Get() Snapshot {
	mu.Lock()
	defer mu.Unlock()
	return state
}

