package automationstate

import (
	"sync"
	"time"
)

type CalendarConfigSnapshot struct {
	Enabled              bool  `json:"enabled"`
	RunOnStart           bool  `json:"run_on_start"`
	IntervalSeconds      int64 `json:"interval_seconds"`
	RunTimeoutSeconds    int64 `json:"run_timeout_seconds"`
	RefreshIntervalHours int64 `json:"refresh_interval_hours"`
}

type CalendarSnapshot struct {
	Config         CalendarConfigSnapshot `json:"config"`
	Running        bool                   `json:"running"`
	LastStatus     string                 `json:"last_status"`
	LastTrigger    string                 `json:"last_trigger"`
	LastError      string                 `json:"last_error"`
	LastStartedAt  string                 `json:"last_started_at"`
	LastFinishedAt string                 `json:"last_finished_at"`
	LastDurationMs int64                  `json:"last_duration_ms"`
	RunsTotal      uint64                 `json:"runs_total"`
	SuccessTotal   uint64                 `json:"success_total"`
	FailedTotal    uint64                 `json:"failed_total"`
	SkippedTotal   uint64                 `json:"skipped_total"`
}

var (
	calendarMu    sync.Mutex
	calendarState = CalendarSnapshot{
		LastStatus: "idle",
	}
)

func InitCalendar(cfg CalendarConfigSnapshot) {
	calendarMu.Lock()
	defer calendarMu.Unlock()
	calendarState.Config = cfg
	if !cfg.Enabled {
		calendarState.LastStatus = "disabled"
	}
}

func MarkCalendarStart(trigger string) {
	calendarMu.Lock()
	defer calendarMu.Unlock()
	calendarState.Running = true
	calendarState.LastStatus = "running"
	calendarState.LastTrigger = trigger
	calendarState.LastError = ""
	calendarState.LastStartedAt = time.Now().UTC().Format(time.RFC3339)
}

func MarkCalendarSkip(trigger, reason string) {
	calendarMu.Lock()
	defer calendarMu.Unlock()
	calendarState.LastStatus = "skipped"
	calendarState.LastTrigger = trigger
	calendarState.LastError = reason
	calendarState.SkippedTotal++
}

func MarkCalendarFinish(trigger string, started time.Time, runErr error) {
	calendarMu.Lock()
	defer calendarMu.Unlock()
	now := time.Now().UTC()
	calendarState.Running = false
	calendarState.LastTrigger = trigger
	calendarState.LastFinishedAt = now.Format(time.RFC3339)
	calendarState.LastDurationMs = time.Since(started).Milliseconds()
	calendarState.RunsTotal++

	if runErr != nil {
		calendarState.LastStatus = "failed"
		calendarState.LastError = runErr.Error()
		calendarState.FailedTotal++
		return
	}

	calendarState.LastStatus = "ok"
	calendarState.LastError = ""
	calendarState.SuccessTotal++
}

func GetCalendar() CalendarSnapshot {
	calendarMu.Lock()
	defer calendarMu.Unlock()
	return calendarState
}
