package main

import (
	"context"
	"fmt"
	"log"
	automationstate "marketlens/api/automationstate"
	calendareventsengine "marketlens/data/engines/calendar_events"
	"marketlens/data/streaming"
	"strings"
	"sync/atomic"
	"time"
)

type calendarAutomationConfig struct {
	Enabled         bool
	RunOnStart      bool
	Interval        time.Duration
	RunTimeout      time.Duration
	RefreshInterval time.Duration
	RequestTimeout  time.Duration
	RequestInterval time.Duration
	BaseURL         string
	SiteURL         string
	TopicPrefix     string
	KafkaBrokers    []string
	Source          string
	AnnChannel      string
	ActionChannel   string
}

func loadCalendarAutomationConfig() calendarAutomationConfig {
	interval := durationSecondsEnvOrDefault("NSE_CALENDAR_AUTOMATION_INTERVAL_SECONDS", 1800)
	runTimeout := durationSecondsEnvOrDefault("NSE_CALENDAR_AUTOMATION_TIMEOUT_SECONDS", 240)
	refreshInterval := durationSecondsEnvOrDefault("NSE_CALENDAR_REFRESH_INTERVAL_SECONDS", 28800)
	requestInterval := durationMillisEnvOrDefault("NSE_CALENDAR_REQUEST_INTERVAL_MS", 1000)
	requestTimeout := durationMillisEnvOrDefault("NSE_CALENDAR_REQUEST_TIMEOUT_MS", 20000)

	brokers := csvList(envOrDefault("KAFKA_BROKERS", ""))
	return calendarAutomationConfig{
		Enabled:         boolEnvOrDefault("NSE_CALENDAR_AUTOMATION_ENABLED", true),
		RunOnStart:      boolEnvOrDefault("NSE_CALENDAR_AUTOMATION_RUN_ON_START", true),
		Interval:        interval,
		RunTimeout:      runTimeout,
		RefreshInterval: refreshInterval,
		RequestTimeout:  requestTimeout,
		RequestInterval: requestInterval,
		BaseURL:         envOrDefault("NSE_BASE_URL", "https://www.nseindia.com/api"),
		SiteURL:         envOrDefault("NSE_SITE_URL", "https://www.nseindia.com"),
		TopicPrefix:     envOrDefault("KAFKA_TOPIC_PREFIX", "market"),
		KafkaBrokers:    brokers,
		Source:          "nse",
		AnnChannel:      strings.ToLower(strings.TrimSpace(envOrDefault("NSE_CALENDAR_ANNOUNCEMENTS_CHANNEL", "calendar_announcements"))),
		ActionChannel:   strings.ToLower(strings.TrimSpace(envOrDefault("NSE_CALENDAR_ACTIONS_CHANNEL", "calendar_actions"))),
	}
}

func startCalendarAutomation(ctx context.Context, cfg calendarAutomationConfig) {
	automationstate.InitCalendar(automationstate.CalendarConfigSnapshot{
		Enabled:              cfg.Enabled,
		RunOnStart:           cfg.RunOnStart,
		IntervalSeconds:      int64(cfg.Interval.Seconds()),
		RunTimeoutSeconds:    int64(cfg.RunTimeout.Seconds()),
		RefreshIntervalHours: int64(cfg.RefreshInterval.Hours()),
	})

	if !cfg.Enabled {
		log.Print("calendar automation disabled")
		return
	}
	if len(cfg.KafkaBrokers) == 0 {
		log.Print("calendar automation disabled: KAFKA_BROKERS is empty")
		automationstate.MarkCalendarSkip("startup", "KAFKA_BROKERS is empty")
		return
	}

	engine := calendareventsengine.NewNSECalendarEngineWithConfig(calendareventsengine.NSECalendarEngineConfig{
		BaseURL:         cfg.BaseURL,
		SiteURL:         cfg.SiteURL,
		RequestTimeout:  cfg.RequestTimeout,
		RequestInterval: cfg.RequestInterval,
		RefreshInterval: cfg.RefreshInterval,
	})
	kafkaStream := streaming.NewKafkaStream(cfg.KafkaBrokers, cfg.TopicPrefix)
	engine.SetKafkaAnnouncementChannel(cfg.AnnChannel)
	engine.SetKafkaActionChannel(cfg.ActionChannel)
	engine.SetKafkaJSONChannelPublisher(func(callCtx context.Context, payload any, channel, key string) error {
		record, ok := payload.(map[string]any)
		if !ok {
			return fmt.Errorf("calendar payload must be map[string]any")
		}
		return kafkaStream.PublishNativeToSourceChannelWithKey(callCtx, cfg.Source, channel, key, record)
	})

	go func() {
		<-ctx.Done()
		_ = engine.Close()
		_ = kafkaStream.Close()
		log.Print("calendar automation stopped")
	}()

	var running int32
	runOnce := func(trigger string) {
		if !atomic.CompareAndSwapInt32(&running, 0, 1) {
			log.Printf("calendar automation skipped (%s): previous run still active", trigger)
			automationstate.MarkCalendarSkip(trigger, "previous run still active")
			return
		}
		defer atomic.StoreInt32(&running, 0)

		started := time.Now().UTC()
		automationstate.MarkCalendarStart(trigger)

		runCtx, cancel := context.WithTimeout(ctx, cfg.RunTimeout)
		_, runErr := engine.FetchCorporateCalendar(runCtx, "", "", "", "", "all")
		cancel()

		if runErr != nil {
			log.Printf("calendar automation failed (%s): %v", trigger, runErr)
		} else {
			log.Printf("calendar automation refresh complete (%s)", trigger)
		}
		automationstate.MarkCalendarFinish(trigger, started, runErr)
	}

	if cfg.RunOnStart {
		runOnce("startup")
	}

	go func() {
		ticker := time.NewTicker(cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce("ticker")
			}
		}
	}()

	log.Printf(
		"calendar automation enabled interval=%s timeout=%s refresh_interval=%s brokers=%d topic_prefix=%s",
		cfg.Interval.String(),
		cfg.RunTimeout.String(),
		cfg.RefreshInterval.String(),
		len(cfg.KafkaBrokers),
		cfg.TopicPrefix,
	)
}
