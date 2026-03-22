package main

import (
	"context"
	"log"
	"marketlens/api/routes"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	startFeatureFactorAutomation(rootCtx, loadAutomationConfig())
	startMarketRealtimeRuntime(rootCtx)
	startCalendarAutomation(rootCtx, loadCalendarAutomationConfig())

	mux := routes.NewMux()
	mux.HandleFunc("/v1/features/automation/status", FeatureAutomationStatusHandler)

	addr := envOrDefault("API_ADDR", ":8080")
	readHeaderTimeout := durationMsEnvOrDefault("API_READ_HEADER_TIMEOUT_MS", 2000)
	readTimeout := durationMsEnvOrDefault("API_READ_TIMEOUT_MS", 10000)
	writeTimeout := durationMsEnvOrDefault("API_WRITE_TIMEOUT_MS", 10000)
	idleTimeout := durationMsEnvOrDefault("API_IDLE_TIMEOUT_MS", 60000)
	shutdownTimeout := durationMsEnvOrDefault("API_SHUTDOWN_TIMEOUT_MS", 10000)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("api server listening on %s", srv.Addr)
		errCh <- srv.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("shutdown signal received: %s", sig.String())
		rootCancel()
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Fatalf("graceful shutdown failed: %v", err)
		}
		log.Print("api server stopped")
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("api server failed: %v", err)
		}
	}
}

func envOrDefault(key, fallback string) string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v
}

func durationMsEnvOrDefault(key string, fallbackMs int) time.Duration {
	raw := os.Getenv(key)
	if raw == "" {
		return time.Duration(fallbackMs) * time.Millisecond
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return time.Duration(fallbackMs) * time.Millisecond
	}
	return time.Duration(parsed) * time.Millisecond
}
