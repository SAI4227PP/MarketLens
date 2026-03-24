package main

import (
	"context"
	"log"
	"marketlens/api/routes"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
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
	handler := http.Handler(mux)
	if !boolEnvOrDefault("API_DISABLE_CORS", false) {
		handler = withCORS(mux)
	}

	addr := envOrDefault("API_ADDR", ":8080")
	readHeaderTimeout := durationMsEnvOrDefault("API_READ_HEADER_TIMEOUT_MS", 2000)
	readTimeout := durationMsEnvOrDefault("API_READ_TIMEOUT_MS", 10000)
	writeTimeout := durationMsEnvOrDefault("API_WRITE_TIMEOUT_MS", 10000)
	idleTimeout := durationMsEnvOrDefault("API_IDLE_TIMEOUT_MS", 60000)
	shutdownTimeout := durationMsEnvOrDefault("API_SHUTDOWN_TIMEOUT_MS", 10000)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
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

func boolEnvOrDefault(key string, fallback bool) bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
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

func withCORS(next http.Handler) http.Handler {
	allowedOriginsRaw := strings.TrimSpace(envOrDefault("API_CORS_ALLOWED_ORIGINS", "*"))
	allowAny := allowedOriginsRaw == "*"
	allowedOrigins := make(map[string]struct{})
	if !allowAny {
		for _, origin := range strings.Split(allowedOriginsRaw, ",") {
			origin = strings.TrimSpace(origin)
			if origin == "" {
				continue
			}
			allowedOrigins[origin] = struct{}{}
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if allowAny {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else if origin != "" {
			if _, ok := allowedOrigins[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
			}
		}

		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With, Accept, Origin")
		w.Header().Set("Access-Control-Max-Age", "600")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
