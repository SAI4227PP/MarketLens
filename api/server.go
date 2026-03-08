package main

import (
	"log"
	"marketlens/api/routes"
	"net/http"
	"time"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/v1/volatility", routes.VolatilityHandler)
	mux.HandleFunc("/v1/market-analysis", routes.MarketAnalysisHandler)

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}

	log.Printf("api server listening on %s", srv.Addr)
	log.Fatal(srv.ListenAndServe())
}
