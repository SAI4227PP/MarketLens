package routes

import "net/http"

// Legacy SEC-prefixed aliases kept for backward compatibility.
func SECInsiderTransactionsHandler(w http.ResponseWriter, r *http.Request) {
	FinnhubInsiderTransactionsHandler(w, r)
}

func SECInsiderSentimentHandler(w http.ResponseWriter, r *http.Request) {
	FinnhubInsiderSentimentHandler(w, r)
}

func SECFilingsHandler(w http.ResponseWriter, r *http.Request) {
	CompanyFundamentalsFinancialsReportedHandler(w, r)
}

func SECUniverseLoadStartHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	writeError(w, http.StatusNotImplemented, "sec universe load start is not supported in this build")
}

func SECUniverseLoadStopHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodPost) {
		return
	}
	writeError(w, http.StatusNotImplemented, "sec universe load stop is not supported in this build")
}

func SECUniverseLoadStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"running": false,
		"status":  "unsupported",
	})
}
