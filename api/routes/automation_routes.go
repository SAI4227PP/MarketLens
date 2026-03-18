package routes

import (
	automationstate "marketlens/api/automationstate"
	"net/http"
)

func FeatureAutomationStatusHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"source": "in-process",
		"status": automationstate.Get(),
	})
}

