package routes

import (
	"encoding/json"
	"net/http"
)

type VolatilityResponse struct {
	Symbol        string  `json:"symbol"`
	AnnualizedVol float64 `json:"annualized_vol"`
	SampleSize    int     `json:"sample_size"`
}

func VolatilityHandler(w http.ResponseWriter, r *http.Request) {
	symbol := r.URL.Query().Get("symbol")
	if symbol == "" {
		symbol = "AAPL"
	}

	resp := VolatilityResponse{
		Symbol:        symbol,
		AnnualizedVol: 0.214,
		SampleSize:    32,
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}
