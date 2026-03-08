package routes

import (
	"encoding/json"
	"net/http"
)

type MarketAnalysisResponse struct {
	Symbol      string  `json:"symbol"`
	Regime      string  `json:"regime"`
	MomentumZ   float64 `json:"momentum_z"`
	LiquidityBP float64 `json:"liquidity_bps"`
}

func MarketAnalysisHandler(w http.ResponseWriter, r *http.Request) {
	symbol := r.URL.Query().Get("symbol")
	if symbol == "" {
		symbol = "AAPL"
	}

	resp := MarketAnalysisResponse{
		Symbol:      symbol,
		Regime:      "neutral",
		MomentumZ:   0.37,
		LiquidityBP: 1.9,
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}
