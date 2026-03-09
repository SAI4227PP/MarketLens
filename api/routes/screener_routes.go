package routes

import (
	"context"
	"errors"
	screenerengine "marketlens/data/engines/screener"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	screenerEngineOnce sync.Once
	screenerEngineInst *screenerengine.ScreenerEngine
	screenerEngineErr  error
)

func getScreenerEngine() (*screenerengine.ScreenerEngine, error) {
	screenerEngineOnce.Do(func() {
		cfg := screenerengine.ScreenerEngineConfig{
			ClickHouseEndpoint: envOrDefault("SCREENER_CLICKHOUSE_ENDPOINT", envOrDefault("FINNHUB_CLICKHOUSE_ENDPOINT", "http://localhost:8123")),
			ClickHouseDatabase: envOrDefault("SCREENER_CLICKHOUSE_DATABASE", envOrDefault("FINNHUB_CLICKHOUSE_DATABASE", "finnhub_market")),
			RequestTimeout:     durationSecondsEnvOrDefault("SCREENER_TIMEOUT_SECONDS", 10),
		}
		if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
			screenerEngineErr = errors.New("clickhouse endpoint is required")
			return
		}
		screenerEngineInst = screenerengine.NewScreenerEngineWithConfig(cfg)
	})
	return screenerEngineInst, screenerEngineErr
}

func withScreenerEngine(
	w http.ResponseWriter,
	r *http.Request,
	fn func(context.Context, *screenerengine.ScreenerEngine) (any, error),
) {
	engine, err := getScreenerEngine()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	payload, callErr := fn(ctx, engine)
	if callErr != nil {
		writeError(w, http.StatusBadGateway, callErr.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func ScreenerHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	filter := screenerengine.ScreenerFilter{
		Source:      strings.TrimSpace(strings.ToLower(r.URL.Query().Get("source"))),
		FeatureName: strings.TrimSpace(strings.ToLower(r.URL.Query().Get("feature_name"))),
		PELT:        queryFloatPtrKey(r, "pe_lt"),
		ROEGT:       queryFloatPtrKey(r, "roe_gt"),
		PBLT:        queryFloatPtrKey(r, "pb_lt"),
		MarketCapGT: queryFloatPtrKey(r, "market_cap_gt"),
		Sector:      strings.TrimSpace(r.URL.Query().Get("sector")),
		Industry:    strings.TrimSpace(r.URL.Query().Get("industry")),
		Country:     strings.TrimSpace(r.URL.Query().Get("country")),
		Exchange:    strings.TrimSpace(r.URL.Query().Get("exchange")),
		Currency:    strings.TrimSpace(r.URL.Query().Get("currency")),
		DebtToEquityLT:   queryFloatPtrKey(r, "debt_to_equity_lt"),
		ProfitMarginGT:   queryFloatPtrKey(r, "profit_margin_gt"),
		RevenueGrowthGT:  queryFloatPtrKey(r, "revenue_growth_gt"),
		EarningsMomentumGT: queryFloatPtrKey(r, "earnings_momentum_gt"),
		Strategy:    strings.TrimSpace(strings.ToLower(r.URL.Query().Get("strategy"))),
		SortBy:      strings.TrimSpace(r.URL.Query().Get("sort_by")),
		SortOrder:   strings.TrimSpace(r.URL.Query().Get("sort_order")),
		Limit:       intQueryOrDefault(r, "limit", 50),
		Offset:      intQueryOrDefaultAllowZero(r, "offset", 0),
	}
	applyScreenerStrategy(&filter)
	withScreenerEngine(w, r, func(ctx context.Context, e *screenerengine.ScreenerEngine) (any, error) {
		return e.ScreenFundamentals(ctx, filter)
	})
}

func CrossAssetScreenerHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	filter := screenerengine.CrossAssetFilter{
		ScreenerFilter: screenerengine.ScreenerFilter{
			PELT:        queryFloatPtrKey(r, "pe_lt"),
			ROEGT:       queryFloatPtrKey(r, "roe_gt"),
			PBLT:        queryFloatPtrKey(r, "pb_lt"),
			MarketCapGT: queryFloatPtrKey(r, "market_cap_gt"),
			SortBy:      strings.TrimSpace(r.URL.Query().Get("sort_by")),
			SortOrder:   strings.TrimSpace(r.URL.Query().Get("sort_order")),
			Limit:       intQueryOrDefault(r, "limit", 50),
			Offset:      intQueryOrDefaultAllowZero(r, "offset", 0),
		},
		MacroRegime:        strings.TrimSpace(r.URL.Query().Get("macro_regime")),
		EarningsMomentumGT: queryFloatPtrKey(r, "earnings_momentum_gt"),
		Date:               strings.TrimSpace(r.URL.Query().Get("date")),
	}
	withScreenerEngine(w, r, func(ctx context.Context, e *screenerengine.ScreenerEngine) (any, error) {
		return e.ScreenCrossAsset(ctx, filter)
	})
}

func queryFloatPtrKey(r *http.Request, key string) *float64 {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil
	}
	return &v
}

func intQueryOrDefault(r *http.Request, key string, fallback int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func intQueryOrDefaultAllowZero(r *http.Request, key string, fallback int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return fallback
	}
	return n
}

func applyScreenerStrategy(f *screenerengine.ScreenerFilter) {
	if f == nil {
		return
	}
	switch strings.ToLower(strings.TrimSpace(f.Strategy)) {
	case "value":
		setFloatIfNil(&f.PELT, 20)
		setFloatIfNil(&f.PBLT, 3)
		setFloatIfNil(&f.ROEGT, 10)
	case "quality":
		setFloatIfNil(&f.ROEGT, 20)
		setFloatIfNil(&f.DebtToEquityLT, 1)
		setFloatIfNil(&f.ProfitMarginGT, 15)
	case "growth":
		setFloatIfNil(&f.RevenueGrowthGT, 20)
		setFloatIfNil(&f.ROEGT, 12)
	case "momentum":
		setFloatIfNil(&f.EarningsMomentumGT, 0)
		setFloatIfNil(&f.RevenueGrowthGT, 20)
	case "balanced":
		setFloatIfNil(&f.PELT, 25)
		setFloatIfNil(&f.PBLT, 5)
		setFloatIfNil(&f.ROEGT, 15)
		setFloatIfNil(&f.ProfitMarginGT, 10)
		setFloatIfNil(&f.DebtToEquityLT, 2)
		setFloatIfNil(&f.EarningsMomentumGT, 0)
	}
}

func setFloatIfNil(dst **float64, value float64) {
	if *dst != nil {
		return
	}
	v := value
	*dst = &v
}
