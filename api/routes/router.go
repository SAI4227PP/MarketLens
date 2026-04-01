package routes

import (
	"net/http"
	"os"
	"strings"
)

func NewMux() *http.ServeMux {
	mux := http.NewServeMux()
	RegisterRoutes(mux)
	return mux
}

func RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/health", HealthHandler)
	mux.HandleFunc("/v1/ws/app", AppCommandWebSocketHandler)
	if publicWSAppOnlyEnabled() {
		return
	}
	mux.HandleFunc("/v1/ws/market/stream", MarketStreamWebSocketHandler)
	mux.HandleFunc("/v1/ws/market/metrics", MarketStreamMetricsHandler)

	// Finnhub REST data endpoints.
	mux.HandleFunc("/v1/finnhub/financials-reported", FinnhubFinancialsReportedHandler)
	mux.HandleFunc("/v1/finnhub/metric", FinnhubMetricHandler)
	mux.HandleFunc("/v1/finnhub/company-profile", FinnhubCompanyProfileHandler)
	mux.HandleFunc("/v1/finnhub/basic-financials", FinnhubBasicFinancialsHandler)
	mux.HandleFunc("/v1/finnhub/calendar-earnings", FinnhubCalendarEarningsHandler)
	mux.HandleFunc("/v1/finnhub/stock-earnings", FinnhubStockEarningsHandler)
	mux.HandleFunc("/v1/finnhub/earnings-estimate", FinnhubEarningsEstimateHandler)
	mux.HandleFunc("/v1/finnhub/recommendation", FinnhubRecommendationHandler)
	mux.HandleFunc("/v1/finnhub/price-target", FinnhubPriceTargetHandler)
	mux.HandleFunc("/v1/finnhub/news", FinnhubNewsHandler)
	mux.HandleFunc("/v1/finnhub/company-news", FinnhubCompanyNewsHandler)
	mux.HandleFunc("/v1/finnhub/news-sentiment", FinnhubNewsSentimentHandler)
	mux.HandleFunc("/v1/finnhub/insider-transactions", FinnhubInsiderTransactionsHandler)
	mux.HandleFunc("/v1/finnhub/insider-sentiment", FinnhubInsiderSentimentHandler)
	mux.HandleFunc("/v1/finnhub/economic", FinnhubEconomicHandler)

	// Alpaca REST data endpoints.
	mux.HandleFunc("/v1/alpaca/snapshots", AlpacaSnapshotsHandler)
	mux.HandleFunc("/v1/alpaca/assets", AlpacaAssetsHandler)

	// CoinGecko crypto REST data endpoints.
	mux.HandleFunc("/v1/coingecko/coins-markets", CoinGeckoCoinsMarketsHandler)
	mux.HandleFunc("/v1/coingecko/coin-details", CoinGeckoCoinDetailsHandler)
	mux.HandleFunc("/v1/coingecko/market-chart", CoinGeckoMarketChartHandler)
	mux.HandleFunc("/v1/coingecko/exchanges", CoinGeckoExchangesHandler)
	mux.HandleFunc("/v1/coingecko/tickers", CoinGeckoTickersHandler)
	mux.HandleFunc("/v1/coingecko/global", CoinGeckoGlobalHandler)
	mux.HandleFunc("/v1/coingecko/categories", CoinGeckoCategoriesHandler)
	mux.HandleFunc("/v1/coingecko/trending", CoinGeckoTrendingHandler)
	mux.HandleFunc("/v1/coingecko/history", CoinGeckoHistoryHandler)
	mux.HandleFunc("/v1/coingecko/status-updates", CoinGeckoStatusUpdatesHandler)

	// professional fundamentals engine endpoints. // done
	mux.HandleFunc("/v1/financials-reported", CompanyFundamentalsFinancialsReportedHandler)
	mux.HandleFunc("/v1/company-profile", CompanyFundamentalsCompanyProfileHandler)
	mux.HandleFunc("/v1/metric", CompanyFundamentalsMetricHandler)
	mux.HandleFunc("/v1/ratios", CompanyFundamentalsRatiosHandler)
	mux.HandleFunc("/v1/earnings", CompanyFundamentalsEarningsHandler)
	mux.HandleFunc("/v1/fundamentals/timeseries", CompanyFundamentalsTimeseriesHandler)
	mux.HandleFunc("/v1/stocks/screener", CompanyFundamentalsScreenerHandler)

	// Legacy SEC-prefixed aliases.
	mux.HandleFunc("/v1/sec/insider-transactions", SECInsiderTransactionsHandler)
	mux.HandleFunc("/v1/sec/insider-sentiment", SECInsiderSentimentHandler)
	mux.HandleFunc("/v1/sec/filings", SECFilingsHandler)
	mux.HandleFunc("/v1/sec/universe/load/start", SECUniverseLoadStartHandler)
	mux.HandleFunc("/v1/sec/universe/load/stop", SECUniverseLoadStopHandler)
	mux.HandleFunc("/v1/sec/universe/load/status", SECUniverseLoadStatusHandler)

	// Calendar events engine endpoints.
	// mux.HandleFunc("/v1/calendar-events/calendar-earnings", NasdaqCalendarEarningsHandler)
	// mux.HandleFunc("/v1/calendar-events/stock-earnings", NasdaqStockEarningsHandler)
	// mux.HandleFunc("/v1/calendar-events/earnings-estimate", NasdaqEarningsEstimateHandler)
	// mux.HandleFunc("/v1/calendar-events/announcements", NasdaqCalendarAnnouncementsHandler)
	// mux.HandleFunc("/v1/calendar-events/action", NasdaqCalendarActionsHandler)

       // Calendar events engine endpoints.  //done
	mux.HandleFunc("/v1/calendar-events/announcements", NSECalendarAnnouncementsHandler)
	mux.HandleFunc("/v1/calendar-events/actions", NSECalendarActionsHandler)
	mux.HandleFunc("/v1/calendar-events/all", NSECalendarAllHandler)

	// Economic macro data endpoint.
	mux.HandleFunc("/v1/economic", EconomicHandler)
	mux.HandleFunc("/v1/macro/indicators", MacroIndicatorsHandler)
	mux.HandleFunc("/v1/macro/signals", MacroSignalsHandler)
	mux.HandleFunc("/v1/macro/regime", MacroRegimeHandler)
	mux.HandleFunc("/v1/macro/hmm-regime", MacroHMMRegimeHandler)
	mux.HandleFunc("/v1/macro/crash-probability", MacroCrashProbabilityHandler)

	// Quant screener endpoints.  // done
	mux.HandleFunc("/v1/screener", ScreenerHandler)
	mux.HandleFunc("/v1/screener/cross-asset", CrossAssetScreenerHandler)

	// Alpha signal generation endpoint.
	mux.HandleFunc("/v1/alpha/signals", AlphaSignalsHandler)

	// Factor library endpoints.
	mux.HandleFunc("/v1/factors/definitions", FactorDefinitionsHandler)
	mux.HandleFunc("/v1/factors/compute", FactorComputeHandler)
	mux.HandleFunc("/v1/factors/compute-all", FactorComputeAllHandler)
	
	// Feature store endpoints.
	mux.HandleFunc("/v1/features", FeatureStoreHandler)
	mux.HandleFunc("/v1/features/compute-all", FeatureComputeAllHandler)

	// Asset symbol search endpoint.  // done
	mux.HandleFunc("/v1/search", SearchHandler)
	mux.HandleFunc("/v1/search/suggest", SearchSuggestHandler)
	mux.HandleFunc("/v1/instruments/intraday", InstrumentsIntradayHandler)
	mux.HandleFunc("/v1/instruments/price", InstrumentsPriceHandler)
	mux.HandleFunc("/v1/instruments/related", InstrumentsRelatedHandler)

	// Time-series analytics endpoint.
	mux.HandleFunc("/v1/timeseries", TimeSeriesHandler)

	// Correlation engine endpoint.
	mux.HandleFunc("/v1/correlation", CorrelationHandler)
	// Rolling correlation engine endpoint.
	mux.HandleFunc("/v1/correlation/rolling", CorrelationRollingHandler)
	// Portfolio optimizer engine endpoint.
	mux.HandleFunc("/v1/portfolio/optimize", PortfolioOptimizeHandler)
	// Portfolio rebalanced backtest endpoint.
	mux.HandleFunc("/v1/portfolio/backtest", PortfolioBacktestHandler)
	// Portfolio risk model engine endpoint.
	mux.HandleFunc("/v1/portfolio/risk", PortfolioRiskHandler)
	// Risk graph engine endpoint.
	mux.HandleFunc("/v1/portfolio/risk-graph", PortfolioRiskGraphHandler)
	// Factor backtest engine endpoint.
	mux.HandleFunc("/v1/backtest", BacktestHandler)
	// Factor decay analysis endpoint.
	mux.HandleFunc("/v1/backtest/decay", BacktestDecayHandler)
	// Alpha research lab endpoints.
	mux.HandleFunc("/v1/research/alpha-lab/run", AlphaLabRunHandler)
	mux.HandleFunc("/v1/research/alpha-lab/strategies", AlphaLabStrategiesHandler)
	// Meta strategy selection endpoint.
	mux.HandleFunc("/v1/research/meta-strategy/select", MetaStrategySelectHandler)
	// Meta strategy ensemble optimizer endpoint.
	mux.HandleFunc("/v1/research/meta-strategy/optimize", MetaStrategyOptimizeHandler)
	// Alpha decay monitoring endpoint for strategy health.
	mux.HandleFunc("/v1/research/strategy-health", StrategyHealthHandler)
}

func publicWSAppOnlyEnabled() bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv("PUBLIC_WS_APP_ONLY")))
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}

func HealthHandler(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}


