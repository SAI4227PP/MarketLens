#[path = "analysis/correlation_analysis.rs"]
mod correlation_analysis;
#[path = "analysis/liquidity_analysis.rs"]
mod liquidity_analysis;
#[path = "analysis/market_structure.rs"]
mod market_structure;
#[path = "analysis/regime_detection.rs"]
mod regime_detection;
#[path = "data/storage/clickhouse_client.rs"]
mod clickhouse_client;
#[path = "data/storage/redis_cache.rs"]
mod redis_cache;
#[path = "features/momentum/momentum_engine.rs"]
mod momentum_engine;
#[path = "features/volatility/volatility_engine.rs"]
mod volatility_engine;
#[path = "monitoring/latency_monitor.rs"]
mod latency_monitor;
#[path = "services/analysis_service.rs"]
mod analysis_service;
#[path = "utils/logger.rs"]
mod logger;
#[path = "utils/time_utils.rs"]
mod time_utils;

use analysis_service::{AnalysisService, TickInput};
use logger::{log, LogLevel};
use market_structure::OrderBookSnapshot;

fn main() {
    let mut svc = AnalysisService::new(32);

    let tick = TickInput {
        symbol: "AAPL".to_string(),
        price: 188.42,
        volume: 12_500.0,
        benchmark_return: 0.0006,
        book: OrderBookSnapshot {
            best_bid: 188.41,
            best_ask: 188.43,
            bid_size: 7_500.0,
            ask_size: 8_100.0,
        },
    };

    let snapshot = svc.on_tick(tick);
    log(
        LogLevel::Info,
        "main",
        &format!("symbol={} regime={:?}", snapshot.symbol, snapshot.regime),
    );
}
