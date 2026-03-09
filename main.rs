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
use clickhouse_client::{ClickhouseClient, ClickhouseTick};
use logger::{log, LogLevel};
use market_structure::OrderBookSnapshot;
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

fn main() {
    let feature_window = env_usize("MARKETLENS_FEATURE_WINDOW", 32);
    let benchmark_return = env_f64("MARKETLENS_BENCHMARK_RETURN", 0.0006);
    let write_clickhouse = env_bool("MARKETLENS_WRITE_CLICKHOUSE", false);
    let clickhouse_endpoint = env_string("CLICKHOUSE_ENDPOINT", "http://localhost:8123");
    let clickhouse_database = env_string("CLICKHOUSE_DATABASE", "marketlens");
    let clickhouse_ticks_table = env_string("CLICKHOUSE_TICKS_TABLE", "ticks");

    let mut svc = AnalysisService::new(feature_window);
    let mut latency = latency_monitor::LatencyMonitor::new(1024);

    let clickhouse = if write_clickhouse {
        Some(ClickhouseClient::with_target(
            &clickhouse_endpoint,
            &clickhouse_database,
            &clickhouse_ticks_table,
        ))
    } else {
        None
    };

    log(
        LogLevel::Info,
        "main",
        &format!(
            "starting runtime feature_window={} write_clickhouse={}",
            feature_window, write_clickhouse
        ),
    );
    log_runtime_coverage(write_clickhouse);

    let ticks = bootstrap_ticks(benchmark_return);
    for tick in ticks {
        latency.start_span();
        let snapshot = svc.on_tick(tick.clone());
        latency.end_span();

        log(
            LogLevel::Info,
            "main",
            &format!(
                "symbol={} regime={:?} vol={:?} mom={:?} corr={:?}",
                snapshot.symbol,
                snapshot.regime,
                snapshot.volatility.map(|v| v.annualized_vol),
                snapshot.momentum.map(|m| m.zscore),
                snapshot.correlation
            ),
        );

        if let Some(ch) = &clickhouse {
            let now_ms = now_epoch_millis();
            let event_type = if snapshot.momentum.is_some() {
                "analysis_signal"
            } else {
                "analysis_warmup"
            };
            let derived_price = tick.price;
            let write = ch.insert_tick(
                &ClickhouseTick {
                    symbol: tick.symbol.clone(),
                    source: "rust_analytics".to_string(),
                    event_type: event_type.to_string(),
                    event_time: now_ms,
                    ingest_time: now_ms,
                    sequence: 0,
                    price: derived_price,
                    size: tick.volume,
                    bid: tick.book.best_bid,
                    ask: tick.book.best_ask,
                    quality: "derived".to_string(),
                },
                Some(&clickhouse_ticks_table),
            );
            if let Err(err) = write {
                log(
                    LogLevel::Warn,
                    "main",
                    &format!("clickhouse insert failed: {}", err),
                );
            }
        }
    }

    if let Some(p99) = latency.p99() {
        log(
            LogLevel::Info,
            "main",
            &format!("latency_p99_ms={}", p99),
        );
    } else {
        log(LogLevel::Warn, "main", "latency monitor has no samples");
    }
}

fn bootstrap_ticks(benchmark_return: f64) -> Vec<TickInput> {
    vec![
        TickInput {
            symbol: "AAPL".to_string(),
            price: 188.42,
            volume: 12_500.0,
            benchmark_return,
            book: OrderBookSnapshot {
                best_bid: 188.41,
                best_ask: 188.43,
                bid_size: 7_500.0,
                ask_size: 8_100.0,
            },
        },
        TickInput {
            symbol: "AAPL".to_string(),
            price: 188.88,
            volume: 10_900.0,
            benchmark_return,
            book: OrderBookSnapshot {
                best_bid: 188.87,
                best_ask: 188.89,
                bid_size: 6_900.0,
                ask_size: 7_200.0,
            },
        },
        TickInput {
            symbol: "AAPL".to_string(),
            price: 189.11,
            volume: 11_250.0,
            benchmark_return,
            book: OrderBookSnapshot {
                best_bid: 189.10,
                best_ask: 189.12,
                bid_size: 6_700.0,
                ask_size: 7_000.0,
            },
        },
    ]
}

fn now_epoch_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn env_string(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_bool(key: &str, default: bool) -> bool {
    match env::var(key) {
        Ok(v) => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        Err(_) => default,
    }
}

fn env_usize(key: &str, default: usize) -> usize {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 1)
        .unwrap_or(default)
}

fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .unwrap_or(default)
}

fn log_runtime_coverage(write_clickhouse: bool) {
    log(
        LogLevel::Info,
        "main",
        "rust runtime engines: volatility,momentum,liquidity,market_structure,correlation,regime,latency_monitor",
    );
    if write_clickhouse {
        log(
            LogLevel::Info,
            "main",
            "rust runtime sink: clickhouse tick insert enabled",
        );
    } else {
        log(
            LogLevel::Info,
            "main",
            "rust runtime sink: clickhouse tick insert disabled",
        );
    }
    log(
        LogLevel::Info,
        "main",
        "full platform engines (alpha/backtest/screener/portfolio/risk/feature/factor/research) run via Go API process: `go run ./api`",
    );
}
