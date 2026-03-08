use crate::correlation_analysis::RollingCorrelation;
use crate::liquidity_analysis::{compute_liquidity_signal, LiquiditySignal};
use crate::market_structure::{compute_market_structure, OrderBookSnapshot};
use crate::momentum_engine::{MomentumEngine, MomentumSignal};
use crate::regime_detection::{detect_regime, MarketRegime};
use crate::volatility_engine::{RollingVolatility, VolatilitySignal};

#[derive(Debug, Clone)]
pub struct TickInput {
    pub symbol: String,
    pub price: f64,
    pub volume: f64,
    pub benchmark_return: f64,
    pub book: OrderBookSnapshot,
}

#[derive(Debug, Clone)]
pub struct StreamEvent {
    pub symbol: String,
    pub price: f64,
    pub volume: f64,
    pub bid: f64,
    pub ask: f64,
}

#[derive(Debug, Clone)]
pub struct AnalysisSnapshot {
    pub symbol: String,
    pub volatility: Option<VolatilitySignal>,
    pub momentum: Option<MomentumSignal>,
    pub liquidity: Option<LiquiditySignal>,
    pub correlation: Option<f64>,
    pub regime: MarketRegime,
}

pub trait StreamConsumer {
    fn next_event(&mut self) -> Option<StreamEvent>;
}

pub struct AnalysisService {
    vol_engine: RollingVolatility,
    mom_engine: MomentumEngine,
    corr_engine: RollingCorrelation,
    last_price: Option<f64>,
}

impl AnalysisService {
    pub fn new(feature_window: usize) -> Self {
        Self {
            vol_engine: RollingVolatility::new(feature_window),
            mom_engine: MomentumEngine::new(feature_window),
            corr_engine: RollingCorrelation::new(feature_window),
            last_price: None,
        }
    }

    pub fn on_tick(&mut self, tick: TickInput) -> AnalysisSnapshot {
        let volatility = self.vol_engine.update(tick.price);
        let momentum = self.mom_engine.update(tick.price);

        let abs_ret = if let Some(last) = self.last_price {
            (tick.price / last).ln().abs()
        } else {
            0.0
        };
        self.last_price = Some(tick.price);

        let market_structure = compute_market_structure(tick.book);
        let liquidity = market_structure.and_then(|ms| {
            compute_liquidity_signal(ms.mid_price, tick.volume, abs_ret, ms.spread)
        });

        let corr = if let Some(mom) = momentum {
            self.corr_engine
                .update(mom.mean_return, tick.benchmark_return)
                .map(|c| c.correlation)
        } else {
            None
        };

        let regime = detect_regime(
            volatility.map(|v| v.annualized_vol).unwrap_or(0.0),
            momentum.map(|m| m.zscore).unwrap_or(0.0),
            0.25,
            1.0,
        );

        AnalysisSnapshot {
            symbol: tick.symbol,
            volatility,
            momentum,
            liquidity,
            correlation: corr,
            regime,
        }
    }

    pub fn consume_next_from_stream<C: StreamConsumer>(
        &mut self,
        consumer: &mut C,
        benchmark_return: f64,
    ) -> Option<AnalysisSnapshot> {
        let event = consumer.next_event()?;

        let book = if event.bid > 0.0 && event.ask > event.bid {
            OrderBookSnapshot {
                best_bid: event.bid,
                best_ask: event.ask,
                bid_size: event.volume / 2.0,
                ask_size: event.volume / 2.0,
            }
        } else {
            // Trade-only event fallback for analysis paths expecting market structure.
            OrderBookSnapshot {
                best_bid: event.price * 0.9999,
                best_ask: event.price * 1.0001,
                bid_size: event.volume / 2.0,
                ask_size: event.volume / 2.0,
            }
        };

        Some(self.on_tick(TickInput {
            symbol: event.symbol,
            price: event.price,
            volume: event.volume,
            benchmark_return,
            book,
        }))
    }
}
