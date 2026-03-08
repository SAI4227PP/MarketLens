#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketRegime {
    RiskOn,
    RiskOff,
    Neutral,
}

pub fn detect_regime(volatility: f64, momentum_zscore: f64, vol_threshold: f64, trend_threshold: f64) -> MarketRegime {
    if volatility >= vol_threshold && momentum_zscore <= -trend_threshold {
        MarketRegime::RiskOff
    } else if volatility < vol_threshold && momentum_zscore >= trend_threshold {
        MarketRegime::RiskOn
    } else {
        MarketRegime::Neutral
    }
}

#[cfg(test)]
mod tests {
    use super::{detect_regime, MarketRegime};

    #[test]
    fn regime_detection_works() {
        let regime = detect_regime(0.12, 1.3, 0.2, 1.0);
        assert_eq!(regime, MarketRegime::RiskOn);
    }
}
