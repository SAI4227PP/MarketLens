#[derive(Debug, Clone, Copy)]
pub struct LiquiditySignal {
    pub amihud_illiquidity: f64,
    pub spread_bps: f64,
}

pub fn compute_liquidity_signal(mid_price: f64, volume: f64, abs_return: f64, spread: f64) -> Option<LiquiditySignal> {
    if mid_price <= 0.0 || volume <= 0.0 || !mid_price.is_finite() || !volume.is_finite() {
        return None;
    }

    let dollar_volume = mid_price * volume;
    if dollar_volume <= 0.0 {
        return None;
    }

    let amihud = abs_return.abs() / dollar_volume;
    let spread_bps = (spread / mid_price) * 10_000.0;

    Some(LiquiditySignal {
        amihud_illiquidity: amihud,
        spread_bps,
    })
}
