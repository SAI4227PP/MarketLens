use std::collections::VecDeque;

#[derive(Debug, Clone, Copy)]
pub struct VolatilitySignal {
    pub annualized_vol: f64,
    pub sample_size: usize,
}

#[derive(Debug)]
pub struct RollingVolatility {
    window: usize,
    returns: VecDeque<f64>,
    last_price: Option<f64>,
}

impl RollingVolatility {
    pub fn new(window: usize) -> Self {
        Self {
            window,
            returns: VecDeque::with_capacity(window + 1),
            last_price: None,
        }
    }

    pub fn update(&mut self, price: f64) -> Option<VolatilitySignal> {
        if !price.is_finite() || price <= 0.0 {
            return None;
        }

        if let Some(prev) = self.last_price {
            let ret = (price / prev).ln();
            self.returns.push_back(ret);
            if self.returns.len() > self.window {
                self.returns.pop_front();
            }
        }

        self.last_price = Some(price);

        if self.returns.len() < 2 {
            return None;
        }

        let mean = self.returns.iter().sum::<f64>() / self.returns.len() as f64;
        let var = self
            .returns
            .iter()
            .map(|r| (r - mean).powi(2))
            .sum::<f64>()
            / (self.returns.len() as f64 - 1.0);

        Some(VolatilitySignal {
            annualized_vol: var.sqrt() * (252.0_f64).sqrt(),
            sample_size: self.returns.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::RollingVolatility;

    #[test]
    fn volatility_is_computed_after_warmup() {
        let mut engine = RollingVolatility::new(10);
        let prices = [100.0, 101.0, 100.5, 102.0, 101.8];

        let mut has_signal = false;
        for p in prices {
            if engine.update(p).is_some() {
                has_signal = true;
            }
        }

        assert!(has_signal);
    }
}
