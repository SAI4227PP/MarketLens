use std::collections::VecDeque;

#[derive(Debug, Clone, Copy)]
pub struct MomentumSignal {
    pub zscore: f64,
    pub mean_return: f64,
}

#[derive(Debug)]
pub struct MomentumEngine {
    window: usize,
    returns: VecDeque<f64>,
    last_price: Option<f64>,
}

impl MomentumEngine {
    pub fn new(window: usize) -> Self {
        Self {
            window,
            returns: VecDeque::with_capacity(window + 1),
            last_price: None,
        }
    }

    pub fn update(&mut self, price: f64) -> Option<MomentumSignal> {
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

        if self.returns.len() < 3 {
            return None;
        }

        let mean = self.returns.iter().sum::<f64>() / self.returns.len() as f64;
        let variance = self
            .returns
            .iter()
            .map(|r| (r - mean).powi(2))
            .sum::<f64>()
            / self.returns.len() as f64;
        let std = variance.sqrt();
        if std == 0.0 {
            return None;
        }

        let latest = *self.returns.back().unwrap_or(&0.0);
        Some(MomentumSignal {
            zscore: (latest - mean) / std,
            mean_return: mean,
        })
    }
}
