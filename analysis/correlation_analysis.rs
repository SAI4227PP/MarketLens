use std::collections::VecDeque;

#[derive(Debug, Clone, Copy)]
pub struct CorrelationSignal {
    pub correlation: f64,
    pub sample_size: usize,
}

#[derive(Debug)]
pub struct RollingCorrelation {
    window: usize,
    x: VecDeque<f64>,
    y: VecDeque<f64>,
}

impl RollingCorrelation {
    pub fn new(window: usize) -> Self {
        Self {
            window,
            x: VecDeque::with_capacity(window + 1),
            y: VecDeque::with_capacity(window + 1),
        }
    }

    pub fn update(&mut self, xr: f64, yr: f64) -> Option<CorrelationSignal> {
        if !xr.is_finite() || !yr.is_finite() {
            return None;
        }

        self.x.push_back(xr);
        self.y.push_back(yr);
        if self.x.len() > self.window {
            self.x.pop_front();
            self.y.pop_front();
        }

        if self.x.len() < 3 {
            return None;
        }

        let n = self.x.len() as f64;
        let mean_x = self.x.iter().sum::<f64>() / n;
        let mean_y = self.y.iter().sum::<f64>() / n;

        let mut cov = 0.0;
        let mut var_x = 0.0;
        let mut var_y = 0.0;

        for (a, b) in self.x.iter().zip(self.y.iter()) {
            cov += (a - mean_x) * (b - mean_y);
            var_x += (a - mean_x).powi(2);
            var_y += (b - mean_y).powi(2);
        }

        if var_x <= f64::EPSILON || var_y <= f64::EPSILON {
            return None;
        }

        Some(CorrelationSignal {
            correlation: cov / (var_x.sqrt() * var_y.sqrt()),
            sample_size: self.x.len(),
        })
    }
}
