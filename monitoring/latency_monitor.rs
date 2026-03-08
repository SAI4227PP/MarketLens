use std::collections::VecDeque;
use std::time::Instant;

#[derive(Debug)]
pub struct LatencyMonitor {
    samples_ms: VecDeque<u128>,
    capacity: usize,
    start: Option<Instant>,
}

impl LatencyMonitor {
    pub fn new(capacity: usize) -> Self {
        Self {
            samples_ms: VecDeque::with_capacity(capacity + 1),
            capacity,
            start: None,
        }
    }

    pub fn start_span(&mut self) {
        self.start = Some(Instant::now());
    }

    pub fn end_span(&mut self) {
        if let Some(start) = self.start.take() {
            let sample = start.elapsed().as_millis();
            self.samples_ms.push_back(sample);
            if self.samples_ms.len() > self.capacity {
                self.samples_ms.pop_front();
            }
        }
    }

    pub fn p99(&self) -> Option<u128> {
        if self.samples_ms.is_empty() {
            return None;
        }

        let mut v = self.samples_ms.iter().copied().collect::<Vec<_>>();
        v.sort_unstable();
        let idx = ((v.len() as f64 * 0.99).ceil() as usize).saturating_sub(1);
        v.get(idx).copied()
    }
}
