#[derive(Debug, Clone)]
pub struct AnalyticsRow {
    pub symbol: String,
    pub ts_ms: u128,
    pub metric: String,
    pub value: f64,
}

#[derive(Debug, Default)]
pub struct ClickhouseClient {
    rows: Vec<AnalyticsRow>,
}

impl ClickhouseClient {
    pub fn new() -> Self {
        Self { rows: Vec::new() }
    }

    pub fn insert(&mut self, row: AnalyticsRow) {
        self.rows.push(row);
    }

    pub fn buffered_rows(&self) -> usize {
        self.rows.len()
    }
}
