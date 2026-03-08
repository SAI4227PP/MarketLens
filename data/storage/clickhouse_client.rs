use reqwest::blocking::Client;

#[derive(Debug, Clone)]
pub struct AnalyticsRow {
    pub symbol: String,
    pub ts_ms: u128,
    pub metric: String,
    pub value: f64,
    pub size: f64,
    pub bid: f64,
    pub ask: f64,
}

pub struct ClickhouseClient {
    endpoint: String,
    database: String,
    table: String,
    client: Client,
}

impl ClickhouseClient {
    pub fn new() -> Self {
        Self {
            endpoint: "http://localhost:8123".to_string(),
            database: "marketlens".to_string(),
            table: "ticks".to_string(),
            client: Client::new(),
        }
    }

    pub fn with_target(endpoint: &str, database: &str, table: &str) -> Self {
        Self {
            endpoint: endpoint.to_string(),
            database: database.to_string(),
            table: table.to_string(),
            client: Client::new(),
        }
    }

    pub fn insert(&self, row: &AnalyticsRow) -> Result<(), String> {
        let query = format!(
            "INSERT INTO {}.{} (symbol, event_time, metric, value, size, bid, ask) FORMAT Values",
            self.database, self.table
        );

        let body = format!(
            "('{}', toDateTime64({}, 3), '{}', {}, {}, {}, {})",
            escape(&row.symbol),
            row.ts_ms as f64 / 1000.0,
            escape(&row.metric),
            row.value,
            row.size,
            row.bid,
            row.ask
        );

        let resp = self
            .client
            .post(&self.endpoint)
            .query(&[("query", query)])
            .body(body)
            .send()
            .map_err(|e| format!("clickhouse request failed: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().unwrap_or_else(|_| "no body".to_string());
            return Err(format!("clickhouse insert failed status={status} body={text}"));
        }

        Ok(())
    }
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}
