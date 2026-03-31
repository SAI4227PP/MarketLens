use reqwest::blocking::Client;
use std::collections::HashMap;
use std::time::Duration;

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

#[derive(Debug, Clone)]
pub struct ClickhouseTick {
    pub symbol: String,
    pub exchange: String,
    pub source: String,
    pub currency: String,
    pub event_type: String,
    pub event_time: i64,
    pub ingest_time: i64,
    pub sequence: i64,
    pub price: f64,
    pub size: f64,
    pub bid: f64,
    pub ask: f64,
    pub quality: String,
}

#[derive(Debug, Clone)]
pub struct RestRecord {
    pub provider: String,
    pub category: String,
    pub endpoint: String,
    pub exchange: String,
    pub currency: String,
    pub symbol: String,
    pub payload: String,
    pub payload_hash: String,
    pub fetched_at: String,
    pub updated_at: Option<String>,
}

pub struct ClickhouseClient {
    endpoint: String,
    database: String,
    table: String,
    client: Client,
}

impl ClickhouseClient {
    pub fn new() -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(32)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            endpoint: "http://localhost:8123".trim_end_matches('/').to_string(),
            database: "market_data".to_string(),
            table: "ticks".to_string(),
            client,
        }
    }

    pub fn with_target(endpoint: &str, database: &str, table: &str) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(32)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            endpoint: normalize_endpoint(endpoint),
            database: normalize_identifier_or_default(database, "market_data"),
            table: normalize_identifier_or_default(table, "ticks"),
            client,
        }
    }

    pub fn exec(&self, query: &str, body: Option<String>) -> Result<(), String> {
        self.exec_with_params(query, None, body)
    }

    pub fn exec_with_params(
        &self,
        query: &str,
        params: Option<&HashMap<String, String>>,
        body: Option<String>,
    ) -> Result<(), String> {
        let query_params = build_query_params(query, params);
        let mut req = self.client.post(&self.endpoint).query(&query_params);
        if let Some(payload) = body {
            req = req.body(payload);
        }
        let resp = req
            .send()
            .map_err(|e| format!("clickhouse request failed: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().unwrap_or_else(|_| "no body".to_string());
            return Err(format!(
                "clickhouse request failed status={status} query={query} body={text}"
            ));
        }
        Ok(())
    }

    pub fn insert_json_each_row(
        &self,
        table: &str,
        json_each_row_payload: &str,
    ) -> Result<(), String> {
        let table_name = normalize_identifier_or_default(table, &self.table);
        let query = format!("INSERT INTO {}.{} FORMAT JSONEachRow", self.database, table_name);
        let body = if json_each_row_payload.ends_with('\n') {
            json_each_row_payload.to_string()
        } else {
            format!("{json_each_row_payload}\n")
        };
        self.exec(&query, Some(body))
    }

    pub fn query_json_each_row(
        &self,
        query: &str,
        params: Option<&HashMap<String, String>>,
    ) -> Result<Vec<String>, String> {
        let ch_query = ensure_json_each_row_format(query);
        let query_params = build_query_params(&ch_query, params);
        let resp = self
            .client
            .post(&self.endpoint)
            .query(&query_params)
            .send()
            .map_err(|e| format!("clickhouse request failed: {e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().unwrap_or_else(|_| "no body".to_string());
            return Err(format!(
                "clickhouse query failed status={status} query={} body={text}",
                ch_query
            ));
        }
        let text = resp
            .text()
            .map_err(|e| format!("clickhouse response decode failed: {e}"))?;
        let rows = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| line.to_string())
            .collect::<Vec<_>>();
        Ok(rows)
    }

    pub fn ensure_tick_table(&self, table: Option<&str>) -> Result<(), String> {
        let target = normalize_identifier_or_default(table.unwrap_or(&self.table), &self.table);
        let query = format!(
            "CREATE TABLE IF NOT EXISTS {}.{} (
symbol String,
exchange String,
source String,
currency String,
event_type String,
event_time Int64,
ingest_time Int64,
sequence Int64,
price Float64,
size Float64,
bid Float64,
ask Float64,
quality String
) ENGINE = MergeTree
PARTITION BY toDate(toDateTime(intDiv(event_time, 1000)))
ORDER BY (exchange, symbol, event_time, sequence)
SETTINGS index_granularity = 8192",
            self.database, target
        );
        self.exec(&query, None)
    }

    pub fn insert_tick(&self, tick: &ClickhouseTick, table: Option<&str>) -> Result<(), String> {
        let target = normalize_identifier_or_default(table.unwrap_or(&self.table), &self.table);
        self.ensure_tick_table(Some(&target))?;
        let query = format!(
            "INSERT INTO {}.{} (symbol, exchange, source, currency, event_type, event_time, ingest_time, sequence, price, size, bid, ask, quality) FORMAT Values",
            self.database, target
        );
        let body = format!(
            "('{}', '{}', '{}', '{}', '{}', {}, {}, {}, {}, {}, {}, {}, '{}')",
            escape(&tick.symbol),
            escape(&tick.exchange),
            escape(&tick.source),
            escape(&tick.currency),
            escape(&tick.event_type),
            tick.event_time,
            tick.ingest_time,
            tick.sequence,
            tick.price,
            tick.size,
            tick.bid,
            tick.ask,
            escape(&tick.quality),
        );
        self.exec(&query, Some(body))
    }

    pub fn insert_rest_record(&self, record: &RestRecord, rest_table: Option<&str>) -> Result<(), String> {
        let target = normalize_identifier_or_default(rest_table.unwrap_or("rest_data"), "rest_data");
        self.ensure_rest_table(Some(&target))?;
        let query = format!("INSERT INTO {}.{} FORMAT JSONEachRow", self.database, target);
        let payload = if record.payload.trim().is_empty() {
            "{}".to_string()
        } else {
            record.payload.trim().to_string()
        };
        let updated_at = record
            .updated_at
            .as_ref()
            .map(|v| v.as_str())
            .unwrap_or(&record.fetched_at);
        let fetched_at = normalize_clickhouse_datetime(&record.fetched_at);
        let updated_at = normalize_clickhouse_datetime(updated_at);
        let body = format!(
            "{{\"provider\":\"{}\",\"category\":\"{}\",\"endpoint\":\"{}\",\"exchange\":\"{}\",\"currency\":\"{}\",\"symbol\":\"{}\",\"payload\":{},\"payload_hash\":\"{}\",\"fetched_at\":\"{}\",\"updated_at\":\"{}\"}}\n",
            escape_json(&record.provider),
            escape_json(&record.category),
            escape_json(&record.endpoint),
            escape_json(&record.exchange),
            escape_json(&record.currency),
            escape_json(&record.symbol),
            payload,
            escape_json(&record.payload_hash),
            escape_json(&fetched_at),
            escape_json(&updated_at),
        );
        self.exec(&query, Some(body))
    }

    pub fn ensure_rest_table(&self, rest_table: Option<&str>) -> Result<(), String> {
        let target = normalize_identifier_or_default(rest_table.unwrap_or("rest_data"), "rest_data");
        let query = format!(
            "CREATE TABLE IF NOT EXISTS {}.{} (
provider String,
category String,
endpoint String,
exchange String,
currency String,
symbol String,
payload JSON,
payload_hash String,
fetched_at DateTime,
updated_at DateTime
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (provider, category, endpoint, exchange, symbol)
SETTINGS index_granularity = 8192",
            self.database, target
        );
        self.exec(&query, None)?;
        let alter_updated = format!(
            "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS updated_at DateTime AFTER fetched_at",
            self.database, target
        );
        self.exec(&alter_updated, None)?;
        let optional = vec![
            format!("ALTER TABLE {}.{} MODIFY COLUMN payload JSON", self.database, target),
            format!(
                "ALTER TABLE {}.{} MODIFY COLUMN fetched_at DateTime",
                self.database, target
            ),
            format!(
                "ALTER TABLE {}.{} MODIFY COLUMN updated_at DateTime",
                self.database, target
            ),
        ];
        for q in optional {
            let _ = self.exec(&q, None);
        }
        Ok(())
    }

    pub fn insert(&self, row: &AnalyticsRow) -> Result<(), String> {
        let event_time = row.ts_ms as i64;
        let tick = ClickhouseTick {
            symbol: row.symbol.clone(),
            exchange: "NASDAQ".to_string(),
            source: "analytics".to_string(),
            currency: "USD".to_string(),
            event_type: row.metric.clone(),
            event_time,
            ingest_time: event_time,
            sequence: 0,
            price: row.value,
            size: row.size,
            bid: row.bid,
            ask: row.ask,
            quality: "derived".to_string(),
        };
        self.insert_tick(&tick, None)
    }
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

fn escape_json(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn normalize_clickhouse_datetime(raw: &str) -> String {
    let mut v = raw.trim().replace('T', " ");
    if let Some(idx) = v.find('Z') {
        v = v[..idx].to_string();
    }
    if let Some(idx) = v.find('+') {
        v = v[..idx].to_string();
    }
    if let Some(idx) = v.find('.') {
        v = v[..idx].to_string();
    }
    if v.len() >= 19 {
        return v[..19].to_string();
    }
    if v.len() == 10 {
        return format!("{v} 00:00:00");
    }
    if v.is_empty() {
        return "1970-01-01 00:00:00".to_string();
    }
    v
}

fn build_query_params(
    query: &str,
    params: Option<&HashMap<String, String>>,
) -> Vec<(String, String)> {
    let mut query_params: Vec<(String, String)> = vec![("query".to_string(), query.to_string())];
    if let Some(p) = params {
        for (k, v) in p {
            query_params.push((format!("param_{}", normalize_param_key(k)), v.clone()));
        }
    }
    query_params
}

fn normalize_param_key(key: &str) -> String {
    let k = key.trim();
    if k.is_empty() {
        return "p".to_string();
    }
    let mut out = String::with_capacity(k.len());
    for ch in k.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out
}

fn normalize_endpoint(endpoint: &str) -> String {
    let e = endpoint.trim();
    if e.is_empty() {
        return "http://localhost:8123".to_string();
    }
    e.trim_end_matches('/').to_string()
}

fn normalize_identifier_or_default(input: &str, fallback: &str) -> String {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return fallback.to_string();
    }
    if is_safe_identifier(trimmed) {
        return trimmed.to_string();
    }
    fallback.to_string()
}

fn is_safe_identifier(s: &str) -> bool {
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

fn ensure_json_each_row_format(query: &str) -> String {
    let q = query.trim();
    if q.is_empty() {
        return "SELECT 1 FORMAT JSONEachRow".to_string();
    }
    if q.to_ascii_uppercase().contains("FORMAT JSONEACHROW") {
        return q.to_string();
    }
    format!("{q}\nFORMAT JSONEachRow")
}
