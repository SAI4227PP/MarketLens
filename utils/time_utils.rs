use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub fn unix_timestamp_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_millis()
}

pub fn is_stale(event_ts_ms: u128, now_ts_ms: u128, stale_after_ms: u128) -> bool {
    now_ts_ms.saturating_sub(event_ts_ms) > stale_after_ms
}
