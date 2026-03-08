use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct RedisCache {
    store: HashMap<String, (String, Instant)>,
}

impl RedisCache {
    pub fn new() -> Self {
        Self {
            store: HashMap::new(),
        }
    }

    pub fn set_with_ttl(&mut self, key: &str, value: &str, ttl: Duration) {
        self.store
            .insert(key.to_string(), (value.to_string(), Instant::now() + ttl));
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.store
            .get(key)
            .filter(|(_, expiry)| Instant::now() < *expiry)
            .map(|(value, _)| value.as_str())
    }
}
