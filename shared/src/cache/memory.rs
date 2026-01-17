//! In-memory cache implementation
//!
//! L1 cache using in-memory storage.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

/// Cache entry with expiration
struct CacheEntry {
    value: String,
    expires_at: Instant,
}

/// In-memory cache
pub struct MemoryCache {
    data: Arc<RwLock<HashMap<String, CacheEntry>>>,
}

impl MemoryCache {
    /// Create new memory cache
    pub fn new() -> Self {
        MemoryCache {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get value by key
    pub fn get(&self, key: &str) -> Option<String> {
        // Handle lock poisoning gracefully - if lock is poisoned, return None
        let data = match self.data.read() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("MemoryCache: Lock poisoned on read, returning None");
                return None;
            }
        };
        if let Some(entry) = data.get(key) {
            if entry.expires_at > Instant::now() {
                return Some(entry.value.clone());
            }
        }
        None
    }

    /// Set value with TTL
    pub fn set(&self, key: &str, value: &str, ttl: Duration) {
        // Handle lock poisoning gracefully - if lock is poisoned, log and skip
        let mut data = match self.data.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("MemoryCache: Lock poisoned on write, skipping set");
                return;
            }
        };
        data.insert(
            key.to_string(),
            CacheEntry {
                value: value.to_string(),
                expires_at: Instant::now() + ttl,
            },
        );
    }

    /// Delete key
    pub fn delete(&self, key: &str) {
        // Handle lock poisoning gracefully - if lock is poisoned, log and skip
        let mut data = match self.data.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("MemoryCache: Lock poisoned on delete, skipping");
                return;
            }
        };
        data.remove(key);
    }

    /// Clear expired entries
    pub fn cleanup(&self) {
        // Handle lock poisoning gracefully - if lock is poisoned, log and skip
        let mut data = match self.data.write() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("MemoryCache: Lock poisoned on cleanup, skipping");
                return;
            }
        };
        let now = Instant::now();
        data.retain(|_, entry| entry.expires_at > now);
    }
}

impl Default for MemoryCache {
    fn default() -> Self {
        Self::new()
    }
}
