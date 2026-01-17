//! Rate limiting middleware
//!
//! Token bucket and sliding window rate limiting.

//! Rate limiting middleware
//!
//! Token bucket and sliding window rate limiting.
//!
//! Optimized with sharded locks to reduce contention.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Number of shards for rate limiter (power of 2 for efficient hashing)
const NUM_SHARDS: usize = 16;

/// Rate limiter entry
struct RateLimiterEntry {
    count: u32,
    reset_at: Instant,
}

/// Single shard of rate limiter
/// Uses Arc<str> for keys to avoid repeated allocations for the same key
struct RateLimiterShard {
    limiters: HashMap<Arc<str>, RateLimiterEntry>,
}

impl RateLimiterShard {
    fn new() -> Self {
        Self {
            limiters: HashMap::new(),
        }
    }
}

/// Rate limiter with sharded locks for better concurrency
pub struct RateLimiterMiddleware {
    shards: Vec<Arc<Mutex<RateLimiterShard>>>,
    requests_per_second: u32,
}

impl RateLimiterMiddleware {
    /// Create new rate limiter with sharded locks
    pub fn new(requests_per_second: u32) -> Self {
        let mut shards = Vec::with_capacity(NUM_SHARDS);
        for _ in 0..NUM_SHARDS {
            shards.push(Arc::new(Mutex::new(RateLimiterShard::new())));
        }
        RateLimiterMiddleware {
            shards,
            requests_per_second,
        }
    }

    /// Get shard index for a key
    fn get_shard_index(&self, key: &str) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % NUM_SHARDS
    }

    /// Get shard for a key
    fn get_shard(&self, key: &str) -> &Arc<Mutex<RateLimiterShard>> {
        &self.shards[self.get_shard_index(key)]
    }

    /// Check if request is allowed
    pub fn check(&self, key: &str) -> bool {
        let shard = self.get_shard(key);
        // Handle lock poisoning gracefully - if lock is poisoned, allow request (fail open)
        let mut shard_guard = match shard.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!(
                    "RateLimiterMiddleware: Lock poisoned, allowing request (fail open)"
                );
                return true; // Fail open - allow request if lock is poisoned
            }
        };
        let now = Instant::now();
        // Optimized: Use entry() directly for O(1) lookup instead of O(n) find()
        // Accept small allocation for new keys (acceptable trade-off for O(1) performance)
        let key_arc = Arc::from(key);
        let entry = shard_guard
            .limiters
            .entry(key_arc)
            .or_insert_with(|| RateLimiterEntry {
                count: 0,
                reset_at: now + Duration::from_secs(1),
            });
        if now > entry.reset_at {
            entry.count = 0;
            entry.reset_at = now + Duration::from_secs(1);
        }
        if entry.count < self.requests_per_second {
            entry.count += 1;
            true
        } else {
            false
        }
    }

    /// Wait until request is allowed
    pub async fn wait(&self, key: &str) {
        while !self.check(key) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
