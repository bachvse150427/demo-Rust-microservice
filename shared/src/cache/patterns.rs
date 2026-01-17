//! Cache patterns
//!
//! Cache-aside, write-through, write-behind patterns với multi-tier support.

use crate::cache::{MemoryCache, RedisCache};
use crate::errors::{Error, ErrorCode, Result};
use async_trait::async_trait;
use serde_json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// Cache tier configuration
#[derive(Debug, Clone)]
pub struct TierConfig {
    pub max_size: usize,
    pub default_ttl: Duration,
    pub cleanup_interval: Duration,
}

/// Generic cache backend trait used by services to allow swapping implementations in tests.
#[async_trait]
pub trait CacheBackend: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<String>>;
    async fn set_with_ttl(&self, key: &str, value: &str, ttl_seconds: u64) -> Result<()>;
    async fn delete(&self, key: &str) -> Result<()>;
    async fn exists(&self, key: &str) -> Result<bool>;
    async fn get_ttl(&self, key: &str) -> i64;
}

#[async_trait]
impl CacheBackend for EnhancedMultiTierCache {
    async fn get(&self, key: &str) -> Result<Option<String>> {
        EnhancedMultiTierCache::get(self, key).await
    }

    async fn set_with_ttl(&self, key: &str, value: &str, ttl_seconds: u64) -> Result<()> {
        EnhancedMultiTierCache::set_with_ttl(self, key, value, ttl_seconds).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        EnhancedMultiTierCache::delete(self, key).await
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        EnhancedMultiTierCache::exists(self, key).await
    }

    async fn get_ttl(&self, key: &str) -> i64 {
        EnhancedMultiTierCache::get_ttl(self, key).await
    }
}

impl Default for TierConfig {
    fn default() -> Self {
        Self {
            max_size: 1000,
            default_ttl: Duration::from_secs(300), // 5 minutes
            cleanup_interval: Duration::from_secs(60),
        }
    }
}

/// L4 Cache (CDN/Database) configuration
#[derive(Debug, Clone)]
pub struct L4CacheConfig {
    pub cdn_url: Option<String>,
    pub scylladb_nodes: Option<Vec<String>>, // ScyllaDB nodes (e.g., ["scylladb:9042"])
    pub scylladb_keyspace: Option<String>,   // ScyllaDB keyspace name
    pub default_ttl: Duration,
    pub max_file_size: usize,
}

impl Default for L4CacheConfig {
    fn default() -> Self {
        Self {
            cdn_url: None,
            scylladb_nodes: None,
            scylladb_keyspace: None,
            default_ttl: Duration::from_secs(86400), // 24 hours
            max_file_size: 10 * 1024 * 1024,         // 10MB
        }
    }
}

/// Enhanced multi-tier cache configuration
#[derive(Debug, Clone)]
pub struct EnhancedMultiTierConfig {
    pub l1_config: TierConfig,
    pub l2_config: TierConfig,
    pub l4_config: L4CacheConfig,
    pub enable_metrics: bool,
    pub enable_health_check: bool,
    pub health_interval: Duration,
    pub enable_auto_warmup: bool,
    pub warmup_interval: Duration,
    pub enable_compression: bool,
    pub enable_encryption: bool,
    pub max_retries: i32,
    pub retry_delay: Duration,
    pub circuit_breaker_threshold: i32,
}

impl Default for EnhancedMultiTierConfig {
    fn default() -> Self {
        Self {
            l1_config: TierConfig::default(),
            l2_config: TierConfig::default(),
            l4_config: L4CacheConfig::default(),
            enable_metrics: true,
            enable_health_check: true,
            health_interval: Duration::from_secs(30),
            enable_auto_warmup: false,
            warmup_interval: Duration::from_secs(300),
            enable_compression: false,
            enable_encryption: false,
            max_retries: 3,
            retry_delay: Duration::from_millis(100),
            circuit_breaker_threshold: 10,
        }
    }
}

/// Cache statistics
#[derive(Debug, Clone, Default)]
pub struct CacheStatistics {
    pub hits: u64,
    pub misses: u64,
    pub operations: u64,
    pub errors: u64,
}

impl CacheStatistics {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            return 0.0;
        }
        (self.hits as f64 / total as f64) * 100.0
    }
}

/// Tier statistics
#[derive(Debug, Clone, Default)]
pub struct TierStatistics {
    pub l1: CacheStatistics,
    pub l2: CacheStatistics,
    pub l4: CacheStatistics,
}

/// Enhanced multi-tier cache (L1: Memory, L2: Redis, L4: CDN/Database)
pub struct EnhancedMultiTierCache {
    l1: Arc<MemoryCache>,
    l2: Arc<RedisCache>,
    l4_config: L4CacheConfig,
    config: EnhancedMultiTierConfig,
    statistics: Arc<RwLock<TierStatistics>>,
    access_times: Arc<RwLock<HashMap<String, Instant>>>,
    health_status: Arc<RwLock<HashMap<String, bool>>>,
}

impl EnhancedMultiTierCache {
    /// Create new enhanced multi-tier cache
    pub fn new(redis_url: &str, config: EnhancedMultiTierConfig) -> Result<Self> {
        let l1 = Arc::new(MemoryCache::new());
        let l2 = Arc::new(RedisCache::new(redis_url).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Redis connection failed: {}", e),
            )
        })?);

        let cache = Self {
            l1,
            l2,
            l4_config: config.l4_config.clone(),
            config: config.clone(),
            statistics: Arc::new(RwLock::new(TierStatistics::default())),
            access_times: Arc::new(RwLock::new(HashMap::new())),
            health_status: Arc::new(RwLock::new(HashMap::new())),
        };

        // Start background tasks if enabled
        if cache.config.enable_health_check {
            let cache_arc = Arc::new(cache);
            let cache_clone = Arc::clone(&cache_arc);
            let health_interval = cache_clone.config.health_interval;
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(health_interval);
                loop {
                    interval.tick().await;
                    let _ = cache_clone.health_check_internal().await;
                }
            });
            // Background task owns one Arc reference
            // We need to return the cache, so we clone the inner data
            // The background task will continue to work with its Arc reference
            Ok(Arc::try_unwrap(cache_arc).unwrap_or_else(|arc| Self {
                l1: Arc::clone(&arc.l1),
                l2: Arc::clone(&arc.l2),
                l4_config: arc.l4_config.clone(),
                config: arc.config.clone(),
                statistics: Arc::clone(&arc.statistics),
                access_times: Arc::clone(&arc.access_times),
                health_status: Arc::clone(&arc.health_status),
            }))
        } else {
            Ok(cache)
        }
    }

    /// Get L2 Redis cache
    pub fn redis(&self) -> &Arc<RedisCache> {
        &self.l2
    }

    /// Get value with automatic tier promotion
    pub async fn get(&self, key: &str) -> Result<Option<String>> {
        // Try L1 first
        if let Some(value) = self.l1.get(key) {
            self.record_hit("l1").await;
            self.record_access(key).await;
            return Ok(Some(value));
        }

        // Try L2
        match self.l2.get(key) {
            Ok(Some(value)) => {
                self.record_hit("l2").await;
                // Promote to L1
                self.l1.set(key, &value, self.config.l1_config.default_ttl);
                self.record_access(key).await;
                return Ok(Some(value));
            }
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, "L2 cache error, trying L4");
            }
        }

        // Try L4 (CDN/Database)
        if let Some(value) = self.get_from_l4(key).await? {
            self.record_hit("l4").await;
            // Promote to L2 and L1
            let _ = self.l2.set(
                key,
                &value,
                self.config.l2_config.default_ttl.as_secs() as usize,
            );
            self.l1.set(key, &value, self.config.l1_config.default_ttl);
            self.record_access(key).await;
            return Ok(Some(value));
        }

        self.record_miss().await;
        Ok(None)
    }

    /// Set value (write-through to all tiers)
    pub async fn set(&self, key: &str, value: &str, ttl: Duration) -> Result<()> {
        // Write to L2 first (persistent)
        self.l2
            .set(key, value, ttl.as_secs() as usize)
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("L2 set failed: {}", e)))?;

        // Write to L1
        self.l1.set(key, value, ttl);

        // Optionally write to L4
        if self.l4_config.scylladb_nodes.is_some() {
            let _ = self.set_to_l4(key, value, ttl).await;
        }

        self.record_access(key).await;
        Ok(())
    }

    /// Set value with TTL in seconds (convenience method)
    pub async fn set_with_ttl(&self, key: &str, value: &str, ttl_seconds: u64) -> Result<()> {
        self.set(key, value, Duration::from_secs(ttl_seconds)).await
    }

    /// Check if key exists in cache
    pub async fn exists(&self, key: &str) -> Result<bool> {
        // Check L1 first
        if self.l1.get(key).is_some() {
            return Ok(true);
        }

        // Check L2
        match self.l2.get(key) {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Ok(false),
            Err(e) => Err(Error::new(
                ErrorCode::InternalError,
                &format!("L2 exists check failed: {}", e),
            )),
        }
    }

    /// Get TTL for a key (in seconds, 0 if no TTL or key doesn't exist)
    pub async fn get_ttl(&self, key: &str) -> i64 {
        // Try to get TTL from L2 (Redis)
        // Note: This is a best-effort operation
        // L1 (memory cache) doesn't track individual key TTLs
        // Return 0 if unable to determine TTL
        self.l2.get_ttl(key).unwrap_or(0)
    }

    /// Delete key from all tiers
    pub async fn delete(&self, key: &str) -> Result<()> {
        let _ = self.l2.delete(key);
        self.l1.delete(key);
        let _ = self.delete_from_l4(key).await;
        Ok(())
    }

    /// Warmup cache with hot keys
    pub async fn warmup(&self, keys: &[String]) -> Result<()> {
        info!(key_count = keys.len(), "Starting cache warmup");

        for key in keys {
            if let Ok(Some(_)) = self.get(key).await {
                debug!(key = %key, "Warmed up key");
            }
        }

        info!(key_count = keys.len(), "Cache warmup completed");
        Ok(())
    }

    /// Health check for all tiers
    pub async fn health_check(&self) -> Result<HashMap<String, bool>> {
        self.health_check_internal().await
    }

    async fn health_check_internal(&self) -> Result<HashMap<String, bool>> {
        let mut status = HashMap::new();

        // Check L1 (always healthy if memory available)
        status.insert("l1".to_string(), true);

        // Check L2
        let l2_healthy = self.l2.get("__health_check__").is_ok();
        status.insert("l2".to_string(), l2_healthy);

        // Check L4
        let l4_healthy =
            self.l4_config.scylladb_nodes.is_some() || self.l4_config.cdn_url.is_some();
        status.insert("l4".to_string(), l4_healthy);

        let mut health_status = self.health_status.write().await;
        *health_status = status.clone();

        Ok(status)
    }

    /// Get performance report
    pub async fn get_performance_report(&self) -> HashMap<String, serde_json::Value> {
        let stats = self.statistics.read().await;
        let mut report = HashMap::new();

        report.insert(
            "overall_hit_rate".to_string(),
            serde_json::json!({
                "l1": stats.l1.hit_rate(),
                "l2": stats.l2.hit_rate(),
                "l4": stats.l4.hit_rate(),
            }),
        );

        report.insert(
            "stats".to_string(),
            serde_json::json!({
                "l1": {
                    "hits": stats.l1.hits,
                    "misses": stats.l1.misses,
                    "operations": stats.l1.operations,
                },
                "l2": {
                    "hits": stats.l2.hits,
                    "misses": stats.l2.misses,
                    "operations": stats.l2.operations,
                },
                "l4": {
                    "hits": stats.l4.hits,
                    "misses": stats.l4.misses,
                    "operations": stats.l4.operations,
                },
            }),
        );

        report
    }

    /// Get tier hit rates
    pub async fn get_tier_hit_rates(&self) -> HashMap<String, f64> {
        let stats = self.statistics.read().await;
        let mut rates = HashMap::new();
        rates.insert("l1".to_string(), stats.l1.hit_rate());
        rates.insert("l2".to_string(), stats.l2.hit_rate());
        rates.insert("l4".to_string(), stats.l4.hit_rate());
        rates
    }

    async fn get_from_l4(&self, _key: &str) -> Result<Option<String>> {
        // In production, fetch from CDN or database
        // For now, return None (L4 not implemented)
        Ok(None)
    }

    async fn set_to_l4(&self, _key: &str, _value: &str, _ttl: Duration) -> Result<()> {
        // In production, store in CDN or database
        Ok(())
    }

    async fn delete_from_l4(&self, _key: &str) -> Result<()> {
        // In production, delete from CDN or database
        Ok(())
    }

    async fn record_hit(&self, tier: &str) {
        let mut stats = self.statistics.write().await;
        match tier {
            "l1" => {
                stats.l1.hits += 1;
                stats.l1.operations += 1;
            }
            "l2" => {
                stats.l2.hits += 1;
                stats.l2.operations += 1;
            }
            "l4" => {
                stats.l4.hits += 1;
                stats.l4.operations += 1;
            }
            _ => {}
        }
    }

    async fn record_miss(&self) {
        let mut stats = self.statistics.write().await;
        stats.l1.misses += 1;
        stats.l1.operations += 1;
    }

    async fn record_access(&self, key: &str) {
        let mut access_times = self.access_times.write().await;
        access_times.insert(key.to_string(), Instant::now());
    }
}

/// Multi-tier cache (L1: Memory, L2: Redis) - Legacy support
pub struct MultiTierCache {
    l1: Arc<MemoryCache>,
    l2: Arc<RedisCache>,
}

impl MultiTierCache {
    /// Create new multi-tier cache
    pub fn new(redis_url: &str) -> Result<Self> {
        Ok(MultiTierCache {
            l1: Arc::new(MemoryCache::new()),
            l2: Arc::new(RedisCache::new(redis_url).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Redis connection failed: {}", e),
                )
            })?),
        })
    }

    /// Get value (cache-aside pattern)
    pub fn get(&self, key: &str) -> Result<Option<String>> {
        // Try L1 first
        if let Some(value) = self.l1.get(key) {
            return Ok(Some(value));
        }
        // Try L2
        match self.l2.get(key) {
            Ok(Some(value)) => {
                // Populate L1
                self.l1.set(key, &value, Duration::from_secs(60));
                Ok(Some(value))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(Error::new(
                ErrorCode::InternalError,
                &format!("L2 get failed: {}", e),
            )),
        }
    }

    /// Set value (write-through pattern)
    pub fn set(&self, key: &str, value: &str, ttl_seconds: usize) -> Result<()> {
        // Write to L2
        self.l2
            .set(key, value, ttl_seconds)
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("L2 set failed: {}", e)))?;
        // Write to L1
        self.l1
            .set(key, value, Duration::from_secs(ttl_seconds as u64));
        Ok(())
    }

    /// Delete key (invalidate both tiers)
    pub fn delete(&self, key: &str) -> Result<()> {
        let _ = self.l2.delete(key);
        self.l1.delete(key);
        Ok(())
    }
}
