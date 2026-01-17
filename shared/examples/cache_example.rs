//! Example: Enhanced Multi-Tier Cache
//!
//! Chạy: cargo run --example cache_example

use std::time::Duration;
use tracing::info;
use usc_platform_shared::cache::patterns::{
    EnhancedMultiTierCache, EnhancedMultiTierConfig, L4CacheConfig, TierConfig,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("💾 Enhanced Multi-Tier Cache Example");

    // 1. Create cache configuration
    let config = EnhancedMultiTierConfig {
        l1_config: TierConfig {
            max_size: 1000,
            default_ttl: Duration::from_secs(60),
            cleanup_interval: Duration::from_secs(30),
        },
        l2_config: TierConfig {
            max_size: 10000,
            default_ttl: Duration::from_secs(300),
            cleanup_interval: Duration::from_secs(60),
        },
        l4_config: L4CacheConfig {
            cdn_url: Some("https://cdn.example.com".to_string()),
            scylladb_nodes: Some(vec!["scylladb:9042".to_string()]),
            scylladb_keyspace: Some("cache_keyspace".to_string()),
            default_ttl: Duration::from_secs(86400),
            max_file_size: 10 * 1024 * 1024,
        },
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
    };

    info!("Cache config created");
    info!("L1 max_size: {}", config.l1_config.max_size);
    info!("L2 max_size: {}", config.l2_config.max_size);
    info!("L4 enabled: {}", config.l4_config.cdn_url.is_some());

    // 2. Create cache instance
    // Note: In production, use actual Redis URL
    let cache = match EnhancedMultiTierCache::new("redis://localhost:6379", config) {
        Ok(cache) => cache,
        Err(e) => {
            info!(
                "⚠️  Cache creation failed (Redis may not be running): {}",
                e
            );
            info!("ℹ️  This is expected if Redis is not running. Cache test skipped.");
            return Ok(());
        }
    };
    info!("✅ Cache instance created");

    // 3. Set values (may fail if Redis not running)
    if let Err(e) = cache.set("key1", "value1", Duration::from_secs(60)).await {
        info!("⚠️  Cache set failed (Redis may not be running): {}", e);
    } else {
        info!("✅ Set key1");
    }

    if let Err(e) = cache.set("key2", "value2", Duration::from_secs(60)).await {
        info!("⚠️  Cache set failed: {}", e);
    } else {
        info!("✅ Set key2");
    }

    // 4. Get values
    if let Ok(value1) = cache.get("key1").await {
        info!("✅ Get key1: {:?}", value1);
    }
    if let Ok(value2) = cache.get("key2").await {
        info!("✅ Get key2: {:?}", value2);
    }

    // 5. Health check
    if let Ok(health) = cache.health_check().await {
        info!("✅ Health check: {:?}", health);
    }

    // 6. Get performance report
    let report = cache.get_performance_report().await;
    info!("✅ Performance report: {:?}", report);

    // 7. Get tier hit rates
    let hit_rates = cache.get_tier_hit_rates().await;
    info!("✅ Tier hit rates: {:?}", hit_rates);

    // 8. Warmup
    let keys = vec!["key1".to_string(), "key2".to_string()];
    if let Err(e) = cache.warmup(&keys).await {
        info!("⚠️  Cache warmup failed: {}", e);
    } else {
        info!("✅ Cache warmup completed");
    }

    // 9. Delete key
    if let Err(e) = cache.delete("key1").await {
        info!("⚠️  Cache delete failed: {}", e);
    } else {
        info!("✅ Deleted key1");
    }

    Ok(())
}
