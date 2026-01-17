//! Cache
//!
//! Re-export cache components from shared library.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Multi-Tier Cache (Primary)
//! - [ ] Use `usc_platform_shared::cache::patterns::EnhancedMultiTierCache` directly
//! - [ ] Cache topic configurations (L1: hot topics, L2: warm topics)
//! - [ ] Cache schema metadata
//! - [ ] Cache message metadata
//!
//! ### 2. Cache Strategy
//! - [ ] Cache key format: `kafka:topic:{topic_name}`, `kafka:schema:{schema_id}`
//! - [ ] TTL: Topic configs (10min), Schema metadata (30min), Message metadata (5min)
//! - [ ] Invalidate cache on topic update, schema update

// Re-export specific cache symbols from shared library
pub use usc_platform_shared::cache::memory::MemoryCache;
pub use usc_platform_shared::cache::middleware::{CacheMiddleware, CacheMiddlewareConfig};
pub use usc_platform_shared::cache::patterns::{
    CacheStatistics, EnhancedMultiTierCache, EnhancedMultiTierConfig, MultiTierCache, TierConfig,
    TierStatistics,
};
pub use usc_platform_shared::cache::redis::{RedisCache, RedisCacheError};
