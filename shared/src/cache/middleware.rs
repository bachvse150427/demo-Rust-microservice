//! Cache middleware
//!
//! Request/response caching middleware.

use std::time::Duration;

/// Cache middleware configuration
pub struct CacheMiddlewareConfig {
    pub cache_ttl: Duration,
    pub cacheable_methods: Vec<String>,
    pub cacheable_paths: Vec<String>,
}

impl Default for CacheMiddlewareConfig {
    fn default() -> Self {
        CacheMiddlewareConfig {
            cache_ttl: Duration::from_secs(300), // 5 minutes
            cacheable_methods: vec!["GET".to_string()],
            cacheable_paths: vec![],
        }
    }
}

/// Cache middleware
pub struct CacheMiddleware {
    config: CacheMiddlewareConfig,
}

impl CacheMiddleware {
    /// Create new cache middleware
    pub fn new(config: CacheMiddlewareConfig) -> Self {
        CacheMiddleware { config }
    }

    /// Check if request is cacheable
    pub fn is_cacheable(&self, method: &str, path: &str) -> bool {
        if !self.config.cacheable_methods.contains(&method.to_string()) {
            return false;
        }
        if !self.config.cacheable_paths.is_empty() {
            return self
                .config
                .cacheable_paths
                .iter()
                .any(|p| path.starts_with(p));
        }
        true
    }

    /// Generate cache key from request
    pub fn generate_cache_key(&self, method: &str, path: &str, query: &str) -> String {
        format!("{}:{}:{}", method, path, query)
    }
}
