//! Performance metrics
//!
//! Request latency, cache hit/miss, DB query metrics, system metrics.

use prometheus::{
    Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, trace};

/// Performance metrics
pub struct PerformanceMetrics {
    // Request metrics
    request_latency: Histogram,
    request_count: IntCounterVec,
    error_count: IntCounterVec,

    // Cache metrics
    cache_hits: IntCounter,
    cache_misses: IntCounter,
    cache_operations: IntCounter,

    // Database metrics
    db_connections: IntGauge,
    db_query_latency: Histogram,
    db_query_count: IntCounterVec,

    // System metrics
    memory_usage: Gauge,
    cpu_usage: Gauge,
    goroutine_count: IntGauge,

    // Registry
    registry: Arc<Registry>,
}

impl PerformanceMetrics {
    /// Create new performance metrics
    pub fn new(service_name: &str) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        // Request metrics
        let request_latency = Histogram::with_opts(
            HistogramOpts::new("request_latency_ms", "Request latency in milliseconds")
                .const_label("service", service_name)
                .buckets(vec![
                    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0,
                ]),
        )?;

        let request_count = IntCounterVec::new(
            Opts::new("request_count", "Total number of requests")
                .const_label("service", service_name),
            &["method", "endpoint"],
        )?;

        let error_count = IntCounterVec::new(
            Opts::new("error_count", "Total number of errors").const_label("service", service_name),
            &["error_type"],
        )?;

        // Cache metrics
        let cache_hits = IntCounter::new("cache_hits", "Total number of cache hits")?;
        let cache_misses = IntCounter::new("cache_misses", "Total number of cache misses")?;
        let cache_operations =
            IntCounter::new("cache_operations", "Total number of cache operations")?;

        // Database metrics
        let db_connections =
            IntGauge::new("db_connections", "Current number of database connections")?;

        let db_query_latency = Histogram::with_opts(
            HistogramOpts::new(
                "db_query_latency_ms",
                "Database query latency in milliseconds",
            )
            .const_label("service", service_name)
            .buckets(vec![
                1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0,
            ]),
        )?;

        let db_query_count = IntCounterVec::new(
            Opts::new("db_query_count", "Total number of database queries")
                .const_label("service", service_name),
            &["query_type"],
        )?;

        // System metrics
        let memory_usage = Gauge::new("memory_usage_bytes", "Current memory usage in bytes")?;
        let cpu_usage = Gauge::new("cpu_usage_percent", "Current CPU usage percentage")?;
        let goroutine_count = IntGauge::new("goroutine_count", "Current number of goroutines")?;

        // Register metrics
        // Note: Prometheus Registry requires Box<dyn Collector>, which requires cloning
        // This is expected behavior for Prometheus metrics registration
        registry.register(Box::new(request_latency.clone()))?;
        registry.register(Box::new(request_count.clone()))?;
        registry.register(Box::new(error_count.clone()))?;
        registry.register(Box::new(cache_hits.clone()))?;
        registry.register(Box::new(cache_misses.clone()))?;
        registry.register(Box::new(cache_operations.clone()))?;
        registry.register(Box::new(db_connections.clone()))?;
        registry.register(Box::new(db_query_latency.clone()))?;
        registry.register(Box::new(db_query_count.clone()))?;
        registry.register(Box::new(memory_usage.clone()))?;
        registry.register(Box::new(cpu_usage.clone()))?;
        registry.register(Box::new(goroutine_count.clone()))?;

        Ok(Self {
            request_latency,
            request_count,
            error_count,
            cache_hits,
            cache_misses,
            cache_operations,
            db_connections,
            db_query_latency,
            db_query_count,
            memory_usage,
            cpu_usage,
            goroutine_count,
            registry: Arc::new(registry),
        })
    }

    /// Record request
    pub fn record_request(&self, method: &str, endpoint: &str, latency: Duration, is_error: bool) {
        self.request_count
            .with_label_values(&[method, endpoint])
            .inc();
        self.request_latency.observe(latency.as_millis() as f64);

        if is_error {
            self.error_count.with_label_values(&["request_error"]).inc();
        }

        trace!(
            method = %method,
            endpoint = %endpoint,
            latency_ms = latency.as_millis(),
            is_error = is_error,
            "Request recorded"
        );
    }

    /// Record cache operation
    pub fn record_cache_operation(&self, is_hit: bool) {
        self.cache_operations.inc();
        if is_hit {
            self.cache_hits.inc();
        } else {
            self.cache_misses.inc();
        }

        trace!(is_hit = is_hit, "Cache operation recorded");
    }

    /// Record database query
    pub fn record_database_query(&self, query_type: &str, latency: Duration) {
        self.db_query_count.with_label_values(&[query_type]).inc();
        self.db_query_latency.observe(latency.as_millis() as f64);

        trace!(
            query_type = %query_type,
            latency_ms = latency.as_millis(),
            "Database query recorded"
        );
    }

    /// Set database connections
    pub fn set_database_connections(&self, count: i64) {
        self.db_connections.set(count);
    }

    /// Set memory usage
    pub fn set_memory_usage(&self, bytes: f64) {
        self.memory_usage.set(bytes);
    }

    /// Set CPU usage
    pub fn set_cpu_usage(&self, percent: f64) {
        self.cpu_usage.set(percent);
    }

    /// Set goroutine count
    pub fn set_goroutine_count(&self, count: i64) {
        self.goroutine_count.set(count);
    }

    /// Record error
    pub fn record_error(&self, error_type: &str) {
        self.error_count.with_label_values(&[error_type]).inc();

        debug!(error_type = %error_type, "Error recorded");
    }

    /// Get cache hit rate
    pub fn cache_hit_rate(&self) -> f64 {
        let hits = self.cache_hits.get() as f64;
        let misses = self.cache_misses.get() as f64;
        let total = hits + misses;

        if total == 0.0 {
            return 0.0;
        }

        (hits / total) * 100.0
    }

    /// Get error rate (simplified - in production, calculate from actual metrics)
    pub fn error_rate(&self) -> f64 {
        // This is a simplified calculation
        // In production, you'd need to track total requests and errors separately
        // or use Prometheus query functions
        0.0
    }

    /// Get registry
    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

/// Performance monitor
pub struct PerformanceMonitor {
    metrics: Arc<PerformanceMetrics>,
    #[allow(dead_code)]
    start: std::time::Instant,
}

impl PerformanceMonitor {
    /// Create new performance monitor
    pub fn new(metrics: Arc<PerformanceMetrics>) -> Self {
        Self {
            metrics,
            start: std::time::Instant::now(),
        }
    }

    /// Start request monitoring
    pub fn start_request(&self, method: &str, endpoint: &str) -> RequestMonitor {
        RequestMonitor {
            metrics: Arc::clone(&self.metrics),
            method: Cow::Owned(method.to_string()),
            endpoint: Cow::Owned(endpoint.to_string()),
            start: std::time::Instant::now(),
        }
    }

    /// Start request monitoring with owned strings (avoids allocation if already String)
    pub fn start_request_owned(&self, method: String, endpoint: String) -> RequestMonitor {
        RequestMonitor {
            metrics: Arc::clone(&self.metrics),
            method: Cow::Owned(method),
            endpoint: Cow::Owned(endpoint),
            start: std::time::Instant::now(),
        }
    }

    /// Start database query monitoring
    pub fn start_database_query(&self, query_type: &str) -> DatabaseQueryMonitor {
        DatabaseQueryMonitor {
            metrics: Arc::clone(&self.metrics),
            query_type: Cow::Owned(query_type.to_string()),
            start: std::time::Instant::now(),
        }
    }

    /// Start database query monitoring with owned string (avoids allocation if already String)
    pub fn start_database_query_owned(&self, query_type: String) -> DatabaseQueryMonitor {
        DatabaseQueryMonitor {
            metrics: Arc::clone(&self.metrics),
            query_type: Cow::Owned(query_type),
            start: std::time::Instant::now(),
        }
    }
}

/// Request monitor
pub struct RequestMonitor {
    metrics: Arc<PerformanceMetrics>,
    method: Cow<'static, str>,
    endpoint: Cow<'static, str>,
    start: std::time::Instant,
}

impl RequestMonitor {
    /// Finish monitoring request
    pub fn finish(self, is_error: bool) {
        let latency = self.start.elapsed();
        self.metrics.record_request(
            self.method.as_ref(),
            self.endpoint.as_ref(),
            latency,
            is_error,
        );
    }
}

/// Database query monitor
pub struct DatabaseQueryMonitor {
    metrics: Arc<PerformanceMetrics>,
    query_type: Cow<'static, str>,
    start: std::time::Instant,
}

impl DatabaseQueryMonitor {
    /// Finish monitoring database query
    pub fn finish(self) {
        let latency = self.start.elapsed();
        self.metrics
            .record_database_query(self.query_type.as_ref(), latency);
    }
}
