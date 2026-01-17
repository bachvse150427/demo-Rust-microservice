//! HTTP metrics
//!
//! HTTP server metrics, request/response metrics, và Prometheus integration.

use prometheus::{Histogram, HistogramOpts, IntCounterVec, IntGauge, Opts, Registry};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, trace};

/// HTTP metrics collector
pub struct HTTPMetrics {
    // Request metrics
    requests_total: IntCounterVec,
    requests_in_flight: IntGauge,
    request_duration: Histogram,

    // Response metrics
    responses_total: IntCounterVec,
    response_size: Histogram,

    // Error metrics
    errors_total: IntCounterVec,

    // Registry
    registry: Arc<Registry>,
}

impl HTTPMetrics {
    /// Create new HTTP metrics
    pub fn new(service_name: &str) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        // Request metrics
        let requests_total = IntCounterVec::new(
            Opts::new("http_requests_total", "Total number of HTTP requests")
                .const_label("service", service_name),
            &["method", "path", "status"],
        )?;

        let requests_in_flight = IntGauge::new(
            "http_requests_in_flight",
            "Number of HTTP requests currently in flight",
        )?;

        let request_duration = Histogram::with_opts(
            HistogramOpts::new(
                "http_request_duration_seconds",
                "HTTP request duration in seconds",
            )
            .const_label("service", service_name)
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]),
        )?;

        // Response metrics
        let responses_total = IntCounterVec::new(
            Opts::new("http_responses_total", "Total number of HTTP responses")
                .const_label("service", service_name),
            &["method", "path", "status"],
        )?;

        let response_size = Histogram::with_opts(
            HistogramOpts::new("http_response_size_bytes", "HTTP response size in bytes")
                .const_label("service", service_name)
                .buckets(vec![
                    100.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0, 100000.0, 500000.0, 1000000.0,
                ]),
        )?;

        // Error metrics
        let errors_total = IntCounterVec::new(
            Opts::new("http_errors_total", "Total number of HTTP errors")
                .const_label("service", service_name),
            &["method", "path", "error_type"],
        )?;

        // Register metrics
        registry.register(Box::new(requests_total.clone()))?;
        registry.register(Box::new(requests_in_flight.clone()))?;
        registry.register(Box::new(request_duration.clone()))?;
        registry.register(Box::new(responses_total.clone()))?;
        registry.register(Box::new(response_size.clone()))?;
        registry.register(Box::new(errors_total.clone()))?;

        Ok(Self {
            requests_total,
            requests_in_flight,
            request_duration,
            responses_total,
            response_size,
            errors_total,
            registry: Arc::new(registry),
        })
    }

    /// Record HTTP request
    pub fn record_request(&self, method: &str, path: &str) {
        self.requests_total
            .with_label_values(&[method, path, "unknown"])
            .inc();
        self.requests_in_flight.inc();

        trace!(method = %method, path = %path, "HTTP request recorded");
    }

    /// Record HTTP response
    pub fn record_response(
        &self,
        method: &str,
        path: &str,
        status: u16,
        duration: Duration,
        size: usize,
    ) {
        let status_str = status.to_string();
        self.responses_total
            .with_label_values(&[method, path, &status_str])
            .inc();
        self.requests_in_flight.dec();
        self.request_duration.observe(duration.as_secs_f64());
        self.response_size.observe(size as f64);

        debug!(
            method = %method,
            path = %path,
            status = status,
            duration_ms = duration.as_millis(),
            size = size,
            "HTTP response recorded"
        );
    }

    /// Record HTTP error
    pub fn record_error(&self, method: &str, path: &str, error_type: &str) {
        self.errors_total
            .with_label_values(&[method, path, error_type])
            .inc();
        self.requests_in_flight.dec();

        debug!(
            method = %method,
            path = %path,
            error_type = %error_type,
            "HTTP error recorded"
        );
    }

    /// Get registry
    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

/// HTTP metrics middleware
pub struct HTTPMetricsMiddleware {
    metrics: Arc<HTTPMetrics>,
}

impl HTTPMetricsMiddleware {
    /// Create new HTTP metrics middleware
    pub fn new(service_name: &str) -> Result<Self, prometheus::Error> {
        Ok(Self {
            metrics: Arc::new(HTTPMetrics::new(service_name)?),
        })
    }

    /// Get metrics reference
    pub fn metrics(&self) -> &HTTPMetrics {
        &self.metrics
    }
}

/// HTTP server metrics
pub struct HTTPServerMetrics {
    metrics: Arc<RwLock<HTTPMetrics>>,
    #[allow(dead_code)]
    service_name: String,
}

impl HTTPServerMetrics {
    /// Create new HTTP server metrics
    pub fn new(service_name: impl Into<String>) -> Result<Self, prometheus::Error> {
        let service_name = service_name.into();
        let metrics = HTTPMetrics::new(&service_name)?;

        Ok(Self {
            metrics: Arc::new(RwLock::new(metrics)),
            service_name,
        })
    }

    /// Record request start
    pub async fn record_request_start(&self, method: &str, path: &str) {
        let metrics = self.metrics.read().await;
        metrics.record_request(method, path);
    }

    /// Record request end
    pub async fn record_request_end(
        &self,
        method: &str,
        path: &str,
        status: u16,
        duration: Duration,
        size: usize,
    ) {
        let metrics = self.metrics.read().await;
        metrics.record_response(method, path, status, duration, size);
    }

    /// Record error
    pub async fn record_error(&self, method: &str, path: &str, error_type: &str) {
        let metrics = self.metrics.read().await;
        metrics.record_error(method, path, error_type);
    }

    /// Get metrics registry reference
    pub async fn registry(&self) -> Arc<Registry> {
        let metrics = self.metrics.read().await;
        Arc::clone(&metrics.registry)
    }
}
