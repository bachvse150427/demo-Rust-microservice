//! Example: Metrics (HTTP & Performance)
//!
//! Chạy: cargo run --example metrics_example

use std::time::Duration;
use tracing::info;
use usc_platform_shared::metrics::{HTTPMetrics, PerformanceMetrics};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("📈 Metrics Example");

    // 1. HTTP Metrics
    info!("--- HTTP Metrics ---");
    let http_metrics = HTTPMetrics::new("example-service")
        .map_err(|e| format!("Failed to create HTTP metrics: {}", e))?;

    // Record requests
    http_metrics.record_request("GET", "/api/users");
    http_metrics.record_request("POST", "/api/users");

    // Record responses
    http_metrics.record_response("GET", "/api/users", 200, Duration::from_millis(50), 1024);
    http_metrics.record_response("POST", "/api/users", 201, Duration::from_millis(100), 512);

    // Record errors
    http_metrics.record_error("GET", "/api/users", "timeout");

    info!("✅ HTTP metrics recorded");

    // 2. Performance Metrics
    info!("--- Performance Metrics ---");
    let perf_metrics = PerformanceMetrics::new("example-service")
        .map_err(|e| format!("Failed to create performance metrics: {}", e))?;

    // Record requests
    perf_metrics.record_request("GET", "/api/users", Duration::from_millis(50), false);
    perf_metrics.record_request("POST", "/api/users", Duration::from_millis(100), false);
    perf_metrics.record_request("GET", "/api/error", Duration::from_millis(200), true);

    // Record cache operations
    perf_metrics.record_cache_operation(true); // hit
    perf_metrics.record_cache_operation(true); // hit
    perf_metrics.record_cache_operation(false); // miss

    // Record database queries
    perf_metrics.record_database_query("SELECT", Duration::from_millis(25));
    perf_metrics.record_database_query("INSERT", Duration::from_millis(75));
    perf_metrics.record_database_query("UPDATE", Duration::from_millis(50));

    // Record errors
    perf_metrics.record_error("timeout");
    perf_metrics.record_error("connection_error");

    // Set system metrics
    perf_metrics.set_database_connections(10);
    perf_metrics.set_memory_usage(1024.0 * 1024.0 * 512.0); // 512 MB
    perf_metrics.set_cpu_usage(45.5);
    perf_metrics.set_goroutine_count(100);

    info!("✅ Performance metrics recorded");
    info!("✅ System metrics set");

    Ok(())
}
