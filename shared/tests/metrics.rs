//! Unit tests for metrics modules (HTTP, Kafka, Performance)

use usc_platform_shared::metrics::{HTTPMetrics, PerformanceMetrics};

#[test]
fn test_http_metrics_new() {
    let metrics = HTTPMetrics::new("test-service");
    assert!(metrics.is_ok());
}

#[test]
fn test_http_metrics_record_request() {
    let metrics = HTTPMetrics::new("test-service").unwrap();

    // Record a request
    metrics.record_request("GET", "/api/test");
    // Just verify it doesn't panic
}

#[test]
fn test_http_metrics_record_response() {
    let metrics = HTTPMetrics::new("test-service").unwrap();
    use std::time::Duration;

    // Record a response
    metrics.record_response("GET", "/api/test", 200, Duration::from_millis(100), 1024);
    // Just verify it doesn't panic
}

#[test]
fn test_http_metrics_record_error() {
    let metrics = HTTPMetrics::new("test-service").unwrap();

    // Record an error
    metrics.record_error("GET", "/api/test", "timeout");
    // Just verify it doesn't panic
}

#[test]
fn test_performance_metrics_new() {
    let metrics = PerformanceMetrics::new("test-service");
    assert!(metrics.is_ok());
}

#[test]
fn test_performance_metrics_record_request() {
    let metrics = PerformanceMetrics::new("test-service").unwrap();
    use std::time::Duration;

    // Record a request
    metrics.record_request("GET", "/api/test", Duration::from_millis(100), false);
    // Just verify it doesn't panic
}

#[test]
fn test_performance_metrics_record_cache_operation() {
    let metrics = PerformanceMetrics::new("test-service").unwrap();

    // Record cache hit
    metrics.record_cache_operation(true);
    // Record cache miss
    metrics.record_cache_operation(false);
    // Just verify it doesn't panic
}

#[test]
fn test_performance_metrics_record_db_query() {
    let metrics = PerformanceMetrics::new("test-service").unwrap();
    use std::time::Duration;

    // Record DB query
    metrics.record_database_query("SELECT", Duration::from_millis(50));
    // Just verify it doesn't panic
}

#[test]
fn test_performance_metrics_record_error() {
    let metrics = PerformanceMetrics::new("test-service").unwrap();

    // Record error
    metrics.record_error("timeout");
    // Just verify it doesn't panic
}
