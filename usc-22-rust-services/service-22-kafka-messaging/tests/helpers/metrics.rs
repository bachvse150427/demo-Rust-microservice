//! Test metrics collection helpers
//!
//! Utilities for collecting and reporting test metrics

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Test metrics collector
pub struct TestMetrics {
    pub test_name: String,
    pub start_time: Instant,
    pub operations: Vec<OperationMetric>,
    pub custom_metrics: HashMap<String, f64>,
}

/// Operation metric
pub struct OperationMetric {
    pub name: String,
    pub duration: Duration,
    pub success: bool,
}

impl TestMetrics {
    /// Create new test metrics collector
    pub fn new(test_name: impl Into<String>) -> Self {
        Self {
            test_name: test_name.into(),
            start_time: Instant::now(),
            operations: Vec::new(),
            custom_metrics: HashMap::new(),
        }
    }

    /// Record an operation
    pub fn record_operation(&mut self, name: impl Into<String>, duration: Duration, success: bool) {
        self.operations.push(OperationMetric {
            name: name.into(),
            duration,
            success,
        });
    }

    /// Record a custom metric
    pub fn record_custom(&mut self, name: impl Into<String>, value: f64) {
        self.custom_metrics.insert(name.into(), value);
    }

    /// Get total test duration
    pub fn total_duration(&self) -> Duration {
        self.start_time.elapsed()
    }

    /// Get operation count
    pub fn operation_count(&self) -> usize {
        self.operations.len()
    }

    /// Get success rate
    pub fn success_rate(&self) -> f64 {
        if self.operations.is_empty() {
            return 0.0;
        }
        let success_count = self.operations.iter().filter(|op| op.success).count();
        success_count as f64 / self.operations.len() as f64
    }

    /// Get average operation duration
    pub fn average_operation_duration(&self) -> Duration {
        if self.operations.is_empty() {
            return Duration::ZERO;
        }
        let total: Duration = self.operations.iter().map(|op| op.duration).sum();
        total / self.operations.len() as u32
    }

    /// Print metrics summary
    pub fn print_summary(&self) {
        tracing::info!(
            test_name = %self.test_name,
            total_duration_ms = self.total_duration().as_millis(),
            operation_count = self.operation_count(),
            success_rate = self.success_rate(),
            avg_operation_duration_ms = self.average_operation_duration().as_millis(),
            "Test metrics summary"
        );

        if !self.custom_metrics.is_empty() {
            tracing::debug!(
                test_name = %self.test_name,
                custom_metrics = ?self.custom_metrics,
                "Custom metrics"
            );
        }
    }
}

/// Helper to measure operation duration
pub struct OperationTimer {
    name: String,
    start: Instant,
}

impl OperationTimer {
    /// Start timing an operation
    pub fn start(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            start: Instant::now(),
        }
    }

    /// Finish timing and return duration
    pub fn finish(self) -> Duration {
        self.start.elapsed()
    }

    /// Finish timing and record in metrics
    pub fn finish_and_record(self, metrics: &mut TestMetrics, success: bool) {
        let duration = self.start.elapsed();
        metrics.record_operation(self.name, duration, success);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn test_new_creates_metrics() {
        let metrics = TestMetrics::new("test_operation");
        assert_eq!(metrics.test_name, "test_operation");
        assert_eq!(metrics.operations.len(), 0);
        assert_eq!(metrics.custom_metrics.len(), 0);
    }

    #[test]
    fn test_record_operation_adds_operation() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(100), true);
        assert_eq!(metrics.operations.len(), 1);
        assert_eq!(metrics.operations[0].name, "op1");
        assert_eq!(metrics.operations[0].duration, Duration::from_millis(100));
        assert!(metrics.operations[0].success);
    }

    #[test]
    fn test_record_custom_adds_metric() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_custom("throughput", 1000.0);
        assert_eq!(metrics.custom_metrics.len(), 1);
        assert_eq!(metrics.custom_metrics.get("throughput"), Some(&1000.0));
    }

    #[test]
    fn test_total_duration_returns_elapsed() {
        let metrics = TestMetrics::new("test");
        thread::sleep(Duration::from_millis(10));
        let duration = metrics.total_duration();
        assert!(duration >= Duration::from_millis(10));
    }

    #[test]
    fn test_operation_count_returns_count() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(10), true);
        metrics.record_operation("op2", Duration::from_millis(20), false);
        assert_eq!(metrics.operation_count(), 2);
    }

    #[test]
    fn test_success_rate_with_no_operations() {
        let metrics = TestMetrics::new("test");
        assert_eq!(metrics.success_rate(), 0.0);
    }

    #[test]
    fn test_success_rate_with_all_success() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(10), true);
        metrics.record_operation("op2", Duration::from_millis(20), true);
        assert_eq!(metrics.success_rate(), 1.0);
    }

    #[test]
    fn test_success_rate_with_mixed_results() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(10), true);
        metrics.record_operation("op2", Duration::from_millis(20), false);
        metrics.record_operation("op3", Duration::from_millis(30), true);
        metrics.record_operation("op4", Duration::from_millis(40), false);
        assert_eq!(metrics.success_rate(), 0.5);
    }

    #[test]
    fn test_average_operation_duration_with_no_operations() {
        let metrics = TestMetrics::new("test");
        assert_eq!(metrics.average_operation_duration(), Duration::ZERO);
    }

    #[test]
    fn test_average_operation_duration_with_operations() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(100), true);
        metrics.record_operation("op2", Duration::from_millis(200), true);
        metrics.record_operation("op3", Duration::from_millis(300), true);
        assert_eq!(
            metrics.average_operation_duration(),
            Duration::from_millis(200)
        );
    }

    #[test]
    fn test_operation_timer_start_creates_timer() {
        let timer = OperationTimer::start("test_op");
        assert_eq!(timer.name, "test_op");
    }

    #[test]
    fn test_operation_timer_finish_returns_duration() {
        let timer = OperationTimer::start("test_op");
        thread::sleep(Duration::from_millis(10));
        let duration = timer.finish();
        assert!(duration >= Duration::from_millis(10));
    }

    #[test]
    fn test_operation_timer_finish_and_record_adds_to_metrics() {
        let mut metrics = TestMetrics::new("test");
        let timer = OperationTimer::start("test_op");
        thread::sleep(Duration::from_millis(10));
        timer.finish_and_record(&mut metrics, true);

        assert_eq!(metrics.operations.len(), 1);
        assert_eq!(metrics.operations[0].name, "test_op");
        assert!(metrics.operations[0].duration >= Duration::from_millis(10));
        assert!(metrics.operations[0].success);
    }

    #[test]
    fn test_print_summary_does_not_panic() {
        let mut metrics = TestMetrics::new("test");
        metrics.record_operation("op1", Duration::from_millis(100), true);
        metrics.record_custom("throughput", 1000.0);
        metrics.print_summary(); // Should not panic
    }
}
