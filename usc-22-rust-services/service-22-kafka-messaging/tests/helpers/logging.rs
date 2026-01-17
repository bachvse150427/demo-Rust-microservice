//! Test Logging Utilities
//!
//! Enhanced logging with correlation IDs and test context for better traceability.
//!
//! ## Design
//! - TestContext tracks test name, correlation ID, and timing
//! - Structured logging with tracing crate
//! - Correlation IDs for distributed tracing
//! - Automatic timing for performance tracking

use std::time::Instant;
use uuid::Uuid;

/// Generates a correlation ID for test tracing.
///
/// Uses UUID v7 (time-ordered) for better sorting and tracing.
///
/// # Returns
/// String representation of UUID v7
///
/// # Example
/// ```
/// let correlation_id = generate_correlation_id();
/// assert_eq!(correlation_id.len(), 36); // UUID format
/// ```
pub fn generate_correlation_id() -> String {
    Uuid::now_v7().to_string()
}

/// Test context for enhanced logging and tracing.
///
/// Tracks test execution with correlation ID, timing, and structured logging.
///
/// # Fields
/// * `test_name` - Name of the test
/// * `correlation_id` - Unique correlation ID for tracing
/// * `start_time` - Test start time for duration tracking
pub struct TestContext {
    pub test_name: String,
    pub correlation_id: String,
    pub start_time: Instant,
}

impl TestContext {
    /// Creates a new test context.
    ///
    /// # Arguments
    /// * `test_name` - Name of the test
    ///
    /// # Returns
    /// New TestContext with generated correlation ID
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_create_topic");
    /// ctx.log_start();
    /// // ... test logic ...
    /// ctx.log_end();
    /// ```
    pub fn new(test_name: impl Into<String>) -> Self {
        Self {
            test_name: test_name.into(),
            correlation_id: generate_correlation_id(),
            start_time: Instant::now(),
        }
    }

    /// Logs test start with correlation ID.
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_example");
    /// ctx.log_start(); // Logs: "Test started"
    /// ```
    pub fn log_start(&self) {
        tracing::info!(
            test_name = %self.test_name,
            correlation_id = %self.correlation_id,
            "Test started"
        );
    }

    /// Logs test end with duration.
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_example");
    /// ctx.log_start();
    /// // ... test logic ...
    /// ctx.log_end(); // Logs: "Test completed" with duration
    /// ```
    pub fn log_end(&self) {
        let duration = self.start_time.elapsed();
        tracing::info!(
            test_name = %self.test_name,
            correlation_id = %self.correlation_id,
            duration_ms = duration.as_millis(),
            "Test completed"
        );
    }

    /// Logs a test step for detailed tracing.
    ///
    /// # Arguments
    /// * `step` - Description of the test step
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_example");
    /// ctx.log_step("Creating topic");
    /// ctx.log_step("Verifying topic exists");
    /// ```
    pub fn log_step(&self, step: &str) {
        tracing::debug!(
            test_name = %self.test_name,
            correlation_id = %self.correlation_id,
            step = %step,
            "Test step"
        );
    }

    /// Logs a test error with context.
    ///
    /// # Arguments
    /// * `error` - Error message
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_example");
    /// ctx.log_error("Failed to create topic");
    /// ```
    pub fn log_error(&self, error: &str) {
        tracing::error!(
            test_name = %self.test_name,
            correlation_id = %self.correlation_id,
            error = %error,
            "Test error"
        );
    }

    /// Gets the elapsed time since test start.
    ///
    /// # Returns
    /// Duration since test start
    ///
    /// # Example
    /// ```
    /// let ctx = TestContext::new("test_example");
    /// // ... test logic ...
    /// let elapsed = ctx.elapsed();
    /// assert!(elapsed.as_millis() > 0);
    /// ```
    pub fn elapsed(&self) -> std::time::Duration {
        self.start_time.elapsed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_correlation_id() {
        let id1 = generate_correlation_id();
        let id2 = generate_correlation_id();

        // Should be valid UUID format (36 characters with dashes)
        assert_eq!(id1.len(), 36);
        assert_eq!(id2.len(), 36);

        // Should be unique
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_test_context_new() {
        let ctx = TestContext::new("test_example");

        assert_eq!(ctx.test_name, "test_example");
        assert_eq!(ctx.correlation_id.len(), 36);
    }

    #[test]
    fn test_test_context_elapsed() {
        let ctx = TestContext::new("test_example");

        std::thread::sleep(std::time::Duration::from_millis(10));

        let elapsed = ctx.elapsed();
        assert!(elapsed.as_millis() >= 10);
    }

    #[test]
    fn test_test_context_log_start() {
        let ctx = TestContext::new("test_example");

        // Should not panic
        ctx.log_start();
    }

    #[test]
    fn test_test_context_log_end() {
        let ctx = TestContext::new("test_example");

        // Should not panic
        ctx.log_end();
    }

    #[test]
    fn test_test_context_log_step() {
        let ctx = TestContext::new("test_example");

        // Should not panic
        ctx.log_step("Step 1: Create resource");
        ctx.log_step("Step 2: Verify resource");
    }

    #[test]
    fn test_test_context_log_error() {
        let ctx = TestContext::new("test_example");

        // Should not panic
        ctx.log_error("Test error occurred");
    }

    #[test]
    fn test_correlation_id_uniqueness() {
        let mut ids = std::collections::HashSet::new();

        for _ in 0..100 {
            let id = generate_correlation_id();
            assert!(!ids.contains(&id), "Correlation ID should be unique");
            ids.insert(id);
        }

        assert_eq!(ids.len(), 100);
    }

    #[test]
    fn test_test_context_timing() {
        let ctx = TestContext::new("test_timing");

        let start = ctx.start_time;
        std::thread::sleep(std::time::Duration::from_millis(50));
        let elapsed = ctx.elapsed();

        assert!(elapsed.as_millis() >= 50);
        assert!(elapsed.as_millis() < 100); // Should be less than 100ms

        // start_time should not change
        assert_eq!(ctx.start_time, start);
    }
}
