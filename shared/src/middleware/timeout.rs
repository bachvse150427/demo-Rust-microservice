//! Timeout middleware
//!
//! Request timeout, connection timeout handling.

use std::time::Duration;
use thiserror::Error;
use tokio::time::timeout as tokio_timeout;

/// Timeout errors
#[derive(Debug, Error)]
pub enum TimeoutError {
    #[error("Operation timed out")]
    Timeout,
    #[error("Operation error: {0}")]
    OperationError(String),
}

/// Timeout executor
pub struct TimeoutExecutor {
    duration: Duration,
}

impl TimeoutExecutor {
    /// Create new timeout executor
    pub fn new(duration: Duration) -> Self {
        TimeoutExecutor { duration }
    }

    /// Execute with timeout
    pub async fn execute<F, T>(&self, f: F) -> Result<T, TimeoutError>
    where
        F: std::future::Future<Output = Result<T, String>>,
    {
        tokio_timeout(self.duration, f)
            .await
            .map_err(|_| TimeoutError::Timeout)?
            .map_err(TimeoutError::OperationError)
    }
}
