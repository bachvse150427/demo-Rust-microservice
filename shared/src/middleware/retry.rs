//! Retry middleware
//!
//! Exponential backoff, jitter, max retries.

use std::time::Duration;
use thiserror::Error;
use tokio::time::sleep;

/// Retry errors
#[derive(Debug, Error)]
pub enum RetryError {
    #[error("Max retries exceeded")]
    MaxRetriesExceeded,
    #[error("Operation error: {0}")]
    OperationError(String),
}

/// Retry configuration
pub struct RetryConfig {
    pub max_retries: usize,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub multiplier: f64,
    pub jitter: bool,
}

impl Default for RetryConfig {
    fn default() -> Self {
        RetryConfig {
            max_retries: 3,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(5),
            multiplier: 2.0,
            jitter: true,
        }
    }
}

/// Retry executor
pub struct RetryExecutor {
    config: RetryConfig,
}

impl RetryExecutor {
    /// Create new retry executor
    pub fn new(config: RetryConfig) -> Self {
        RetryExecutor { config }
    }

    /// Execute with retry
    pub async fn execute<F, T, E>(&self, mut f: F) -> Result<T, RetryError>
    where
        F: FnMut() -> Result<T, E>,
        E: std::fmt::Display,
    {
        let mut delay = self.config.initial_delay;
        let mut last_error = None;
        for attempt in 0..=self.config.max_retries {
            match f() {
                Ok(result) => return Ok(result),
                Err(e) => {
                    last_error = Some(e.to_string());
                    if attempt < self.config.max_retries {
                        if self.config.jitter {
                            let jitter_ms = delay.as_millis() as u64;
                            if jitter_ms > 0 {
                                let jitter = Duration::from_millis(fastrand::u64(0..jitter_ms / 4));
                                delay += jitter;
                            }
                        }
                        sleep(delay).await;
                        let delay_secs = delay.as_secs_f64() * self.config.multiplier;
                        let max_secs = self.config.max_delay.as_secs_f64();
                        delay = Duration::from_secs_f64(delay_secs.min(max_secs));
                    }
                }
            }
        }
        Err(RetryError::OperationError(
            last_error.unwrap_or_else(|| "Unknown error".to_string()),
        ))
    }
}
