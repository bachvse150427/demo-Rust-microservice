//! Recovery middleware
//!
//! Panic recovery, error conversion, graceful error responses.

use std::panic;
use thiserror::Error;

/// Recovery errors
#[derive(Debug, Error)]
pub enum RecoveryError {
    #[error("Panic occurred: {0}")]
    Panic(String),
    #[error("Operation error: {0}")]
    OperationError(String),
}

/// Recovery handler
pub struct RecoveryHandler;

impl RecoveryHandler {
    /// Create new recovery handler
    pub fn new() -> Self {
        RecoveryHandler
    }

    /// Set panic hook
    pub fn set_panic_hook(&self) {
        panic::set_hook(Box::new(|info| {
            tracing::error!("Panic occurred: {:?}", info);
        }));
    }

    /// Catch panic and convert to error
    pub fn catch_unwind<F, R>(&self, f: F) -> Result<R, RecoveryError>
    where
        F: FnOnce() -> R + panic::UnwindSafe,
    {
        panic::catch_unwind(f).map_err(|_| RecoveryError::Panic("Panic occurred".to_string()))
    }
}

impl Default for RecoveryHandler {
    fn default() -> Self {
        Self::new()
    }
}
