//! Error type definitions
//!
//! Unified error types cho all services.

use super::ErrorCode;
use thiserror::Error;

/// Unified error type
#[derive(Error, Debug)]
pub enum Error {
    #[error("Database error: {0}")]
    Database(String),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Authentication error: {0}")]
    Auth(String),

    #[error("Validation error: {0}")]
    Validation(String),

    #[error("Internal error: {0}")]
    Internal(String),

    #[error("Invalid input: {0}")]
    InvalidInput(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Rate limit exceeded: {0}")]
    RateLimitExceeded(String),
}

impl Error {
    /// Create a new error from error code and message
    pub fn new(code: ErrorCode, message: &str) -> Self {
        match code {
            ErrorCode::InvalidInput => Error::InvalidInput(message.to_string()),
            ErrorCode::NotFound => Error::NotFound(message.to_string()),
            ErrorCode::InternalError => Error::Internal(message.to_string()),
            ErrorCode::DatabaseError | ErrorCode::ConnectionError => {
                Error::Database(message.to_string())
            }
            ErrorCode::Unauthorized | ErrorCode::InvalidToken | ErrorCode::TokenExpired => {
                Error::Auth(message.to_string())
            }
            _ => Error::Internal(message.to_string()),
        }
    }

    /// Get the error code for this error
    pub fn code(&self) -> ErrorCode {
        match self {
            Error::InvalidInput(_) => ErrorCode::InvalidInput,
            Error::NotFound(_) => ErrorCode::NotFound,
            Error::Internal(_) => ErrorCode::InternalError,
            Error::Database(_) => ErrorCode::DatabaseError,
            Error::Auth(_) => ErrorCode::Unauthorized,
            Error::Validation(_) => ErrorCode::InvalidInput,
            Error::Timeout(_) => ErrorCode::InternalError,
            Error::RateLimitExceeded(_) => ErrorCode::InternalError,
            Error::Config(_) => ErrorCode::InternalError,
        }
    }
}

/// Result type alias
pub type Result<T> = std::result::Result<T, Error>;
