//! USC-specific error codes
//!
//! Error codes cho all services.

/// Error code enum
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    // Generic errors (1000-1999)
    InternalError = 1000,
    InvalidInput = 1001,
    NotFound = 1002,
    Timeout = 1003,
    NotImplemented = 1004,

    // Authentication errors (2000-2999)
    Unauthorized = 2000,
    InvalidToken = 2001,
    TokenExpired = 2002,

    // Database errors (3000-3999)
    DatabaseError = 3000,
    ConnectionError = 3001,

    // Validation errors (4000-4999)
    ValidationError = 4000,

    // USC-specific errors (5000-5999)
    InsufficientBalance = 5000,
    InvalidTransaction = 5001,
    RewardCalculationError = 5002,
}

impl ErrorCode {
    /// Get error message
    pub fn message(&self) -> &'static str {
        match self {
            ErrorCode::InternalError => "Internal server error",
            ErrorCode::InvalidInput => "Invalid input",
            ErrorCode::NotFound => "Resource not found",
            ErrorCode::Timeout => "Operation timeout",
            ErrorCode::NotImplemented => "Feature not implemented",
            ErrorCode::Unauthorized => "Unauthorized",
            ErrorCode::InvalidToken => "Invalid token",
            ErrorCode::TokenExpired => "Token expired",
            ErrorCode::DatabaseError => "Database error",
            ErrorCode::ConnectionError => "Connection error",
            ErrorCode::ValidationError => "Validation error",
            ErrorCode::InsufficientBalance => "Insufficient USC balance",
            ErrorCode::InvalidTransaction => "Invalid transaction",
            ErrorCode::RewardCalculationError => "Reward calculation error",
        }
    }
}
