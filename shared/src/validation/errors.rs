//! Validation error types
//!
//! User-friendly error messages, validation error aggregation.

use serde::{Deserialize, Serialize};

/// Validation error details
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationErrorDetails {
    pub field: String,
    pub message: String,
    pub code: String,
}

/// Aggregated validation errors
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationErrors {
    pub errors: Vec<ValidationErrorDetails>,
}

impl ValidationErrors {
    /// Create new validation errors
    pub fn new() -> Self {
        ValidationErrors { errors: Vec::new() }
    }

    /// Add error
    pub fn add(
        &mut self,
        field: impl Into<String>,
        message: impl Into<String>,
        code: impl Into<String>,
    ) {
        self.errors.push(ValidationErrorDetails {
            field: field.into(),
            message: message.into(),
            code: code.into(),
        });
    }

    /// Check if has errors
    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
}

impl Default for ValidationErrors {
    fn default() -> Self {
        Self::new()
    }
}
