//! Input validator
//!
//! Schema validation, type checking, format validation.

use thiserror::Error;

/// Validation errors
#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("Validation failed: {0}")]
    ValidationFailed(String),
    #[error("Required field missing: {0}")]
    RequiredFieldMissing(String),
    #[error("Invalid format: {0}")]
    InvalidFormat(String),
}

/// Validator trait
pub trait Validator {
    fn validate(&self) -> Result<(), ValidationError>;
}

/// Email validator
pub struct EmailValidator;

impl EmailValidator {
    /// Validate email format
    pub fn validate(email: &str) -> Result<(), ValidationError> {
        if email.is_empty() {
            return Err(ValidationError::RequiredFieldMissing("email".to_string()));
        }
        if !email.contains('@') || !email.contains('.') {
            return Err(ValidationError::InvalidFormat(
                "Invalid email format".to_string(),
            ));
        }
        Ok(())
    }
}

/// UUID validator
pub struct UuidValidator;

impl UuidValidator {
    /// Validate UUID format
    pub fn validate(uuid: &str) -> Result<(), ValidationError> {
        if uuid.is_empty() {
            return Err(ValidationError::RequiredFieldMissing("uuid".to_string()));
        }
        if uuid::Uuid::parse_str(uuid).is_err() {
            return Err(ValidationError::InvalidFormat(
                "Invalid UUID format".to_string(),
            ));
        }
        Ok(())
    }
}

/// String length validator
pub struct LengthValidator;

impl LengthValidator {
    /// Validate string length
    pub fn validate(value: &str, min: usize, max: usize) -> Result<(), ValidationError> {
        let len = value.len();
        if len < min {
            return Err(ValidationError::ValidationFailed(format!(
                "Value too short (min: {})",
                min
            )));
        }
        if len > max {
            return Err(ValidationError::ValidationFailed(format!(
                "Value too long (max: {})",
                max
            )));
        }
        Ok(())
    }
}
