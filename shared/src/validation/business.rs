//! Business rules validation
//!
//! Custom validators, business logic validation.

use thiserror::Error;

/// Business validation errors
#[derive(Debug, Error)]
pub enum BusinessValidationError {
    #[error("Business rule violation: {0}")]
    RuleViolation(String),
}

/// Business rule validator
pub struct BusinessRuleValidator;

impl BusinessRuleValidator {
    /// Validate USC amount
    pub fn validate_usc_amount(amount: u64) -> Result<(), BusinessValidationError> {
        if amount == 0 {
            return Err(BusinessValidationError::RuleViolation(
                "Amount must be greater than 0".to_string(),
            ));
        }
        if amount > 1_000_000_000_000 {
            return Err(BusinessValidationError::RuleViolation(
                "Amount exceeds maximum limit".to_string(),
            ));
        }
        Ok(())
    }

    /// Validate user ID
    pub fn validate_user_id(user_id: &str) -> Result<(), BusinessValidationError> {
        if user_id.is_empty() {
            return Err(BusinessValidationError::RuleViolation(
                "User ID cannot be empty".to_string(),
            ));
        }
        Ok(())
    }
}
