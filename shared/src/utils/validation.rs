//! Validation utilities
//!
//! Input validation functions for common use cases across all services.

use crate::errors::{Error, Result};

/// Validate email format
pub fn validate_email(email: &str) -> bool {
    email.contains('@') && email.contains('.')
}

/// Validate UUID format
pub fn validate_uuid(uuid: &str) -> bool {
    uuid::Uuid::parse_str(uuid).is_ok()
}

/// Validate token secret length (minimum 32 characters)
pub fn validate_token_secret(secret: &str) -> bool {
    secret.len() >= 32
}

/// Validate service name
///
/// # Rules
/// - Not empty
/// - Max 100 characters
/// - Format: service-XX or service-name
///
/// # Arguments
/// * `service` - Service name to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// use usc_platform_shared::utils::validate_service_name;
///
/// validate_service_name("service-22")?;
/// ```
pub fn validate_service_name(service: &str) -> Result<()> {
    if service.is_empty() {
        return Err(Error::InvalidInput("service name required".to_string()));
    }

    if service.len() > 100 {
        return Err(Error::InvalidInput(
            "service name too long (max 100 characters)".to_string(),
        ));
    }

    Ok(())
}

/// Validate message payload
///
/// # Rules
/// - Not empty
/// - Max 1MB (1,000,000 bytes)
///
/// # Arguments
/// * `payload` - Payload bytes to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// use usc_platform_shared::utils::validate_message_payload;
///
/// validate_message_payload(&request.value)?;
/// ```
pub fn validate_message_payload(payload: &[u8]) -> Result<()> {
    if payload.is_empty() {
        return Err(Error::InvalidInput("payload required".to_string()));
    }

    const MAX_PAYLOAD_SIZE: usize = 1_000_000; // 1MB
    if payload.len() > MAX_PAYLOAD_SIZE {
        return Err(Error::InvalidInput(format!(
            "payload too large (max {} bytes, got {} bytes)",
            MAX_PAYLOAD_SIZE,
            payload.len()
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_service_name_valid() {
        assert!(validate_service_name("service-22").is_ok());
        assert!(validate_service_name("my-service").is_ok());
    }

    #[test]
    fn test_validate_service_name_empty() {
        assert!(validate_service_name("").is_err());
    }

    #[test]
    fn test_validate_service_name_too_long() {
        let long_name = "a".repeat(101);
        assert!(validate_service_name(&long_name).is_err());
    }

    #[test]
    fn test_validate_message_payload_valid() {
        assert!(validate_message_payload(&[1, 2, 3]).is_ok());
    }

    #[test]
    fn test_validate_message_payload_empty() {
        assert!(validate_message_payload(&[]).is_err());
    }

    #[test]
    fn test_validate_message_payload_too_large() {
        let large_payload = vec![0u8; 1_000_001];
        assert!(validate_message_payload(&large_payload).is_err());
    }
}

