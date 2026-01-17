//! Validation Utilities
//!
//! Kafka-specific validation functions.

use crate::infrastructure::{Error, Result};

/// Validate topic name
///
/// # Rules
/// - Not empty
/// - Max 255 characters
/// - Only alphanumeric, dash, underscore, dot
///
/// # Arguments
/// * `topic` - Topic name to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// validate_topic_name("my-topic-123")?;
/// ```
pub fn validate_topic_name(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(Error::InvalidInput("topic_name required".to_string()));
    }

    if topic.len() > 255 {
        return Err(Error::InvalidInput(
            "topic_name too long (max 255 characters)".to_string(),
        ));
    }

    // Check valid characters (alphanumeric, dash, underscore, dot)
    if !topic
        .chars()
        .all(|c| c.is_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(Error::InvalidInput(
            "topic_name contains invalid characters (only alphanumeric, dash, underscore, dot allowed)".to_string(),
        ));
    }

    Ok(())
}

/// Validate partition count
///
/// # Rules
/// - Greater than 0
/// - Max 1000 partitions
///
/// # Arguments
/// * `count` - Partition count to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// validate_partition_count(3)?;
/// ```
pub fn validate_partition_count(count: i32) -> Result<()> {
    if count <= 0 {
        return Err(Error::InvalidInput(
            "partitions must be greater than 0".to_string(),
        ));
    }

    const MAX_PARTITIONS: i32 = 1000;
    if count > MAX_PARTITIONS {
        return Err(Error::InvalidInput(format!(
            "partitions too high (max {}, got {})",
            MAX_PARTITIONS, count
        )));
    }

    Ok(())
}

/// Validate replication factor
///
/// # Rules
/// - Greater than 0
/// - Max 10 replicas
///
/// # Arguments
/// * `factor` - Replication factor to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// validate_replication_factor(2)?;
/// ```
pub fn validate_replication_factor(factor: i32) -> Result<()> {
    if factor <= 0 {
        return Err(Error::InvalidInput(
            "replication_factor must be greater than 0".to_string(),
        ));
    }

    const MAX_REPLICATION: i32 = 10;
    if factor > MAX_REPLICATION {
        return Err(Error::InvalidInput(format!(
            "replication_factor too high (max {}, got {})",
            MAX_REPLICATION, factor
        )));
    }

    Ok(())
}

/// Validate service name
///
/// # Rules
/// - Not empty
/// - Max 255 characters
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
/// validate_service_name("service-22")?;
/// ```
pub fn validate_service_name(service: &str) -> Result<()> {
    if service.is_empty() {
        return Err(Error::InvalidInput("service_name required".to_string()));
    }

    if service.len() > 255 {
        return Err(Error::InvalidInput(
            "service_name too long (max 255 characters)".to_string(),
        ));
    }

    Ok(())
}

/// Validate target service name
///
/// # Rules
/// - Not empty
/// - Max 255 characters
///
/// # Arguments
/// * `service` - Target service name to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// validate_target_service("service-22")?;
/// ```
pub fn validate_target_service(service: &str) -> Result<()> {
    if service.is_empty() {
        return Err(Error::InvalidInput("target_service required".to_string()));
    }

    if service.len() > 255 {
        return Err(Error::InvalidInput(
            "target_service too long (max 255 characters)".to_string(),
        ));
    }

    Ok(())
}

/// Validate message payload
///
/// # Rules
/// - Not empty
///
/// # Arguments
/// * `payload` - Message payload to validate
///
/// # Returns
/// * `Ok(())` if valid
/// * `Err(Error)` if invalid
///
/// # Example
/// ```
/// validate_message_payload(&vec![1, 2, 3])?;
/// ```
pub fn validate_message_payload(payload: &[u8]) -> Result<()> {
    if payload.is_empty() {
        return Err(Error::InvalidInput("payload cannot be empty".to_string()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_topic_name_valid() {
        assert!(validate_topic_name("my-topic").is_ok());
        assert!(validate_topic_name("topic_123").is_ok());
        assert!(validate_topic_name("topic.name").is_ok());
    }

    #[test]
    fn test_validate_topic_name_empty() {
        assert!(validate_topic_name("").is_err());
    }

    #[test]
    fn test_validate_topic_name_too_long() {
        let long_name = "a".repeat(256);
        assert!(validate_topic_name(&long_name).is_err());
    }

    #[test]
    fn test_validate_topic_name_invalid_chars() {
        assert!(validate_topic_name("topic@name").is_err());
        assert!(validate_topic_name("topic name").is_err());
    }

    #[test]
    fn test_validate_partition_count_valid() {
        assert!(validate_partition_count(1).is_ok());
        assert!(validate_partition_count(100).is_ok());
    }

    #[test]
    fn test_validate_partition_count_invalid() {
        assert!(validate_partition_count(0).is_err());
        assert!(validate_partition_count(-1).is_err());
        assert!(validate_partition_count(1001).is_err());
    }

    #[test]
    fn test_validate_replication_factor_valid() {
        assert!(validate_replication_factor(1).is_ok());
        assert!(validate_replication_factor(3).is_ok());
    }

    #[test]
    fn test_validate_replication_factor_invalid() {
        assert!(validate_replication_factor(0).is_err());
        assert!(validate_replication_factor(-1).is_err());
        assert!(validate_replication_factor(11).is_err());
    }
}
