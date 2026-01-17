//! Correlation ID Utilities
//!
//! Helper functions for correlation ID management across all services.
//!
//! Used for distributed tracing and request tracking.

use uuid::Uuid;

/// Ensure correlation ID exists, generate if empty
///
/// # Arguments
/// * `id` - Correlation ID bytes (may be empty)
///
/// # Returns
/// * Non-empty correlation ID (either provided or newly generated UUID v7)
///
/// # Example
/// ```
/// use usc_platform_shared::utils::ensure_correlation_id;
///
/// let correlation_id = ensure_correlation_id(&request.correlation_id);
/// ```
#[inline]
pub fn ensure_correlation_id(id: &[u8]) -> Vec<u8> {
    if id.is_empty() {
        Uuid::now_v7().as_bytes().to_vec()
    } else {
        id.to_vec()
    }
}

/// Generate new correlation ID (UUID v7)
///
/// # Returns
/// * New correlation ID as bytes (16 bytes)
///
/// # Example
/// ```
/// use usc_platform_shared::utils::generate_correlation_id;
///
/// let correlation_id = generate_correlation_id();
/// ```
#[inline]
pub fn generate_correlation_id() -> Vec<u8> {
    Uuid::now_v7().as_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ensure_correlation_id_empty() {
        let result = ensure_correlation_id(&[]);
        assert_eq!(result.len(), 16); // UUID v7 is 16 bytes
    }

    #[test]
    fn test_ensure_correlation_id_existing() {
        let existing = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let result = ensure_correlation_id(&existing);
        assert_eq!(result, existing);
    }

    #[test]
    fn test_generate_correlation_id() {
        let id1 = generate_correlation_id();
        let id2 = generate_correlation_id();

        assert_eq!(id1.len(), 16);
        assert_eq!(id2.len(), 16);
        assert_ne!(id1, id2); // Should be unique
    }
}
