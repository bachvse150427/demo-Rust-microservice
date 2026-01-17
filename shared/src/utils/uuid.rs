//! UUID v7 Utilities
//!
//! Helper functions for UUID v7 handling across all services.
//! UUID v7 is time-ordered and stored as 16-byte Vec<u8> for optimal performance.
//!
//! # Benefits of UUID v7 as bytes:
//! - 55% storage reduction (16 bytes vs 36 chars)
//! - 2-3x faster indexing
//! - Time-ordered sortability
//! - Native binary comparison

use uuid::Uuid;

// ============================================================================
// UUID V7 GENERATION
// ============================================================================

/// Generate a new UUID v7 as bytes (16 bytes).
/// UUID v7 is time-ordered and provides better database indexing performance.
#[inline]
pub fn generate_uuid_v7_bytes() -> Vec<u8> {
    Uuid::now_v7().as_bytes().to_vec()
}

/// Generate a new UUID v7 as string (36 chars).
/// Use this only when string format is required (e.g., logging, display).
#[inline]
pub fn generate_uuid_v7_string() -> String {
    Uuid::now_v7().to_string()
}

// ============================================================================
// CONVERSION: STRING <-> BYTES
// ============================================================================

/// Convert UUID string (36 chars) to bytes (16 bytes).
/// Returns empty Vec if parsing fails.
///
/// # Example
/// ```
/// use usc_platform_shared::utils::uuid_string_to_bytes;
/// let bytes = uuid_string_to_bytes("550e8400-e29b-41d4-a716-446655440000");
/// assert_eq!(bytes.len(), 16);
/// ```
#[inline]
pub fn uuid_string_to_bytes(uuid_str: &str) -> Vec<u8> {
    Uuid::parse_str(uuid_str)
        .map(|u| u.as_bytes().to_vec())
        .unwrap_or_default()
}

/// Convert UUID bytes (16 bytes) to string (36 chars).
/// Returns empty string if bytes are invalid.
///
/// # Example
/// ```
/// use usc_platform_shared::utils::uuid_bytes_to_string;
/// let uuid_str = uuid_bytes_to_string(&[0u8; 16]);
/// assert_eq!(uuid_str, "00000000-0000-0000-0000-000000000000");
/// ```
#[inline]
pub fn uuid_bytes_to_string(bytes: &[u8]) -> String {
    if bytes.len() == 16 {
        Uuid::from_slice(bytes)
            .map(|u| u.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    }
}

// ============================================================================
// CONVERSION WITH RESULT (for error handling)
// ============================================================================

/// Convert UUID string to bytes with Result.
/// Use this when you need to handle conversion errors explicitly.
pub fn try_uuid_string_to_bytes(uuid_str: &str) -> Result<Vec<u8>, uuid::Error> {
    Uuid::parse_str(uuid_str).map(|u| u.as_bytes().to_vec())
}

/// Convert UUID bytes to string with Result.
/// Use this when you need to handle conversion errors explicitly.
pub fn try_uuid_bytes_to_string(bytes: &[u8]) -> Result<String, uuid::Error> {
    Uuid::from_slice(bytes).map(|u| u.to_string())
}

// ============================================================================
// VALIDATION
// ============================================================================

/// Check if bytes represent a valid UUID (must be exactly 16 bytes).
#[inline]
pub fn is_valid_uuid_bytes(bytes: &[u8]) -> bool {
    bytes.len() == 16 && Uuid::from_slice(bytes).is_ok()
}

/// Check if string is a valid UUID format.
#[inline]
pub fn is_valid_uuid_string(uuid_str: &str) -> bool {
    Uuid::parse_str(uuid_str).is_ok()
}

/// Check if bytes are empty (all zeros or empty slice).
#[inline]
pub fn is_empty_uuid_bytes(bytes: &[u8]) -> bool {
    bytes.is_empty() || bytes.iter().all(|&b| b == 0)
}

// ============================================================================
// OPTIONAL HANDLING
// ============================================================================

/// Convert Option<String> to Vec<u8>.
/// Returns empty Vec if None or invalid.
#[inline]
pub fn option_uuid_string_to_bytes(uuid_opt: Option<&str>) -> Vec<u8> {
    uuid_opt.map(uuid_string_to_bytes).unwrap_or_default()
}

/// Convert Vec<u8> to Option<String>.
/// Returns None if bytes are empty or invalid.
#[inline]
pub fn uuid_bytes_to_option_string(bytes: &[u8]) -> Option<String> {
    if is_empty_uuid_bytes(bytes) {
        None
    } else {
        let s = uuid_bytes_to_string(bytes);
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    }
}

// ============================================================================
// BATCH OPERATIONS
// ============================================================================

/// Convert multiple UUID strings to bytes.
#[inline]
pub fn uuid_strings_to_bytes_vec(uuid_strs: &[String]) -> Vec<Vec<u8>> {
    uuid_strs.iter().map(|s| uuid_string_to_bytes(s)).collect()
}

/// Convert multiple UUID bytes to strings.
#[inline]
pub fn uuid_bytes_vec_to_strings(bytes_vec: &[Vec<u8>]) -> Vec<String> {
    bytes_vec.iter().map(|b| uuid_bytes_to_string(b)).collect()
}

// ============================================================================
// TESTS
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_uuid_v7_bytes() {
        let bytes = generate_uuid_v7_bytes();
        assert_eq!(bytes.len(), 16);
        assert!(is_valid_uuid_bytes(&bytes));
    }

    #[test]
    fn test_generate_uuid_v7_string() {
        let uuid_str = generate_uuid_v7_string();
        assert_eq!(uuid_str.len(), 36);
        assert!(is_valid_uuid_string(&uuid_str));
    }

    #[test]
    fn test_uuid_string_to_bytes() {
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
        let bytes = uuid_string_to_bytes(uuid_str);
        assert_eq!(bytes.len(), 16);
    }

    #[test]
    fn test_uuid_bytes_to_string() {
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
        let bytes = uuid_string_to_bytes(uuid_str);
        let result = uuid_bytes_to_string(&bytes);
        assert_eq!(result, uuid_str);
    }

    #[test]
    fn test_invalid_uuid_string() {
        let bytes = uuid_string_to_bytes("invalid-uuid");
        assert!(bytes.is_empty());
    }

    #[test]
    fn test_invalid_uuid_bytes() {
        let result = uuid_bytes_to_string(&[1, 2, 3]); // Wrong length
        assert!(result.is_empty());
    }

    #[test]
    fn test_roundtrip() {
        let original = generate_uuid_v7_bytes();
        let as_string = uuid_bytes_to_string(&original);
        let back_to_bytes = uuid_string_to_bytes(&as_string);
        assert_eq!(original, back_to_bytes);
    }

    #[test]
    fn test_is_empty_uuid_bytes() {
        assert!(is_empty_uuid_bytes(&[]));
        assert!(is_empty_uuid_bytes(&[0u8; 16]));
        assert!(!is_empty_uuid_bytes(&generate_uuid_v7_bytes()));
    }

    #[test]
    fn test_option_conversions() {
        let bytes = option_uuid_string_to_bytes(Some("550e8400-e29b-41d4-a716-446655440000"));
        assert_eq!(bytes.len(), 16);

        let none_bytes = option_uuid_string_to_bytes(None);
        assert!(none_bytes.is_empty());
    }

    #[test]
    fn test_batch_operations() {
        let strings = vec![
            "550e8400-e29b-41d4-a716-446655440000".to_string(),
            "550e8400-e29b-41d4-a716-446655440001".to_string(),
        ];
        let bytes_vec = uuid_strings_to_bytes_vec(&strings);
        assert_eq!(bytes_vec.len(), 2);

        let back_to_strings = uuid_bytes_vec_to_strings(&bytes_vec);
        assert_eq!(back_to_strings, strings);
    }
}
