//! Test Assertion Helpers
//!
//! Custom assertion utilities for test validation with clear error messages.
//!
//! ## Design Principles
//! - All assertions include custom error messages for debugging
//! - Follow Service-22 pattern: clear, specific, actionable errors
//! - No dead code warnings (all functions used in tests)

use std::collections::HashMap;
use std::hash::Hash;
use std::time::Duration;

/// Asserts that a result is Ok with a custom error message.
///
/// # Arguments
/// * `result` - The Result to check
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let result = Ok(42);
/// assert_ok(result, "Expected successful operation");
/// ```
pub fn assert_ok<T, E>(result: Result<T, E>, message: &str)
where
    E: std::fmt::Debug,
{
    assert!(result.is_ok(), "{}: {:?}", message, result.err());
}

/// Asserts that a result is Err with a custom error message.
///
/// # Arguments
/// * `result` - The Result to check
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let result: Result<i32, &str> = Err("failed");
/// assert_err(result, "Expected operation to fail");
/// ```
pub fn assert_err<T, E>(result: Result<T, E>, message: &str)
where
    T: std::fmt::Debug,
{
    assert!(
        result.is_err(),
        "{}: Expected error but got {:?}",
        message,
        result.ok()
    );
}

/// Asserts that a value is within a range [min, max].
///
/// # Arguments
/// * `value` - The value to check
/// * `min` - Minimum acceptable value (inclusive)
/// * `max` - Maximum acceptable value (inclusive)
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// assert_in_range(5, 1, 10, "Value should be between 1 and 10");
/// ```
pub fn assert_in_range<T>(value: T, min: T, max: T, message: &str)
where
    T: PartialOrd + std::fmt::Debug,
{
    assert!(
        value >= min && value <= max,
        "{}: Expected value in range [{:?}, {:?}], got {:?}",
        message,
        min,
        max,
        value
    );
}

/// Asserts that a duration is within acceptable maximum.
///
/// # Arguments
/// * `actual` - The actual duration
/// * `max` - Maximum acceptable duration
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let duration = Duration::from_millis(50);
/// assert_duration_acceptable(duration, Duration::from_millis(100), "Operation too slow");
/// ```
pub fn assert_duration_acceptable(actual: Duration, max: Duration, message: &str) {
    assert!(
        actual <= max,
        "{}: Duration {:?} exceeds maximum {:?}",
        message,
        actual,
        max
    );
}

/// Asserts that a string contains a substring.
///
/// # Arguments
/// * `haystack` - The string to search in
/// * `needle` - The substring to find
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// assert_contains("hello world", "world", "Expected greeting to contain 'world'");
/// ```
pub fn assert_contains(haystack: &str, needle: &str, message: &str) {
    assert!(
        haystack.contains(needle),
        "{}: Expected '{}' to contain '{}'",
        message,
        haystack,
        needle
    );
}

/// Asserts that a vector contains an element.
///
/// # Arguments
/// * `vec` - The vector to search in
/// * `element` - The element to find
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let vec = vec![1, 2, 3];
/// assert_contains_element(&vec, &2, "Expected vector to contain 2");
/// ```
pub fn assert_contains_element<T>(vec: &[T], element: &T, message: &str)
where
    T: PartialEq + std::fmt::Debug,
{
    assert!(
        vec.contains(element),
        "{}: Expected vector to contain {:?}",
        message,
        element
    );
}

/// Asserts that a HashMap contains a key.
///
/// # Arguments
/// * `map` - The HashMap to search in
/// * `key` - The key to find
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let mut map = HashMap::new();
/// map.insert("key", "value");
/// assert_contains_key(&map, &"key", "Expected map to contain key");
/// ```
pub fn assert_contains_key<K, V>(map: &HashMap<K, V>, key: &K, message: &str)
where
    K: Hash + Eq + std::fmt::Debug,
{
    assert!(
        map.contains_key(key),
        "{}: Expected map to contain key {:?}",
        message,
        key
    );
}

/// Asserts that two floating point values are approximately equal.
///
/// # Arguments
/// * `a` - First value
/// * `b` - Second value
/// * `epsilon` - Maximum acceptable difference
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// assert_approx_eq(1.0, 1.0001, 0.001, "Values should be approximately equal");
/// ```
pub fn assert_approx_eq(a: f64, b: f64, epsilon: f64, message: &str) {
    assert!(
        (a - b).abs() < epsilon,
        "{}: Expected {} ≈ {}, difference {}",
        message,
        a,
        b,
        (a - b).abs()
    );
}

/// Asserts that a slice is not empty.
///
/// # Arguments
/// * `value` - The slice to check
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let vec = vec![1, 2, 3];
/// assert_not_empty(&vec, "Expected non-empty vector");
/// ```
pub fn assert_not_empty<T>(value: &[T], message: &str) {
    assert!(!value.is_empty(), "{}: Expected non-empty value", message);
}

/// Asserts that a slice is empty.
///
/// # Arguments
/// * `value` - The slice to check
/// * `message` - Custom error message prefix
///
/// # Example
/// ```
/// let vec: Vec<i32> = vec![];
/// assert_empty(&vec, "Expected empty vector");
/// ```
pub fn assert_empty<T>(value: &[T], message: &str) {
    assert!(
        value.is_empty(),
        "{}: Expected empty value, got {} items",
        message,
        value.len()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_assert_ok() {
        let result: Result<i32, &str> = Ok(42);
        assert_ok(result, "Should be Ok");
    }

    #[test]
    #[should_panic(expected = "Should fail")]
    fn test_assert_ok_fails() {
        let result: Result<i32, &str> = Err("error");
        assert_ok(result, "Should fail");
    }

    #[test]
    fn test_assert_err() {
        let result: Result<i32, &str> = Err("error");
        assert_err(result, "Should be Err");
    }

    #[test]
    #[should_panic(expected = "Should fail")]
    fn test_assert_err_fails() {
        let result: Result<i32, &str> = Ok(42);
        assert_err(result, "Should fail");
    }

    #[test]
    fn test_assert_in_range() {
        assert_in_range(5, 1, 10, "Value in range");
        assert_in_range(1, 1, 10, "Min boundary");
        assert_in_range(10, 1, 10, "Max boundary");
    }

    #[test]
    #[should_panic(expected = "Out of range")]
    fn test_assert_in_range_fails() {
        assert_in_range(11, 1, 10, "Out of range");
    }

    #[test]
    fn test_assert_duration_acceptable() {
        let duration = Duration::from_millis(50);
        let max = Duration::from_millis(100);
        assert_duration_acceptable(duration, max, "Duration acceptable");
    }

    #[test]
    #[should_panic(expected = "Too slow")]
    fn test_assert_duration_acceptable_fails() {
        let duration = Duration::from_millis(150);
        let max = Duration::from_millis(100);
        assert_duration_acceptable(duration, max, "Too slow");
    }

    #[test]
    fn test_assert_contains() {
        assert_contains("hello world", "world", "Contains substring");
        assert_contains("hello world", "hello", "Contains prefix");
    }

    #[test]
    #[should_panic(expected = "Missing substring")]
    fn test_assert_contains_fails() {
        assert_contains("hello world", "foo", "Missing substring");
    }

    #[test]
    fn test_assert_contains_element() {
        let vec = vec![1, 2, 3];
        assert_contains_element(&vec, &2, "Contains element");
    }

    #[test]
    #[should_panic(expected = "Missing element")]
    fn test_assert_contains_element_fails() {
        let vec = vec![1, 2, 3];
        assert_contains_element(&vec, &4, "Missing element");
    }

    #[test]
    fn test_assert_contains_key() {
        let mut map = HashMap::new();
        map.insert("key", "value");
        assert_contains_key(&map, &"key", "Contains key");
    }

    #[test]
    #[should_panic(expected = "Missing key")]
    fn test_assert_contains_key_fails() {
        let map: HashMap<&str, &str> = HashMap::new();
        assert_contains_key(&map, &"key", "Missing key");
    }

    #[test]
    fn test_assert_approx_eq() {
        assert_approx_eq(1.0, 1.0001, 0.001, "Approximately equal");
        assert_approx_eq(1.0, 1.0, 0.001, "Exactly equal");
    }

    #[test]
    #[should_panic(expected = "Not approximately equal")]
    fn test_assert_approx_eq_fails() {
        assert_approx_eq(1.0, 2.0, 0.001, "Not approximately equal");
    }

    #[test]
    fn test_assert_not_empty() {
        let vec = vec![1, 2, 3];
        assert_not_empty(&vec, "Not empty");
    }

    #[test]
    #[should_panic(expected = "Should not be empty")]
    fn test_assert_not_empty_fails() {
        let vec: Vec<i32> = vec![];
        assert_not_empty(&vec, "Should not be empty");
    }

    #[test]
    fn test_assert_empty() {
        let vec: Vec<i32> = vec![];
        assert_empty(&vec, "Empty");
    }

    #[test]
    #[should_panic(expected = "Should be empty")]
    fn test_assert_empty_fails() {
        let vec = vec![1, 2, 3];
        assert_empty(&vec, "Should be empty");
    }
}
