//! Input sanitization
//!
//! Utilities for sanitizing user input to prevent XSS, SQL injection, and other attacks.
//!
//! Provides:
//! - HTML escaping
//! - SQL injection prevention
//! - Control character removal
//! - URL encoding/decoding

use regex::Regex;
use std::borrow::Cow;

/// Input sanitizer
pub struct Sanitizer;

impl Sanitizer {
    /// Sanitize HTML content (escape HTML entities)
    pub fn sanitize_html(input: &str) -> String {
        input
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&#x27;")
            .replace('/', "&#x2F;")
    }

    /// Sanitize input by removing control characters and trimming
    pub fn sanitize_input(input: &str) -> String {
        input
            .chars()
            .filter(|c| !c.is_control() || c.is_whitespace())
            .collect::<String>()
            .trim()
            .to_string()
    }

    /// Sanitize JSON string
    pub fn sanitize_json(input: &str) -> String {
        // Remove control characters except newlines and tabs (needed for JSON)
        input
            .chars()
            .filter(|c| !c.is_control() || *c == '\n' || *c == '\t' || *c == '\r')
            .collect::<String>()
    }

    /// Check if string contains SQL injection patterns
    pub fn contains_sql_injection(input: &str) -> bool {
        // Common SQL injection patterns
        let patterns = [
            r"(?i)(union\s+select)",
            r"(?i)(drop\s+table)",
            r"(?i)(delete\s+from)",
            r"(?i)(insert\s+into)",
            r"(?i)(update\s+set)",
            r"(?i)(exec\s*\()",
            r"(?i)(--\s)",
            r"(?i)(/\*.*\*/)",
            r"(?i)(;\s*(drop|delete|insert|update|exec))",
        ];

        for pattern in &patterns {
            if let Ok(re) = Regex::new(pattern) {
                if re.is_match(input) {
                    return true;
                }
            }
        }

        false
    }

    /// Sanitize for SQL (parameterized queries should be used, but this provides extra safety)
    pub fn sanitize_for_sql(input: &str) -> Cow<'_, str> {
        // If contains SQL injection patterns, return sanitized version
        if Self::contains_sql_injection(input) {
            return Cow::Owned(Self::sanitize_input(input));
        }
        Cow::Borrowed(input)
    }

    /// Escape URL
    pub fn escape_url(input: &str) -> String {
        urlencoding::encode(input).to_string()
    }

    /// Unescape URL
    pub fn unescape_url(input: &str) -> Result<String, String> {
        urlencoding::decode(input)
            .map(|s| s.to_string())
            .map_err(|e| format!("Failed to decode URL: {}", e))
    }
}
