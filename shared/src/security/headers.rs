//! Security headers
//!
//! HTTP security headers for protecting against common web vulnerabilities.
//!
//! Provides utilities for adding security headers to HTTP responses:
//! - CORS headers
//! - CSP (Content Security Policy)
//! - X-Content-Type-Options
//! - X-Frame-Options
//! - HSTS (Strict-Transport-Security)
//! - X-XSS-Protection

use std::collections::HashMap;

/// Security headers configuration
#[derive(Debug, Clone)]
pub struct SecurityHeaders {
    /// Enable Content Security Policy
    pub enable_csp: bool,
    /// CSP policy string
    pub csp_policy: Option<String>,
    /// Enable HSTS (only if HTTPS)
    pub enable_hsts: bool,
    /// HSTS max age in seconds (default: 31536000 = 1 year)
    pub hsts_max_age: u64,
    /// X-Frame-Options value (default: DENY)
    pub x_frame_options: String,
    /// X-Content-Type-Options value (default: nosniff)
    pub x_content_type_options: String,
    /// X-XSS-Protection value (default: 1; mode=block)
    pub x_xss_protection: String,
}

impl Default for SecurityHeaders {
    fn default() -> Self {
        Self {
            enable_csp: false,
            csp_policy: None,
            enable_hsts: false,
            hsts_max_age: 31536000, // 1 year
            x_frame_options: "DENY".to_string(),
            x_content_type_options: "nosniff".to_string(),
            x_xss_protection: "1; mode=block".to_string(),
        }
    }
}

impl SecurityHeaders {
    /// Create new security headers with default values
    pub fn new() -> Self {
        Self::default()
    }

    /// Create security headers for production environment
    pub fn production() -> Self {
        Self {
            enable_csp: true,
            csp_policy: Some(
                "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; font-src 'self' data:; connect-src 'self'".to_string()
            ),
            enable_hsts: true,
            hsts_max_age: 31536000,
            x_frame_options: "DENY".to_string(),
            x_content_type_options: "nosniff".to_string(),
            x_xss_protection: "1; mode=block".to_string(),
        }
    }

    /// Create security headers for development environment
    pub fn development() -> Self {
        Self {
            enable_csp: false,
            csp_policy: None,
            enable_hsts: false,
            hsts_max_age: 31536000,
            x_frame_options: "DENY".to_string(),
            x_content_type_options: "nosniff".to_string(),
            x_xss_protection: "1; mode=block".to_string(),
        }
    }

    /// Get all security headers as HashMap
    pub fn to_headers(&self, is_https: bool) -> HashMap<String, String> {
        let mut headers = HashMap::new();

        // X-Content-Type-Options
        headers.insert(
            "X-Content-Type-Options".to_string(),
            self.x_content_type_options.clone(),
        );

        // X-Frame-Options
        headers.insert("X-Frame-Options".to_string(), self.x_frame_options.clone());

        // X-XSS-Protection
        headers.insert(
            "X-XSS-Protection".to_string(),
            self.x_xss_protection.clone(),
        );

        // Content Security Policy
        if self.enable_csp {
            if let Some(ref csp) = self.csp_policy {
                headers.insert("Content-Security-Policy".to_string(), csp.clone());
            }
        }

        // HSTS (only if HTTPS)
        if is_https && self.enable_hsts {
            headers.insert(
                "Strict-Transport-Security".to_string(),
                format!("max-age={}; includeSubDomains", self.hsts_max_age),
            );
        }

        headers
    }

    /// Set CSP policy
    pub fn with_csp_policy(mut self, policy: String) -> Self {
        self.enable_csp = true;
        self.csp_policy = Some(policy);
        self
    }

    /// Enable HSTS
    pub fn with_hsts(mut self, max_age: u64) -> Self {
        self.enable_hsts = true;
        self.hsts_max_age = max_age;
        self
    }
}
