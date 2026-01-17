//! CORS (Cross-Origin Resource Sharing) configuration
//!
//! CORS configuration for HTTP APIs, especially for Gateway service.
//!
//! Provides:
//! - Origin validation
//! - CORS header generation
//! - Wildcard subdomain support

/// CORS configuration
#[derive(Debug, Clone)]
pub struct CorsConfig {
    /// Allowed origins (empty = allow all in dev, specific origins in prod)
    pub allowed_origins: Vec<String>,
    /// Allow all origins (development mode)
    pub allow_all_origins: bool,
    /// Allowed methods
    pub allowed_methods: Vec<String>,
    /// Allowed headers
    pub allowed_headers: Vec<String>,
    /// Allow credentials
    pub allow_credentials: bool,
    /// Max age for preflight cache (seconds)
    pub max_age: u64,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            allowed_origins: vec![],
            allow_all_origins: true, // Default to allow all in dev
            allowed_methods: vec!["GET".to_string(), "POST".to_string(), "OPTIONS".to_string()],
            allowed_headers: vec![
                "Content-Type".to_string(),
                "Authorization".to_string(),
                "X-Request-ID".to_string(),
            ],
            allow_credentials: true,
            max_age: 3600, // 1 hour
        }
    }
}

impl CorsConfig {
    /// Create new CORS config with default values (allow all origins)
    pub fn new() -> Self {
        Self::default()
    }

    /// Create CORS config for production (restrict origins)
    pub fn production(allowed_origins: Vec<String>) -> Self {
        Self {
            allowed_origins,
            allow_all_origins: false,
            allowed_methods: vec!["GET".to_string(), "POST".to_string(), "OPTIONS".to_string()],
            allowed_headers: vec![
                "Content-Type".to_string(),
                "Authorization".to_string(),
                "X-Request-ID".to_string(),
            ],
            allow_credentials: true,
            max_age: 3600,
        }
    }

    /// Create CORS config for development (allow all origins)
    pub fn development() -> Self {
        Self {
            allowed_origins: vec![],
            allow_all_origins: true,
            allowed_methods: vec!["GET".to_string(), "POST".to_string(), "OPTIONS".to_string()],
            allowed_headers: vec![
                "Content-Type".to_string(),
                "Authorization".to_string(),
                "X-Request-ID".to_string(),
            ],
            allow_credentials: true,
            max_age: 3600,
        }
    }

    /// Check if origin is allowed
    pub fn is_origin_allowed(&self, origin: &str) -> bool {
        if self.allow_all_origins {
            return true;
        }

        if origin.is_empty() {
            return false;
        }

        // Exact match
        if self.allowed_origins.contains(&origin.to_string()) {
            return true;
        }

        // Wildcard subdomain matching (e.g., *.usc-platform.com)
        for allowed in &self.allowed_origins {
            if let Some(domain) = allowed.strip_prefix("*.") {
                if origin.ends_with(domain) {
                    return true;
                }
            }
        }

        false
    }

    /// Get CORS headers for a specific origin
    pub fn get_headers(&self, origin: &str) -> Vec<(String, String)> {
        let mut headers = Vec::new();

        // Access-Control-Allow-Origin
        if self.allow_all_origins {
            headers.push(("Access-Control-Allow-Origin".to_string(), "*".to_string()));
        } else if self.is_origin_allowed(origin) {
            headers.push((
                "Access-Control-Allow-Origin".to_string(),
                origin.to_string(),
            ));
        }

        // Access-Control-Allow-Methods
        if !self.allowed_methods.is_empty() {
            headers.push((
                "Access-Control-Allow-Methods".to_string(),
                self.allowed_methods.join(", "),
            ));
        }

        // Access-Control-Allow-Headers
        if !self.allowed_headers.is_empty() {
            headers.push((
                "Access-Control-Allow-Headers".to_string(),
                self.allowed_headers.join(", "),
            ));
        }

        // Access-Control-Allow-Credentials
        if self.allow_credentials {
            headers.push((
                "Access-Control-Allow-Credentials".to_string(),
                "true".to_string(),
            ));
        }

        // Access-Control-Max-Age
        headers.push((
            "Access-Control-Max-Age".to_string(),
            self.max_age.to_string(),
        ));

        headers
    }

    /// Set allowed origins
    pub fn with_origins(mut self, origins: Vec<String>) -> Self {
        self.allowed_origins = origins;
        self.allow_all_origins = false;
        self
    }

    /// Set allowed methods
    pub fn with_methods(mut self, methods: Vec<String>) -> Self {
        self.allowed_methods = methods;
        self
    }

    /// Set allowed headers
    pub fn with_headers(mut self, headers: Vec<String>) -> Self {
        self.allowed_headers = headers;
        self
    }
}
