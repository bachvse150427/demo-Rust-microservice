//! gRPC Interceptors
//!
//! Interceptor implementations for authentication, rate limiting, and metrics.
//!
//! ## Current Implementation
//!
//! Uses Tonic's `with_interceptor()` method with `CombinedInterceptorImpl` for:
//! - Opaque Token Authentication (validation, token extraction)
//! - Rate Limiting (per-method, prevents resource exhaustion)
//! - Metrics Recording (request tracking, error recording)
//!
//! ## Design
//!
//! Follows shared pattern (Service-22 Gold Standard):
//! - Singleton interceptor instance (shared via Arc)
//! - Inline implementation in `server.rs` for simplicity
//! - Public methods skip auth/rate-limiting (health check, reflection)
//!
//! ## Performance
//!
//! - No interceptor recreation per request (Arc sharing)
//! - Fast path for public methods (early return)
//! - Efficient rate limit checking (per-method key)
//! - Metrics recording with minimal overhead

/// Public methods that skip authentication and rate limiting
///
/// These endpoints are safe for unauthenticated access:
/// - Health checks: `/grpc.health.v1.Health/Check`, `/grpc.health.v1.Health/Watch`
/// - Reflection: `/grpc.reflection.*`
pub fn is_public_method(method: &str) -> bool {
    method == "/grpc.health.v1.Health/Check"
        || method == "/grpc.health.v1.Health/Watch"
        || method.starts_with("/grpc.reflection")
}

/// Extract gRPC method path from metadata
///
/// Returns the method path (e.g., `/kafka.v1.SchemaRegistry/RegisterSchema`)
/// or "unknown" if not found.
pub fn extract_method_path(metadata: &tonic::metadata::MetadataMap) -> String {
    metadata
        .get(":path")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string()
}

/// Extract Bearer token from authorization header
///
/// Returns `Some(token)` if valid "Bearer <token>" header found, `None` otherwise.
pub fn extract_bearer_token(metadata: &tonic::metadata::MetadataMap) -> Option<String> {
    let auth_header = metadata.get("authorization")?;
    let auth_str = auth_header.to_str().ok()?;

    if !auth_str.starts_with("Bearer ") {
        return None;
    }

    Some(auth_str[7..].trim().to_string())
}

/// Create rate limit key for a method
///
/// Returns key like "grpc:/kafka.v1.SchemaRegistry/RegisterSchema"
pub fn create_rate_limit_key(method: &str) -> String {
    format!("grpc:{}", method)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::{MetadataMap, MetadataValue};

    #[test]
    fn test_is_public_method_health_check() {
        assert!(is_public_method("/grpc.health.v1.Health/Check"));
        assert!(is_public_method("/grpc.health.v1.Health/Watch"));
    }

    #[test]
    fn test_is_public_method_reflection() {
        assert!(is_public_method(
            "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo"
        ));
    }

    #[test]
    fn test_is_public_method_private() {
        assert!(!is_public_method("/kafka.v1.SchemaRegistry/RegisterSchema"));
    }

    #[test]
    fn test_extract_bearer_token_valid() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            "authorization",
            MetadataValue::from_static("Bearer test_token_123"),
        );

        let token = extract_bearer_token(&metadata);
        assert_eq!(token, Some("test_token_123".to_string()));
    }

    #[test]
    fn test_extract_bearer_token_invalid() {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", MetadataValue::from_static("Basic xyz"));

        let token = extract_bearer_token(&metadata);
        assert_eq!(token, None);
    }

    #[test]
    fn test_extract_bearer_token_missing() {
        let metadata = MetadataMap::new();
        let token = extract_bearer_token(&metadata);
        assert_eq!(token, None);
    }

    #[test]
    fn test_create_rate_limit_key() {
        let key = create_rate_limit_key("/kafka.v1.SchemaRegistry/RegisterSchema");
        assert_eq!(key, "grpc:/kafka.v1.SchemaRegistry/RegisterSchema");
    }
}
